# QueueCTL — Architecture & Design

This document provides a detailed technical overview of the QueueCTL system's internal architecture, data flow, and design decisions.

---

## System Architecture

```
┌──────────────────────────────────────────────────────────────────────┐
│                          CLI Layer (Typer)                            │
│  enqueue · list · status · worker start/stop · dlq · config          │
└──────────────────────┬───────────────────────────────────────────────┘
                       │
                       ▼
┌──────────────────────────────────────────────────────────────────────┐
│                     Application Layer                                │
│  ┌─────────────┐  ┌──────────────┐  ┌──────────────────────────┐    │
│  │  config.py   │  │  retry.py    │  │      worker.py           │    │
│  │ get/set      │  │ backoff calc │  │ process spawn/stop       │    │
│  │ config       │  │ fail/success │  │ poll loop                │    │
│  │ values       │  │ handlers     │  │ subprocess execution     │    │
│  └──────┬───────┘  └──────┬───────┘  └──────────┬───────────────┘    │
│         │                 │                      │                    │
│         └─────────────────┴──────────────────────┘                    │
│                            │                                          │
│                            ▼                                          │
│              ┌──────────────────────────┐                             │
│              │   models.py (Pydantic)   │                             │
│              │   Job, JobState enum     │                             │
│              └─────────────┬────────────┘                             │
│                            │                                          │
└────────────────────────────┼──────────────────────────────────────────┘
                             │
                             ▼
┌──────────────────────────────────────────────────────────────────────┐
│                   Persistence Layer (SQLite)                         │
│              ┌─────────┐ ┌────────┐ ┌─────────┐                     │
│              │  jobs    │ │ config │ │ workers │                     │
│              └─────────┘ └────────┘ └─────────┘                     │
│                                                                      │
│              queuectl.db  (WAL mode, busy_timeout=5s)                │
└──────────────────────────────────────────────────────────────────────┘
```

---

## Data Flow

### 1. Enqueue

```
User → CLI (enqueue) → parse JSON / raw string
     → create Job(state=pending)
     → storage.insert_job()
     → SQLite INSERT INTO jobs
```

### 2. Worker Claim & Execute

```
Worker process (poll loop):
  1. storage.claim_next_job(worker_id)
     → atomic UPDATE ... WHERE (state=pending OR failed+ready)
     → check rowcount == 1 → claimed!
  2. subprocess.run(job.command, shell=True, capture_output=True)
  3a. exit_code == 0 → handle_success() → state = completed
  3b. exit_code != 0 → handle_failure()
       → attempts < max_retries → state = failed, next_retry_at = now + backoff
       → attempts >= max_retries → state = dead (DLQ)
  4. Loop back to step 1
```

### 3. Retry Scheduling

```
Failed job has next_retry_at set to: now + (backoff_base ** attempts) seconds

The claim query includes:
  WHERE state = 'failed' AND next_retry_at <= :now

So the job becomes claimable again only after the backoff delay elapses.
```

### 4. Graceful Shutdown

```
main process:
  stop_event.set()          ← signals all workers

each worker:
  while not stop_event.is_set():
      job = claim_next_job()
      if job: execute_job()  ← finishes current job
      else: stop_event.wait(1s)
  → exit loop
  → release_stale_locks()
  → close DB connection
```

---

## Concurrency Model

### The Problem
Multiple worker processes must not process the same job simultaneously.

### The Solution: Atomic SQL Claim
SQLite executes `UPDATE` statements atomically (with WAL mode). The claim query:

```sql
UPDATE jobs
SET state = 'processing', locked_by = :worker_id
WHERE id = (
    SELECT id FROM jobs WHERE state IN ('pending', 'failed') ...
    LIMIT 1
)
AND state IN ('pending', 'failed');
```

Only one `UPDATE` per row can succeed because:
1. The subquery picks a candidate row
2. The outer `WHERE state IN (...)` re-checks the state
3. If another worker already claimed it (changed state to 'processing'), the outer WHERE fails
4. `cursor.rowcount == 0` tells this worker to try again

This is effectively **optimistic locking** — no external lock manager needed.

### WAL Mode
Write-Ahead Logging allows concurrent reads even while a write is in progress. This means:
- Workers can claim jobs without blocking each other's reads
- The `status` and `list` CLI commands work even while workers are running
- `busy_timeout=5000ms` prevents `SQLITE_BUSY` errors under contention

---

## Configuration System

All tunable parameters are stored in the `config` SQLite table:

| Key | Default | Description |
|---|---|---|
| `max_retries` | 3 | Maximum retry attempts before moving to DLQ |
| `backoff_base` | 2 | Base for exponential backoff: `delay = base^attempts` |

These are **never hardcoded** in application logic — always read from the DB via `config.py` helpers. This means:
- Changing config at runtime affects the next failure/retry immediately
- Config survives restarts (persisted in SQLite)

---

## Error Handling Strategy

| Error Type | Handling |
|---|---|
| Non-zero exit code | `attempts++`, retry with backoff or DLQ |
| `FileNotFoundError` | Caught, treated as failure, retry/DLQ |
| `TimeoutExpired` | Caught, treated as failure, retry/DLQ |
| Unexpected exception | Caught by catch-all, logged, treated as failure |
| Worker crash | `release_stale_locks()` resets orphaned jobs to pending |

**Key principle**: The worker process itself **never** crashes from a bad job. All exceptions are caught, logged, and converted into state transitions.

---

## File/Module Responsibilities

| Module | Responsibility |
|---|---|
| `models.py` | Data structures only — Job, JobState, serialization |
| `storage.py` | All SQLite interactions — CRUD, claim, stats |
| `config.py` | Config table read/write, key normalization |
| `retry.py` | Backoff math, failure/success state transitions |
| `worker.py` | Process management, poll loop, subprocess execution |
| `cli.py` | User interface — parsing, formatting, command routing |

Each module has a single, clear responsibility. There are no circular dependencies — the dependency graph is:

```
cli.py → worker.py → retry.py → config.py
  │          │           │          │
  └──────────┴───────────┴──────────┴──→ storage.py → models.py
```
