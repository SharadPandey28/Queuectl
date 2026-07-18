# QueueCTL

A **CLI-based background job queue system** built in Python. Think of it as a scrappy, single-machine version of Celery/Sidekiq/Bull — built from scratch with SQLite persistence, exponential backoff retries, a Dead Letter Queue, and multiprocessing workers.

---

## Features

- **Enqueue jobs** as shell commands via CLI
- **Parallel workers** using `multiprocessing.Process` (true OS-level parallelism)
- **Exponential backoff** retry with configurable base and max retries
- **Dead Letter Queue (DLQ)** for permanently failed jobs with manual retry
- **SQLite persistence** — all state survives restarts, no external broker needed
- **Atomic job claiming** via `UPDATE ... WHERE` — no race conditions, no external locks
- **Graceful shutdown** — workers finish current job before exiting
- **Job timeout handling** — configurable per-job execution timeout
- **Rich CLI output** — colorful tables and status badges

---

## Setup Instructions

### Prerequisites

- **Python 3.11+** (tested with 3.12)
- **pip** (comes with Python)

### Installation

```bash
# Clone the repository
git clone <repository-url>
cd queuectl

# Create a virtual environment (recommended)
python -m venv .venv

# Activate the virtual environment
# Windows:
.venv\Scripts\activate
# macOS/Linux:
source .venv/bin/activate

# Install the package with dev dependencies
pip install -e ".[dev]"
```

This installs the `queuectl` CLI command globally in your environment.

### Verify installation

```bash
queuectl --help
```

---

## Usage Examples

### Enqueue a Job

```bash
# Using a JSON payload (with explicit ID)
queuectl enqueue '{"id":"job1","command":"echo hello"}'

# Using a plain command string (auto-generated ID)
queuectl enqueue "echo hello world"

# With custom max_retries
queuectl enqueue '{"id":"job2","command":"python script.py","max_retries":5}'
```

### Start Workers

```bash
# Start 1 worker (default)
queuectl worker start

# Start 3 parallel workers
queuectl worker start --count 3
```

Workers poll for pending jobs, execute them via subprocess, and handle success/failure transitions automatically. Press `Ctrl+C` to stop workers gracefully.

### Stop Workers

```bash
queuectl worker stop
```

Each worker finishes its current job before exiting — no job is killed mid-execution.

### Check Queue Status

```bash
queuectl status
```

Output:
```
┌──────────────┬───────┐
│ Queue Status │       │
├──────────────┼───────┤
│ State        │ Count │
├──────────────┼───────┤
│ pending      │   5   │
│ processing   │   2   │
│ completed    │  10   │
│ failed       │   1   │
│ dead         │   0   │
│ Total        │  18   │
└──────────────┴───────┘
```

### List Jobs

```bash
# List all jobs
queuectl list

# Filter by state
queuectl list --state pending
queuectl list --state failed
queuectl list --state dead
```

### Dead Letter Queue (DLQ)

```bash
# List permanently failed jobs
queuectl dlq list

# Retry a dead job (resets attempts to 0, moves to pending)
queuectl dlq retry job1
```

### Configuration

```bash
# Set max retries (default: 3)
queuectl config set max-retries 5

# Set backoff base (default: 2) — delay = base^attempts seconds
queuectl config set backoff-base 3

# Read current config
queuectl config get max-retries
queuectl config get backoff-base
```

---

## Architecture Overview

### Tech Stack

| Layer | Technology |
|---|---|
| Language | Python 3.11+ |
| CLI | Typer (auto-generated `--help`, type hints) |
| Data models | Pydantic v2 |
| Persistence | SQLite (stdlib `sqlite3`, WAL mode) |
| Job execution | `subprocess.run(shell=True)` |
| Workers | `multiprocessing.Process` |
| Shutdown | `multiprocessing.Event` (cross-platform) |
| Output | Rich (colorful tables) |
| Testing | pytest |

### Job Lifecycle State Machine

```
                    ┌─────────────────────────────────┐
                    │                                 │
                    ▼                                 │
┌─────────┐   ┌────────────┐   ┌───────────┐        │
│ PENDING  │──▶│ PROCESSING │──▶│ COMPLETED │        │
└─────────┘   └────────────┘   └───────────┘        │
     ▲              │                                │
     │              │ (failure)                      │
     │              ▼                                │
     │         ┌────────┐                            │
     │         │ FAILED │ ── attempts < max_retries ─┘
     │         └────────┘     (exponential backoff)
     │              │
     │              │ attempts >= max_retries
     │              ▼
     │         ┌────────┐
     └─────────│  DEAD  │  (manual: queuectl dlq retry)
               └────────┘
```

### Persistence Model

All job data lives in a single SQLite file (`queuectl.db`) with WAL (Write-Ahead Logging) mode enabled for concurrent read/write performance.

**Tables:**
- `jobs` — one row per job with all state fields
- `config` — key-value pairs for runtime configuration (max_retries, backoff_base)
- `workers` — active worker PID registry

### Concurrency: Atomic Job Claiming

Workers use an **atomic SQL claim query** to prevent race conditions:

```sql
UPDATE jobs
SET state = 'processing', locked_by = :worker_id, updated_at = :now
WHERE id = (
    SELECT id FROM jobs
    WHERE state = 'pending'
       OR (state = 'failed' AND next_retry_at <= :now)
    ORDER BY created_at ASC
    LIMIT 1
)
AND state IN ('pending', 'failed');
```

After executing this, the worker checks `cursor.rowcount == 1` to confirm it won the claim. This guarantees that even with N concurrent workers, **no two workers ever process the same job**.

### Worker Architecture

Each worker runs as a separate OS process (`multiprocessing.Process`) with:
- Its own SQLite connection (connections can't be shared across processes)
- A poll loop: claim → execute → repeat
- Graceful shutdown via a shared `multiprocessing.Event`

---

## Assumptions & Trade-offs

1. **`shell=True` for command execution** — assumes trusted input. In a production system, you'd want to sanitize or whitelist commands.

2. **SQLite over a message broker** — chosen for zero-setup simplicity. SQLite handles concurrent writes via WAL mode and busy timeouts, but won't scale to thousands of workers like Redis/RabbitMQ would.

3. **Polling instead of push** — workers poll the DB every ~1 second. This adds slight latency but is simple and reliable. A push-based approach would require a notification mechanism.

4. **Single-machine only** — SQLite is a file-based database, so workers must run on the same machine. For distributed work, you'd need a network-accessible broker.

5. **Cross-platform shutdown** — uses `multiprocessing.Event` instead of Unix signals (`SIGTERM`) for Windows compatibility. Workers check the event flag between poll cycles.

6. **Error truncation** — error messages are capped at 1000 chars and stdout/stderr at 5000 chars to prevent DB bloat from chatty commands.

---

## Testing Instructions

### Run all tests

```bash
pytest tests/ -v
```

### Run specific test files

```bash
pytest tests/test_storage.py -v    # Persistence + atomic claim
pytest tests/test_retry.py -v      # Backoff math, DLQ transitions
pytest tests/test_worker.py -v     # End-to-end job execution
pytest tests/test_cli.py -v        # CLI commands via CliRunner
```

### Test Scenarios Covered

1. **Basic job completes** — `echo hello` → state becomes `completed` ✓
2. **Failing job retries → DLQ** — `exit 1` retries with increasing delays, lands in `dead` after `max_retries` ✓
3. **No duplicate processing** — 3 workers × 10 jobs → each job processed exactly once ✓
4. **Invalid command fails gracefully** — nonexistent command → `failed`/`dead`, worker doesn't crash ✓
5. **Persistence survives restart** — enqueue → close DB → reopen → state intact ✓

---

## Project Structure

```
queuectl/
├── queuectl/
│   ├── __init__.py          # Package marker + version
│   ├── cli.py               # Typer app, all CLI commands
│   ├── models.py            # Pydantic Job model, JobState enum
│   ├── storage.py           # SQLite CRUD, atomic claim query
│   ├── worker.py            # Worker process loop + subprocess execution
│   ├── retry.py             # Backoff calculation, retry/DLQ transitions
│   └── config.py            # Config table read/write helpers
├── tests/
│   ├── test_storage.py      # Persistence + atomic claim tests
│   ├── test_retry.py        # Backoff math, DLQ transition tests
│   ├── test_worker.py       # End-to-end job execution tests
│   └── test_cli.py          # CLI command tests (CliRunner)
├── README.md
├── design.md
├── pyproject.toml
└── queuectl.db              # Created at runtime (gitignored)
```

---

## License

MIT
