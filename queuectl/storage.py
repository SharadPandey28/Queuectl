"""SQLite persistence layer with atomic job claiming.

Uses WAL mode for concurrent reader/writer performance and
``UPDATE ... WHERE`` for lock-free atomic job claiming — no external
lock manager required.
"""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Optional

from queuectl.models import Job, JobState

# ── Default database path ─────────────────────────────────────────────

DEFAULT_DB_PATH = Path("queuectl.db")

# ── SQL Statements ────────────────────────────────────────────────────

_CREATE_JOBS_TABLE = """
CREATE TABLE IF NOT EXISTS jobs (
    id            TEXT PRIMARY KEY,
    command       TEXT NOT NULL,
    state         TEXT NOT NULL DEFAULT 'pending',
    attempts      INTEGER NOT NULL DEFAULT 0,
    max_retries   INTEGER NOT NULL DEFAULT 3,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    next_retry_at TEXT,
    locked_by     TEXT,
    last_error    TEXT,
    output        TEXT,
    error_output  TEXT
);
"""

_CREATE_CONFIG_TABLE = """
CREATE TABLE IF NOT EXISTS config (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
"""

_CREATE_WORKERS_TABLE = """
CREATE TABLE IF NOT EXISTS workers (
    pid        INTEGER PRIMARY KEY,
    started_at TEXT NOT NULL,
    status     TEXT NOT NULL DEFAULT 'running'
);
"""

_SEED_CONFIG = [
    ("max_retries", "3"),
    ("backoff_base", "2"),
]

_ATOMIC_CLAIM = """
UPDATE jobs
SET state     = 'processing',
    locked_by  = :worker_id,
    updated_at = :now
WHERE id = (
    SELECT id FROM jobs
    WHERE state = 'pending'
       OR (state = 'failed' AND next_retry_at <= :now)
    ORDER BY created_at ASC
    LIMIT 1
)
AND state IN ('pending', 'failed');
"""


class JobStore:
    """Manages all SQLite interactions for the job queue.

    Each instance owns its own ``sqlite3.Connection``.  Workers must
    create separate ``JobStore`` instances (SQLite connections are not
    safe to share across OS processes).
    """

    def __init__(self, db_path: Path | str = DEFAULT_DB_PATH) -> None:
        self.db_path = Path(db_path)
        self.conn = sqlite3.connect(
            str(self.db_path),
            isolation_level="DEFERRED",
            timeout=30,
        )
        self.conn.row_factory = sqlite3.Row
        self.conn.execute("PRAGMA journal_mode=WAL;")
        self.conn.execute("PRAGMA busy_timeout=5000;")
        self._init_schema()

    # ── Schema bootstrap ──────────────────────────────────────────────

    def _init_schema(self) -> None:
        """Create tables and seed default config if they don't exist."""
        self.conn.execute(_CREATE_JOBS_TABLE)
        self.conn.execute(_CREATE_CONFIG_TABLE)
        self.conn.execute(_CREATE_WORKERS_TABLE)
        for key, value in _SEED_CONFIG:
            self.conn.execute(
                "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
                (key, value),
            )
        self.conn.commit()

    # ── Job CRUD ──────────────────────────────────────────────────────

    def insert_job(self, job: Job) -> None:
        """Insert a new job.  Raises on duplicate ID."""
        row = job.to_row()
        cols = ", ".join(row.keys())
        placeholders = ", ".join(f":{k}" for k in row.keys())
        self.conn.execute(f"INSERT INTO jobs ({cols}) VALUES ({placeholders})", row)
        self.conn.commit()

    def get_job(self, job_id: str) -> Optional[Job]:
        """Fetch a single job by ID, or None."""
        cur = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
        row = cur.fetchone()
        return Job.from_row(row) if row else None

    def list_jobs(self, state: Optional[JobState] = None) -> list[Job]:
        """List jobs, optionally filtered by state."""
        if state:
            cur = self.conn.execute(
                "SELECT * FROM jobs WHERE state = ? ORDER BY created_at ASC",
                (state.value,),
            )
        else:
            cur = self.conn.execute("SELECT * FROM jobs ORDER BY created_at ASC")
        return [Job.from_row(r) for r in cur.fetchall()]

    def get_dead_jobs(self) -> list[Job]:
        """Return all jobs in the Dead Letter Queue."""
        return self.list_jobs(JobState.DEAD)

    def update_job(self, job: Job) -> None:
        """Persist all mutable fields of an existing job."""
        job.updated_at = datetime.now(timezone.utc)
        self.conn.execute(
            """
            UPDATE jobs
            SET state         = :state,
                attempts      = :attempts,
                max_retries   = :max_retries,
                updated_at    = :updated_at,
                next_retry_at = :next_retry_at,
                locked_by     = :locked_by,
                last_error    = :last_error,
                output        = :output,
                error_output  = :error_output
            WHERE id = :id
            """,
            job.to_row(),
        )
        self.conn.commit()

    # ── Atomic claim ──────────────────────────────────────────────────

    def claim_next_job(self, worker_id: str) -> Optional[Job]:
        """Atomically claim the next available job for *worker_id*.

        Uses ``UPDATE ... WHERE`` so that at most one worker can claim
        any given job — this is the concurrency-safety mechanism.
        Returns the claimed ``Job`` or ``None`` if nothing is available.
        """
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.execute(_ATOMIC_CLAIM, {"worker_id": worker_id, "now": now})
        self.conn.commit()

        if cur.rowcount != 1:
            return None

        # Fetch the job we just claimed
        row = self.conn.execute(
            "SELECT * FROM jobs WHERE locked_by = ? AND state = 'processing'",
            (worker_id,),
        ).fetchone()
        return Job.from_row(row) if row else None

    # ── DLQ operations ────────────────────────────────────────────────

    def retry_dead_job(self, job_id: str) -> bool:
        """Reset a dead job back to pending for reprocessing.

        Returns True if the job was found and reset, False otherwise.
        """
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.execute(
            """
            UPDATE jobs
            SET state = 'pending', attempts = 0, locked_by = NULL,
                last_error = NULL, next_retry_at = NULL, updated_at = ?
            WHERE id = ? AND state = 'dead'
            """,
            (now, job_id),
        )
        self.conn.commit()
        return cur.rowcount == 1

    # ── Stale lock cleanup ────────────────────────────────────────────

    def release_stale_locks(self, worker_id: str) -> int:
        """Reset jobs locked by a crashed worker back to pending."""
        now = datetime.now(timezone.utc).isoformat()
        cur = self.conn.execute(
            """
            UPDATE jobs
            SET state = 'pending', locked_by = NULL, updated_at = ?
            WHERE locked_by = ? AND state = 'processing'
            """,
            (now, worker_id),
        )
        self.conn.commit()
        return cur.rowcount

    # ── Stats ─────────────────────────────────────────────────────────

    def count_by_state(self) -> dict[str, int]:
        """Return job counts grouped by state."""
        cur = self.conn.execute(
            "SELECT state, COUNT(*) as cnt FROM jobs GROUP BY state"
        )
        return {row["state"]: row["cnt"] for row in cur.fetchall()}

    def total_jobs(self) -> int:
        """Return total number of jobs."""
        cur = self.conn.execute("SELECT COUNT(*) as cnt FROM jobs")
        return cur.fetchone()["cnt"]

    # ── Worker registry ───────────────────────────────────────────────

    def register_worker(self, pid: int) -> None:
        """Record a worker process in the workers table."""
        now = datetime.now(timezone.utc).isoformat()
        self.conn.execute(
            "INSERT OR REPLACE INTO workers (pid, started_at, status) VALUES (?, ?, 'running')",
            (pid, now),
        )
        self.conn.commit()

    def deregister_worker(self, pid: int) -> None:
        """Remove a worker from the registry."""
        self.conn.execute("DELETE FROM workers WHERE pid = ?", (pid,))
        self.conn.commit()

    def get_active_workers(self) -> list[dict]:
        """Return all registered worker records."""
        cur = self.conn.execute(
            "SELECT pid, started_at, status FROM workers WHERE status = 'running'"
        )
        return [dict(r) for r in cur.fetchall()]

    def clear_workers(self) -> None:
        """Remove all worker records (used on clean shutdown)."""
        self.conn.execute("DELETE FROM workers")
        self.conn.commit()

    # ── Lifecycle ─────────────────────────────────────────────────────

    def close(self) -> None:
        """Close the underlying database connection."""
        self.conn.close()
