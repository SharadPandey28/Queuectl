"""Tests for the SQLite storage layer.

Covers:
- Job insert/retrieve round-trip
- Atomic claim (no double-processing)
- Persistence across connection close/reopen
- DLQ retry resets
- Stale lock cleanup
"""

from __future__ import annotations

import tempfile
import threading
from pathlib import Path

import pytest

from queuectl.models import Job, JobState
from queuectl.storage import JobStore


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    """Return a temporary DB path for each test."""
    return tmp_path / "test_queue.db"


@pytest.fixture
def store(db_path: Path) -> JobStore:
    """Return a fresh JobStore for each test."""
    s = JobStore(db_path)
    yield s
    s.close()


# ── Insert & retrieve ────────────────────────────────────────────────


class TestInsertRetrieve:
    def test_round_trip(self, store: JobStore) -> None:
        """Insert a job, retrieve it, and verify all fields match."""
        job = Job(id="test1", command="echo hello")
        store.insert_job(job)

        fetched = store.get_job("test1")
        assert fetched is not None
        assert fetched.id == "test1"
        assert fetched.command == "echo hello"
        assert fetched.state == JobState.PENDING
        assert fetched.attempts == 0
        assert fetched.max_retries == 3

    def test_duplicate_id_raises(self, store: JobStore) -> None:
        """Inserting a job with the same ID twice should raise."""
        job = Job(id="dup1", command="echo hi")
        store.insert_job(job)
        with pytest.raises(Exception):
            store.insert_job(job)

    def test_list_all(self, store: JobStore) -> None:
        """list_jobs() without filter returns all jobs."""
        for i in range(5):
            store.insert_job(Job(id=f"j{i}", command=f"echo {i}"))
        assert len(store.list_jobs()) == 5

    def test_list_by_state(self, store: JobStore) -> None:
        """list_jobs() with a state filter works correctly."""
        store.insert_job(Job(id="p1", command="echo", state=JobState.PENDING))
        store.insert_job(Job(id="c1", command="echo", state=JobState.COMPLETED))
        assert len(store.list_jobs(JobState.PENDING)) == 1
        assert len(store.list_jobs(JobState.COMPLETED)) == 1
        assert len(store.list_jobs(JobState.DEAD)) == 0


# ── Atomic claim ─────────────────────────────────────────────────────


class TestAtomicClaim:
    def test_single_claim(self, store: JobStore) -> None:
        """A single worker can claim a pending job."""
        store.insert_job(Job(id="claimme", command="echo"))
        job = store.claim_next_job("worker-1")
        assert job is not None
        assert job.id == "claimme"
        assert job.state == JobState.PROCESSING
        assert job.locked_by == "worker-1"

    def test_no_double_claim(self, db_path: Path) -> None:
        """Two workers competing for one job — only one gets it."""
        store = JobStore(db_path)
        store.insert_job(Job(id="single", command="echo"))
        store.close()

        results: list[Job | None] = [None, None]

        def claim(index: int) -> None:
            s = JobStore(db_path)
            results[index] = s.claim_next_job(f"worker-{index}")
            s.close()

        t1 = threading.Thread(target=claim, args=(0,))
        t2 = threading.Thread(target=claim, args=(1,))
        t1.start()
        t2.start()
        t1.join()
        t2.join()

        claimed = [r for r in results if r is not None]
        assert len(claimed) == 1, f"Expected exactly 1 claim, got {len(claimed)}"

    def test_claim_returns_none_when_empty(self, store: JobStore) -> None:
        """Claiming from an empty queue returns None."""
        assert store.claim_next_job("worker-x") is None

    def test_claim_fifo_order(self, store: JobStore) -> None:
        """Jobs are claimed in FIFO (created_at) order."""
        import time

        store.insert_job(Job(id="first", command="echo 1"))
        time.sleep(0.01)  # ensure different created_at
        store.insert_job(Job(id="second", command="echo 2"))

        job = store.claim_next_job("w1")
        assert job is not None
        assert job.id == "first"


# ── Persistence ──────────────────────────────────────────────────────


class TestPersistence:
    def test_survives_reconnect(self, db_path: Path) -> None:
        """Data persists after closing and reopening the connection."""
        store = JobStore(db_path)
        store.insert_job(Job(id="persist1", command="echo survive"))
        store.close()

        store2 = JobStore(db_path)
        job = store2.get_job("persist1")
        store2.close()

        assert job is not None
        assert job.command == "echo survive"

    def test_state_preserved_across_restart(self, db_path: Path) -> None:
        """Job state and attempts survive a DB reconnect."""
        store = JobStore(db_path)
        job = Job(id="stateful", command="echo", attempts=2, state=JobState.FAILED)
        store.insert_job(job)
        store.close()

        store2 = JobStore(db_path)
        fetched = store2.get_job("stateful")
        store2.close()

        assert fetched is not None
        assert fetched.state == JobState.FAILED
        assert fetched.attempts == 2


# ── DLQ operations ───────────────────────────────────────────────────


class TestDLQ:
    def test_retry_dead_job(self, store: JobStore) -> None:
        """retry_dead_job resets a dead job to pending with attempts=0."""
        job = Job(id="dead1", command="echo", state=JobState.DEAD, attempts=3)
        store.insert_job(job)

        success = store.retry_dead_job("dead1")
        assert success is True

        fetched = store.get_job("dead1")
        assert fetched is not None
        assert fetched.state == JobState.PENDING
        assert fetched.attempts == 0
        assert fetched.locked_by is None

    def test_retry_nonexistent_job(self, store: JobStore) -> None:
        """retry_dead_job returns False for a non-existent job ID."""
        assert store.retry_dead_job("nope") is False

    def test_retry_non_dead_job(self, store: JobStore) -> None:
        """retry_dead_job only affects jobs in 'dead' state."""
        job = Job(id="alive", command="echo", state=JobState.PENDING)
        store.insert_job(job)
        assert store.retry_dead_job("alive") is False

    def test_get_dead_jobs(self, store: JobStore) -> None:
        """get_dead_jobs returns only dead jobs."""
        store.insert_job(Job(id="d1", command="echo", state=JobState.DEAD))
        store.insert_job(Job(id="d2", command="echo", state=JobState.DEAD))
        store.insert_job(Job(id="p1", command="echo", state=JobState.PENDING))

        dead = store.get_dead_jobs()
        assert len(dead) == 2
        assert all(j.state == JobState.DEAD for j in dead)


# ── Stale lock cleanup ───────────────────────────────────────────────


class TestStaleLocks:
    def test_release_stale_locks(self, store: JobStore) -> None:
        """release_stale_locks resets processing jobs locked by a crashed worker."""
        job = Job(id="stale1", command="echo", state=JobState.PROCESSING, locked_by="dead-worker")
        store.insert_job(job)

        count = store.release_stale_locks("dead-worker")
        assert count == 1

        fetched = store.get_job("stale1")
        assert fetched is not None
        assert fetched.state == JobState.PENDING
        assert fetched.locked_by is None


# ── Stats ─────────────────────────────────────────────────────────────


class TestStats:
    def test_count_by_state(self, store: JobStore) -> None:
        """count_by_state returns correct counts per state."""
        store.insert_job(Job(id="s1", command="echo", state=JobState.PENDING))
        store.insert_job(Job(id="s2", command="echo", state=JobState.PENDING))
        store.insert_job(Job(id="s3", command="echo", state=JobState.COMPLETED))

        counts = store.count_by_state()
        assert counts.get("pending") == 2
        assert counts.get("completed") == 1

    def test_total_jobs(self, store: JobStore) -> None:
        """total_jobs returns the correct total."""
        for i in range(7):
            store.insert_job(Job(id=f"t{i}", command="echo"))
        assert store.total_jobs() == 7
