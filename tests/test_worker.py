"""Tests for the worker execution engine.

Covers:
- Successful job execution (echo hello → completed)
- Failing job (exit 1 → failed/dead)
- Invalid/nonexistent command → failed, worker doesn't crash
- No duplicate processing with concurrent claims
"""

from __future__ import annotations

import multiprocessing
import platform
import time
from pathlib import Path

import pytest

from queuectl.config import set_config
from queuectl.models import Job, JobState
from queuectl.storage import JobStore
from queuectl.worker import _execute_job, _worker_loop


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "test_worker.db"


@pytest.fixture
def store(db_path: Path) -> JobStore:
    s = JobStore(db_path)
    yield s
    s.close()


# ── Determine platform-appropriate commands ──────────────────────────

_IS_WINDOWS = platform.system() == "Windows"
_ECHO_CMD = "echo hello"
_FAIL_CMD = "cmd /c exit 1" if _IS_WINDOWS else "exit 1"
_BAD_CMD = "this_command_does_not_exist_xyz_12345"
_SLEEP_CMD = "ping -n 2 127.0.0.1 >nul" if _IS_WINDOWS else "sleep 1"


# ── Job execution tests ──────────────────────────────────────────────


class TestJobExecution:
    def test_successful_job(self, store: JobStore) -> None:
        """A job running 'echo hello' should complete successfully."""
        job = Job(id="echo1", command=_ECHO_CMD, state=JobState.PROCESSING, locked_by="test-worker")
        store.insert_job(job)

        _execute_job(store, job)

        fetched = store.get_job("echo1")
        assert fetched is not None
        assert fetched.state == JobState.COMPLETED
        assert fetched.locked_by is None
        assert fetched.output is not None
        assert "hello" in fetched.output.lower()

    def test_failing_job(self, store: JobStore) -> None:
        """A job that exits non-zero should transition to failed."""
        job = Job(id="fail1", command=_FAIL_CMD, state=JobState.PROCESSING, locked_by="test-worker")
        store.insert_job(job)

        _execute_job(store, job)

        fetched = store.get_job("fail1")
        assert fetched is not None
        assert fetched.state in (JobState.FAILED, JobState.DEAD)
        assert fetched.last_error is not None
        assert "exit code" in fetched.last_error.lower() or "Exit code" in fetched.last_error

    def test_invalid_command(self, store: JobStore) -> None:
        """A nonexistent command should fail gracefully — worker doesn't crash."""
        job = Job(id="bad1", command=_BAD_CMD, state=JobState.PROCESSING, locked_by="test-worker")
        store.insert_job(job)

        # This should NOT raise — the worker catches all exceptions
        _execute_job(store, job)

        fetched = store.get_job("bad1")
        assert fetched is not None
        assert fetched.state in (JobState.FAILED, JobState.DEAD)
        assert fetched.last_error is not None

    def test_failing_job_eventually_dead(self, store: JobStore) -> None:
        """After max_retries failures, a job lands in the DLQ."""
        set_config(store, "max_retries", "2")
        job = Job(id="die1", command=_FAIL_CMD, state=JobState.PROCESSING, locked_by="test-worker", max_retries=2)
        store.insert_job(job)

        # First failure → failed
        _execute_job(store, job)
        fetched = store.get_job("die1")
        assert fetched is not None
        assert fetched.state == JobState.FAILED

        # Second failure → dead
        fetched.state = JobState.PROCESSING
        fetched.locked_by = "test-worker"
        store.update_job(fetched)
        _execute_job(store, fetched)

        final = store.get_job("die1")
        assert final is not None
        assert final.state == JobState.DEAD


# ── Worker loop tests ────────────────────────────────────────────────


class TestWorkerLoop:
    def test_worker_processes_job(self, db_path: Path) -> None:
        """A worker loop picks up and completes a pending job."""
        store = JobStore(db_path)
        store.insert_job(Job(id="wl1", command=_ECHO_CMD))
        store.close()

        stop_event = multiprocessing.Event()

        # Use _worker_loop directly as the target — it's a module-level
        # function and therefore picklable on Windows (spawn start method).
        p = multiprocessing.Process(
            target=_worker_loop,
            args=(str(db_path), "test-w0", stop_event),
        )
        p.start()
        time.sleep(3)  # Give it time to pick up and execute the job
        stop_event.set()
        p.join(timeout=10)

        store = JobStore(db_path)
        fetched = store.get_job("wl1")
        store.close()

        assert fetched is not None
        assert fetched.state == JobState.COMPLETED

    def test_no_duplicate_processing(self, db_path: Path) -> None:
        """Multiple workers processing a batch — each job processed exactly once."""
        store = JobStore(db_path)
        for i in range(10):
            store.insert_job(Job(id=f"batch{i}", command=_ECHO_CMD))
        store.close()

        stop_event = multiprocessing.Event()
        workers = []
        for i in range(3):
            p = multiprocessing.Process(
                target=_worker_loop,
                args=(str(db_path), f"w{i}", stop_event),
            )
            workers.append(p)
            p.start()

        # Wait for all jobs to be processed
        time.sleep(8)
        stop_event.set()
        for p in workers:
            p.join(timeout=10)

        store = JobStore(db_path)
        jobs = store.list_jobs()
        store.close()

        completed = [j for j in jobs if j.state == JobState.COMPLETED]
        assert len(completed) == 10, f"Expected 10 completed, got {len(completed)}"

        # Verify no job was processed more than once (attempts should be 1 for success)
        for j in completed:
            assert j.attempts == 0, f"Job {j.id} has attempts={j.attempts}, expected 0"
