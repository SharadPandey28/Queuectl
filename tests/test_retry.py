"""Tests for the retry / backoff / DLQ transition logic.

Covers:
- Backoff calculation math
- Failure handler: retryable → failed with correct next_retry_at
- Failure handler: exhausted retries → dead (DLQ)
- Success handler: → completed
"""

from __future__ import annotations

import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from queuectl.config import set_config
from queuectl.models import Job, JobState
from queuectl.retry import calculate_backoff, handle_failure, handle_success
from queuectl.storage import JobStore


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    return tmp_path / "test_retry.db"


@pytest.fixture
def store(db_path: Path) -> JobStore:
    s = JobStore(db_path)
    yield s
    s.close()


# ── Backoff calculation ──────────────────────────────────────────────


class TestBackoffCalculation:
    def test_base_2_attempt_1(self) -> None:
        assert calculate_backoff(1, 2) == 2.0

    def test_base_2_attempt_2(self) -> None:
        assert calculate_backoff(2, 2) == 4.0

    def test_base_2_attempt_3(self) -> None:
        assert calculate_backoff(3, 2) == 8.0

    def test_base_3(self) -> None:
        assert calculate_backoff(2, 3) == 9.0

    def test_attempt_0(self) -> None:
        """Attempt 0 → base^0 = 1 second."""
        assert calculate_backoff(0, 2) == 1.0


# ── Failure handling ─────────────────────────────────────────────────


class TestHandleFailure:
    def test_retryable_failure(self, store: JobStore) -> None:
        """A job with retries remaining transitions to 'failed' with a delay."""
        job = Job(id="fail1", command="exit 1", attempts=0, max_retries=3)
        store.insert_job(job)

        before = datetime.now(timezone.utc)
        handle_failure(store, job, "Exit code 1", stderr_output="some error")

        fetched = store.get_job("fail1")
        assert fetched is not None
        assert fetched.state == JobState.FAILED
        assert fetched.attempts == 1
        assert fetched.last_error == "Exit code 1"
        assert fetched.error_output == "some error"
        assert fetched.locked_by is None
        assert fetched.next_retry_at is not None
        # Delay should be base^1 = 2 seconds
        assert fetched.next_retry_at >= before + timedelta(seconds=1.5)

    def test_exhausted_retries_goes_to_dlq(self, store: JobStore) -> None:
        """When attempts reach max_retries, job moves to DLQ (dead)."""
        job = Job(id="die1", command="exit 1", attempts=2, max_retries=3)
        store.insert_job(job)

        handle_failure(store, job, "Exit code 1")

        fetched = store.get_job("die1")
        assert fetched is not None
        assert fetched.state == JobState.DEAD
        assert fetched.attempts == 3
        assert fetched.next_retry_at is None

    def test_custom_max_retries(self, store: JobStore) -> None:
        """max_retries from config table is respected."""
        set_config(store, "max_retries", "5")
        job = Job(id="custom1", command="exit 1", attempts=3, max_retries=5)
        store.insert_job(job)

        handle_failure(store, job, "Exit code 1")

        fetched = store.get_job("custom1")
        assert fetched is not None
        assert fetched.state == JobState.FAILED  # still retryable (4 < 5)

    def test_custom_backoff_base(self, store: JobStore) -> None:
        """backoff_base from config table is used for delay calculation."""
        set_config(store, "backoff_base", "3")
        job = Job(id="backoff1", command="exit 1", attempts=1, max_retries=5)
        store.insert_job(job)

        before = datetime.now(timezone.utc)
        handle_failure(store, job, "Exit code 1")

        fetched = store.get_job("backoff1")
        assert fetched is not None
        # base=3, attempt=2 → delay = 3^2 = 9 seconds
        assert fetched.next_retry_at is not None
        assert fetched.next_retry_at >= before + timedelta(seconds=8.5)

    def test_error_message_truncated(self, store: JobStore) -> None:
        """Very long error messages are truncated to 1000 chars."""
        job = Job(id="long1", command="exit 1")
        store.insert_job(job)

        long_error = "x" * 2000
        handle_failure(store, job, long_error)

        fetched = store.get_job("long1")
        assert fetched is not None
        assert len(fetched.last_error) == 1000


# ── Success handling ─────────────────────────────────────────────────


class TestHandleSuccess:
    def test_success_completes_job(self, store: JobStore) -> None:
        """A successful job transitions to 'completed'."""
        job = Job(id="ok1", command="echo hi", state=JobState.PROCESSING)
        store.insert_job(job)

        handle_success(store, job, stdout_output="hi\n")

        fetched = store.get_job("ok1")
        assert fetched is not None
        assert fetched.state == JobState.COMPLETED
        assert fetched.locked_by is None
        assert fetched.output == "hi\n"

    def test_output_truncated(self, store: JobStore) -> None:
        """Very long stdout is truncated to 5000 chars."""
        job = Job(id="bigout", command="echo", state=JobState.PROCESSING)
        store.insert_job(job)

        handle_success(store, job, stdout_output="y" * 10000)

        fetched = store.get_job("bigout")
        assert fetched is not None
        assert len(fetched.output) == 5000


# ── Full lifecycle: retry chain ──────────────────────────────────────


class TestRetryLifecycle:
    def test_full_retry_chain_to_dlq(self, store: JobStore) -> None:
        """Simulate 3 consecutive failures → job should land in DLQ."""
        set_config(store, "max_retries", "3")
        job = Job(id="lifecycle1", command="fail_cmd", max_retries=3)
        store.insert_job(job)

        for i in range(3):
            handle_failure(store, job, f"Failure #{i + 1}")

        fetched = store.get_job("lifecycle1")
        assert fetched is not None
        assert fetched.state == JobState.DEAD
        assert fetched.attempts == 3
