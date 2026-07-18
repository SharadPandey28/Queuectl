"""Retry logic with exponential backoff and DLQ transitions.

Handles the ``failed → pending`` (with delay) and ``failed → dead``
transitions based on attempt count vs. ``max_retries``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING

from queuectl.config import get_backoff_base, get_max_retries
from queuectl.models import JobState

if TYPE_CHECKING:
    from queuectl.models import Job
    from queuectl.storage import JobStore


def calculate_backoff(attempts: int, base: int) -> float:
    """Compute the retry delay in seconds: ``base ** attempts``.

    Examples (base=2):
        attempt 1 → 2 s
        attempt 2 → 4 s
        attempt 3 → 8 s
    """
    return float(base ** attempts)


def handle_failure(
    store: JobStore,
    job: Job,
    error_msg: str,
    stderr_output: str | None = None,
) -> None:
    """Process a job failure: increment attempts and transition state.

    If the job still has retries remaining, schedule it for retry with
    exponential backoff.  Otherwise, move it to the Dead Letter Queue.
    """
    max_retries = get_max_retries(store)
    backoff_base = get_backoff_base(store)

    job.attempts += 1
    job.last_error = error_msg[:1000] if error_msg else None  # cap stored error length
    job.error_output = stderr_output[:5000] if stderr_output else None
    job.locked_by = None

    if job.attempts >= max_retries:
        # Exhausted retries → Dead Letter Queue
        job.state = JobState.DEAD
        job.next_retry_at = None
    else:
        # Schedule retry with exponential backoff
        delay = calculate_backoff(job.attempts, backoff_base)
        job.state = JobState.FAILED
        job.next_retry_at = datetime.now(timezone.utc) + timedelta(seconds=delay)

    store.update_job(job)


def handle_success(
    store: JobStore,
    job: Job,
    stdout_output: str | None = None,
) -> None:
    """Mark a job as successfully completed."""
    job.state = JobState.COMPLETED
    job.locked_by = None
    job.output = stdout_output[:5000] if stdout_output else None
    store.update_job(job)
