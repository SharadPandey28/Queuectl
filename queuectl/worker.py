"""Worker process — polls for jobs, executes them via subprocess.

Each worker is a separate OS process (``multiprocessing.Process``) with
its own SQLite connection.  Graceful shutdown is coordinated via a
shared ``multiprocessing.Event``.
"""

from __future__ import annotations

import logging
import multiprocessing
import os
import signal
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from queuectl.config import get_config
from queuectl.models import Job
from queuectl.retry import handle_failure, handle_success
from queuectl.storage import JobStore

logger = logging.getLogger("queuectl.worker")

# Polling interval in seconds when no jobs are available
_POLL_INTERVAL = 1.0

# Default job execution timeout (seconds).  None = no timeout.
_DEFAULT_TIMEOUT = 300


# ── Worker loop (runs inside a child process) ─────────────────────────


def _worker_loop(
    db_path: str,
    worker_id: str,
    stop_event: multiprocessing.Event,  # type: ignore[type-arg]
) -> None:
    """Main loop for a single worker process.

    1. Open an independent SQLite connection
    2. Poll for claimable jobs
    3. Execute via subprocess
    4. Handle success/failure
    5. Repeat until ``stop_event`` is set
    """
    # Configure logging for this worker process
    logging.basicConfig(
        level=logging.INFO,
        format=f"%(asctime)s [worker-{worker_id}] %(levelname)s  %(message)s",
        datefmt="%H:%M:%S",
    )

    store = JobStore(db_path)
    logger.info("Worker %s started (PID %d)", worker_id, os.getpid())

    try:
        while not stop_event.is_set():
            job = store.claim_next_job(worker_id)
            if job is None:
                # Nothing to do — wait and retry
                # Use event.wait() so we wake up immediately on stop signal
                stop_event.wait(timeout=_POLL_INTERVAL)
                continue

            logger.info("Claimed job %s: %s", job.id, job.command)
            _execute_job(store, job)
    except KeyboardInterrupt:
        logger.info("Worker %s received KeyboardInterrupt, shutting down", worker_id)
    finally:
        # Release any stale locks this worker might hold
        released = store.release_stale_locks(worker_id)
        if released:
            logger.warning("Released %d stale lock(s) on shutdown", released)
        store.close()
        logger.info("Worker %s stopped", worker_id)


def _execute_job(store: JobStore, job: Job) -> None:
    """Run a job's command via ``subprocess.run`` and handle the result.

    - Exit code 0 → ``completed``
    - Non-zero / exception → ``failed`` (retried) or ``dead`` (DLQ)

    The worker process itself **never** crashes from a bad job command.
    """
    timeout_str = get_config(store, "job_timeout")
    timeout = int(timeout_str) if timeout_str else _DEFAULT_TIMEOUT

    try:
        result = subprocess.run(
            job.command,
            shell=True,
            capture_output=True,
            text=True,
            timeout=timeout,
        )

        if result.returncode == 0:
            logger.info("Job %s completed successfully", job.id)
            handle_success(store, job, stdout_output=result.stdout)
        else:
            error_msg = f"Exit code {result.returncode}"
            logger.warning("Job %s failed: %s", job.id, error_msg)
            handle_failure(store, job, error_msg, stderr_output=result.stderr)

    except subprocess.TimeoutExpired:
        error_msg = f"Timed out after {timeout}s"
        logger.warning("Job %s timed out", job.id)
        handle_failure(store, job, error_msg)

    except FileNotFoundError as exc:
        error_msg = f"Command not found: {exc}"
        logger.warning("Job %s command not found: %s", job.id, exc)
        handle_failure(store, job, error_msg)

    except Exception as exc:
        # Catch-all so the worker loop never dies
        error_msg = f"Unexpected error: {exc}"
        logger.error("Job %s unexpected error: %s", job.id, exc, exc_info=True)
        handle_failure(store, job, error_msg)


# ── Worker management (start / stop) ─────────────────────────────────


def start_workers(db_path: str, count: int) -> list[multiprocessing.Process]:
    """Spawn *count* worker processes and register them.

    Returns the list of ``Process`` objects.  The shared stop event
    and process list are stored in a module-level variable so
    ``stop_workers`` can access them later.
    """
    stop_event = multiprocessing.Event()
    processes: list[multiprocessing.Process] = []
    store = JobStore(db_path)

    for i in range(count):
        worker_id = f"w{i}-{os.getpid()}"
        p = multiprocessing.Process(
            target=_worker_loop,
            args=(db_path, worker_id, stop_event),
            daemon=False,
            name=f"queuectl-worker-{i}",
        )
        p.start()
        store.register_worker(p.pid)
        processes.append(p)
        logger.info("Spawned worker %s (PID %d)", worker_id, p.pid)

    store.close()

    # Store references for stop_workers()
    _active_state["stop_event"] = stop_event
    _active_state["processes"] = processes

    return processes


def stop_workers(db_path: str, timeout: float = 30.0) -> None:
    """Signal all workers to stop gracefully and wait for them.

    Sets the shared stop event, then joins each process.  If a worker
    doesn't exit within *timeout* seconds, it is forcefully terminated.
    """
    stop_event = _active_state.get("stop_event")
    processes = _active_state.get("processes", [])

    if stop_event is None:
        # No workers managed by this process — try to signal via DB
        logger.warning("No locally managed workers to stop")
        return

    logger.info("Sending stop signal to %d worker(s)…", len(processes))
    stop_event.set()

    store = JobStore(db_path)

    for p in processes:
        p.join(timeout=timeout)
        if p.is_alive():
            logger.warning("Worker PID %d did not stop in time, terminating", p.pid)
            p.terminate()
            p.join(timeout=5)
        store.deregister_worker(p.pid)
        logger.info("Worker PID %d stopped", p.pid)

    store.clear_workers()
    store.close()

    _active_state.clear()
    logger.info("All workers stopped")


def wait_for_workers() -> None:
    """Block until all workers have exited (used by ``worker start``)."""
    processes = _active_state.get("processes", [])
    for p in processes:
        p.join()


# Module-level state for the current parent process
_active_state: dict = {}
