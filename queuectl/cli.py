"""Typer CLI application — the main entry point for ``queuectl``.

Provides commands for:
- Enqueuing jobs
- Starting / stopping worker processes
- Listing jobs by state
- Viewing queue status
- Managing the Dead Letter Queue (DLQ)
- Reading / writing runtime configuration
"""

from __future__ import annotations

import json
import logging
import signal
import sys
import uuid
from pathlib import Path
from typing import Optional

import typer
from rich.console import Console
from rich.table import Table

from queuectl import config as cfg
from queuectl.models import Job, JobState
from queuectl.storage import DEFAULT_DB_PATH, JobStore
from queuectl.worker import start_workers, stop_workers, wait_for_workers

# ── Typer app setup ───────────────────────────────────────────────────

app = typer.Typer(
    name="queuectl",
    help="A CLI-based background job queue with retry logic, DLQ, and SQLite persistence.",
    add_completion=False,
)
worker_app = typer.Typer(help="Manage worker processes.")
dlq_app = typer.Typer(help="Manage the Dead Letter Queue.")
config_app = typer.Typer(help="Read and write runtime configuration.")

app.add_typer(worker_app, name="worker")
app.add_typer(dlq_app, name="dlq")
app.add_typer(config_app, name="config")

console = Console()

# ── Helpers ───────────────────────────────────────────────────────────


def _get_db_path() -> str:
    """Return the DB path as a string (supports future env-var override)."""
    return str(DEFAULT_DB_PATH)


def _state_style(state: str) -> str:
    """Return a Rich markup colour for a job state."""
    return {
        "pending": "[yellow]pending[/yellow]",
        "processing": "[blue]processing[/blue]",
        "completed": "[green]completed[/green]",
        "failed": "[red]failed[/red]",
        "dead": "[bold red]dead[/bold red]",
    }.get(state, state)


def _jobs_table(jobs: list[Job], *, title: str = "Jobs") -> Table:
    """Build a Rich table from a list of jobs."""
    table = Table(title=title, show_lines=True)
    table.add_column("ID", style="cyan", no_wrap=True)
    table.add_column("Command", style="white")
    table.add_column("State", justify="center")
    table.add_column("Attempts", justify="center")
    table.add_column("Created At", style="dim")
    table.add_column("Next Retry", style="dim")
    table.add_column("Last Error", style="red", max_width=40)

    for job in jobs:
        table.add_row(
            job.id,
            job.command,
            _state_style(job.state.value),
            f"{job.attempts}/{job.max_retries}",
            job.created_at.strftime("%Y-%m-%d %H:%M:%S"),
            job.next_retry_at.strftime("%H:%M:%S") if job.next_retry_at else "-",
            (job.last_error or "-")[:40],
        )

    return table


# ── enqueue ───────────────────────────────────────────────────────────


@app.command()
def enqueue(
    payload: str = typer.Argument(
        ...,
        help='Job payload — either a JSON object like \'{"id":"job1","command":"echo hi"}\' '
        "or a plain command string.",
    ),
) -> None:
    """Add a new job to the queue.

    Accepts either a JSON object with ``id`` and ``command`` keys, or a
    plain command string (a UUID will be generated automatically).

    Examples::

        queuectl enqueue '{"id":"job1","command":"echo hello"}'
        queuectl enqueue "echo hello world"
    """
    store = JobStore(_get_db_path())

    try:
        data = json.loads(payload)
        if not isinstance(data, dict):
            raise ValueError
        command = data.get("command", "")
        job_id = data.get("id", uuid.uuid4().hex[:12])
        max_retries = data.get("max_retries", cfg.get_max_retries(store))
    except (json.JSONDecodeError, ValueError):
        # Treat the whole payload as a raw command string
        command = payload
        job_id = uuid.uuid4().hex[:12]
        max_retries = cfg.get_max_retries(store)

    if not command:
        console.print("[red]Error:[/red] command must not be empty.")
        raise typer.Exit(code=1)

    job = Job(id=job_id, command=command, max_retries=max_retries)

    try:
        store.insert_job(job)
    except Exception as exc:
        console.print(f"[red]Error:[/red] {exc}")
        raise typer.Exit(code=1)
    finally:
        store.close()

    console.print(f"[green][OK][/green] Enqueued job [cyan]{job.id}[/cyan]: {job.command}")


# ── list ──────────────────────────────────────────────────────────────


@app.command(name="list")
def list_jobs(
    state: Optional[str] = typer.Option(
        None, "--state", "-s", help="Filter by job state (pending, processing, completed, failed, dead)."
    ),
) -> None:
    """List all jobs, optionally filtered by state."""
    store = JobStore(_get_db_path())

    filter_state = None
    if state:
        try:
            filter_state = JobState(state.lower())
        except ValueError:
            console.print(f"[red]Error:[/red] Unknown state '{state}'. Valid: {', '.join(s.value for s in JobState)}")
            raise typer.Exit(code=1)

    jobs = store.list_jobs(filter_state)
    store.close()

    if not jobs:
        console.print("[dim]No jobs found.[/dim]")
        return

    console.print(_jobs_table(jobs, title=f"Jobs ({state or 'all'})"))


# ── status ────────────────────────────────────────────────────────────


@app.command()
def status() -> None:
    """Show queue status: job counts per state and active workers."""
    store = JobStore(_get_db_path())
    counts = store.count_by_state()
    total = store.total_jobs()
    workers = store.get_active_workers()
    store.close()

    # State summary table
    table = Table(title="Queue Status", show_lines=True)
    table.add_column("State", style="bold")
    table.add_column("Count", justify="right")

    for s in JobState:
        count = counts.get(s.value, 0)
        table.add_row(_state_style(s.value), str(count))

    table.add_row("[bold]Total[/bold]", f"[bold]{total}[/bold]")
    console.print(table)

    # Workers
    if workers:
        w_table = Table(title="Active Workers", show_lines=True)
        w_table.add_column("PID", style="cyan")
        w_table.add_column("Started At", style="dim")
        w_table.add_column("Status")
        for w in workers:
            w_table.add_row(str(w["pid"]), w["started_at"], "[green]running[/green]")
        console.print(w_table)
    else:
        console.print("[dim]No active workers.[/dim]")


# ── worker start / stop ──────────────────────────────────────────────


@worker_app.command("start")
def worker_start(
    count: int = typer.Option(1, "--count", "-c", help="Number of worker processes to spawn."),
) -> None:
    """Start worker processes that poll for and execute jobs.

    Workers run as child processes and will keep running until stopped
    with ``queuectl worker stop`` or Ctrl+C.

    Example::

        queuectl worker start --count 3
    """
    if count < 1:
        console.print("[red]Error:[/red] --count must be at least 1.")
        raise typer.Exit(code=1)

    db_path = _get_db_path()
    console.print(f"[green]Starting {count} worker(s)...[/green]")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [main] %(levelname)s  %(message)s",
        datefmt="%H:%M:%S",
    )

    processes = start_workers(db_path, count)
    console.print(
        f"[green][OK][/green] {len(processes)} worker(s) running. Press Ctrl+C to stop."
    )

    # Block the main process until workers finish or Ctrl+C
    try:
        wait_for_workers()
    except KeyboardInterrupt:
        console.print("\n[yellow]Stopping workers...[/yellow]")
        stop_workers(db_path)
        console.print("[green][OK][/green] All workers stopped.")


@worker_app.command("stop")
def worker_stop() -> None:
    """Stop all running worker processes gracefully.

    Each worker finishes its current job before exiting.
    """
    db_path = _get_db_path()
    console.print("[yellow]Sending stop signal...[/yellow]")
    stop_workers(db_path)
    console.print("[green][OK][/green] Workers stopped.")


# ── dlq ───────────────────────────────────────────────────────────────


@dlq_app.command("list")
def dlq_list() -> None:
    """List all jobs in the Dead Letter Queue (permanently failed)."""
    store = JobStore(_get_db_path())
    dead_jobs = store.get_dead_jobs()
    store.close()

    if not dead_jobs:
        console.print("[dim]Dead Letter Queue is empty.[/dim]")
        return

    console.print(_jobs_table(dead_jobs, title="Dead Letter Queue"))


@dlq_app.command("retry")
def dlq_retry(
    job_id: str = typer.Argument(..., help="ID of the dead job to retry."),
) -> None:
    """Reset a dead job back to pending for reprocessing.

    Example::

        queuectl dlq retry job1
    """
    store = JobStore(_get_db_path())
    success = store.retry_dead_job(job_id)
    store.close()

    if success:
        console.print(f"[green][OK][/green] Job [cyan]{job_id}[/cyan] moved from DLQ to pending.")
    else:
        console.print(f"[red]Error:[/red] Job '{job_id}' not found in DLQ.")
        raise typer.Exit(code=1)


# ── config ────────────────────────────────────────────────────────────


@config_app.command("set")
def config_set(
    key: str = typer.Argument(..., help="Config key (max-retries, backoff-base)."),
    value: str = typer.Argument(..., help="New value for the config key."),
) -> None:
    """Set a runtime configuration value.

    Examples::

        queuectl config set max-retries 5
        queuectl config set backoff-base 3
    """
    store = JobStore(_get_db_path())
    cfg.set_config(store, key, value)
    normalized = cfg._normalize_key(key)
    store.close()
    console.print(f"[green][OK][/green] Set [cyan]{normalized}[/cyan] = {value}")


@config_app.command("get")
def config_get(
    key: str = typer.Argument(..., help="Config key to read."),
) -> None:
    """Read a runtime configuration value.

    Example::

        queuectl config get max-retries
    """
    store = JobStore(_get_db_path())
    value = cfg.get_config(store, key)
    store.close()

    if value is not None:
        normalized = cfg._normalize_key(key)
        console.print(f"[cyan]{normalized}[/cyan] = {value}")
    else:
        console.print(f"[red]Error:[/red] Config key '{key}' not found.")
        raise typer.Exit(code=1)


# ── Entry point ───────────────────────────────────────────────────────

if __name__ == "__main__":
    app()
