"""Tests for the CLI commands using Typer's CliRunner.

Covers:
- enqueue (JSON and plain command)
- list / list --state
- status
- config set / config get
- dlq list / dlq retry
"""

from __future__ import annotations

import os
import platform
from pathlib import Path

import pytest
from typer.testing import CliRunner

from queuectl.cli import app
from queuectl.models import Job, JobState
from queuectl.storage import DEFAULT_DB_PATH, JobStore

runner = CliRunner()


@pytest.fixture(autouse=True)
def clean_db(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Run each test with a fresh DB in a temp directory."""
    monkeypatch.chdir(tmp_path)


# ── enqueue ───────────────────────────────────────────────────────────


class TestEnqueue:
    def test_enqueue_json(self) -> None:
        """Enqueue with a JSON payload containing id and command."""
        result = runner.invoke(app, ["enqueue", '{"id":"j1","command":"echo hi"}'])
        assert result.exit_code == 0
        assert "j1" in result.output

        store = JobStore(DEFAULT_DB_PATH)
        job = store.get_job("j1")
        store.close()
        assert job is not None
        assert job.command == "echo hi"
        assert job.state == JobState.PENDING

    def test_enqueue_plain_command(self) -> None:
        """Enqueue with a plain command string (auto-generated ID)."""
        result = runner.invoke(app, ["enqueue", "echo hello world"])
        assert result.exit_code == 0
        assert "Enqueued" in result.output

    def test_enqueue_empty_command(self) -> None:
        """Enqueue with an empty command should fail."""
        result = runner.invoke(app, ["enqueue", '{"id":"e1","command":""}'])
        assert result.exit_code == 1

    def test_enqueue_duplicate_id(self) -> None:
        """Enqueue the same job ID twice should fail."""
        runner.invoke(app, ["enqueue", '{"id":"dup","command":"echo 1"}'])
        result = runner.invoke(app, ["enqueue", '{"id":"dup","command":"echo 2"}'])
        assert result.exit_code == 1


# ── list ──────────────────────────────────────────────────────────────


class TestList:
    def test_list_empty(self) -> None:
        """List on an empty queue shows 'No jobs found'."""
        result = runner.invoke(app, ["list"])
        assert result.exit_code == 0
        assert "No jobs" in result.output

    def test_list_all(self) -> None:
        """List shows all enqueued jobs."""
        runner.invoke(app, ["enqueue", '{"id":"l1","command":"echo 1"}'])
        runner.invoke(app, ["enqueue", '{"id":"l2","command":"echo 2"}'])
        result = runner.invoke(app, ["list"])
        assert result.exit_code == 0
        assert "l1" in result.output
        assert "l2" in result.output

    def test_list_filter_state(self) -> None:
        """List --state filters correctly."""
        runner.invoke(app, ["enqueue", '{"id":"f1","command":"echo"}'])
        result = runner.invoke(app, ["list", "--state", "completed"])
        assert result.exit_code == 0
        assert "No jobs" in result.output

    def test_list_invalid_state(self) -> None:
        """List with an invalid state shows an error."""
        result = runner.invoke(app, ["list", "--state", "invalid"])
        assert result.exit_code == 1
        assert "Unknown state" in result.output


# ── status ────────────────────────────────────────────────────────────


class TestStatus:
    def test_status_empty(self) -> None:
        """Status on empty queue shows zeros."""
        result = runner.invoke(app, ["status"])
        assert result.exit_code == 0
        assert "Queue Status" in result.output

    def test_status_with_jobs(self) -> None:
        """Status shows correct counts."""
        runner.invoke(app, ["enqueue", '{"id":"s1","command":"echo"}'])
        runner.invoke(app, ["enqueue", '{"id":"s2","command":"echo"}'])
        result = runner.invoke(app, ["status"])
        assert result.exit_code == 0
        assert "pending" in result.output


# ── config ────────────────────────────────────────────────────────────


class TestConfig:
    def test_config_set_and_get(self) -> None:
        """Set a config value and read it back."""
        result = runner.invoke(app, ["config", "set", "max-retries", "5"])
        assert result.exit_code == 0
        assert "5" in result.output

        result = runner.invoke(app, ["config", "get", "max-retries"])
        assert result.exit_code == 0
        assert "5" in result.output

    def test_config_get_default(self) -> None:
        """Default config values are readable."""
        result = runner.invoke(app, ["config", "get", "backoff-base"])
        assert result.exit_code == 0
        assert "2" in result.output

    def test_config_get_unknown_key(self) -> None:
        """Reading an unknown config key returns an error."""
        result = runner.invoke(app, ["config", "get", "nonexistent"])
        assert result.exit_code == 1


# ── dlq ───────────────────────────────────────────────────────────────


class TestDLQ:
    def test_dlq_list_empty(self) -> None:
        """DLQ list on empty queue."""
        result = runner.invoke(app, ["dlq", "list"])
        assert result.exit_code == 0
        assert "empty" in result.output.lower()

    def test_dlq_retry(self) -> None:
        """Retry a dead job moves it back to pending."""
        # Manually insert a dead job
        store = JobStore(DEFAULT_DB_PATH)
        dead_job = Job(id="deadr1", command="echo retry", state=JobState.DEAD, attempts=3)
        store.insert_job(dead_job)
        store.close()

        result = runner.invoke(app, ["dlq", "retry", "deadr1"])
        assert result.exit_code == 0
        assert "pending" in result.output

        store = JobStore(DEFAULT_DB_PATH)
        job = store.get_job("deadr1")
        store.close()
        assert job is not None
        assert job.state == JobState.PENDING
        assert job.attempts == 0

    def test_dlq_retry_nonexistent(self) -> None:
        """Retry a non-existent job ID fails."""
        result = runner.invoke(app, ["dlq", "retry", "nope"])
        assert result.exit_code == 1

    def test_dlq_list_with_dead_jobs(self) -> None:
        """DLQ list shows dead jobs."""
        store = JobStore(DEFAULT_DB_PATH)
        store.insert_job(Job(id="dlq1", command="fail", state=JobState.DEAD))
        store.close()

        result = runner.invoke(app, ["dlq", "list"])
        assert result.exit_code == 0
        assert "dlq1" in result.output
