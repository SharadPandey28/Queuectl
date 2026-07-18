"""Pydantic data models and enums for the job queue system."""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from enum import Enum
from typing import Optional

from pydantic import BaseModel, Field


class JobState(str, Enum):
    """Possible states a job can be in throughout its lifecycle."""

    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD = "dead"


class Job(BaseModel):
    """Represents a single job in the queue.

    Maps 1:1 to a row in the ``jobs`` SQLite table.
    """

    id: str = Field(default_factory=lambda: uuid.uuid4().hex[:12])
    command: str
    state: JobState = JobState.PENDING
    attempts: int = 0
    max_retries: int = 3
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    next_retry_at: Optional[datetime] = None
    locked_by: Optional[str] = None
    last_error: Optional[str] = None
    output: Optional[str] = None
    error_output: Optional[str] = None

    # ── Serialization helpers ──────────────────────────────────────────

    def to_row(self) -> dict:
        """Convert to a dict suitable for SQLite INSERT."""
        return {
            "id": self.id,
            "command": self.command,
            "state": self.state.value,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "created_at": self.created_at.isoformat(),
            "updated_at": self.updated_at.isoformat(),
            "next_retry_at": self.next_retry_at.isoformat() if self.next_retry_at else None,
            "locked_by": self.locked_by,
            "last_error": self.last_error,
            "output": self.output,
            "error_output": self.error_output,
        }

    @classmethod
    def from_row(cls, row: dict) -> Job:
        """Reconstruct a Job from a SQLite row dict."""
        data = dict(row)
        data["state"] = JobState(data["state"])
        data["created_at"] = datetime.fromisoformat(data["created_at"])
        data["updated_at"] = datetime.fromisoformat(data["updated_at"])
        if data.get("next_retry_at"):
            data["next_retry_at"] = datetime.fromisoformat(data["next_retry_at"])
        return cls(**data)
