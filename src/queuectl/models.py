from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

ISO_FORMAT = "%Y-%m-%dT%H:%M:%S.%fZ"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).strftime(ISO_FORMAT)


def from_iso(value: str) -> datetime:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    return datetime.fromisoformat(value).astimezone(timezone.utc)


@dataclass
class Job:
    id: str
    command: str
    state: str
    attempts: int
    max_retries: int
    created_at: datetime
    updated_at: datetime
    available_at: datetime
    priority: int = 0
    timeout_seconds: Optional[int] = None
    last_error: Optional[str] = None
    locked_by: Optional[str] = None
    locked_at: Optional[datetime] = None
    last_run_at: Optional[datetime] = None
    last_duration_ms: Optional[int] = None

    @classmethod
    def from_row(cls, row: dict) -> "Job":
        return cls(
            id=row["id"],
            command=row["command"],
            state=row["state"],
            attempts=row["attempts"],
            max_retries=row["max_retries"],
            created_at=from_iso(row["created_at"]),
            updated_at=from_iso(row["updated_at"]),
            available_at=from_iso(row["available_at"]),
            priority=row.get("priority", 0),
            timeout_seconds=row.get("timeout_seconds"),
            last_error=row.get("last_error"),
            locked_by=row.get("locked_by"),
            locked_at=from_iso(row["locked_at"]) if row.get("locked_at") else None,
            last_run_at=from_iso(row["last_run_at"]) if row.get("last_run_at") else None,
            last_duration_ms=row.get("last_duration_ms"),
        )

    def to_record(self) -> dict:
        return {
            "id": self.id,
            "command": self.command,
            "state": self.state,
            "attempts": self.attempts,
            "max_retries": self.max_retries,
            "created_at": to_iso(self.created_at),
            "updated_at": to_iso(self.updated_at),
            "available_at": to_iso(self.available_at),
            "priority": self.priority,
            "timeout_seconds": self.timeout_seconds,
            "last_error": self.last_error,
            "locked_by": self.locked_by,
            "locked_at": to_iso(self.locked_at) if self.locked_at else None,
            "last_run_at": to_iso(self.last_run_at) if self.last_run_at else None,
            "last_duration_ms": self.last_duration_ms,
        }
