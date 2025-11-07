from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, Iterable, Iterator, List, Optional

from .models import Job, from_iso, to_iso, utc_now
from .paths import get_db_path

DEFAULT_MAX_RETRIES = 3
DEFAULT_BACKOFF_BASE = 2
DEFAULT_JOB_TIMEOUT_SECONDS = 0
MAX_ERROR_LENGTH = 512


class Storage:
    def __init__(self, db_path: Optional[Path] = None) -> None:
        self.db_path = Path(db_path or get_db_path())
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(self.db_path, timeout=30, isolation_level=None)
        try:
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA foreign_keys=ON;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
        finally:
            conn.close()

    def _initialize(self) -> None:
        with self.connection() as conn:
            conn.execute("BEGIN")
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS jobs (
                    id TEXT PRIMARY KEY,
                    command TEXT NOT NULL,
                    state TEXT NOT NULL,
                    attempts INTEGER NOT NULL,
                    max_retries INTEGER NOT NULL,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    available_at TEXT NOT NULL,
                    priority INTEGER NOT NULL DEFAULT 0,
                    timeout_seconds INTEGER,
                    last_error TEXT,
                    locked_by TEXT,
                    locked_at TEXT,
                    last_run_at TEXT,
                    last_duration_ms INTEGER
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS dead_letters (
                    id TEXT PRIMARY KEY,
                    payload TEXT NOT NULL,
                    failure_reason TEXT,
                    attempts INTEGER NOT NULL,
                    failed_at TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS config (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS workers (
                    pid INTEGER PRIMARY KEY,
                    name TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    last_heartbeat TEXT NOT NULL,
                    state TEXT NOT NULL
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS job_runs (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    job_id TEXT NOT NULL,
                    attempt INTEGER NOT NULL,
                    started_at TEXT NOT NULL,
                    finished_at TEXT NOT NULL,
                    duration_ms INTEGER,
                    success INTEGER NOT NULL,
                    stdout TEXT,
                    stderr TEXT,
                    FOREIGN KEY(job_id) REFERENCES jobs(id) ON DELETE CASCADE
                );
                """
            )
            self._migrate_schema(conn)
            self._ensure_default_config(conn)
            conn.commit()

    def _migrate_schema(self, conn: sqlite3.Connection) -> None:
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
        if "timeout_seconds" not in columns:
            conn.execute("ALTER TABLE jobs ADD COLUMN timeout_seconds INTEGER")
        if "last_run_at" not in columns:
            conn.execute("ALTER TABLE jobs ADD COLUMN last_run_at TEXT")
        if "last_duration_ms" not in columns:
            conn.execute("ALTER TABLE jobs ADD COLUMN last_duration_ms INTEGER")

    def _ensure_default_config(self, conn: sqlite3.Connection) -> None:
        defaults = {
            "max_retries": str(DEFAULT_MAX_RETRIES),
            "backoff_base": str(DEFAULT_BACKOFF_BASE),
            "job_timeout_seconds": str(DEFAULT_JOB_TIMEOUT_SECONDS),
        }
        for key, value in defaults.items():
            conn.execute(
                "INSERT OR IGNORE INTO config (key, value) VALUES (?, ?)",
                (key, value),
            )

    # Config operations
    def get_config(self, key: str) -> Optional[str]:
        with self.connection() as conn:
            row = conn.execute("SELECT value FROM config WHERE key = ?", (key,)).fetchone()
            return row["value"] if row else None

    def set_config(self, key: str, value: str) -> None:
        with self.connection() as conn:
            conn.execute("REPLACE INTO config (key, value) VALUES (?, ?)", (key, value))

    def all_config(self) -> Dict[str, str]:
        with self.connection() as conn:
            rows = conn.execute("SELECT key, value FROM config").fetchall()
            return {row["key"]: row["value"] for row in rows}

    # Job operations
    def enqueue_job(self, payload: Dict) -> Job:
        job_id = payload.setdefault("id", _generate_job_id())
        if "command" not in payload or not payload["command"]:
            raise ValueError("Job payload must include a non-empty 'command'.")

        now = utc_now()
        created_at = payload.get("created_at") or to_iso(now)
        updated_at = payload.get("updated_at") or to_iso(now)
        run_at_value = payload.get("run_at")
        available_at = payload.get("available_at") or run_at_value or created_at
        max_retries = int(payload.get("max_retries") or self.get_config("max_retries") or DEFAULT_MAX_RETRIES)
        timeout_value = payload.get("timeout_seconds") or payload.get("timeout")
        if timeout_value is not None and timeout_value != "":
            timeout_seconds = int(timeout_value)
        else:
            config_timeout = self.get_config("job_timeout_seconds")
            timeout_seconds = int(config_timeout) if config_timeout and int(config_timeout) > 0 else None
        if timeout_seconds is not None and timeout_seconds <= 0:
            timeout_seconds = None

        job = Job(
            id=job_id,
            command=payload["command"],
            state=payload.get("state", "pending"),
            attempts=int(payload.get("attempts", 0)),
            max_retries=max_retries,
            created_at=from_iso(created_at),
            updated_at=from_iso(updated_at),
            available_at=from_iso(available_at),
            priority=int(payload.get("priority", 0)),
            timeout_seconds=timeout_seconds,
            last_error=payload.get("last_error"),
        )

        with self.connection() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO jobs (
                        id, command, state, attempts, max_retries, created_at, updated_at,
                        available_at, priority, timeout_seconds, last_error, locked_by,
                        locked_at, last_run_at, last_duration_ms
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, NULL, NULL, NULL)
                    """,
                    (
                        job.id,
                        job.command,
                        job.state,
                        job.attempts,
                        job.max_retries,
                        to_iso(job.created_at),
                        to_iso(job.updated_at),
                        to_iso(job.available_at),
                        job.priority,
                        job.timeout_seconds,
                        job.last_error,
                    ),
                )
            except sqlite3.IntegrityError as exc:
                raise ValueError(f"Job with id {job.id} already exists") from exc
        return job

    def list_jobs(self, state: Optional[str] = None) -> List[Job]:
        query = "SELECT * FROM jobs"
        params: Iterable = ()
        if state:
            query += " WHERE state = ?"
            params = (state,)
        query += " ORDER BY priority DESC, available_at, created_at"
        with self.connection() as conn:
            rows = conn.execute(query, params).fetchall()
            return [Job.from_row(dict(row)) for row in rows]

    def job_counts(self) -> Dict[str, int]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT state, COUNT(*) as count FROM jobs GROUP BY state"
            ).fetchall()
            counts = {row["state"]: row["count"] for row in rows}
            counts.setdefault("pending", 0)
            counts.setdefault("processing", 0)
            counts.setdefault("completed", 0)
            counts.setdefault("failed", 0)
            counts.setdefault("dead", 0)
            return counts

    def acquire_job(self, worker_name: str) -> Optional[Job]:
        now_iso = to_iso(utc_now())
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                """
                SELECT * FROM jobs
                WHERE state = 'pending' AND available_at <= ?
                ORDER BY priority DESC, available_at, created_at
                LIMIT 1
                """,
                (now_iso,),
            ).fetchone()
            if not row:
                conn.commit()
                return None

            job_id = row["id"]
            attempts = row["attempts"] + 1
            now_iso = to_iso(utc_now())
            conn.execute(
                """
                UPDATE jobs
                SET state = 'processing', attempts = ?, updated_at = ?, locked_by = ?, locked_at = ?
                WHERE id = ?
                """,
                (attempts, now_iso, worker_name, now_iso, job_id),
            )
            conn.commit()
            row_dict = dict(row)
            row_dict["attempts"] = attempts
            row_dict["state"] = "processing"
            row_dict["updated_at"] = now_iso
            row_dict["locked_by"] = worker_name
            row_dict["locked_at"] = now_iso
            return Job.from_row(row_dict)

    def complete_job(self, job_id: str) -> None:
        with self.connection() as conn:
            now_iso = to_iso(utc_now())
            conn.execute(
                "UPDATE jobs SET state = 'completed', updated_at = ?, locked_by = NULL, locked_at = NULL WHERE id = ?",
                (now_iso, job_id),
            )

    def reschedule_job(self, job: Job, error: str, backoff_base: int) -> None:
        delay_seconds = backoff_base ** job.attempts
        next_time = utc_now() + timedelta(seconds=delay_seconds)
        with self.connection() as conn:
            conn.execute(
                """
                UPDATE jobs
                SET state = 'pending', updated_at = ?, available_at = ?, last_error = ?, locked_by = NULL, locked_at = NULL
                WHERE id = ?
                """,
                (
                    to_iso(utc_now()),
                    to_iso(next_time),
                    error[:MAX_ERROR_LENGTH],
                    job.id,
                ),
            )

    def move_to_dead_letter(self, job: Job, error: str) -> None:
        now_iso = to_iso(utc_now())
        payload = json.dumps(job.to_record())
        with self.connection() as conn:
            conn.execute(
                "UPDATE jobs SET state = 'dead', updated_at = ?, last_error = ?, locked_by = NULL, locked_at = NULL WHERE id = ?",
                (now_iso, error[:MAX_ERROR_LENGTH], job.id),
            )
            conn.execute(
                "REPLACE INTO dead_letters (id, payload, failure_reason, attempts, failed_at) VALUES (?, ?, ?, ?, ?)",
                (job.id, payload, error[:MAX_ERROR_LENGTH], job.attempts, now_iso),
            )

    def list_dlq(self) -> List[Dict[str, str]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT id, failure_reason, attempts, failed_at FROM dead_letters ORDER BY failed_at DESC"
            ).fetchall()
            return [dict(row) for row in rows]

    def get_dlq_job(self, job_id: str) -> Optional[Dict[str, str]]:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT id, payload FROM dead_letters WHERE id = ?",
                (job_id,),
            ).fetchone()
            return dict(row) if row else None

    def delete_from_dlq(self, job_id: str) -> None:
        with self.connection() as conn:
            conn.execute("DELETE FROM dead_letters WHERE id = ?", (job_id,))

    def retry_dead_letter(self, job_id: str) -> Job:
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT payload FROM dead_letters WHERE id = ?",
                (job_id,),
            ).fetchone()
            if not row:
                conn.rollback()
                raise ValueError(f"Job {job_id} not found in DLQ")
            payload = json.loads(row["payload"])
            availability = utc_now()
            now_iso = to_iso(availability)
            timeout_value = payload.get("timeout_seconds") or payload.get("timeout")
            timeout_seconds = int(timeout_value) if timeout_value not in (None, "") else None
            conn.execute(
                """
                UPDATE jobs
                SET command = ?, max_retries = ?, priority = ?, timeout_seconds = ?, state = 'pending', attempts = 0,
                    updated_at = ?, available_at = ?, last_error = NULL, locked_by = NULL, locked_at = NULL
                WHERE id = ?
                """,
                (
                    payload.get("command"),
                    int(payload.get("max_retries", DEFAULT_MAX_RETRIES)),
                    int(payload.get("priority", 0)),
                    timeout_seconds,
                    now_iso,
                    now_iso,
                    job_id,
                ),
            )
            conn.execute("DELETE FROM dead_letters WHERE id = ?", (job_id,))
            conn.commit()

        job = self.get_job(job_id)
        if not job:
            raise ValueError(f"Job {job_id} not found after retry")
        job.attempts = 0
        job.last_error = None
        job.state = "pending"
        job.available_at = availability
        return job

    def get_job(self, job_id: str) -> Optional[Job]:
        with self.connection() as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            return Job.from_row(dict(row)) if row else None

    def record_job_run(
        self,
        job_id: str,
        attempt: int,
        success: bool,
        started_at: datetime,
        finished_at: datetime,
        duration_ms: int,
        stdout: str,
        stderr: str,
        error: Optional[str],
    ) -> None:
        with self.connection() as conn:
            conn.execute(
                """
                INSERT INTO job_runs (job_id, attempt, started_at, finished_at, duration_ms, success, stdout, stderr)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job_id,
                    attempt,
                    to_iso(started_at),
                    to_iso(finished_at),
                    duration_ms,
                    1 if success else 0,
                    stdout,
                    stderr,
                ),
            )
            conn.execute(
                """
                UPDATE jobs
                SET last_run_at = ?, last_duration_ms = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    to_iso(finished_at),
                    duration_ms,
                    error[:MAX_ERROR_LENGTH] if error else None,
                    to_iso(finished_at),
                    job_id,
                ),
            )

    def recent_job_runs(self, limit: int = 10) -> List[Dict[str, object]]:
        with self.connection() as conn:
            rows = conn.execute(
                """
                SELECT job_id, attempt, started_at, finished_at, duration_ms, success, stdout, stderr
                FROM job_runs
                ORDER BY id DESC
                LIMIT ?
                """,
                (limit,),
            ).fetchall()
            return [dict(row) for row in rows]

    def job_runs_for(self, job_id: str) -> List[Dict[str, object]]:
        with self.connection() as conn:
            rows = conn.execute(
                """
                SELECT job_id, attempt, started_at, finished_at, duration_ms, success, stdout, stderr
                FROM job_runs
                WHERE job_id = ?
                ORDER BY attempt
                """,
                (job_id,),
            ).fetchall()
            return [dict(row) for row in rows]

    def metrics(self) -> Dict[str, object]:
        counts = self.job_counts()
        with self.connection() as conn:
            row = conn.execute(
                """
                SELECT
                    COUNT(*) AS total_runs,
                    SUM(CASE WHEN success = 1 THEN 1 ELSE 0 END) AS successes,
                    AVG(duration_ms) AS avg_duration_ms
                FROM job_runs
                """
            ).fetchone()
            total_runs = row["total_runs"] or 0
            successes = row["successes"] or 0
            avg_duration_ms = row["avg_duration_ms"] if row["avg_duration_ms"] is not None else 0
            recent_failures = conn.execute(
                "SELECT id AS job_id, failure_reason, failed_at FROM dead_letters ORDER BY failed_at DESC LIMIT 5"
            ).fetchall()
        success_rate = successes / total_runs if total_runs else 0.0
        return {
            "counts": counts,
            "total_runs": total_runs,
            "success_rate": success_rate,
            "avg_duration_ms": float(avg_duration_ms) if avg_duration_ms else 0.0,
            "recent_failures": [dict(row) for row in recent_failures],
        }

    # Worker tracking
    def register_worker(self, pid: int, name: str) -> None:
        now_iso = to_iso(utc_now())
        with self.connection() as conn:
            conn.execute(
                "REPLACE INTO workers (pid, name, started_at, last_heartbeat, state) VALUES (?, ?, ?, ?, ?)",
                (pid, name, now_iso, now_iso, "running"),
            )

    def heartbeat(self, pid: int) -> None:
        with self.connection() as conn:
            conn.execute(
                "UPDATE workers SET last_heartbeat = ?, state = 'running' WHERE pid = ?",
                (to_iso(utc_now()), pid),
            )

    def mark_worker_stopped(self, pid: int) -> None:
        with self.connection() as conn:
            conn.execute(
                "UPDATE workers SET state = 'stopped', last_heartbeat = ? WHERE pid = ?",
                (to_iso(utc_now()), pid),
            )

    def active_workers(self) -> List[Dict[str, str]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT pid, name, started_at, last_heartbeat, state FROM workers WHERE state = 'running'"
            ).fetchall()
            return [dict(row) for row in rows]


def _generate_job_id() -> str:
    from uuid import uuid4

    return uuid4().hex
