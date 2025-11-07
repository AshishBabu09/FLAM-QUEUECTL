from __future__ import annotations

import os
import signal
import subprocess
import time
from multiprocessing import Event, Process
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

from .models import Job, utc_now
from .paths import get_db_path
from .storage import DEFAULT_BACKOFF_BASE, Storage


class JobQueueService:
    def __init__(self, storage: Optional[Storage] = None) -> None:
        self.storage = storage or Storage()

    # CLI facing helpers
    def enqueue(self, payload: Dict) -> Job:
        return self.storage.enqueue_job(payload)

    def list_jobs(self, state: Optional[str] = None) -> List[Job]:
        return self.storage.list_jobs(state)

    def status(self) -> Dict[str, object]:
        counts = self.storage.job_counts()
        workers = self.storage.active_workers()
        metrics = self.storage.metrics()
        recent_runs = self.storage.recent_job_runs(limit=5)
        return {
            "counts": counts,
            "active_workers": workers,
            "metrics": metrics,
            "recent_runs": recent_runs,
        }

    def list_dlq(self) -> List[Dict[str, str]]:
        return self.storage.list_dlq()

    def retry_dlq(self, job_id: str) -> Job:
        return self.storage.retry_dead_letter(job_id)

    def config_get(self, key: str) -> Optional[str]:
        return self.storage.get_config(key)

    def config_set(self, key: str, value: str) -> None:
        self.storage.set_config(key, value)

    def config_all(self) -> Dict[str, str]:
        return self.storage.all_config()

    def metrics(self) -> Dict[str, object]:
        return self.storage.metrics()

    def recent_runs(self, limit: int = 10) -> List[Dict[str, object]]:
        return self.storage.recent_job_runs(limit)

    def job_runs(self, job_id: str) -> List[Dict[str, object]]:
        return self.storage.job_runs_for(job_id)


class Worker(Process):
    def __init__(self, name: str, db_path: Optional[Path] = None, poll_interval: float = 1.0) -> None:
        super().__init__(name=name)
        self.db_path = Path(db_path or get_db_path())
        self.poll_interval = poll_interval
        self._stop_event = Event()

    def run(self) -> None:  # type: ignore[override]
        storage = Storage(self.db_path)
        pid = os.getpid()
        worker_name = self.name or f"worker-{pid}"
        storage.register_worker(pid, worker_name)

        def handle_stop(signum: int, frame) -> None:  # noqa: ARG001
            self._stop_event.set()

        signal.signal(signal.SIGTERM, handle_stop)
        signal.signal(signal.SIGINT, handle_stop)

        while not self._stop_event.is_set():
            job = storage.acquire_job(worker_name)
            if not job:
                storage.heartbeat(pid)
                time.sleep(self.poll_interval)
                continue

            start_time = utc_now()
            start_perf = time.perf_counter()
            success, error, stdout, stderr = self._execute_job(job)
            duration_ms = int((time.perf_counter() - start_perf) * 1000)
            finish_time = utc_now()
            storage.record_job_run(
                job.id,
                job.attempts,
                success,
                start_time,
                finish_time,
                duration_ms,
                stdout,
                stderr,
                error,
            )
            if success:
                storage.complete_job(job.id)
            else:
                max_retries = job.max_retries
                backoff_base = int(storage.get_config("backoff_base") or DEFAULT_BACKOFF_BASE)
                if job.attempts >= max_retries:
                    storage.move_to_dead_letter(job, error or "Job failed")
                else:
                    storage.reschedule_job(job, error or "Job failed", backoff_base)
            storage.heartbeat(pid)
        storage.mark_worker_stopped(pid)

    def stop(self) -> None:
        self._stop_event.set()

    def _execute_job(self, job: Job) -> Tuple[bool, Optional[str], str, str]:
        try:
            timeout = job.timeout_seconds
            completed = subprocess.run(
                job.command,
                shell=True,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
        except FileNotFoundError as exc:
            return False, str(exc), "", ""
        except subprocess.TimeoutExpired as exc:
            stderr = exc.stderr or ""
            stdout = exc.stdout or ""
            timeout_msg = f"timeout after {exc.timeout} seconds" if exc.timeout else "timeout"
            return False, timeout_msg, stdout, stderr
        except Exception as exc:  # noqa: BLE001
            return False, f"Unexpected error: {exc}", "", ""

        stdout = completed.stdout or ""
        stderr = completed.stderr or ""
        if completed.returncode == 0:
            return True, None, stdout, stderr

        message_parts = [f"exit code {completed.returncode}"]
        if stdout.strip():
            message_parts.append(f"stdout: {stdout.strip()}")
        if stderr.strip():
            message_parts.append(f"stderr: {stderr.strip()}")
        return False, " | ".join(message_parts), stdout, stderr


def launch_workers(count: int, db_path: Optional[Path] = None, poll_interval: float = 1.0) -> List[Worker]:
    workers: List[Worker] = []
    for index in range(count):
        worker = Worker(name=f"queue-worker-{index+1}", db_path=db_path, poll_interval=poll_interval)
        worker.daemon = False
        worker.start()
        workers.append(worker)
    return workers


def stop_workers(pids: Iterable[int], timeout: float = 5.0) -> Dict[int, str]:
    statuses: Dict[int, str] = {}
    for pid in pids:
        try:
            os.kill(pid, signal.SIGTERM)
            statuses[pid] = "terminated"
        except ProcessLookupError:
            statuses[pid] = "missing"
        except PermissionError:
            statuses[pid] = "permission-denied"
    end = time.time() + timeout
    while time.time() < end:
        alive = [pid for pid in statuses if statuses[pid] == "terminated" and _is_process_alive(pid)]
        if not alive:
            break
        time.sleep(0.2)
    for pid, status in statuses.items():
        if status == "terminated" and _is_process_alive(pid):
            statuses[pid] = "alive"
    return statuses


def _is_process_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True
