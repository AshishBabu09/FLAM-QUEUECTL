from __future__ import annotations

import sys
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import timedelta
from typing import List

from queuectl.models import to_iso, utc_now
from queuectl.service import Worker
from queuectl.storage import DEFAULT_BACKOFF_BASE, Storage


def _process_once(storage: Storage, worker: Worker) -> str | None:
    job = storage.acquire_job(worker.name or "test-worker")
    if not job:
        return None
    start_time = utc_now()
    start_perf = time.perf_counter()
    success, error, stdout, stderr = worker._execute_job(job)
    duration_ms = int((time.perf_counter() - start_perf) * 1000)
    storage.record_job_run(
        job.id,
        job.attempts,
        success,
        start_time,
        utc_now(),
        duration_ms,
        stdout,
        stderr,
        error,
    )
    if success:
        storage.complete_job(job.id)
    else:
        backoff_base = int(storage.get_config("backoff_base") or DEFAULT_BACKOFF_BASE)
        if job.attempts >= job.max_retries:
            storage.move_to_dead_letter(job, error or "Job failed")
        else:
            storage.reschedule_job(job, error or "Job failed", backoff_base)
            with storage.connection() as conn:
                conn.execute(
                    "UPDATE jobs SET available_at = ? WHERE id = ?",
                    (to_iso(utc_now()), job.id),
                )
    return job.id


def test_basic_job_completion(storage: Storage) -> None:
    command = f"{sys.executable} -c \"print('done')\""
    job = storage.enqueue_job({"command": command})
    worker = Worker(name="test-worker", db_path=storage.db_path)

    processed = _process_once(storage, worker)

    assert processed is not None
    fetched = storage.get_job(job.id)
    assert fetched is not None
    assert fetched.state == "completed"


def test_failed_job_moves_to_dlq(storage: Storage) -> None:
    storage.set_config("max_retries", "2")
    storage.set_config("backoff_base", "1")
    command = f"{sys.executable} -c \"import sys; sys.exit(1)\""
    job = storage.enqueue_job({"command": command, "max_retries": 2})
    worker = Worker(name="test-worker", db_path=storage.db_path)

    for _ in range(2):
        assert _process_once(storage, worker) is not None

    fetched = storage.get_job(job.id)
    assert fetched is not None
    assert fetched.state == "dead"
    dlq_records = storage.list_dlq()
    assert any(record["id"] == job.id for record in dlq_records)


def test_parallel_workers_do_not_overlap(storage: Storage) -> None:
    commands = [f"{sys.executable} -c \"print('job {i}')\"" for i in range(5)]
    for idx, cmd in enumerate(commands):
        storage.enqueue_job({"id": f"job-{idx}", "command": cmd})

    workers = [Worker(name=f"worker-{idx}", db_path=storage.db_path) for idx in range(2)]
    completed: List[str] = []

    def worker_loop(worker: Worker) -> None:
        while True:
            job = storage.acquire_job(worker.name)
            if not job:
                break
            start_time = utc_now()
            start_perf = time.perf_counter()
            success, error, stdout, stderr = worker._execute_job(job)
            duration_ms = int((time.perf_counter() - start_perf) * 1000)
            assert success, f"Job {job.id} should succeed but failed: {error}"
            storage.complete_job(job.id)
            storage.record_job_run(
                job.id,
                job.attempts,
                success,
                start_time,
                utc_now(),
                duration_ms,
                stdout,
                stderr,
                error,
            )
            completed.append(job.id)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(worker_loop, worker) for worker in workers]
        wait(futures)

    assert len(completed) == len(set(completed)) == len(commands)
    completed_jobs = sorted(job.id for job in storage.list_jobs("completed"))
    assert sorted(completed) == completed_jobs


def test_invalid_command_moves_to_dlq(storage: Storage) -> None:
    storage.set_config("backoff_base", "1")
    job = storage.enqueue_job(
        {
            "command": "nonexistent-queuectl-command-xyz",
            "max_retries": 1,
        }
    )
    worker = Worker(name="test-worker", db_path=storage.db_path)

    assert _process_once(storage, worker) is not None

    fetched = storage.get_job(job.id)
    assert fetched is not None
    assert fetched.state == "dead"
    assert fetched.last_error is not None

    dlq_records = storage.list_dlq()
    assert any(record["id"] == job.id for record in dlq_records)


def test_job_persistence_across_storage_restart(storage: Storage) -> None:
    job = storage.enqueue_job({"command": f"{sys.executable} -c \"print('persist')\""})

    # Simulate process restart by creating a fresh Storage pointing at the same DB
    new_storage = Storage(storage.db_path)
    fetched = new_storage.get_job(job.id)

    assert fetched is not None
    assert fetched.state == "pending"

    # Ensure the new storage instance can still process the job
    worker = Worker(name="test-worker", db_path=new_storage.db_path)
    assert _process_once(new_storage, worker) is not None
    completed = new_storage.get_job(job.id)
    assert completed is not None and completed.state == "completed"


def test_priority_affects_job_order(storage: Storage) -> None:
    high = storage.enqueue_job({
        "id": "priority-high",
        "command": f"{sys.executable} -c \"print('high')\"",
        "priority": 5,
    })
    low = storage.enqueue_job({
        "id": "priority-low",
        "command": f"{sys.executable} -c \"print('low')\"",
        "priority": 0,
    })
    worker = Worker(name="test-worker", db_path=storage.db_path)

    first = _process_once(storage, worker)
    second = _process_once(storage, worker)

    assert first == high.id
    assert second == low.id
    assert storage.get_job(high.id).state == "completed"
    assert storage.get_job(low.id).state == "completed"


def test_run_at_delays_execution(storage: Storage) -> None:
    future_available = to_iso(utc_now() + timedelta(seconds=30))
    job = storage.enqueue_job({
        "id": "scheduled",
        "command": f"{sys.executable} -c \"print('scheduled')\"",
        "run_at": future_available,
    })
    worker = Worker(name="test-worker", db_path=storage.db_path)

    first = _process_once(storage, worker)
    assert first is None

    with storage.connection() as conn:
        conn.execute(
            "UPDATE jobs SET available_at = ? WHERE id = ?",
            (to_iso(utc_now()), job.id),
        )

    second = _process_once(storage, worker)
    assert second == job.id
    fetched = storage.get_job(job.id)
    assert fetched is not None and fetched.state == "completed"


def test_timeout_moves_job_to_dlq(storage: Storage) -> None:
    job = storage.enqueue_job(
        {
            "command": f"{sys.executable} -c \"import time; time.sleep(5)\"",
            "timeout_seconds": 1,
            "max_retries": 1,
        }
    )
    worker = Worker(name="test-worker", db_path=storage.db_path)

    result = _process_once(storage, worker)
    assert result == job.id

    fetched = storage.get_job(job.id)
    assert fetched is not None
    assert fetched.state == "dead"
    assert fetched.last_error is not None and "timeout" in fetched.last_error.lower()


def test_metrics_capture_runs(storage: Storage) -> None:
    job = storage.enqueue_job({"command": f"{sys.executable} -c \"print('metrics')\""})
    worker = Worker(name="test-worker", db_path=storage.db_path)

    assert _process_once(storage, worker) == job.id

    metrics = storage.metrics()
    assert metrics["total_runs"] == 1
    assert metrics["success_rate"] == 1.0
    assert metrics["avg_duration_ms"] >= 0

    recent_runs = storage.recent_job_runs()
    assert len(recent_runs) == 1
    assert recent_runs[0]["job_id"] == job.id

    job_runs = storage.job_runs_for(job.id)
    assert len(job_runs) == 1
    assert job_runs[0]["success"] == 1