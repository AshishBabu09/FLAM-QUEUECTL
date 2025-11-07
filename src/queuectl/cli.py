from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Optional

import typer
from tabulate import tabulate

from .paths import get_db_path
from .service import JobQueueService, Worker, launch_workers, stop_workers
from .web import serve_dashboard
from .storage import Storage

app = typer.Typer(help="queuectl manages background jobs with worker processes.")
worker_app = typer.Typer(help="Worker process management.")
dlq_app = typer.Typer(help="Dead-letter queue operations.")
config_app = typer.Typer(help="Configuration management.")
app.add_typer(worker_app, name="worker")
app.add_typer(dlq_app, name="dlq")
app.add_typer(config_app, name="config")

service = JobQueueService()


@app.command()
def enqueue(
    job: Optional[str] = typer.Argument(None, help="Job payload as JSON string."),
    file: Optional[Path] = typer.Option(None, "--file", exists=True, help="Path to JSON file with job payload."),
) -> None:
    """Enqueue a new job."""

    if not job and not file:
        typer.echo("Provide a JSON payload string or --file path.")
        raise typer.Exit(code=1)

    payload_text = job
    if file:
        payload_text = file.read_text(encoding="utf-8")

    try:
        payload = json.loads(payload_text or "{}")
    except json.JSONDecodeError as exc:
        typer.echo(f"Invalid JSON payload: {exc}")
        raise typer.Exit(code=1)

    try:
        created = service.enqueue(payload)
    except ValueError as exc:
        typer.echo(f"Failed to enqueue job: {exc}")
        raise typer.Exit(code=1)

    typer.echo(f"Enqueued job {created.id} (state={created.state})")


@app.command()
def status() -> None:
    """Show summary of job states and active workers."""

    summary = service.status()
    counts = summary["counts"]
    table = [(state, count) for state, count in counts.items()]
    typer.echo(tabulate(table, headers=["State", "Count"]))

    metrics = summary.get("metrics", {})
    typer.echo("\nThroughput metrics:")
    typer.echo(
        tabulate(
            [
                ("Total runs", metrics.get("total_runs", 0)),
                ("Success rate", f"{metrics.get('success_rate', 0.0):.0%}"),
                ("Avg duration (ms)", f"{metrics.get('avg_duration_ms', 0.0):.1f}"),
            ],
            headers=["Metric", "Value"],
        )
    )

    recent_runs = summary.get("recent_runs", [])
    if recent_runs:
        typer.echo("\nRecent job runs:")
        typer.echo(
            tabulate(
                [
                    (
                        row.get("job_id"),
                        row.get("attempt"),
                        row.get("finished_at"),
                        "yes" if row.get("success") else "no",
                        row.get("duration_ms"),
                    )
                    for row in recent_runs
                ],
                headers=["Job", "Attempt", "Finished", "Success", "Duration(ms)"],
            )
        )

    recent_failures = metrics.get("recent_failures") or []
    if recent_failures:
        typer.echo("\nRecent DLQ entries:")
        typer.echo(
            tabulate(
                [
                    (row.get("job_id"), row.get("failure_reason"), row.get("failed_at"))
                    for row in recent_failures
                ],
                headers=["Job", "Reason", "Failed At"],
            )
        )

    workers = summary["active_workers"]
    if not workers:
        typer.echo("\nNo active workers.")
    else:
        typer.echo("\nActive workers:")
        typer.echo(
            tabulate(
                [
                    (
                        w["pid"],
                        w["name"],
                        w["started_at"],
                        w["last_heartbeat"],
                        w["state"],
                    )
                    for w in workers
                ],
                headers=["PID", "Name", "Started", "Heartbeat", "State"],
            )
        )


@app.command()
def list(
    state: Optional[str] = typer.Option(None, "--state", help="Filter jobs by state."),
) -> None:
    """List jobs optionally filtered by state."""

    jobs = service.list_jobs(state)
    if not jobs:
        typer.echo("No jobs found.")
        return

    typer.echo(
        tabulate(
            [
                (
                    job.id,
                    job.state,
                    job.command,
                    job.attempts,
                    job.max_retries,
                    job.available_at.isoformat(),
                    job.last_error or "",
                )
                for job in jobs
            ],
            headers=["ID", "State", "Command", "Attempts", "Max", "Available", "Last Error"],
        )
    )


@worker_app.command("start")
def worker_start(
    count: int = typer.Option(1, min=1, help="Number of workers to start."),
    poll_interval: float = typer.Option(1.0, min=0.1, help="Seconds between polling for new jobs."),
    wait: bool = typer.Option(False, "--wait", help="Run in foreground and wait for workers."),
) -> None:
    """Start worker processes."""

    workers = launch_workers(count=count, poll_interval=poll_interval, db_path=get_db_path())
    pids = [w.pid for w in workers if w.pid]
    typer.echo(f"Started {len(pids)} worker(s): {', '.join(str(pid) for pid in pids)}")
    if wait:
        try:
            for worker in workers:
                worker.join()
        except KeyboardInterrupt:
            typer.echo("Stopping workers...")
            stop_workers([pid for pid in pids if pid])


@worker_app.command("stop")
def worker_stop() -> None:
    """Stop active worker processes."""

    storage = Storage(get_db_path())
    active = storage.active_workers()
    if not active:
        typer.echo("No active workers found.")
        return

    pids = [row["pid"] for row in active]
    statuses = stop_workers(pids)
    for pid, status in statuses.items():
        storage.mark_worker_stopped(pid)
        typer.echo(f"Worker {pid}: {status}")


@dlq_app.command("list")
def dlq_list() -> None:
    """List jobs in the dead-letter queue."""

    records = service.list_dlq()
    if not records:
        typer.echo("Dead-letter queue is empty.")
        return

    typer.echo(
        tabulate(
            [
                (row["id"], row["failure_reason"], row["attempts"], row["failed_at"])
                for row in records
            ],
            headers=["Job ID", "Reason", "Attempts", "Failed At"],
        )
    )


@dlq_app.command("retry")
def dlq_retry(job_id: str = typer.Argument(..., help="Job ID to retry.")) -> None:
    """Retry a job from the dead-letter queue."""

    try:
        job = service.retry_dlq(job_id)
    except ValueError as exc:
        typer.echo(str(exc))
        raise typer.Exit(code=1)

    typer.echo(f"Re-enqueued job {job.id} from DLQ.")


@config_app.command("set")
def config_set(
    key: str = typer.Argument(..., help="Configuration key."),
    value: str = typer.Argument(..., help="Configuration value."),
) -> None:
    """Set a configuration value."""

    service.config_set(key, value)
    typer.echo(f"Config {key} set to {value}.")


@config_app.command("get")
def config_get(key: str = typer.Argument(..., help="Configuration key.")) -> None:
    """Get a configuration value."""

    value = service.config_get(key)
    if value is None:
        typer.echo(f"Config {key} not set.")
    else:
        typer.echo(f"{key} = {value}")


@config_app.command("show")
def config_show() -> None:
    """Show all configuration values."""

    configs = service.config_all()
    if not configs:
        typer.echo("No configuration values.")
        return

    typer.echo(tabulate(configs.items(), headers=["Key", "Value"]))


@app.command()
def dashboard(
    host: str = typer.Option("127.0.0.1", help="Host interface to bind."),
    port: int = typer.Option(8000, help="Port to bind."),
) -> None:
    """Launch the minimal monitoring web dashboard."""

    try:
        bound_host, bound_port = serve_dashboard(
            host=host,
            port=port,
            on_start=lambda addr: typer.echo(
                f"Serving dashboard at http://{addr[0]}:{addr[1]} (Ctrl+C to stop)."
            ),
        )
    except RuntimeError as exc:
        typer.echo(str(exc))
        raise typer.Exit(code=1)

    typer.echo(f"Dashboard stopped (last bound to http://{bound_host}:{bound_port}).")


def main() -> None:
    app()


if __name__ == "__main__":
    main()
