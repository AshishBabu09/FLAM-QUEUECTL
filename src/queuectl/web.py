from __future__ import annotations

import contextlib
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from socket import error as socket_error
from typing import Any, Callable, Dict, Iterable, Optional, Tuple

from .service import JobQueueService


def render_dashboard_html(summary: Dict[str, Any]) -> str:
    """Build a minimal HTML dashboard from the provided queue status."""

    counts = summary.get("counts", {})
    metrics = summary.get("metrics", {})
    workers_list = list(summary.get("active_workers", []))
    recent_runs_list = list(summary.get("recent_runs", []))
    recent_failures_list = list(metrics.get("recent_failures", []))  # type: ignore[arg-type]

    def render_counts_rows() -> str:
        rows = [
            f"<tr><td>{state}</td><td>{count}</td></tr>" for state, count in sorted(counts.items())
        ]
        return "".join(rows) or "<tr><td colspan='2'>No jobs tracked yet.</td></tr>"

    def render_workers_rows() -> str:
        rows = [
            "<tr>"
            f"<td>{worker.get('pid')}</td>"
            f"<td>{worker.get('name')}</td>"
            f"<td>{worker.get('started_at')}</td>"
            f"<td>{worker.get('last_heartbeat')}</td>"
            f"<td>{worker.get('state')}</td>"
            "</tr>"
            for worker in workers_list
        ]
        return "".join(rows) or "<tr><td colspan='5'>No active workers.</td></tr>"

    def render_runs_rows(iterable: Iterable[Dict[str, Any]]) -> str:
        rows = [
            "<tr>"
            f"<td>{row.get('job_id')}</td>"
            f"<td>{row.get('attempt')}</td>"
            f"<td>{row.get('finished_at')}</td>"
            f"<td>{'yes' if row.get('success') else 'no'}</td>"
            f"<td>{row.get('duration_ms')}</td>"
            "</tr>"
            for row in iterable
        ]
        return "".join(rows) or "<tr><td colspan='5'>No data available.</td></tr>"

    def render_dlq_rows(iterable: Iterable[Dict[str, Any]]) -> str:
        rows = [
            "<tr>"
            f"<td>{row.get('job_id')}</td>"
            f"<td>{row.get('failure_reason')}</td>"
            f"<td>{row.get('failed_at')}</td>"
            "</tr>"
            for row in iterable
        ]
        return "".join(rows) or "<tr><td colspan='3'>No failures recorded.</td></tr>"

    return f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="utf-8" />
    <title>QueueCTL Dashboard</title>
    <style>
        body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", sans-serif; margin: 2rem; }}
        h1 {{ margin-top: 0; }}
        table {{ border-collapse: collapse; margin-bottom: 2rem; width: 100%; max-width: 960px; }}
        th, td {{ border: 1px solid #ccc; padding: 0.5rem; text-align: left; }}
        th {{ background: #f1f1f1; }}
        caption {{ text-align: left; font-weight: bold; margin-bottom: 0.5rem; }}
        .metrics {{ display: flex; gap: 1.5rem; margin-bottom: 1.5rem; }}
        .metric-card {{ border: 1px solid #ccc; border-radius: 6px; padding: 1rem; min-width: 160px; background: #fafafa; }}
        .metric-card h2 {{ margin: 0 0 0.25rem; font-size: 1rem; }}
        .metric-card p {{ margin: 0; font-size: 1.2rem; font-weight: 600; }}
    </style>
</head>
<body>
    <h1>QueueCTL Dashboard</h1>
    <section class="metrics">
        <div class="metric-card">
            <h2>Queued Jobs</h2>
            <p>{counts.get('pending', 0)}</p>
        </div>
        <div class="metric-card">
            <h2>Running Workers</h2>
            <p>{len(workers_list)}</p>
        </div>
        <div class="metric-card">
            <h2>Total Runs</h2>
            <p>{metrics.get('total_runs', 0)}</p>
        </div>
        <div class="metric-card">
            <h2>Success Rate</h2>
            <p>{metrics.get('success_rate', 0.0):.0%}</p>
        </div>
        <div class="metric-card">
            <h2>Avg Duration</h2>
            <p>{metrics.get('avg_duration_ms', 0.0):.1f} ms</p>
        </div>
    </section>

    <table>
        <caption>Job Counts</caption>
        <thead><tr><th>State</th><th>Count</th></tr></thead>
        <tbody>{render_counts_rows()}</tbody>
    </table>

    <table>
        <caption>Active Workers</caption>
        <thead><tr><th>PID</th><th>Name</th><th>Started</th><th>Heartbeat</th><th>Status</th></tr></thead>
        <tbody>{render_workers_rows()}</tbody>
    </table>

    <table>
        <caption>Recent Job Runs</caption>
        <thead><tr><th>Job</th><th>Attempt</th><th>Finished</th><th>Success</th><th>Duration (ms)</th></tr></thead>
        <tbody>{render_runs_rows(recent_runs_list)}</tbody>
    </table>

    <table>
        <caption>Recent DLQ Entries</caption>
        <thead><tr><th>Job</th><th>Reason</th><th>Failed At</th></tr></thead>
        <tbody>
            {render_dlq_rows(recent_failures_list)}
        </tbody>
    </table>
</body>
</html>
"""


def _create_handler(service: JobQueueService):
    class DashboardHandler(BaseHTTPRequestHandler):
        server_version = "QueueCTLDashboard/1.0"

        def do_GET(self) -> None:  # noqa: N802 (BaseHTTPRequestHandler signature)
            if self.path not in {"/", "/index.html"}:
                self.send_error(HTTPStatus.NOT_FOUND)
                return

            summary = service.status()
            html = render_dashboard_html(summary).encode("utf-8")
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(html)))
            self.end_headers()
            self.wfile.write(html)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A003 - inherited name
            # Reduce noise in the terminal by suppressing default logging.
            return

    return DashboardHandler


def serve_dashboard(
    host: str = "127.0.0.1",
    port: int = 8000,
    *,
    on_start: Optional[Callable[[Tuple[str, int]], None]] = None,
) -> Tuple[str, int]:
    """Start the dashboard HTTP server and block until interrupted."""

    service = JobQueueService()
    handler = _create_handler(service)

    try:
        server = ThreadingHTTPServer((host, port), handler)
    except socket_error as exc:  # pragma: no cover - binding errors captured in CLI
        raise RuntimeError(f"Unable to bind dashboard server on {host}:{port}: {exc}")

    with contextlib.closing(server):
        raw_address = server.server_address
        bound_host: str
        bound_port: int
        if isinstance(raw_address, tuple):
            bound_host = str(raw_address[0])
            bound_port = int(raw_address[1])
        else:  # pragma: no cover - fallback for unexpected address types
            bound_host = str(raw_address)
            bound_port = int(port)

        if on_start:
            on_start((bound_host, bound_port))

        try:
            server.serve_forever()
        except KeyboardInterrupt:  # pragma: no cover - manual interrupt
            pass
        finally:
            server.shutdown()

    return bound_host, bound_port