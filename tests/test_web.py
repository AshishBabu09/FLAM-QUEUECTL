from queuectl.web import render_dashboard_html


def test_render_dashboard_html_includes_sections() -> None:
    summary = {
        "counts": {"pending": 2, "completed": 5},
        "metrics": {
            "total_runs": 7,
            "success_rate": 5 / 7,
            "avg_duration_ms": 42.5,
            "recent_failures": [
                {"job_id": "job-2", "failure_reason": "boom", "failed_at": "2025-01-01T00:00:00Z"}
            ],
        },
        "active_workers": [
            {
                "pid": 1234,
                "name": "worker-a",
                "started_at": "2025-01-01T00:00:00Z",
                "last_heartbeat": "2025-01-01T00:00:05Z",
                "state": "running",
            }
        ],
        "recent_runs": [
            {
                "job_id": "job-1",
                "attempt": 1,
                "finished_at": "2025-01-01T00:00:10Z",
                "success": True,
                "duration_ms": 120,
            }
        ],
    }

    html = render_dashboard_html(summary)

    assert "QueueCTL Dashboard" in html
    assert "Queued Jobs" in html
    assert "worker-a" in html
    assert "job-2" in html
    assert "boom" in html


def test_render_dashboard_html_handles_empty_sections() -> None:
    html = render_dashboard_html({"counts": {}, "metrics": {}})

    assert "No jobs tracked yet." in html
    assert "No active workers." in html
    assert "No data available." in html
    assert "No failures recorded." in html
