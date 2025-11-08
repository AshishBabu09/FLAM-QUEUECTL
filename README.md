# QueueCTL

QueueCTL is a CLI-driven background job queue built in Python. It persists jobs in SQLite, runs multiple worker processes, retries failures using exponential backoff, and maintains a dead-letter queue for exhausted retries.

## Features

- CLI for enqueuing jobs, inspecting status, listing jobs, DLQ management, and configuration
- Persistent SQLite storage located at `~/.queuectl/queue.db` by default
- Multiprocessing workers with graceful shutdown and heartbeat tracking
- Automatic retries with configurable exponential backoff
- Dead-letter queue persistence and requeue support
- Configurable defaults using `queuectl config`
- Priority-aware scheduling with optional `run_at` timestamps
- Per-job timeout controls with configurable default
- Execution metrics and recent run history surfaced by `queuectl status`
- Captured stdout/stderr for each attempt stored alongside job run metadata
- Minimal web dashboard available via `queuectl dashboard`

## Requirements

- Python 3.10 or newer
- macOS or Linux (tested on macOS; Windows should work but is untested)

## Setup

```sh
python -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -e .[dev]
```

The database lives in `~/.queuectl/queue.db`. Override the location with `QUEUECTL_DB_PATH=/path/to/db.sqlite` or the data directory with `QUEUECTL_DATA_DIR=/custom/data/dir` if needed.

## Usage

### Enqueue a job

```sh
queuectl enqueue '{"command": "echo \"Hello QueueCTL\""}'
```

If you omit an `id`, the CLI will generate one automatically. Provide `max_retries`, `priority`, or other fields in the JSON payload to override defaults.

### Start workers

```sh
# start three workers and keep the command running
queuectl worker start --count 3 --wait

# start workers in the background (command exits immediately)
queuectl worker start --count 2
```

Workers respect graceful shutdown; they finish the current job and then exit when stopped.

### Stop workers

```sh
queuectl worker stop
```

### Inspect status and jobs

```sh
queuectl status
queuectl list --state pending
queuectl list --state completed
```

### Dead-letter queue

```sh
queuectl dlq list
queuectl dlq retry <job-id>
```

### Configuration

```sh
queuectl config show
queuectl config set max-retries 5
queuectl config set backoff-base 3
```

Configuration keys are stored persistently in SQLite. Default values are `max_retries=3` and `backoff_base=2`.

### Monitoring dashboard

```sh
queuectl dashboard --host 0.0.0.0 --port 8000
```

Opens a lightweight HTML dashboard that reports job counts, worker heartbeats, recent runs, and DLQ headlines. Use `Ctrl+C` to stop the server.

## Bonus Features

The optional enhancements from the assignment are implemented as follows:

- Job timeout handling: ✅ Per-job `timeout_seconds` with a configurable default, enforced by workers.
- Job priority queues: ✅ Higher priority values run first; defaults remain FIFO when priorities tie.
- Scheduled/delayed jobs (`run_at`): ✅ Jobs respect future `run_at` timestamps before execution.
- Job output logging: ✅ Each run captures stdout/stderr in the `job_runs` table (CLI surfacing pending).
- Metrics or execution stats: ✅ `queuectl status` reports throughput metrics, recent runs, and DLQ highlights.
- Minimal web dashboard for monitoring: ✅ Launch with `queuectl dashboard` for real-time stats.

## Architecture Overview

See `docs/architecture.md` for a deeper design walkthrough.

- **Storage**: SQLite database with WAL mode for concurrency. Tables: `jobs`, `dead_letters`, `workers`, `job_runs`, and `config`.
- **Job Lifecycle**:
  1. Jobs are inserted with `state=pending` and `available_at` timestamp.
  2. Workers atomically promote eligible jobs to `processing`, increment `attempts`, and record a lock owner. Priority ordering and future-dated `run_at` values influence the selection.
  3. Successful runs mark jobs `completed`; failures are rescheduled with `available_at = now + base^attempts` until `max_retries` is reached, and each attempt is logged in `job_runs` for metrics.
  4. Once retries are exhausted, jobs move to the dead-letter queue (`state=dead`) while retaining original payload and error message.
- **Workers**: Each worker process polls for pending jobs, executes commands with `subprocess.run(shell=True)` (honoring per-job timeouts), updates heartbeats, and handles signals for graceful shutdown.
- **Configuration**: Stored as key-value pairs in `config`. CLI commands expose `set`, `get`, and `show` operations.

## Assumptions & Trade-offs

- Job execution uses the system shell (`/bin/sh` on macOS/Linux); ensure commands are idempotent if retries occur.
- Exponential backoff is `delay = base ** attempts` in seconds. Large attempt counts can produce long waits, so choose `backoff_base` carefully.
- Workers rely on the SQLite database for coordination; horizontal scaling across hosts would require a shared filesystem or different backend.
- Job stdout/stderr for each attempt is captured in the database, but there is no dedicated CLI command to retrieve it yet.
- The CLI spawns workers as background processes. `queuectl worker stop` looks up PIDs from the database and sends `SIGTERM`; if a worker crashes, manual cleanup might be needed.

## Testing

Run the automated test suite:

```sh
pytest
```

The tests cover basic success, retry-to-DLQ behavior, invalid-command handling, multi-worker processing without duplicate work, and persistence across storage restarts.

## Demo Video

Record a short CLI walkthrough and add the public link here:

- Demo link: [CLI walkthrough recording](https://drive.google.com/file/d/1_Oeu0U-j_xiYwdhjr8FNOYXxDvOd3UhH/view?usp=sharing)

## Future Enhancements

- CLI surfaces for inspecting stored stdout/stderr and historical runs
- Lightweight web dashboard or HTTP endpoint for live metrics
- Remote worker orchestration for multi-host deployments

## Repository Tasks

See `TODO.md` for the current implementation checklist and progress.
