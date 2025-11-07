# QueueCTL Architecture Notes

## Data Model

- **jobs**: Primary queue table. Tracks job metadata, lifecycle state, retry counters, and scheduling window (`available_at`).
- **dead_letters**: Stores jobs that exhausted retries along with the final failure reason. Payload is saved verbatim for requeueing.
- **config**: Key-value configuration store for global defaults (e.g., `max_retries`, `backoff_base`).
- **workers**: Lightweight heartbeat table for tracking active worker processes (PID, name, timestamps).
- **job_runs**: Append-only log of each execution attempt, including timestamps, duration, success flag, and captured stdout/stderr for metrics.

## Persistence Strategy

SQLite was chosen for its zero-dependency footprint and durability. WAL mode improves concurrent reads and writes for multiple worker processes. Each storage operation opens a fresh connection, ensuring process isolation. Critical operations (`acquire_job`, DLQ retry) wrap updates in `BEGIN IMMEDIATE` transactions to guarantee atomicity.

## Worker Lifecycle

1. Worker processes register themselves in the `workers` table and set up SIGTERM/SIGINT handlers.
2. Workers poll for jobs where `state='pending'` and `available_at <= now`, prioritizing higher `priority` values and respecting future-dated `run_at` timestamps. Row promotion to `processing` occurs inside an immediate transaction to prevent duplicate picks.
3. Command execution uses `subprocess.run(shell=True)` so shell expressions (`sleep 5`, `echo hello`) work out-of-the-box. Per-job timeout values guard long-running commands, and stdout/stderr are captured for metrics.
4. On success, the job transitions to `completed`. On failure, workers decide between retry and DLQ:
   - Retry: state resets to `pending`, `available_at` increments by `backoff_base ** attempts` seconds.
   - DLQ: state becomes `dead`, payload is recorded in `dead_letters`.
5. Workers update their heartbeat each loop iteration and mark themselves `stopped` when exiting gracefully.

## CLI Structure

The CLI is built with [Typer](https://typer.tiangolo.com/) and organized by command groups:

- Root commands: `enqueue`, `status`, `list`
- `worker`: `start`, `stop`
- `dlq`: `list`, `retry`
- `config`: `show`, `get`, `set`
- `dashboard`: launches a lightweight HTML dashboard served via the standard library's `http.server`

Each command delegates to `JobQueueService`, which wraps the storage layer and ensures consistent error handling.

## Concurrency & Backoff

- Job acquisition requires an immediate transaction to avoid double processing. SQLite serializes writers, ensuring only one worker can claim a job at a time.
- Exponential backoff uses integer exponentiation with configurable base and max retries. `available_at` timestamps and `run_at` scheduling gate reprocessing.
- Tests simulate concurrent workers via threads to validate locking semantics without spawning full processes.

## Extensibility Hooks

- Additional scheduler tweaks (e.g., dynamic priority rules) can be layered onto the existing `priority` column and ordering logic.
- Configuration table allows additional runtime tunables (e.g., `poll_interval`, `max_workers`).
- Worker registration, heartbeats, and `job_runs` metrics can feed dashboards or external monitoring systems.
