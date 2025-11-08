
# QueueCTL – Demo Commands

---

## Environment Setup (Run Once)
```powershell
cd D:\Projects\Queuectl
python -m pip install uv
python -m uv pip install -e .[dev]
````

## Activate Virtual Environment

```powershell
.\.venv\Scripts\Activate.ps1
# or
D:/Projects/Queuectl/.venv/Scripts/queuectl.exe --help
```

---

## CLI Overview

```powershell
queuectl --help
```

---

## Initial Config & Status

```powershell
queuectl config show
queuectl status
```

---

## Enqueueing Jobs

```powershell
queuectl enqueue '{\"command\": \"echo Hello from QueueCTL\"}'
queuectl enqueue '{\"command\": \"echo High priority task\", \"priority\": 10}'
queuectl enqueue '{\"command\": \"timeout /t 2\", \"timeout_seconds\": 5}'
queuectl enqueue '{\"command\": \"exit 1\", \"max_retries\": 2}'

# Create demo_job.json without BOM
[System.IO.File]::WriteAllText("demo_job.json", '{"command": "echo Loaded from file", "priority": 5}', (New-Object System.Text.UTF8Encoding $false))
queuectl enqueue --file demo_job.json

queuectl list --state pending
```

---

## Worker Process Management

```powershell
queuectl worker start --count 2
Start-Sleep -Seconds 1
queuectl status
Start-Sleep -Seconds 5
queuectl status
queuectl worker stop
```

---

## Checking Retry Behaviour

```powershell
queuectl status
```

---

## Dead Letter Queue Operations

```powershell
queuectl dlq list
queuectl dlq retry <job-id>
queuectl list --state pending
```

---

## Configuration Management

```powershell
queuectl config show
queuectl config set max-retries 5
queuectl config set backoff-base 3
queuectl config set job-timeout-seconds 30
queuectl config show
```

---

## Priority Queue Demonstration

```powershell
queuectl enqueue '{\"command\": \"echo Low priority\", \"priority\": 1}'
queuectl enqueue '{\"command\": \"echo High priority\", \"priority\": 100}'
queuectl enqueue '{\"command\": \"echo Medium priority\", \"priority\": 50}'

queuectl list --state pending

queuectl worker start --count 1
Start-Sleep -Seconds 3
queuectl status
```

---

## Scheduling & Timeouts

```powershell
# Enqueue a job scheduled 30 seconds in the future
$futureTime = (Get-Date).AddSeconds(30).ToUniversalTime().ToString("yyyy-MM-ddTHH:mm:ss.fffZ")
queuectl enqueue ('{"command": "echo Scheduled job", "run_at": "' + $futureTime + '"}')

queuectl list

queuectl enqueue '{\"command\": \"timeout /t 10\", \"timeout_seconds\": 2}'

queuectl worker start --count 1
Start-Sleep -Seconds 5
queuectl status
```

---

## Metrics & Dashboard

```powershell
queuectl status

queuectl dashboard --host 127.0.0.1 --port 8000

Start-Job -ScriptBlock { queuectl dashboard --host 127.0.0.1 --port 8000 }
Start-Sleep -Seconds 2
Invoke-WebRequest -Uri http://127.0.0.1:8000 -UseBasicParsing
Get-Job | Stop-Job; Get-Job | Remove-Job
```

---

## Testing & Coverage

```powershell
pytest tests/ -v
pytest tests/ --cov=queuectl --cov-report=term-missing
```

---

## Project Structure

```powershell
tree /F src\queuectl
```

---

## Final Demo Flow

```powershell
queuectl config show
queuectl enqueue '{\"command\": \"echo Final demo job\"}'
queuectl list
queuectl worker start --count 1
Start-Sleep -Seconds 3
queuectl status
queuectl worker stop

tree /F

start https://github.com/AshishBabu09/FLAM-QUEUECTL
```

---

## Quick 5-Minute Demo Flow

```powershell
queuectl --help
queuectl status

queuectl enqueue '{\"command\": \"echo Success\"}'
queuectl enqueue '{\"command\": \"echo Priority\", \"priority\": 10}'
queuectl enqueue '{\"command\": \"exit 1\", \"max_retries\": 1}'

queuectl worker start --count 1
Start-Sleep -Seconds 5

queuectl status
queuectl dlq list

queuectl dashboard --port 8000
```