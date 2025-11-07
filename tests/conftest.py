from __future__ import annotations

import os
from pathlib import Path

import pytest

from queuectl.service import JobQueueService
from queuectl.storage import Storage


@pytest.fixture()
def storage(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Storage:
    db_path = tmp_path / "queue.db"
    monkeypatch.setenv("QUEUECTL_DB_PATH", str(db_path))
    return Storage(db_path)


@pytest.fixture()
def service(storage: Storage) -> JobQueueService:
    return JobQueueService(storage)
