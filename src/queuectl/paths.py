from __future__ import annotations

import os
from pathlib import Path

DEFAULT_DATA_DIR = Path.home() / ".queuectl"
DEFAULT_DB_NAME = "queue.db"
ENV_DB_PATH = "QUEUECTL_DB_PATH"


def ensure_data_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    return path


def get_data_dir() -> Path:
    custom = os.environ.get("QUEUECTL_DATA_DIR")
    if custom:
        return ensure_data_dir(Path(custom))
    return ensure_data_dir(DEFAULT_DATA_DIR)


def get_db_path() -> Path:
    env_path = os.environ.get(ENV_DB_PATH)
    if env_path:
        db_path = Path(env_path)
        db_path.parent.mkdir(parents=True, exist_ok=True)
        return db_path
    data_dir = get_data_dir()
    return data_dir / DEFAULT_DB_NAME
