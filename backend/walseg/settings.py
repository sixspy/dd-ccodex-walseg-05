"""运行时路径与环境变量。"""

from __future__ import annotations

import os
from pathlib import Path


def repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def db_path() -> Path:
    raw = os.environ.get("WALSEG_DB", "data/walseg.sqlite")
    path = Path(raw)
    if not path.is_absolute():
        path = repo_root() / path
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def fixtures_dir() -> Path:
    raw = os.environ.get("WALSEG_FIXTURES", "fixtures")
    path = Path(raw)
    if not path.is_absolute():
        path = repo_root() / path
    return path


def _positive_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return value if value > 0 else default


def max_upload_bytes() -> int:
    """单次投喂的硬上限，保证解码期内存为 O(payload) 且有界。"""
    return _positive_int("WALSEG_MAX_UPLOAD_BYTES", 8 * 1024 * 1024)


def ingest_mem_budget_bytes() -> int:
    """压测预算：单次投喂允许的进程内存尖峰（RSS 口径）。"""
    return _positive_int("WALSEG_INGEST_MEM_BUDGET_BYTES", 64 * 1024 * 1024)


SESSION_COOKIE = "walseg_session"
SESSION_TTL_SECONDS = 8 * 3600
