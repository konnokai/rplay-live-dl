"""Shared small marker files for coordination between main and recorder containers."""

from __future__ import annotations

import hashlib
import time
from datetime import datetime
from pathlib import Path

from core.recording_metadata import utc_timestamp

__all__ = [
    "stream_key",
    "marker_path",
    "set_marker",
    "clear_marker",
    "has_marker",
]


def stream_key(creator_oid: str, stream_started_at: datetime) -> str:
    return f"{creator_oid}:{utc_timestamp(stream_started_at)}"


def marker_path(state_dir: str, kind: str, key: str) -> Path:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()[:40]
    return Path(state_dir) / f"recorder-{kind}" / digest


def set_marker(state_dir: str, kind: str, key: str) -> None:
    path = marker_path(state_dir, kind, key)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("1", encoding="utf-8")


def clear_marker(state_dir: str, kind: str, key: str) -> None:
    try:
        marker_path(state_dir, kind, key).unlink(missing_ok=True)
    except OSError:
        pass


def has_marker(
    state_dir: str,
    kind: str,
    key: str,
    *,
    max_age_seconds: float | None = None,
) -> bool:
    path = marker_path(state_dir, kind, key)
    try:
        stat = path.stat()
    except OSError:
        return False
    if (
        max_age_seconds is not None
        and time.time() - stat.st_mtime > max_age_seconds
    ):
        return False
    return True
