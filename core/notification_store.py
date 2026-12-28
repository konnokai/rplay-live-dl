"""SQLite 儲存 Discord 通知：待送佇列、發送紀錄與去重。"""

from __future__ import annotations

import json
import sqlite3
import time
from pathlib import Path
from threading import Lock
from typing import Iterable, Optional, Tuple

__all__ = ["NotificationStore", "DEFAULT_PENDING_TTL_SECONDS"]

# 停機多天後不要再送出過期的「Live now」通知
DEFAULT_PENDING_TTL_SECONDS = 24 * 60 * 60

_SCHEMA_TABLE = """
CREATE TABLE IF NOT EXISTS notifications (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    destination TEXT NOT NULL DEFAULT 'default',
    kind TEXT NOT NULL,
    dedup_key TEXT NOT NULL DEFAULT '',
    payload TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'sent', 'failed')),
    created_at REAL NOT NULL,
    completed_at REAL,
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    next_attempt_at REAL NOT NULL DEFAULT 0,
    dedup_active INTEGER NOT NULL DEFAULT 1
);
"""
_SCHEMA_INDEXES = """
CREATE INDEX IF NOT EXISTS idx_notifications_pending
    ON notifications (destination, status, next_attempt_at, id);
CREATE INDEX IF NOT EXISTS idx_notifications_dedup
    ON notifications (destination, kind, dedup_key, status, completed_at);
"""
# 早期未提交版本建立的資料表缺少這些欄位；開啟時補上，不需要手動刪 DB。
_COLUMN_MIGRATIONS = {
    "destination": "ALTER TABLE notifications ADD COLUMN destination TEXT NOT NULL DEFAULT 'default'",
    "next_attempt_at": "ALTER TABLE notifications ADD COLUMN next_attempt_at REAL NOT NULL DEFAULT 0",
    "dedup_active": "ALTER TABLE notifications ADD COLUMN dedup_active INTEGER NOT NULL DEFAULT 1",
}


class NotificationStore:
    """One SQLite file for the notification outbox, history, and dedup state."""

    def __init__(
        self,
        path: str,
        *,
        pending_ttl_seconds: float = DEFAULT_PENDING_TTL_SECONDS,
    ) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.pending_ttl_seconds = pending_ttl_seconds
        self._lock = Lock()
        # Notifier 的工作執行緒和 monitor 的控制執行緒會共用同一個連線。
        self._conn = sqlite3.connect(
            str(self.path), check_same_thread=False, timeout=5.0
        )
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA_TABLE)
        columns = {
            row[1] for row in self._conn.execute("PRAGMA table_info(notifications)")
        }
        for column, statement in _COLUMN_MIGRATIONS.items():
            if column not in columns:
                self._conn.execute(statement)
        self._conn.executescript(_SCHEMA_INDEXES)
        self._conn.commit()

    def enqueue(
        self,
        kind: str,
        dedup_key: str,
        payload: dict,
        *,
        destination: str = "default",
        cooldown: float,
        max_pending: int,
        now: Optional[float] = None,
    ) -> str:
        """Insert a pending notification. Returns queued, duplicate, or full.

        A pending row blocks a duplicate until it is sent or fails. Sent rows
        block duplicates for ``cooldown`` seconds after delivery unless the
        dedup was forgotten after the stream ended; failed rows do not.
        """
        now = time.time() if now is None else now
        with self._lock:
            with self._conn:
                if cooldown > 0:
                    duplicate = self._conn.execute(
                        "SELECT 1 FROM notifications "
                        "WHERE destination = ? AND kind = ? AND dedup_key = ? "
                        "AND dedup_active = 1 AND ("
                        "status = 'pending' OR ("
                        "status = 'sent' AND COALESCE(completed_at, created_at) > ?"
                        ")) LIMIT 1",
                        (destination, kind, dedup_key, now - cooldown),
                    ).fetchone()
                    if duplicate is not None:
                        return "duplicate"
                pending = self._conn.execute(
                    "SELECT COUNT(*) FROM notifications "
                    "WHERE destination = ? AND status = 'pending'",
                    (destination,),
                ).fetchone()[0]
                if pending >= max_pending:
                    return "full"
                self._conn.execute(
                    "INSERT INTO notifications "
                    "(destination, kind, dedup_key, payload, status, created_at) "
                    "VALUES (?, ?, ?, ?, 'pending', ?)",
                    (
                        destination,
                        kind,
                        dedup_key,
                        json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                        now,
                    ),
                )
            return "queued"

    def next_pending(
        self,
        allowed_kinds: Optional[Iterable[str]] = None,
        *,
        destination: str = "default",
        now: Optional[float] = None,
    ) -> Optional[Tuple[int, dict, int]]:
        """Return the oldest runnable pending row as (id, payload, attempts)."""
        now = time.time() if now is None else now
        kinds = None if allowed_kinds is None else tuple(allowed_kinds)
        while True:
            with self._lock:
                with self._conn:
                    if self.pending_ttl_seconds > 0:
                        self._conn.execute(
                            "UPDATE notifications SET status = 'failed', "
                            "completed_at = ?, attempts = attempts + 1, "
                            "last_error = 'expired' "
                            "WHERE status = 'pending' AND created_at <= ?",
                            (now, now - self.pending_ttl_seconds),
                        )
                    if kinds is not None and not kinds:
                        return None
                    kind_filter = ""
                    params: list = [destination, now]
                    if kinds is not None:
                        placeholders = ",".join("?" for _ in kinds)
                        kind_filter = f" AND kind IN ({placeholders})"
                        params.extend(kinds)
                    row = self._conn.execute(
                        "SELECT id, payload, attempts FROM notifications "
                        "WHERE destination = ? AND status = 'pending' "
                        "AND next_attempt_at <= ?"
                        f"{kind_filter} ORDER BY id LIMIT 1",
                        params,
                    ).fetchone()
                    if row is None:
                        return None
                    try:
                        payload = json.loads(row[1])
                    except (TypeError, ValueError):
                        self._conn.execute(
                            "UPDATE notifications SET status = 'failed', "
                            "completed_at = ?, attempts = attempts + 1, "
                            "last_error = 'invalid_payload' WHERE id = ?",
                            (now, row[0]),
                        )
                        continue
            return row[0], payload, row[2]

    def forget_dedup(self, kind: str, dedup_key: str, *, destination: str) -> None:
        """Allow the same stream key to notify again after its end is confirmed."""
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE notifications SET dedup_active = 0 "
                    "WHERE destination = ? AND kind = ? AND dedup_key = ?",
                    (destination, kind, dedup_key),
                )

    def mark_sent(self, notification_id: int, now: Optional[float] = None) -> None:
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE notifications SET status = 'sent', completed_at = ?, "
                    "attempts = attempts + 1, last_error = '' WHERE id = ?",
                    (time.time() if now is None else now, notification_id),
                )

    def mark_retry(
        self,
        notification_id: int,
        error: str,
        *,
        next_attempt_at: float,
    ) -> None:
        """Keep a transient failure pending and make it runnable later."""
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE notifications SET attempts = attempts + 1, "
                    "last_error = ?, next_attempt_at = ? WHERE id = ?",
                    (error[:200], next_attempt_at, notification_id),
                )

    def mark_failed(
        self,
        notification_id: int,
        error: str,
        now: Optional[float] = None,
    ) -> None:
        with self._lock:
            with self._conn:
                self._conn.execute(
                    "UPDATE notifications SET status = 'failed', completed_at = ?, "
                    "attempts = attempts + 1, last_error = ? WHERE id = ?",
                    (time.time() if now is None else now, error[:200], notification_id),
                )

    def close(self) -> None:
        with self._lock:
            self._conn.close()
