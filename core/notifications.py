"""Best-effort Discord delivery; no network I/O on the recording control thread."""

import hashlib
import logging
import math
import re
import time
from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime
from queue import Empty, Full, Queue
from threading import Event, Lock, RLock, Thread
from typing import Iterable, Optional

import requests

from core.constants import RPLAY_PROFILE_PHOTO_BASE_URL, RPLAY_SITE_URL
from core.logger import redact_sensitive_text
from core.notification_store import NotificationStore
from models.notification import Notification, NotificationKind


@dataclass(frozen=True)
class _CardCopy:
    title: str
    color: int
    description: str = ""
    action: str = ""


_CARD_COPY = {
    NotificationKind.LIVE: _CardCopy("Live now", 0xE11D48),
    NotificationKind.OFFLINE: _CardCopy(
        "Stream ended",
        0x64748B,
        description="Recording finalization may still be in progress.",
    ),
    NotificationKind.BLOCKED: _CardCopy(
        "Stream access restricted",
        0xF59E0B,
        action="Check subscription or viewing permissions. No automatic retry for this stream.",
    ),
    NotificationKind.AUTH_FAILED: _CardCopy(
        "🔑 Authentication failed",
        0xEF4444,
        action="Update `REFRESH_TOKEN`, check `USER_OID`, and restart with the updated settings.",
    ),
    NotificationKind.BROWSER_CHECK: _CardCopy(
        "Live detection blocked",
        0xF97316,
        description="RPlay's browser pass is missing or expired.",
        action="Automatic detection resumes once the pass provider updates it. "
        "Record manually with `scripts/record_m3u8.sh` in the meantime.",
    ),
    NotificationKind.DOWNLOAD_FAILED: _CardCopy(
        "Recording retries delayed",
        0x3B82F6,
        action="Retrying automatically while live. Check logs if failures continue.",
    ),
    NotificationKind.MERGE_FAILED: _CardCopy(
        "Recording merge incomplete",
        0xA855F7,
        description="Available raw fragments are kept.",
        action=(
            "Check logs and fix the cause; restart retries local/staging "
            "fragments, archive leftovers need manual recovery."
        ),
    ),
    NotificationKind.MERGE_COMPLETED: _CardCopy(
        "Merge complete", 0x14B8A6, description="Recording saved as MP4."
    ),
    NotificationKind.DISK_WARNING: _CardCopy(
        "Disk space low", 0xEAB308, action="Free up space soon."
    ),
    NotificationKind.DISK_CRITICAL: _CardCopy(
        "Disk space critically low",
        0xDC2626,
        action="Free up space now. Recordings are not stopped automatically; writes may fail.",
    ),
}
# Short context lines for Notification.detail. Cards never show raw error text.
INSUFFICIENT_SPACE_DETAIL = "Not enough free disk space to merge."
INSUFFICIENT_RECORDING_SPACE_DETAIL = "Not enough free disk space to start recording."
STARTUP_RECOVERY_DETAIL = "Found during startup recovery."
RECOVERED_DETAIL = "Recovered from an interrupted recording."
STARTUP_AUTH_DETAIL = "Detected at startup. Monitoring did not start."

_DISK_THRESHOLD_LABELS = {
    NotificationKind.DISK_WARNING: "⚠️ Warning level",
    NotificationKind.DISK_CRITICAL: "🚨 Critical level",
}
_STREAM_LINK_KINDS = frozenset({NotificationKind.LIVE, NotificationKind.BLOCKED})


def _safe_embed_value(text: str, limit: int) -> str:
    text = redact_sensitive_text(text)
    text = re.sub(r"https?://[^\s]+", "[URL REDACTED]", text, flags=re.IGNORECASE)
    text = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", "", text)
    # Creator names and stream titles are data, not Markdown or mention markup.
    text = re.sub(r"([\\`*_~|<>\[\]])", lambda match: "\\" + match.group(0), text)
    text = text.replace("@", "@​").strip()
    encoded = text.encode("utf-16-le", errors="replace")
    if len(encoded) <= limit * 2:
        return text
    return (
        encoded[: (limit - 1) * 2].decode("utf-16-le", errors="ignore").rstrip("\\")
        + "…"
    )


def _stream_started_value(value: str) -> str:
    try:
        started = datetime.fromisoformat(value)
        if started.tzinfo is not None:
            return f"<t:{int(started.timestamp())}:f>"
    except (ValueError, OverflowError, OSError):
        pass
    return _safe_embed_value(value, 128)


def _gib(value: int) -> str:
    return f"{value / 1024**3:,.2f} GiB"


def _disk_fields(event: Notification) -> list:
    label = _DISK_THRESHOLD_LABELS.get(event.kind)
    if label is None:
        return []
    fields = []
    if event.free_bytes is not None:
        fields.append(
            {
                "name": "💾 Free space",
                "value": f"**{_gib(event.free_bytes)}**",
                "inline": False,
            }
        )
    threshold = (
        event.warning_bytes
        if event.kind == NotificationKind.DISK_WARNING
        else event.critical_bytes
    )
    if threshold is not None:
        fields.append({"name": label, "value": _gib(threshold), "inline": False})
    return fields


def format_discord_message(event: Notification) -> dict:
    """One rich embed per event; copy and layout can change without touching delivery."""
    card_copy = _CARD_COPY[event.kind]
    fields = []
    if event.kind == NotificationKind.LIVE:
        started = _stream_started_value(event.started_at)
        if started:
            fields.append({"name": "🕒 Started", "value": started, "inline": True})
    fields.extend(_disk_fields(event))
    if event.kind == NotificationKind.MERGE_COMPLETED and event.output_file:
        fields.append(
            {
                "name": "File",
                "value": _safe_embed_value(event.output_file, 1024),
                "inline": False,
            }
        )

    # Context first (what happened), then the fixed status and next step.
    guidance = " ".join(
        text
        for text in (
            _safe_embed_value(event.detail, 256),
            card_copy.description,
            card_copy.action,
        )
        if text
    ).replace(". ", ".\n")
    stream_title = _safe_embed_value(event.title, 1024)
    description = "\n\n".join(
        text
        for text in (
            f"**🎬 Stream title**\n**{stream_title}**" if stream_title else "",
            guidance,
        )
        if text
    )

    embed: dict = {"title": card_copy.title, "color": card_copy.color}
    if description:
        embed["description"] = description
    if fields:
        embed["fields"] = fields
    creator = _safe_embed_value(event.creator, 256)
    if creator:
        embed["author"] = {"name": creator}
    # Observed public creator routes only; never accept arbitrary or signed URLs.
    if re.fullmatch(r"[0-9a-fA-F]{24}", event.creator_oid):
        creator_oid = event.creator_oid.lower()
        avatar_url = (
            f"{RPLAY_PROFILE_PHOTO_BASE_URL}/{creator_oid}-small/"
            "cdn-cgi/image/width=128,height=128,fit=cover,quality=90,format=auto"
        )
        embed["thumbnail"] = {"url": avatar_url}
        if creator:
            embed["author"]["icon_url"] = avatar_url
        if event.kind in _STREAM_LINK_KINDS:
            embed["url"] = f"{RPLAY_SITE_URL}/live/{creator_oid}"
    # Do not set SUPPRESS_EMBEDS (4): it would hide these cards.
    # Bounded fields above keep even worst-case cards well below 6000 characters.
    return {"embeds": [embed], "allowed_mentions": {"parse": []}}


class DiscordNotifier:
    def __init__(
        self,
        url: str = "",
        *,
        events: Iterable[str] = NotificationKind,
        logger: Optional[logging.Logger] = None,
        queue_size: int = 100,
        store: Optional[NotificationStore] = None,
        destination: str = "default",
        write_only: bool = False,
    ) -> None:
        """An empty URL or event selection gives a disabled notifier that never sends."""
        self._url = url
        self._destination = destination
        self._write_only = write_only and store is not None
        selected = set(events)
        self._events = frozenset(kind for kind in NotificationKind if kind in selected)
        self.logger = logger or logging.getLogger("Notifications")
        self._queue: Queue = Queue(maxsize=queue_size)
        self._queue_size = queue_size
        self._lock = Lock()
        self._recent: OrderedDict = OrderedDict()
        self._stop = Event()
        self._disabled = Event()
        self._wake = Event()
        self._store = store
        self._closing = False
        self._overflow_warning_at = float("-inf")
        self._store_overflow_warning_at = 0.0
        self._next_request_at = 0.0
        self._thread: Optional[Thread] = None
        if url and self._events and not self._write_only:
            self._start_worker()

    def _start_worker(self) -> None:
        if self._thread is None and self._url and self._events:
            self._thread = Thread(
                target=self._worker, name="discord-notifications", daemon=True
            )
            self._thread.start()

    def accepts(self, kind: NotificationKind) -> bool:
        """Whether this kind can be delivered at all, ignoring queue capacity."""
        if kind not in self._events:
            return False
        if self._write_only:
            return self._store is not None
        return self._thread is not None and not self._disabled.is_set()

    def notify(
        self, event: Notification, *, key: str = "", cooldown: float = 3600
    ) -> bool:
        """Queue one event. Never raises, so recording paths can call it directly.

        With a SQLite store, a duplicate within the cooldown returns True too:
        the event is already pending or delivered, so callers treat it as handled.
        """
        if not self.accepts(event.kind):
            return False
        try:
            if self._store is not None:
                return self._enqueue_persistent(event, key, cooldown)
            return self._enqueue(event, key, cooldown)
        except Exception:
            self.logger.warning("Could not queue Discord notification; message dropped")
            return False

    def _enqueue_persistent(
        self, event: Notification, key: str, cooldown: float
    ) -> bool:
        payload = format_discord_message(event)
        try:
            with self._lock:
                if self._closing:
                    return False
                now = time.time()
                outcome = self._store.enqueue(
                    str(event.kind),
                    key,
                    payload,
                    destination=self._destination,
                    cooldown=cooldown,
                    max_pending=self._queue_size,
                    now=now,
                )
                if outcome == "duplicate":
                    return True
                if outcome == "full":
                    if now - self._store_overflow_warning_at >= 60:
                        self.logger.warning(
                            "Discord queue full; dropping notifications without blocking recording"
                        )
                        self._store_overflow_warning_at = now
                    return False
        except Exception:
            self.logger.warning(
                "Notification store write failed; using in-memory queue"
            )
            if self._write_only:
                # Recorder worker normally only writes the outbox; if the DB
                # fails at runtime, deliver this event itself instead of losing it.
                self._write_only = False
                self._start_worker()
            return self._enqueue(event, key, cooldown)
        self._wake.set()
        return True

    def _enqueue(self, event: Notification, key: str, cooldown: float) -> bool:
        with self._lock:
            if self._closing:
                return False
            now = time.monotonic()
            identity = (event.kind, key)
            if (
                cooldown > 0
                and now - self._recent.get(identity, float("-inf")) < cooldown
            ):
                return False
            payload = format_discord_message(event)
            try:
                self._queue.put_nowait(payload)
            except Full:
                if now - self._overflow_warning_at >= 60:
                    self.logger.warning(
                        "Discord queue full; dropping notifications without blocking recording"
                    )
                    self._overflow_warning_at = now
                return False
            if cooldown > 0:
                self._recent[identity] = now
                self._recent.move_to_end(identity)
                if len(self._recent) > 1024:
                    self._recent.popitem(last=False)
            return True

    def forget_dedup(self, kind: NotificationKind, key: str) -> None:
        """Allow a stream key to notify again after its end is confirmed."""
        try:
            if self._store is not None:
                self._store.forget_dedup(
                    str(kind), key, destination=self._destination
                )
            else:
                self._recent.pop((kind, key), None)
        except Exception:
            self.logger.warning("Could not clear notification dedup state")

    def close(self, timeout: float = 5) -> None:
        with self._lock:
            self._closing = True
        if self._thread is not None:
            self._thread.join(timeout=timeout)
            if self._thread.is_alive():
                self._stop.set()
                # Give an in-flight delivery a moment to mark its row before
                # main closes the SQLite connection.
                self._thread.join(timeout=2)
                if self._thread.is_alive():
                    if self._store is not None:
                        self.logger.warning(
                            "Discord shutdown deadline reached; pending notifications kept for next start"
                        )
                    else:
                        self.logger.warning(
                            "Discord shutdown deadline reached; pending notifications may be lost"
                        )

    def _worker(self) -> None:
        with requests.Session() as session:
            if self._store is not None:
                self._worker_persistent(session)
                return
            while not self._stop.is_set():
                try:
                    payload = self._queue.get(timeout=0.1)
                except Empty:
                    if self._closing:
                        return
                    continue
                try:
                    if not self._disabled.is_set():
                        self._deliver(session, payload)
                except Exception:
                    # Never log exception text: requests exceptions can contain the URL token.
                    self.logger.warning(
                        "Discord delivery failed unexpectedly; message dropped"
                    )
                finally:
                    self._queue.task_done()

    def _worker_persistent(self, session: requests.Session) -> None:
        allowed_kinds = tuple(str(kind) for kind in self._events)
        pending_mark_id: Optional[int] = None
        mark_retry_at = 0.0
        store_error_wait = 1.0
        last_store_warning = float("-inf")
        while not self._stop.is_set() or pending_mark_id is not None:
            now_mono = time.monotonic()
            # Drain the in-memory fallback queue even while a DB mark is retrying,
            # so a stuck SQLite update cannot block fallback notifications.
            try:
                payload = self._queue.get_nowait()
            except Empty:
                payload = None
            if payload is not None:
                try:
                    if not self._disabled.is_set():
                        self._deliver_result(session, payload)
                except Exception:
                    # Never log exception text: requests exceptions can contain the URL token.
                    self.logger.warning(
                        "Discord delivery failed unexpectedly; message dropped"
                    )
                finally:
                    self._queue.task_done()
                continue
            if pending_mark_id is not None:
                # Delivery succeeded; never resend just because recording the
                # sent state failed. Retry the DB update with a pause instead.
                try:
                    self._store.mark_sent(pending_mark_id)
                    pending_mark_id = None
                    mark_retry_at = 0.0
                    continue
                except Exception:
                    if self._stop.is_set():
                        return
                    if now_mono >= mark_retry_at:
                        self.logger.warning(
                            "Notification store update failed; will retry without resending"
                        )
                        mark_retry_at = now_mono + 1.0
                    self._stop.wait(0.2)
                    continue
            if self._stop.is_set():
                return
            if self._disabled.is_set():
                if self._closing:
                    return
                self._stop.wait(0.1)
                continue
            try:
                row = self._store.next_pending(
                    allowed_kinds, destination=self._destination
                )
                store_error_wait = 1.0
            except Exception:
                if self._closing:
                    return
                if now_mono >= last_store_warning + 60:
                    self.logger.warning("Notification store read failed; retrying")
                    last_store_warning = now_mono
                self._stop.wait(store_error_wait)
                store_error_wait = min(30.0, store_error_wait * 2)
                continue
            if row is None:
                if self._closing:
                    return
                self._wake.wait(0.1)
                self._wake.clear()
                continue
            notification_id, payload, attempts = row
            try:
                outcome = self._deliver_result(session, payload)
            except Exception:
                # Never log exception text: requests exceptions can contain the URL token.
                self.logger.warning(
                    "Discord delivery failed unexpectedly; message dropped"
                )
                outcome = "transient"
            if outcome == "sent":
                pending_mark_id = notification_id
                continue
            if outcome in ("disabled", "cancelled"):
                # Webhook unavailable or shutdown: keep the row pending for next start.
                continue
            if outcome == "rejected":
                try:
                    self._store.mark_failed(notification_id, "rejected")
                except Exception:
                    self.logger.warning("Notification store update failed")
                    self._stop.wait(1.0)
                continue
            delay = min(
                NOTIFICATION_RETRY_MAX_SECONDS,
                NOTIFICATION_RETRY_BASE_SECONDS * (2 ** min(attempts, 6)),
            )
            try:
                self._store.mark_retry(
                    notification_id,
                    "transient",
                    next_attempt_at=time.time() + delay,
                )
            except Exception:
                self.logger.warning("Notification store update failed")
                self._stop.wait(1.0)

    @staticmethod
    def _seconds(value, default: float = 5) -> float:
        try:
            seconds = float(value)
            return seconds if math.isfinite(seconds) and seconds >= 0 else default
        except (TypeError, ValueError):
            return default

    def _deliver(self, session: requests.Session, payload: dict) -> bool:
        return self._deliver_result(session, payload) == "sent"

    def _deliver_result(self, session: requests.Session, payload: dict) -> str:
        """Return sent, transient, rejected, disabled, or cancelled."""
        for attempt in range(3):
            delay = max(0, self._next_request_at - time.monotonic())
            if self._stop.wait(delay):
                return "cancelled"
            try:
                with session.post(
                    self._url,
                    params={"wait": "true"},
                    json=payload,
                    timeout=(3.05, 7),
                    allow_redirects=False,
                ) as response:
                    status = response.status_code
                    if response.headers.get("X-RateLimit-Remaining") == "0":
                        self._next_request_at = time.monotonic() + self._seconds(
                            response.headers.get("X-RateLimit-Reset-After")
                        )
                    if 200 <= status < 300:
                        return "sent"
                    if status in {401, 403, 404}:
                        self._disabled.set()
                        self.logger.warning(
                            "Discord webhook unavailable (HTTP %s); disabled until restart",
                            status,
                        )
                        return "disabled"
                    if status == 429:
                        retry_after = response.headers.get("Retry-After")
                        try:
                            body = response.json()
                            if isinstance(body, dict):
                                retry_after = body.get("retry_after", retry_after)
                        except ValueError:
                            pass
                        self._next_request_at = max(
                            self._next_request_at,
                            time.monotonic() + self._seconds(retry_after),
                        )
                        continue
                    if status < 500:
                        self.logger.warning(
                            "Discord message rejected (HTTP %s); not retrying", status
                        )
                        return "rejected"
            except requests.RequestException:
                pass
            self._next_request_at = max(
                self._next_request_at, time.monotonic() + 2**attempt
            )
        self.logger.warning(
            "Discord delivery exhausted three attempts; will retry later"
        )
        return "transient"


NOTIFICATION_RETRY_BASE_SECONDS = 60
NOTIFICATION_RETRY_MAX_SECONDS = 3600


def _webhook_destination(prefix: str, url: str) -> str:
    match = re.search(r"/api/webhooks/(\d+)", url)
    suffix = match.group(1) if match else hashlib.sha256(url.encode()).hexdigest()[:16]
    return f"{prefix}:{suffix}"


class DiscordNotifierRouter:
    """Route live/offline events to zero or more live webhooks and the rest to alerts."""

    def __init__(
        self,
        alert_url: str = "",
        live_urls: Iterable[str] = (),
        *,
        events: Iterable[str] = NotificationKind,
        logger: Optional[logging.Logger] = None,
        queue_size: int = 100,
        store: Optional[NotificationStore] = None,
        write_only: bool = False,
    ) -> None:
        requested = set(events)
        self._selected = {kind for kind in NotificationKind if kind in requested}
        self._alert_url = (alert_url or "").strip().rstrip("/")
        self._logger = logger
        self._queue_size = queue_size
        self._store = store
        self._write_only = write_only
        self._lock = RLock()
        self._live_urls: Optional[list[str]] = None
        self._stream: list[DiscordNotifier] = []
        self._alerts: Optional[DiscordNotifier] = None
        self._split = False
        self.update_live_webhooks(live_urls)

    @staticmethod
    def _normalize_urls(urls: Iterable[str]) -> list[str]:
        normalized: list[str] = []
        for url in urls:
            cleaned = (url or "").strip().rstrip("/")
            if cleaned and cleaned not in normalized:
                normalized.append(cleaned)
        return normalized

    def update_live_webhooks(self, urls: Iterable[str]) -> None:
        normalized = self._normalize_urls(urls)
        with self._lock:
            if normalized == self._live_urls:
                return
            old = list(self._stream)
            if self._alerts is not None:
                old.append(self._alerts)
            for notifier in old:
                notifier.close()
            stream_kinds = self._selected & {
                NotificationKind.LIVE,
                NotificationKind.OFFLINE,
            }
            self._live_urls = normalized
            if normalized:
                self._split = True
                self._stream = [
                    DiscordNotifier(
                        url,
                        events=stream_kinds,
                        logger=self._logger,
                        queue_size=self._queue_size,
                        store=self._store,
                        destination=_webhook_destination("live", url),
                        write_only=self._write_only,
                    )
                    for url in normalized
                ]
                self._alerts = DiscordNotifier(
                    self._alert_url,
                    events=self._selected - stream_kinds,
                    logger=self._logger,
                    queue_size=self._queue_size,
                    store=self._store,
                    destination="alerts",
                    write_only=self._write_only,
                )
            else:
                # No separate live webhook: keep the old single-webhook behavior.
                self._split = False
                self._stream = []
                self._alerts = DiscordNotifier(
                    self._alert_url,
                    events=self._selected,
                    logger=self._logger,
                    queue_size=self._queue_size,
                    store=self._store,
                    destination="alerts",
                    write_only=self._write_only,
                )

    def _targets(self, kind: NotificationKind) -> list[DiscordNotifier]:
        if self._split and kind in (
            NotificationKind.LIVE,
            NotificationKind.OFFLINE,
        ):
            return self._stream
        return [self._alerts] if self._alerts is not None else []

    def accepts(self, kind: NotificationKind) -> bool:
        with self._lock:
            return any(n.accepts(kind) for n in self._targets(kind))

    def notify(
        self, event: Notification, *, key: str = "", cooldown: float = 3600
    ) -> bool:
        with self._lock:
            results = [
                notifier.notify(event, key=key, cooldown=cooldown)
                for notifier in self._targets(event.kind)
                if notifier.accepts(event.kind)
            ]
        return any(results)

    def forget_dedup(self, kind: NotificationKind, key: str) -> None:
        with self._lock:
            for notifier in self._targets(kind):
                notifier.forget_dedup(kind, key)

    def close(self, timeout: float = 5) -> None:
        with self._lock:
            notifiers = list(self._stream)
            if self._alerts is not None:
                notifiers.append(self._alerts)
            for notifier in notifiers:
                notifier.close(timeout=timeout)
