"""SQLite notification outbox, history, persisted dedup, and webhook split tests."""

import json
import sqlite3
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from core.config import CreatorProfile
from core.live_stream_monitor import LiveStreamMonitor
from core.notification_store import NotificationStore
from core.recorder_state import has_marker, set_marker
from core.notifications import (
    DiscordNotifier,
    DiscordNotifierRouter,
    _webhook_destination,
    format_discord_message,
)
from models.notification import Notification, NotificationKind
from models.rplay import StreamState

URL = "https://discord.com/api/webhooks/123/test-token"
ALERT_URL = "https://discord.com/api/webhooks/123/alert-token"
LIVE_URL = "https://discord.com/api/webhooks/456/live-token"


@pytest.fixture
def store(tmp_path):
    s = NotificationStore(str(tmp_path / "state.sqlite3"))
    yield s
    s.close()


def _wait_until(predicate, timeout=3.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.02)
    return predicate()


def _rows(db_path):
    with sqlite3.connect(str(db_path)) as conn:
        return conn.execute(
            "SELECT kind, dedup_key, status, payload, attempts, last_error, next_attempt_at "
            "FROM notifications ORDER BY id"
        ).fetchall()


def test_enqueue_pending_sent_and_history(store, tmp_path):
    payload = {"content": "hello"}
    assert (
        store.enqueue("live", "c1:1", payload, cooldown=3600, max_pending=10, now=100)
        == "queued"
    )
    row = store.next_pending(now=100)
    assert row is not None
    notification_id, stored_payload, attempts = row
    assert stored_payload == payload
    assert attempts == 0
    store.mark_sent(notification_id, now=105)

    rows = _rows(tmp_path / "state.sqlite3")
    assert len(rows) == 1
    assert rows[0][0:3] == ("live", "c1:1", "sent")
    assert json.loads(rows[0][3]) == payload
    assert rows[0][4] == 1
    assert rows[0][5] == ""
    assert store.next_pending() is None


def test_pending_blocks_duplicate_and_sent_blocks_for_cooldown(store):
    payload = {"content": "x"}
    assert (
        store.enqueue("live", "k", payload, cooldown=60, max_pending=10, now=100)
        == "queued"
    )
    assert (
        store.enqueue("live", "k", payload, cooldown=60, max_pending=10, now=120)
        == "duplicate"
    )
    row_id, _, _ = store.next_pending(now=100)
    store.mark_sent(row_id, now=130)
    assert (
        store.enqueue("live", "k", payload, cooldown=60, max_pending=10, now=150)
        == "duplicate"
    )
    assert (
        store.enqueue("live", "k", payload, cooldown=60, max_pending=10, now=191)
        == "queued"
    )


def test_failed_row_does_not_block_retry(store):
    payload = {"content": "x"}
    assert (
        store.enqueue("merge_failed", "k", payload, cooldown=3600, max_pending=10)
        == "queued"
    )
    row_id, _, _ = store.next_pending()
    store.mark_failed(row_id, "rejected", now=100)
    assert (
        store.enqueue("merge_failed", "k", payload, cooldown=3600, max_pending=10)
        == "queued"
    )


def test_duplicate_identity_includes_kind_key_and_cooldown_zero(store):
    payload = {"content": "x"}
    assert (
        store.enqueue("live", "k", payload, cooldown=3600, max_pending=10)
        == "queued"
    )
    assert (
        store.enqueue("offline", "k", payload, cooldown=3600, max_pending=10)
        == "queued"
    )
    assert (
        store.enqueue("live", "other", payload, cooldown=3600, max_pending=10)
        == "queued"
    )
    assert (
        store.enqueue("live", "no-dedup", payload, cooldown=0, max_pending=10)
        == "queued"
    )
    assert (
        store.enqueue("live", "no-dedup", payload, cooldown=0, max_pending=10)
        == "queued"
    )


def test_full_pending_queue_rejects_without_recording_dedup(store):
    payload = {"content": "x"}
    assert (
        store.enqueue("live", "one", payload, cooldown=3600, max_pending=1)
        == "queued"
    )
    assert (
        store.enqueue("live", "two", payload, cooldown=3600, max_pending=1) == "full"
    )
    row_id, _, _ = store.next_pending()
    store.mark_sent(row_id)
    assert (
        store.enqueue("live", "two", payload, cooldown=3600, max_pending=1)
        == "queued"
    )


def test_corrupt_payload_is_marked_failed_and_skipped(store, tmp_path):
    store._conn.execute(
        "INSERT INTO notifications (kind, dedup_key, payload, status, created_at) "
        "VALUES ('live', 'k', 'not-json', 'pending', ?)",
        (time.time(),),
    )
    store._conn.commit()
    assert store.next_pending() is None
    rows = _rows(tmp_path / "state.sqlite3")
    assert rows[0][2] == "failed"
    assert rows[0][5] == "invalid_payload"


def test_transient_failure_stays_pending_until_retry_time(store):
    store.enqueue("live", "k", {"content": "x"}, cooldown=3600, max_pending=10, now=100)
    row_id, _, _ = store.next_pending(now=100)
    store.mark_retry(row_id, "transient", next_attempt_at=160)
    assert store.next_pending(now=159) is None
    row = store.next_pending(now=160)
    assert row is not None
    assert row[0] == row_id
    assert row[2] == 1


def test_expired_pending_row_is_marked_failed(tmp_path):
    store = NotificationStore(str(tmp_path / "state.sqlite3"), pending_ttl_seconds=10)
    try:
        store.enqueue(
            "live", "k", {"content": "x"}, cooldown=3600, max_pending=10, now=100
        )
        assert store.next_pending(now=111) is None
        rows = _rows(tmp_path / "state.sqlite3")
        assert rows[0][2] == "failed"
        assert rows[0][5] == "expired"
    finally:
        store.close()


def test_allowed_kinds_filters_pending_rows(store):
    store.enqueue("live", "a", {"content": "live"}, cooldown=0, max_pending=10)
    store.enqueue("blocked", "b", {"content": "blocked"}, cooldown=0, max_pending=10)
    assert store.next_pending(["blocked"])[1] == {"content": "blocked"}
    assert store.next_pending(["live"])[1] == {"content": "live"}
    assert store.next_pending([]) is None


def test_notifier_restart_keeps_dedup_and_history(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )

    store1 = NotificationStore(str(db_path))
    notifier1 = DiscordNotifier(URL, events=["live"], store=store1)
    try:
        event = Notification(
            "live", creator="Creator", started_at="2026-01-01T00:00:00+00:00"
        )
        assert notifier1.notify(
            event, key="c1:2026-01-01T00:00:00+00:00", cooldown=3600
        )
        assert _wait_until(lambda: len(delivered) == 1)
    finally:
        notifier1.close()
        store1.close()

    store2 = NotificationStore(str(db_path))
    notifier2 = DiscordNotifier(URL, events=["live"], store=store2)
    try:
        assert notifier2.notify(
            event, key="c1:2026-01-01T00:00:00+00:00", cooldown=3600
        )
        time.sleep(0.2)
        assert len(delivered) == 1
        assert len(_rows(db_path)) == 1
        assert _rows(db_path)[0][2] == "sent"
    finally:
        notifier2.close()
        store2.close()


def test_pending_row_is_sent_on_next_start(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store1 = NotificationStore(str(db_path))
    payload = format_discord_message(Notification("disk_critical", free_bytes=3))
    store1.enqueue("disk_critical", "disk", payload, cooldown=60, max_pending=10)
    store1.close()

    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    store2 = NotificationStore(str(db_path))
    notifier2 = DiscordNotifier(URL, events=["disk_critical"], store=store2)
    try:
        assert _wait_until(lambda: len(delivered) == 1)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
        assert delivered[0] == payload
    finally:
        notifier2.close()
        store2.close()


def test_disabled_webhook_leaves_row_pending_for_next_start(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store1 = NotificationStore(str(db_path))

    def unavailable(self, session, payload):
        self._disabled.set()
        return "disabled"

    monkeypatch.setattr(DiscordNotifier, "_deliver_result", unavailable)
    notifier1 = DiscordNotifier(URL, events=["live"], store=store1)
    try:
        assert notifier1.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: notifier1._disabled.is_set())
        assert store1._conn.execute("SELECT status FROM notifications").fetchone()[0] == "pending"
    finally:
        notifier1.close()
        store1.close()

    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    store2 = NotificationStore(str(db_path))
    notifier2 = DiscordNotifier(URL, events=["live"], store=store2)
    try:
        assert _wait_until(lambda: len(delivered) == 1)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
    finally:
        notifier2.close()
        store2.close()


def test_rejected_delivery_is_recorded_as_failed(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    monkeypatch.setattr(
        DiscordNotifier, "_deliver_result", lambda self, session, payload: "rejected"
    )
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "failed")
        row = _rows(db_path)[0]
        assert row[4] == 1
        assert row[5] == "rejected"
    finally:
        notifier.close()
        store.close()


def test_transient_delivery_retries_later_without_duplicate(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    delivered = []
    outcomes = iter(["transient", "sent"])

    def deliver(self, session, payload):
        delivered.append(payload)
        return next(outcomes)

    monkeypatch.setattr(DiscordNotifier, "_deliver_result", deliver)
    monkeypatch.setattr("core.notifications.NOTIFICATION_RETRY_BASE_SECONDS", 0.05)
    monkeypatch.setattr("core.notifications.NOTIFICATION_RETRY_MAX_SECONDS", 0.05)
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 2)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
        assert len(_rows(db_path)) == 1
        row = _rows(db_path)[0]
        assert row[4] == 2
    finally:
        notifier.close()
        store.close()


def test_mark_sent_failure_does_not_resend_notification(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    deliveries = []

    def deliver(self, session, payload):
        deliveries.append(payload)
        return "sent"

    original_mark_sent = store.mark_sent
    mark_calls = {"n": 0}

    def flaky_mark_sent(notification_id, now=None):
        mark_calls["n"] += 1
        if mark_calls["n"] <= 2:
            raise sqlite3.OperationalError("attempt to write a readonly database")
        return original_mark_sent(notification_id, now)

    monkeypatch.setattr(DiscordNotifier, "_deliver_result", deliver)
    monkeypatch.setattr(store, "mark_sent", flaky_mark_sent)
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: mark_calls["n"] >= 3)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
        assert len(deliveries) == 1
    finally:
        notifier.close()
        store.close()


def test_shutdown_after_delivery_still_marks_sent(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    entered = []

    def delayed_sent(self, session, payload):
        entered.append(payload)
        self._stop.wait(1.0)
        return "sent"

    monkeypatch.setattr(DiscordNotifier, "_deliver_result", delayed_sent)
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: len(entered) == 1)
        notifier.close(timeout=0)
        assert _rows(db_path)[0][2] == "sent"
    finally:
        notifier.close()
        store.close()


def test_db_write_failure_falls_back_to_memory_queue(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    monkeypatch.setattr(
        store, "enqueue", lambda *a, **k: (_ for _ in ()).throw(sqlite3.OperationalError("readonly"))
    )
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 1)
    finally:
        notifier.close()
        store.close()


def test_monitor_restart_does_not_resend_live_notification(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    db_path = tmp_path / "state.sqlite3"
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    stream = SimpleNamespace(
        creator_oid="c",
        stream_state=StreamState.LIVE,
        title="First",
        stream_start_time=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )

    store1 = NotificationStore(str(db_path))
    notifier1 = DiscordNotifier(URL, events=["live"], store=store1)
    monitor1 = LiveStreamMonitor(api_client=Mock(), notifier=notifier1)
    monitor1.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    monkeypatch.setattr(monitor1, "_process_live_stream", Mock())
    try:
        monitor1._process_live_streams([stream])
        assert _wait_until(lambda: len(delivered) == 1)
    finally:
        monitor1.shutdown()
        notifier1.close()
        store1.close()

    store2 = NotificationStore(str(db_path))
    notifier2 = DiscordNotifier(URL, events=["live"], store=store2)
    monitor2 = LiveStreamMonitor(api_client=Mock(), notifier=notifier2)
    monitor2.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    monkeypatch.setattr(monitor2, "_process_live_stream", Mock())
    try:
        monitor2._process_live_streams([stream])
        time.sleep(0.2)
        assert len(delivered) == 1
    finally:
        monitor2.shutdown()
        notifier2.close()
        store2.close()


def test_disk_alert_uses_persisted_dedup_only_on_first_check(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "core.live_stream_monitor.read_config", Mock(side_effect=RuntimeError("stop"))
    )
    notifier = Mock()
    notifier.notify.return_value = True
    notifier.accepts.return_value = True
    monitor = LiveStreamMonitor(api_client=Mock(), notifier=notifier)
    alert = SimpleNamespace(level="warning", free_bytes=1)
    monkeypatch.setattr(monitor.disk_monitor, "check", lambda *a, **k: alert)
    try:
        monitor._run_poll_cycle()
        monitor._run_poll_cycle()
    finally:
        monitor.shutdown()
    calls = notifier.notify.call_args_list
    assert calls[0].kwargs["cooldown"] == monitor.disk_monitor.reminder_seconds
    assert calls[1].kwargs["cooldown"] == 0


def test_brief_disappearance_does_not_notify_and_real_end_sends_once(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    clock = [1000.0]
    monkeypatch.setattr("core.live_stream_monitor.monotonic", lambda: clock[0])
    notifier = Mock()
    notifier.notify.return_value = True
    notifier.accepts.return_value = True
    monitor = LiveStreamMonitor(api_client=Mock(), notifier=notifier)
    monitor.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    monkeypatch.setattr(monitor, "_process_live_stream", Mock())
    stream = SimpleNamespace(
        creator_oid="c",
        stream_state=StreamState.LIVE,
        title="First",
        stream_start_time=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )
    process_live = monitor._process_live_stream
    try:
        monitor._process_live_streams([stream])
        assert process_live.call_count == 1
        notifier.notify.reset_mock()

        # 短暫漏報後在去抖動時間內回來：不送下播、不重送開播，但照樣呼叫錄影流程。
        monitor._process_live_streams([])
        clock[0] += 60
        monitor._process_live_streams([stream])
        assert not notifier.notify.called
        assert process_live.call_count == 2
        assert monitor._observed_streams["c"].offline_since is None

        # 真正下播：滿 3 分鐘才送一次下播通知，之後才允許同場次再通知開播。
        monitor._process_live_streams([])
        clock[0] += monitor.OFFLINE_DEBOUNCE_SECONDS
        monitor._process_live_streams([])
        offline_calls = [
            call
            for call in notifier.notify.call_args_list
            if call.args[0].kind == NotificationKind.OFFLINE
        ]
        assert len(offline_calls) == 1
        assert offline_calls[0].kwargs["cooldown"] == 0
        notifier.forget_dedup.assert_called_once_with(
            NotificationKind.LIVE, "c:2026-09-30T00:00:00Z"
        )
        assert "c" not in monitor._observed_streams

        # 確認下播後再開台：重新走開錄流程。
        monitor._process_live_streams([stream])
        assert process_live.call_count == 3
    finally:
        monitor.shutdown()


def test_first_missing_poll_clears_blocked_marker(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    clock = [1000.0]
    monkeypatch.setattr("core.live_stream_monitor.monotonic", lambda: clock[0])
    state_dir = tmp_path / "state"
    key = "c:2026-09-30T00:00:00Z"
    set_marker(str(state_dir), "blocked", key)
    set_marker(str(state_dir), "recorded", key)
    notifier = Mock()
    notifier.notify.return_value = True
    notifier.accepts.return_value = True
    monitor = LiveStreamMonitor(
        api_client=Mock(), notifier=notifier, state_dir=str(state_dir)
    )
    monitor.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    monkeypatch.setattr(monitor, "_process_live_stream", Mock())
    stream = SimpleNamespace(
        creator_oid="c",
        stream_state=StreamState.LIVE,
        title="First",
        stream_start_time=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )
    try:
        monitor._process_live_streams([stream])
        assert has_marker(str(state_dir), "blocked", key)
        monitor._process_live_streams([])
        assert not has_marker(str(state_dir), "blocked", key)
        assert has_marker(str(state_dir), "recorded", key)
        clock[0] += monitor.OFFLINE_DEBOUNCE_SECONDS
        monitor._process_live_streams([])
        assert not has_marker(str(state_dir), "recorded", key)
    finally:
        monitor.shutdown()


def test_new_stream_before_offline_confirmation_suppresses_both_notifications(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    clock = [1000.0]
    monkeypatch.setattr("core.live_stream_monitor.monotonic", lambda: clock[0])
    notifier = Mock()
    notifier.notify.return_value = True
    notifier.accepts.return_value = True
    monitor = LiveStreamMonitor(api_client=Mock(), notifier=notifier)
    monitor.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    monkeypatch.setattr(monitor, "_process_live_stream", Mock())
    first = SimpleNamespace(
        creator_oid="c",
        stream_state=StreamState.LIVE,
        title="First",
        stream_start_time=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )
    second = SimpleNamespace(
        creator_oid="c",
        stream_state=StreamState.LIVE,
        title="Second",
        stream_start_time=datetime(2026, 9, 30, 0, 10, tzinfo=timezone.utc),
    )
    process_live = monitor._process_live_stream
    try:
        monitor._process_live_streams([first])
        notifier.notify.reset_mock()
        monitor._process_live_streams([])
        clock[0] += 60
        monitor._process_live_streams([second])
        assert not notifier.notify.called
        assert process_live.call_count == 2
        assert monitor._observed_streams["c"].live_notified is True
        assert monitor._observed_streams["c"].notice.started_at == "2026-09-30T00:10:00Z"

        monitor._process_live_streams([])
        clock[0] += monitor.OFFLINE_DEBOUNCE_SECONDS
        monitor._process_live_streams([])
        offline_calls = [
            call
            for call in notifier.notify.call_args_list
            if call.args[0].kind == NotificationKind.OFFLINE
        ]
        assert len(offline_calls) == 1
        assert offline_calls[0].args[0].started_at == "2026-09-30T00:10:00Z"
        assert offline_calls[0].kwargs["cooldown"] == 0
    finally:
        monitor.shutdown()


def test_dedup_is_per_destination_and_forget_dedup(store):
    payload = {"content": "x"}
    assert (
        store.enqueue(
            "live",
            "k",
            payload,
            destination="live:0",
            cooldown=3600,
            max_pending=10,
            now=100,
        )
        == "queued"
    )
    assert (
        store.enqueue(
            "live",
            "k",
            payload,
            destination="live:1",
            cooldown=3600,
            max_pending=10,
            now=100,
        )
        == "queued"
    )
    row0, _, _ = store.next_pending(destination="live:0", now=100)
    store.mark_sent(row0, now=105)
    assert (
        store.enqueue(
            "live",
            "k",
            payload,
            destination="live:0",
            cooldown=3600,
            max_pending=10,
            now=110,
        )
        == "duplicate"
    )
    store.forget_dedup("live", "k", destination="live:0")
    assert (
        store.enqueue(
            "live",
            "k",
            payload,
            destination="live:0",
            cooldown=3600,
            max_pending=10,
            now=120,
        )
        == "queued"
    )


def test_notifier_forget_dedup_allows_same_live_key_again(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    store = NotificationStore(str(db_path))
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    notifier = DiscordNotifier(URL, events=["live"], store=store)
    try:
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 1)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        time.sleep(0.2)
        assert len(delivered) == 1
        notifier.forget_dedup(NotificationKind.LIVE, "k")
        assert notifier.notify(Notification("live"), key="k", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 2)
        assert len(_rows(db_path)) == 2
    finally:
        notifier.close()
        store.close()


def test_router_sends_live_to_live_webhook_and_alerts_to_alert_webhook(
    monkeypatch,
):
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append((self._url, payload)) or "sent",
    )
    router = DiscordNotifierRouter(ALERT_URL, [LIVE_URL], events=NotificationKind)
    try:
        assert router.notify(Notification("live"), key="k1", cooldown=0)
        assert router.notify(Notification("offline"), key="k1", cooldown=0)
        assert router.notify(Notification("blocked"), key="k2", cooldown=0)
        assert router.notify(Notification("disk_warning", free_bytes=1), key="disk", cooldown=0)
        assert _wait_until(lambda: len(delivered) == 4)
    finally:
        router.close()
    live_titles = {
        payload["embeds"][0]["title"]
        for url, payload in delivered
        if url == LIVE_URL
    }
    alert_titles = {
        payload["embeds"][0]["title"]
        for url, payload in delivered
        if url == ALERT_URL
    }
    assert live_titles == {"Live now", "Stream ended"}
    assert alert_titles == {"Stream access restricted", "Disk space low"}


def test_router_fans_out_live_to_multiple_webhooks_and_hot_reloads(tmp_path, monkeypatch):
    live_url_2 = "https://discord.com/api/webhooks/789/live-token-2"
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append((self._url, payload)) or "sent",
    )
    store = NotificationStore(str(tmp_path / "state.sqlite3"))
    router = DiscordNotifierRouter(
        ALERT_URL, [LIVE_URL, live_url_2], events=NotificationKind, store=store
    )
    try:
        assert router.notify(Notification("live"), key="k1", cooldown=3600)
        assert router.notify(Notification("offline"), key="k1", cooldown=0)
        assert router.notify(Notification("blocked"), key="k2", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 5)
        for live_url in (LIVE_URL, live_url_2):
            titles = {
                payload["embeds"][0]["title"]
                for url, payload in delivered
                if url == live_url
            }
            assert titles == {"Live now", "Stream ended"}
        # 同一場次重複呼叫不會在任一 webhook 多送一次
        assert router.notify(Notification("live"), key="k1", cooldown=3600)
        time.sleep(0.2)
        assert len(delivered) == 5

        # 改成空陣列後，live 回到 DISCORD_WEBHOOK_URL（alerts）那條
        router.update_live_webhooks([])
        assert router.notify(Notification("live"), key="k-new", cooldown=3600)
        assert _wait_until(lambda: len(delivered) == 6)
        assert delivered[-1][0] == ALERT_URL
    finally:
        router.close()
        store.close()


def test_router_live_only_webhook_disables_alert_events(monkeypatch):
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(self._url) or "sent",
    )
    router = DiscordNotifierRouter("", [LIVE_URL], events=NotificationKind)
    try:
        assert router.notify(Notification("live"), key="k1", cooldown=0)
        assert not router.notify(Notification("blocked"), key="k2", cooldown=0)
        assert _wait_until(lambda: len(delivered) == 1)
    finally:
        router.close()
    assert delivered == [LIVE_URL]


def test_write_only_recorder_outbox_is_delivered_by_main_process(tmp_path, monkeypatch):
    db_path = tmp_path / "state.sqlite3"
    delivered = []
    monkeypatch.setattr(
        DiscordNotifier,
        "_deliver_result",
        lambda self, session, payload: delivered.append(payload) or "sent",
    )
    recorder_store = NotificationStore(str(db_path))
    recorder = DiscordNotifierRouter(
        ALERT_URL, events=NotificationKind, store=recorder_store, write_only=True
    )
    main_store = None
    main = None
    try:
        assert recorder.notify(
            Notification("merge_completed", output_file="recording.mp4"),
            key="k",
            cooldown=3600,
        )
        time.sleep(0.2)
        assert delivered == []
        main_store = NotificationStore(str(db_path))
        main = DiscordNotifierRouter(
            ALERT_URL, events=NotificationKind, store=main_store
        )
        assert _wait_until(lambda: len(delivered) == 1)
        assert _wait_until(lambda: _rows(db_path)[0][2] == "sent")
    finally:
        recorder.close()
        if main is not None:
            main.close()
        recorder_store.close()
        if main_store is not None:
            main_store.close()


def test_webhook_destination_uses_webhook_id_not_list_position():
    same_webhook_new_token = (
        "https://discord.com/api/webhooks/456/rotated-token"
    )
    assert _webhook_destination("live", LIVE_URL) == _webhook_destination(
        "live", same_webhook_new_token
    )
    assert _webhook_destination("live", LIVE_URL) != _webhook_destination(
        "live", ALERT_URL
    )


def test_notification_store_migrates_early_schema(tmp_path):
    db_path = tmp_path / "old.sqlite3"
    with sqlite3.connect(str(db_path)) as conn:
        conn.execute(
            "CREATE TABLE notifications ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, "
            "dedup_key TEXT NOT NULL DEFAULT '', payload TEXT NOT NULL, "
            "status TEXT NOT NULL, created_at REAL NOT NULL, completed_at REAL, "
            "attempts INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '')"
        )
        conn.execute(
            "INSERT INTO notifications (kind, dedup_key, payload, status, created_at) "
            "VALUES ('live', 'k', '{\"content\":\"old\"}', 'sent', 1)"
        )
    store = NotificationStore(str(db_path))
    try:
        assert (
            store.enqueue(
                "blocked",
                "new",
                {"content": "new"},
                cooldown=0,
                max_pending=10,
            )
            == "queued"
        )
        row = store.next_pending(["blocked"])
        assert row is not None and row[1] == {"content": "new"}
        store.mark_sent(row[0])
        assert len(_rows(db_path)) == 2
    finally:
        store.close()


def test_config_parses_live_webhook_urls(tmp_path, caplog):
    from core.config import read_app_config

    config_file = tmp_path / "config.yaml"
    config_file.write_text(
        "apiBaseUrl: https://api.rplay.live\n"
        "liveWebhookUrls:\n"
        f"    - {LIVE_URL}\n"
        "    - https://example.com/private-secret\n"
        f"    - {LIVE_URL}\n"
        f"    - {ALERT_URL}\n"
        "creators: []\n",
        encoding="utf-8",
    )
    config = read_app_config(str(config_file))
    assert config.live_webhook_urls == [LIVE_URL, ALERT_URL]
    assert "private-secret" not in caplog.text
