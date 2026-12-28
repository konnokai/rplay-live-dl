"""Container recording backend tests."""

import json
import os
import signal
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import Mock

from core.config import CreatorProfile
from core.constants import RECORDER_EXIT_NO_FRAGMENTS
from core.container_recorder import (
    ContainerRecordingBackend,
    DockerUnixClient,
)
from core.live_stream_monitor import LiveStreamMonitor
from core.disk_space import InsufficientMergeSpaceError
from core.orphan_recovery import (
    publish_staged_output,
    recover_orphaned_sessions,
)
from core.notifications import INSUFFICIENT_RECORDING_SPACE_DETAIL
from core.recorder_state import has_marker, marker_path, set_marker, stream_key
from core.utils import fit_filename_component_bytes
import pytest
import record_worker


class FakeDocker:
    def __init__(self, containers=None):
        self.containers = list(containers or [])
        self.created = []
        self.started = []
        self.removed = []
        self.exit_codes = {}
        self.remove_attempts = []

    def list_containers(self, all_containers=True):
        return list(self.containers)

    def create_container(self, **kwargs):
        self.created.append(kwargs)
        self.containers.append(
            {
                "Id": f"container-{len(self.created)}",
                "State": "running",
                "Labels": kwargs["labels"],
            }
        )
        return f"container-{len(self.created)}"

    def start_container(self, container_id):
        self.started.append(container_id)

    def remove_container(self, container_id):
        self.removed.append(container_id)
        self.remove_attempts.append(container_id)
        self.containers = [
            c for c in self.containers if c.get("Id") != container_id
        ]

    def container_exit_code(self, container_id):
        return self.exit_codes.get(container_id)


def _backend(client, clock=lambda: 100.0):
    return ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u", "REFRESH_TOKEN": "r", "EMPTY": ""},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=client,
        restart_cooldown_seconds=30.0,
        clock=clock,
    )


def _stream():
    return SimpleNamespace(
        creator_oid="a" * 24,
        title="Test Live",
        oid="stream-1",
        stream_start_time=datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc),
    )


def test_backend_starts_recorder_container_with_labels_env_and_binds():
    docker = FakeDocker()
    backend = _backend(docker)

    assert backend.ensure_recording(_stream(), "Creator") is True

    assert len(docker.created) == 1
    created = docker.created[0]
    assert docker.started == ["container-1"]
    assert created["image"] == "rplay-live-dl:local"
    assert created["cmd"] == ["python", "record_worker.py"]
    assert created["labels"]["rplay.recording"] == "1"
    assert created["labels"]["rplay.creator_oid"] == "a" * 24
    assert created["labels"]["rplay.creator_name"] == "Creator"
    assert created["labels"]["rplay.stream_started_at"] == "2026-09-30T12:00:00+00:00"
    assert (
        created["labels"]["rplay.instance_id"]
        == created["env"]["RECORD_INSTANCE_ID"]
    )
    assert created["binds"] == [
        "/nas/rplay:/app/archive",
        "/srv/runtime:/run/rplay:ro",
        "/srv/state:/app/state",
    ]
    assert created["env"]["USER_OID"] == "u"
    assert "EMPTY" not in created["env"]
    job = json.loads(created["env"]["RECORD_JOB"])
    assert job == {
        "creator_oid": "a" * 24,
        "creator_name": "Creator",
        "title": "Test Live",
        "stream_oid": "stream-1",
        "stream_started_at": "2026-09-30T12:00:00+00:00",
        "api_base_url": "https://api.rplay.live",
    }


def test_backend_skips_when_creator_already_running_and_prunes_exited():
    docker = FakeDocker(
        [
            {
                "Id": "old-exited",
                "State": "exited",
                "Labels": {"rplay.recording": "1", "rplay.creator_oid": "other"},
            },
            {
                "Id": "active",
                "State": "running",
                "Labels": {"rplay.recording": "1", "rplay.creator_oid": "a" * 24},
            },
        ]
    )
    backend = _backend(docker)

    assert backend.ensure_recording(_stream(), "Creator") is False
    assert docker.created == []
    assert docker.removed == ["old-exited"]


def test_backend_start_failure_backs_off_exponentially():
    clock = [100.0]
    docker = FakeDocker()
    attempts = {"n": 0}
    original_create = docker.create_container

    def failing_create(**kwargs):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise RuntimeError("docker unavailable")
        return original_create(**kwargs)

    docker.create_container = failing_create
    backend = _backend(docker, clock=lambda: clock[0])

    assert backend.ensure_recording(_stream(), "Creator") is False
    docker.containers.clear()
    assert backend.ensure_recording(_stream(), "Creator") is False
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 1


def test_unix_client_creates_and_starts_container_with_api_prefix(monkeypatch):
    client = DockerUnixClient("/tmp/docker.sock")
    calls = []

    def fake_request(method, path, body=None):
        calls.append((method, path, body))
        if path == "/version":
            return {"ApiVersion": "1.45"}
        if "containers/create" in path:
            return {"Id": "abc"}
        return {}

    monkeypatch.setattr(client, "_request", fake_request)
    container_id = client.create_container(
        image="img",
        name="rec-1",
        cmd=["python", "record_worker.py"],
        env={"A": "1"},
        labels={"rplay.recording": "1"},
        binds=["/a:/app/archive"],
    )
    client.start_container(container_id)

    assert container_id == "abc"
    assert calls[0] == ("GET", "/version", None)
    method, path, body = calls[1]
    assert method == "POST"
    assert path == "/v1.45/containers/create?name=rec-1"
    assert body["Env"] == ["A=1"]
    assert body["HostConfig"]["Binds"] == ["/a:/app/archive"]
    assert calls[2][0:2] == ("POST", "/v1.45/containers/abc/start")


def test_monitor_delegates_recording_to_backend_without_local_session():
    backend = Mock()
    backend.ensure_recording.return_value = True
    monitor = LiveStreamMonitor(
        api_client=Mock(), notifier=Mock(), recording_backend=backend
    )
    monitor.monitored_creators = {
        "c": CreatorProfile(creator_oid="c", creator_name="Creator")
    }
    stream = SimpleNamespace(
        creator_oid="c",
        title="Title",
        oid="stream-1",
        stream_start_time=datetime(2026, 9, 30, tzinfo=timezone.utc),
    )
    try:
        monitor._process_live_stream(stream)
    finally:
        monitor.shutdown()
    backend.ensure_recording.assert_called_once_with(stream, "Creator")
    assert monitor.sessions == {}


def test_record_worker_output_paths(tmp_path):
    base, temp = record_worker._build_output_paths(
        "Creator",
        "A: title?",
        datetime(2026, 9, 30, tzinfo=timezone.utc),
        tmp_path,
    )
    assert base.parent == tmp_path
    assert base.name.startswith("#Creator ")
    assert base.suffix == ".mp4"
    assert temp.name.endswith(".merging.mp4")


def test_record_worker_staging_paths_split_temp_and_archive(tmp_path):
    staging = tmp_path / "livetemp" / "20260930" / "rplay-live-dl" / "Creator"
    archive = tmp_path / "archive" / "Creator"
    staging.mkdir(parents=True)
    archive.mkdir(parents=True)
    base, temp = record_worker._build_output_paths(
        "Creator",
        "Title",
        datetime(2026, 9, 30, tzinfo=timezone.utc),
        staging,
        archive,
    )
    assert base.parent == archive
    assert temp.parent == staging
    assert temp.name.endswith(".merging.mp4")


def test_publish_staged_output_moves_complete_file_and_never_overwrites(tmp_path):
    staging = tmp_path / "livetemp"
    archive = tmp_path / "archive"
    staging.mkdir()
    staged = staging / "merged.mp4"
    staged.write_bytes(b"first video")
    base = archive / "Creator" / "#Creator 2026-09-30 Title.mp4"

    published = publish_staged_output(Mock(), staged, base)
    assert published == base
    assert published.read_bytes() == b"first video"
    assert not staged.exists()
    assert [p.name for p in archive.joinpath("Creator").iterdir()] == [base.name]

    staged.write_bytes(b"second video")
    published_2 = publish_staged_output(Mock(), staged, base)
    assert published_2 != base
    assert published_2.name.startswith(base.stem) and published_2.suffix == ".mp4"
    assert base.read_bytes() == b"first video"
    assert published_2.read_bytes() == b"second video"
    assert not staged.exists()


def test_publish_staged_output_long_title_and_insufficient_archive_space(tmp_path):
    staging = tmp_path / "livetemp"
    archive = tmp_path / "archive" / "Creator"
    staging.mkdir()
    staged = staging / "merged.mp4"
    staged.write_bytes(b"video")
    long_title = "很長的標題" * 40
    base_path = fit_filename_component_bytes(archive / f"#Creator 2026-09-30 {long_title}.mp4")
    published = publish_staged_output(Mock(), staged, base_path)
    assert published.read_bytes() == b"video"
    assert not staged.exists()

    staged.write_bytes(b"again")
    with pytest.raises(InsufficientMergeSpaceError):
        publish_staged_output(Mock(), staged, archive / "space.mp4", reserve_bytes=10**18)
    assert staged.exists()


def test_backend_skips_stream_with_blocked_marker(tmp_path):
    state_dir = tmp_path / "state"
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    set_marker(str(state_dir), "blocked", key)
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u", "REFRESH_TOKEN": "r"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(state_dir),
    )
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert docker.created == []


def test_backend_mounts_configured_staging_target(tmp_path):
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        staging_source="/host/livetemp",
        base_env={"USER_OID": "u", "STAGING_DIR": "/custom/temp"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(tmp_path / "state"),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert "/host/livetemp:/custom/temp" in docker.created[0]["binds"]


def test_backend_active_creator_names_skip_recovery(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(
        "core.orphan_recovery.merge_ts_files_to_mp4",
        lambda ts_files, output_path, run_command, **kwargs: output_path.write_bytes(
            b"mp4"
        ),
    )
    staging_creator = tmp_path / "livetemp" / "20260930" / "rplay-live-dl" / "Creator"
    archive_creator = tmp_path / "archive" / "Creator"
    staging_creator.mkdir(parents=True)
    archive_creator.mkdir(parents=True)
    raw_staging = staging_creator / "20260930_120000_#Creator x.ts"
    raw_archive = archive_creator / "20260930_130000_#Creator x.ts"
    raw_staging.write_bytes(b"ts")
    raw_archive.write_bytes(b"ts")
    docker = FakeDocker(
        [
            {
                "Id": "active",
                "State": "running",
                "Labels": {
                    "rplay.recording": "1",
                    "rplay.creator_name": "Creator",
                },
            }
        ]
    )
    backend = _backend(docker)
    skip = backend.active_creator_names()
    assert skip == {"Creator"}
    notifier = Mock()
    recover_orphaned_sessions(
        Mock(),
        staging_dir=str(tmp_path / "livetemp"),
        include_archive=False,
        skip_creators=skip,
        notifier=notifier,
    )
    assert raw_staging.exists()
    assert raw_archive.exists()
    assert not notifier.notify.called


def test_recovery_container_mode_does_not_scan_archive(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    merged = []
    monkeypatch.setattr(
        "core.orphan_recovery.merge_ts_files_to_mp4",
        lambda ts_files, output_path, run_command, **kwargs: (
            merged.append(output_path),
            output_path.write_bytes(b"mp4"),
        ),
    )
    archive_creator = tmp_path / "archive" / "Creator"
    archive_creator.mkdir(parents=True)
    raw_archive = archive_creator / "20260930_130000_#Creator x.ts"
    raw_archive.write_bytes(b"ts")
    recover_orphaned_sessions(
        Mock(),
        staging_dir="",
        include_archive=False,
        skip_creators=None,
        notifier=Mock(),
    )
    assert merged == []
    assert raw_archive.exists()


def test_backend_merging_marker_is_per_container_instance(tmp_path):
    state_dir = tmp_path / "state"
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(state_dir),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    first_key = docker.created[0]["labels"]["rplay.stream_key"]
    first_instance = docker.created[0]["labels"]["rplay.instance_id"]
    first_marker_key = f"{first_key}:{first_instance}"
    set_marker(str(state_dir), "merging", first_marker_key)

    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 2
    second_instance = docker.created[1]["labels"]["rplay.instance_id"]
    assert second_instance != first_instance
    for _ in range(5):
        assert backend.ensure_recording(_stream(), "Creator") is False
    assert len(docker.created) == 2

    # 舊容器消失後留下來的 marker 不會妨礙新容器被視為正在錄影。
    docker.containers = [
        c for c in docker.containers if c["Id"] != "container-1"
    ]
    assert has_marker(str(state_dir), "merging", first_marker_key)
    assert backend.ensure_recording(_stream(), "Creator") is False


def test_backend_clears_instance_marker_when_container_exits(tmp_path):
    state_dir = tmp_path / "state"
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(state_dir),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    labels = docker.created[0]["labels"]
    marker_key = (
        f"{labels['rplay.stream_key']}:{labels['rplay.instance_id']}"
    )
    set_marker(str(state_dir), "merging", marker_key)
    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-1"] = 0
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert not has_marker(str(state_dir), "merging", marker_key)


def test_backend_blocked_marker_expires(tmp_path):
    state_dir = tmp_path / "state"
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    set_marker(str(state_dir), "blocked", key)
    marker = marker_path(str(state_dir), "blocked", key)
    old = time.time() - 7 * 60 * 60
    os.utime(marker, (old, old))
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(state_dir),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True


def test_backend_mounts_state_at_configured_state_db_parent(tmp_path):
    docker = FakeDocker()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/host/state",
        base_env={
            "USER_OID": "u",
            "STATE_DB_PATH": "/custom/state/db.sqlite3",
        },
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(tmp_path / "state"),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert "/host/state:/custom/state" in docker.created[0]["binds"]

    relative = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/host/state",
        base_env={
            "USER_OID": "u",
            "STATE_DB_PATH": "state/sub/db.sqlite3",
        },
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=FakeDocker(),
        state_dir=str(tmp_path / "state"),
    )
    assert relative.state_target == "/app/state/sub"


def test_backend_nonzero_exit_keeps_and_grows_backoff(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    backend = _backend(docker, clock=lambda: clock[0])
    assert backend.ensure_recording(_stream(), "Creator") is True
    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-1"] = 1
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert len(docker.created) == 1
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 2

    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-2"] = 1
    assert backend.ensure_recording(_stream(), "Creator") is False
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is False
    clock[0] += 30
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 3


def test_backend_normal_exit_clears_backoff(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    original_create = docker.create_container
    calls = {"n": 0}

    def flaky_create(**kwargs):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("docker unavailable")
        return original_create(**kwargs)

    docker.create_container = flaky_create
    backend = _backend(docker, clock=lambda: clock[0])
    assert backend.ensure_recording(_stream(), "Creator") is False
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 1

    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-1"] = 0
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 2

    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-2"] = 1
    assert backend.ensure_recording(_stream(), "Creator") is False
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is True


def test_backend_unknown_exit_code_backs_off(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    backend = _backend(docker, clock=lambda: clock[0])
    assert backend.ensure_recording(_stream(), "Creator") is True
    docker.containers[0]["State"] = "exited"
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert len(docker.created) == 1


def test_backend_dead_container_removal_failure_is_counted_once(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    backend = _backend(docker, clock=lambda: clock[0])
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    docker.containers.append(
        {
            "Id": "dead-1",
            "State": "dead",
            "Labels": {
                "rplay.recording": "1",
                "rplay.creator_oid": "a" * 24,
                "rplay.creator_name": "Creator",
                "rplay.stream_key": key,
            },
        }
    )

    remove_calls = []

    def fail_remove(container_id):
        if container_id == "dead-1":
            remove_calls.append(container_id)
            raise RuntimeError("cannot remove")

    docker.remove_container = fail_remove
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert len(remove_calls) == 2
    assert len(docker.created) == 0
    clock[0] += 31
    assert backend.ensure_recording(_stream(), "Creator") is True
    assert len(docker.created) == 1


def test_backend_forced_exit_notifies_download_failed_once(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    notifier = Mock()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(tmp_path / "state"),
        notifier=notifier,
        clock=lambda: clock[0],
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-1"] = 137

    def fail_remove(container_id):
        raise RuntimeError("cannot remove")

    docker.remove_container = fail_remove
    assert backend.ensure_recording(_stream(), "Creator") is False
    assert backend.ensure_recording(_stream(), "Creator") is False
    notifier.notify.assert_called_once()
    args, kwargs = notifier.notify.call_args
    notice = args[0]
    assert notice.kind == "download_failed"
    assert "137" in notice.detail
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    assert kwargs["key"] == key
    assert kwargs["cooldown"] == 3600


def test_backend_no_fragments_three_times_notifies_once(tmp_path):
    clock = [100.0]
    docker = FakeDocker()
    notifier = Mock()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(tmp_path / "state"),
        notifier=notifier,
        clock=lambda: clock[0],
    )
    waits = [31, 61, 121]
    for index, wait in enumerate(waits):
        assert backend.ensure_recording(_stream(), "Creator") is True
        assert len(docker.created) == index + 1
        docker.containers[0]["State"] = "exited"
        docker.exit_codes[f"container-{index + 1}"] = RECORDER_EXIT_NO_FRAGMENTS
        assert backend.ensure_recording(_stream(), "Creator") is False
        if index < 2:
            notifier.notify.assert_not_called()
            clock[0] += wait
    notifier.notify.assert_called_once()
    notice = notifier.notify.call_args.args[0]
    assert notice.kind == "download_failed"
    assert "3 times" in notice.detail


def test_backend_poll_containers_handles_exit_without_live_stream(tmp_path):
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    docker = FakeDocker(
        [
            {
                "Id": "done-1",
                "State": "exited",
                "Labels": {
                    "rplay.recording": "1",
                    "rplay.creator_oid": "a" * 24,
                    "rplay.creator_name": "Creator",
                    "rplay.stream_key": key,
                    "rplay.instance_id": "inst-1",
                },
            }
        ]
    )
    docker.exit_codes["done-1"] = 137
    state_dir = tmp_path / "state"
    set_marker(str(state_dir), "merging", f"{key}:inst-1")
    notifier = Mock()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(state_dir),
        notifier=notifier,
        clock=lambda: 100.0,
    )
    backend.poll_containers()
    notifier.notify.assert_called_once()
    assert not has_marker(str(state_dir), "merging", f"{key}:inst-1")
    assert docker.containers == []


def test_backend_worker_error_exit_does_not_duplicate_notification(tmp_path):
    docker = FakeDocker()
    notifier = Mock()
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=docker,
        state_dir=str(tmp_path / "state"),
        notifier=notifier,
        clock=lambda: 100.0,
    )
    assert backend.ensure_recording(_stream(), "Creator") is True
    docker.containers[0]["State"] = "exited"
    docker.exit_codes["container-1"] = 1
    assert backend.ensure_recording(_stream(), "Creator") is False
    notifier.notify.assert_not_called()


def _worker_env(tmp_path, *, min_free_disk_gb=0):
    return SimpleNamespace(
        state_db_path=str(tmp_path / "state" / "db.sqlite3"),
        staging_dir=str(tmp_path / "livetemp"),
        min_free_disk_gb=min_free_disk_gb,
        discord_webhook_url=SimpleNamespace(get_secret_value=lambda: ""),
        discord_events=[],
        user_oid="a" * 24,
        refresh_token="r",
        token_refresh_leeway_seconds=0,
        browser_pass_file="",
        merge_min_free_disk_gb=0.0,
        merge_space_multiplier=1.0,
    )


def _patch_worker(monkeypatch, tmp_path, *, downloader_cls, env=None, api_error=None):
    env = env or _worker_env(tmp_path)
    downloader_cls.ARCHIVE_DIR = "archive"
    monkeypatch.chdir(tmp_path)
    notifications = []
    merged = []
    monkeypatch.setenv(
        "RECORD_JOB",
        json.dumps(
            {
                "creator_oid": "a" * 24,
                "creator_name": "Creator",
                "title": "Title",
                "stream_oid": "stream-1",
                "stream_started_at": "2026-09-30T12:00:00+00:00",
                "api_base_url": "https://api.rplay.live",
            }
        ),
    )
    monkeypatch.setenv("RECORD_INSTANCE_ID", "inst-1")
    monkeypatch.setattr(record_worker, "load_env", lambda: env)
    monkeypatch.setattr(record_worker, "configure_logging", lambda _env: None)
    monkeypatch.setattr(record_worker, "setup_logger", lambda _name: Mock())
    monkeypatch.setattr(record_worker.signal, "signal", lambda *a: None)

    class FakeStore:
        def __init__(self, path):
            self.path = path

        def close(self):
            pass

    class FakeNotifier:
        def __init__(self, **kwargs):
            pass

        def notify(self, event, *, key=None, cooldown=0):
            notifications.append(event)
            return True

        def close(self):
            pass

    class FakeAPI:
        def __init__(self, **kwargs):
            pass

        def get_stream_url(self, creator_oid):
            if api_error is not None:
                raise api_error
            return "https://stream"

        def close(self):
            pass

    def fake_merge(ts_files, output_dir, archive_dir, job, **kwargs):
        merged.append(list(ts_files))
        output = archive_dir / "out.mp4"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(b"mp4")
        return output

    monkeypatch.setattr(record_worker, "NotificationStore", FakeStore)
    monkeypatch.setattr(record_worker, "DiscordNotifierRouter", FakeNotifier)
    monkeypatch.setattr(record_worker, "RPlayAPI", FakeAPI)
    monkeypatch.setattr(record_worker, "StreamDownloader", downloader_cls)
    monkeypatch.setattr(record_worker, "_merge", fake_merge)
    return notifications, merged


def test_worker_404_after_fragments_does_not_write_blocked_marker(
    tmp_path, monkeypatch
):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            self.output_dir = kwargs["output_dir"]
            self.prefix = kwargs["filename_prefix"]
            self.on_failure = kwargs["on_download_failure"]

        def request_stop(self):
            pass

        def download(self, url, title):
            path = self.output_dir / f"{self.prefix}#Creator 2026-09-30 Title.ts"
            path.write_bytes(b"ts")
            self.on_failure(SimpleNamespace(error_message="HTTP Error 404: Not Found"))

    notifications, merged = _patch_worker(
        monkeypatch, tmp_path, downloader_cls=Downloader
    )
    assert record_worker.main() == 0
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    state_dir = tmp_path / "state"
    assert not has_marker(str(state_dir), "blocked", key)
    assert has_marker(str(state_dir), "recorded", key)
    assert len(merged) == 1
    assert any(e.kind == "merge_completed" for e in notifications)
    assert not any(e.kind == "blocked" for e in notifications)


def test_worker_second_container_404_after_recorded_does_not_block(
    tmp_path, monkeypatch
):
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    state_dir = tmp_path / "state"
    set_marker(str(state_dir), "recorded", key)

    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            self.on_failure = kwargs["on_download_failure"]

        def request_stop(self):
            pass

        def download(self, url, title):
            self.on_failure(SimpleNamespace(error_message="HTTP Error 404: Not Found"))

    notifications, merged = _patch_worker(
        monkeypatch, tmp_path, downloader_cls=Downloader
    )
    assert record_worker.main() == RECORDER_EXIT_NO_FRAGMENTS
    assert not has_marker(str(state_dir), "blocked", key)
    assert merged == []
    assert notifications == []
    backend = ContainerRecordingBackend(
        image="rplay-live-dl:local",
        archive_source="/nas/rplay",
        runtime_source="/srv/runtime",
        state_source="/srv/state",
        base_env={"USER_OID": "u"},
        api_base_url="https://api.rplay.live",
        logger=Mock(),
        client=FakeDocker(),
        state_dir=str(state_dir),
    )
    assert backend.ensure_recording(_stream(), "Creator") is True


def test_worker_not_live_at_start_does_not_notify(tmp_path, monkeypatch):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            pass

        def request_stop(self):
            pass

        def download(self, url, title):
            raise AssertionError("should not record a stream that is not live")

    notifications, merged = _patch_worker(
        monkeypatch,
        tmp_path,
        downloader_cls=Downloader,
        api_error=RuntimeError("No playback URL: stream is not live"),
    )
    assert record_worker.main() == RECORDER_EXIT_NO_FRAGMENTS
    assert merged == []
    assert notifications == []


def test_worker_playback_url_missing_from_response_notifies(tmp_path, monkeypatch):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            pass

        def request_stop(self):
            pass

        def download(self, url, title):
            raise AssertionError("should not record without a playback URL")

    notifications, merged = _patch_worker(
        monkeypatch,
        tmp_path,
        downloader_cls=Downloader,
        api_error=RuntimeError("No playback URL in response"),
    )
    assert record_worker.main() == 1
    assert merged == []
    assert [e.kind for e in notifications] == ["download_failed"]


def test_worker_initial_denied_after_recorded_does_not_block(tmp_path, monkeypatch):
    key = stream_key("a" * 24, datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc))
    state_dir = tmp_path / "state"
    set_marker(str(state_dir), "recorded", key)

    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            pass

        def request_stop(self):
            pass

        def download(self, url, title):
            raise AssertionError("should not record a denied stream")

    notifications, merged = _patch_worker(
        monkeypatch,
        tmp_path,
        downloader_cls=Downloader,
        api_error=RuntimeError("Playback denied (paid or private stream?)"),
    )
    assert record_worker.main() == RECORDER_EXIT_NO_FRAGMENTS
    assert not has_marker(str(state_dir), "blocked", key)
    assert merged == []
    assert notifications == []


def test_worker_run_returns_error_code_two_on_crash(monkeypatch):
    monkeypatch.setattr(
        record_worker, "main", Mock(side_effect=RuntimeError("boom"))
    )
    assert record_worker.run() == 2


def test_worker_config_error_returns_error_code_two(monkeypatch):
    monkeypatch.setattr(
        record_worker, "load_env", Mock(side_effect=RuntimeError("bad env"))
    )
    assert record_worker.main() == 2


def test_worker_skips_empty_part_and_fragment_files(tmp_path):
    empty_part = tmp_path / "20260930_120000_Title.ts.part"
    empty_part.write_bytes(b"")
    good_part = tmp_path / "20260930_120001_Title.ts.part"
    good_part.write_bytes(b"ts")
    adopted = record_worker._adopt_part_files(tmp_path, "20260930_")
    assert empty_part.exists()
    assert not good_part.exists()
    assert adopted == [tmp_path / "20260930_120001_Title.ts"]

    collect_dir = tmp_path / "collect"
    collect_dir.mkdir()
    (collect_dir / "20260930_120002_Empty.ts").write_bytes(b"")
    (collect_dir / "20260930_120003_Good.ts").write_bytes(b"ts")
    fragments = record_worker._collect_fragments(collect_dir, "20260930_")
    assert [p.name for p in fragments] == ["20260930_120003_Good.ts"]
    assert not (collect_dir / "20260930_120002_Empty.ts").exists()


def test_worker_no_output_file_does_not_notify(tmp_path, monkeypatch):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            self.on_failure = kwargs["on_download_failure"]

        def request_stop(self):
            pass

        def download(self, url, title):
            self.on_failure(
                SimpleNamespace(
                    error_message="download finished but produced no output file"
                )
            )

    notifications, merged = _patch_worker(
        monkeypatch, tmp_path, downloader_cls=Downloader
    )
    assert record_worker.main() == RECORDER_EXIT_NO_FRAGMENTS
    assert merged == []
    assert notifications == []


def test_worker_insufficient_disk_notifies_download_failed(tmp_path, monkeypatch):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            pass

        def request_stop(self):
            pass

        def download(self, url, title):
            raise AssertionError("should not record without disk space")

    notifications, merged = _patch_worker(
        monkeypatch,
        tmp_path,
        downloader_cls=Downloader,
        env=_worker_env(tmp_path, min_free_disk_gb=10**9),
    )
    assert record_worker.main() == 1
    assert merged == []
    assert [e.kind for e in notifications] == ["download_failed"]
    assert notifications[0].detail == INSUFFICIENT_RECORDING_SPACE_DETAIL


@pytest.mark.parametrize("failure", [None, "No playback URL: stream is not live"])
def test_worker_normal_end_without_fragments_does_not_notify(
    tmp_path, monkeypatch, failure
):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            self.on_failure = kwargs["on_download_failure"]

        def request_stop(self):
            pass

        def download(self, url, title):
            if failure is not None:
                self.on_failure(SimpleNamespace(error_message=failure))

    notifications, merged = _patch_worker(
        monkeypatch, tmp_path, downloader_cls=Downloader
    )
    assert record_worker.main() == RECORDER_EXIT_NO_FRAGMENTS
    assert merged == []
    assert notifications == []


def test_worker_merges_when_marker_write_fails(tmp_path, monkeypatch):
    class Downloader:
        download_thread = None

        def __init__(self, **kwargs):
            self.output_dir = kwargs["output_dir"]
            self.prefix = kwargs["filename_prefix"]

        def request_stop(self):
            pass

        def download(self, url, title):
            path = self.output_dir / f"{self.prefix}#Creator 2026-09-30 Title.ts"
            path.write_bytes(b"ts")

    notifications, merged = _patch_worker(
        monkeypatch, tmp_path, downloader_cls=Downloader
    )
    monkeypatch.setattr(
        record_worker, "set_marker", Mock(side_effect=OSError("read-only"))
    )
    assert record_worker.main() == 0
    assert len(merged) == 1
    assert any(e.kind == "merge_completed" for e in notifications)


def test_sigterm_during_merge_does_not_terminate_children(monkeypatch):
    kills = Mock()
    monkeypatch.setattr(record_worker, "terminate_child_processes", kills)
    downloader = Mock()
    control = record_worker._StopControl()
    control.downloader = downloader

    control.merging = True
    control.handle_signal(signal.SIGTERM, None)
    assert control.stop_requested.is_set()
    downloader.request_stop.assert_called_once()
    kills.assert_not_called()

    control.merging = False
    control.handle_signal(signal.SIGTERM, None)
    kills.assert_called_once()


def test_monitor_polls_backend_every_cycle_even_when_api_fails(
    tmp_path, monkeypatch
):
    monkeypatch.chdir(tmp_path)
    backend = Mock()
    api = Mock()
    api.get_livestream_status.side_effect = RuntimeError("offline")
    monitor = LiveStreamMonitor(
        api_client=api, notifier=Mock(), recording_backend=backend
    )
    monkeypatch.setattr(monitor.disk_monitor, "check", Mock(return_value=None))
    try:
        monitor._run_poll_cycle()
    finally:
        monitor.shutdown()
    backend.poll_containers.assert_called_once()


def test_monitor_staging_dir_uses_date_and_namespace(tmp_path):
    monitor = LiveStreamMonitor(
        api_client=Mock(), notifier=Mock(), staging_dir=str(tmp_path / "livetemp")
    )
    started = datetime(2026, 9, 30, 12, 0, tzinfo=timezone.utc)
    try:
        path = monitor._build_session_output_dir("Creator", started)
    finally:
        monitor.shutdown()
    date_dir = started.astimezone().strftime("%Y%m%d")
    assert path == tmp_path / "livetemp" / date_dir / "rplay-live-dl" / "Creator"
