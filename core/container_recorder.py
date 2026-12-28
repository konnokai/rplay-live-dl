"""Spawn one recorder container per live stream through the Docker Engine API."""

from __future__ import annotations

import http.client
import json
import socket
import time
import urllib.parse
import uuid
from pathlib import PurePosixPath
from typing import Any, Dict, Optional

from core.constants import RECORDER_EXIT_NO_FRAGMENTS
from core.recorder_state import clear_marker, has_marker, stream_key
from models.notification import Notification, NotificationKind

__all__ = [
    "DockerAPIError",
    "DockerUnixClient",
    "ContainerRecordingBackend",
]


class DockerAPIError(RuntimeError):
    pass


class _UnixHTTPConnection(http.client.HTTPConnection):
    def __init__(self, socket_path: str, timeout: float = 15.0) -> None:
        super().__init__("localhost", timeout=timeout)
        self._socket_path = socket_path

    def connect(self) -> None:
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect(self._socket_path)


class DockerUnixClient:
    """The few Docker Engine calls needed to start and list recorder containers."""

    def __init__(
        self, socket_path: str = "/var/run/docker.sock", timeout: float = 15.0
    ) -> None:
        self.socket_path = socket_path
        self.timeout = timeout
        self._api_prefix: Optional[str] = None

    def _request_raw(self, method: str, path: str, body: Optional[dict] = None) -> bytes:
        payload = None
        headers = {}
        if body is not None:
            payload = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        connection = _UnixHTTPConnection(self.socket_path, timeout=self.timeout)
        try:
            connection.request(method, path, body=payload, headers=headers)
            response = connection.getresponse()
            raw = response.read()
            status = response.status
        finally:
            connection.close()
        if status >= 400:
            detail = raw[:300].decode("utf-8", errors="replace")
            raise DockerAPIError(
                f"Docker API {method} {path.split('?')[0]} failed: HTTP {status} {detail}"
            )
        return raw

    def _request(self, method: str, path: str, body: Optional[dict] = None) -> Any:
        raw = self._request_raw(method, path, body)
        if not raw:
            return {}
        try:
            return json.loads(raw.decode("utf-8"))
        except ValueError as exc:
            raise DockerAPIError("Docker API returned invalid JSON") from exc

    def _call(self, method: str, path: str, body: Optional[dict] = None) -> Any:
        prefix = self._prefix()
        return self._request(method, prefix + path, body)

    def _call_raw(self, method: str, path: str) -> bytes:
        return self._request_raw(method, self._prefix() + path)

    def _prefix(self) -> str:
        if self._api_prefix is None:
            version = self._request("GET", "/version")
            api_version = (
                version.get("ApiVersion") if isinstance(version, dict) else None
            )
            self._api_prefix = f"/v{api_version or '1.41'}"
        return self._api_prefix

    def list_containers(self, all_containers: bool = True) -> list[dict]:
        query = "?all=1" if all_containers else ""
        result = self._call("GET", f"/containers/json{query}")
        return result if isinstance(result, list) else []

    def create_container(
        self,
        *,
        image: str,
        name: str,
        cmd: list[str],
        env: Dict[str, str],
        labels: Dict[str, str],
        binds: list[str],
    ) -> str:
        query = urllib.parse.urlencode({"name": name})
        body = {
            "Image": image,
            "Cmd": cmd,
            "Env": [f"{key}={value}" for key, value in env.items()],
            "Labels": labels,
            "StopTimeout": 300,
            "Healthcheck": {"Test": ["NONE"]},
            "HostConfig": {
                "AutoRemove": False,
                "RestartPolicy": {"Name": "no"},
                "Binds": binds,
            },
        }
        result = self._call("POST", f"/containers/create?{query}", body)
        container_id = result.get("Id") if isinstance(result, dict) else None
        if not isinstance(container_id, str) or not container_id:
            raise DockerAPIError("Docker did not return a container id")
        return container_id

    def start_container(self, container_id: str) -> None:
        self._call("POST", f"/containers/{container_id}/start")

    def remove_container(self, container_id: str) -> None:
        try:
            self._call("DELETE", f"/containers/{container_id}?force=1")
        except Exception:
            pass

    def container_exit_code(self, container_id: str) -> Optional[int]:
        try:
            result = self._call("GET", f"/containers/{container_id}/json")
        except Exception:
            return None
        state = result.get("State") if isinstance(result, dict) else None
        code = state.get("ExitCode") if isinstance(state, dict) else None
        return code if isinstance(code, int) else None

    def container_logs(self, container_id: str, tail: int = 20) -> str:
        raw = self._call_raw(
            "GET",
            f"/containers/{container_id}/logs?stdout=1&stderr=1&tail={int(tail)}",
        )
        # Non-TTY Docker log streams prefix each frame with 8 bytes.
        chunks = []
        index = 0
        while index + 8 <= len(raw):
            size = int.from_bytes(raw[index + 4 : index + 8], "big")
            start = index + 8
            end = start + size
            if end > len(raw):
                break
            chunks.append(raw[start:end])
            index = end
        if chunks:
            return b"".join(chunks).decode("utf-8", errors="replace")
        return raw.decode("utf-8", errors="replace")


def _state_mount_target(state_db_path: str) -> str:
    if not state_db_path or state_db_path == ":memory:":
        return "/app/state"
    path = PurePosixPath(state_db_path)
    if not path.is_absolute():
        path = PurePosixPath("/app") / path
    return str(path.parent) or "/"


class ContainerRecordingBackend:
    """Start a sibling recorder container unless one is already recording the creator."""

    LABEL = "rplay.recording"
    BLOCKED_MARKER_TTL_SECONDS = 6 * 60 * 60

    def __init__(
        self,
        *,
        image: str,
        archive_source: str,
        runtime_source: str,
        state_source: str,
        base_env: Dict[str, str],
        api_base_url: str,
        logger: Any,
        staging_source: str = "",
        state_dir: str = "",
        notifier: Optional[Any] = None,
        client: Optional[Any] = None,
        socket_path: str = "/var/run/docker.sock",
        restart_cooldown_seconds: float = 30.0,
        max_restart_backoff_seconds: float = 300.0,
        clock=time.monotonic,
    ) -> None:
        self.image = image
        self.archive_source = archive_source
        self.runtime_source = runtime_source
        self.state_source = state_source
        self.staging_source = staging_source
        self.state_dir = state_dir or "state"
        self.notifier = notifier
        self.base_env = {
            key: value
            for key, value in base_env.items()
            if value is not None and str(value) != ""
        }
        self.api_base_url = api_base_url
        self.staging_target = self.base_env.get("STAGING_DIR") or "/app/livetemp"
        self.state_target = _state_mount_target(
            self.base_env.get("STATE_DB_PATH", "")
        )
        self.logger = logger
        self.client = client or DockerUnixClient(socket_path)
        self.restart_cooldown_seconds = restart_cooldown_seconds
        self.max_restart_backoff_seconds = max_restart_backoff_seconds
        self._clock = clock
        # lock_key -> (consecutive_failures, next_allowed_monotonic)
        self._attempts: Dict[str, tuple[int, float]] = {}
        self._handled_exited_ids: set[str] = set()
        self._no_fragment_counts: Dict[str, int] = {}

    def set_api_base_url(self, url: str) -> None:
        if url:
            self.api_base_url = url.rstrip("/")

    def active_creator_names(self) -> set[str]:
        """Creator folder names with a recorder container still running."""
        containers = self.client.list_containers(all_containers=True)
        active: set[str] = set()
        for container in containers:
            labels = container.get("Labels") or {}
            if labels.get(self.LABEL) != "1":
                continue
            state = str(container.get("State", "")).lower()
            creator = labels.get("rplay.creator_name")
            if creator and state in {"running", "restarting"}:
                active.add(creator)
        return active

    def _remove_container(self, container_id: str) -> None:
        try:
            self.client.remove_container(container_id)
        except Exception as exc:
            self.logger.debug(
                f"Could not remove recorder container {container_id[:12]}: {exc}"
            )

    def _exit_code(self, container_id: str) -> Optional[int]:
        getter = getattr(self.client, "container_exit_code", None)
        if not callable(getter):
            return None
        try:
            code = getter(container_id)
        except Exception:
            return None
        return code if isinstance(code, int) else None

    def _fetch_logs(self, container_id: str) -> str:
        getter = getattr(self.client, "container_logs", None)
        if not callable(getter):
            return ""
        try:
            return str(getter(container_id, tail=20) or "").strip()
        except Exception:
            return ""

    def _notify_download_failed(
        self,
        *,
        creator_oid: str,
        creator_name: str,
        title: str,
        key: str,
        detail: str,
    ) -> None:
        if self.notifier is None:
            return
        try:
            self.notifier.notify(
                Notification(
                    NotificationKind.DOWNLOAD_FAILED,
                    creator=creator_name,
                    creator_oid=creator_oid,
                    title=title,
                    detail=detail,
                ),
                key=key,
                cooldown=3600,
            )
        except Exception:
            self.logger.warning("Could not queue recorder failure notification")

    def _notify_start_failure(
        self, stream: Any, creator_oid: str, creator_name: str, key: str
    ) -> None:
        self._notify_download_failed(
            creator_oid=creator_oid,
            creator_name=creator_name,
            title=str(getattr(stream, "title", "") or ""),
            key=key,
            detail="Could not start recorder container.",
        )

    def _handle_exited_container(
        self, container_id: Any, labels: dict, now: float
    ) -> None:
        if not isinstance(container_id, str) or not container_id:
            return
        if container_id not in self._handled_exited_ids:
            self._handled_exited_ids.add(container_id)
            logs = self._fetch_logs(container_id)
            if logs:
                tail = " | ".join(logs.splitlines()[-5:])
                self.logger.warning(
                    f"Recorder container {container_id[:12]} exited: {tail[:500]}"
                )
            exited_key = labels.get("rplay.stream_key") or ""
            if exited_key:
                instance_id = labels.get("rplay.instance_id") or ""
                clear_marker(
                    self.state_dir,
                    "merging",
                    (
                        f"{exited_key}:{instance_id}"
                        if instance_id
                        else exited_key
                    ),
                )
                exit_code = self._exit_code(container_id)
                if exit_code == 0:
                    self._attempts.pop(exited_key, None)
                    self._no_fragment_counts.pop(exited_key, None)
                else:
                    count, _ = self._attempts.get(exited_key, (0, 0.0))
                    count += 1
                    delay = min(
                        self.max_restart_backoff_seconds,
                        self.restart_cooldown_seconds * (2 ** (count - 1)),
                    )
                    self._attempts[exited_key] = (count, now + delay)
                    if exit_code == RECORDER_EXIT_NO_FRAGMENTS:
                        no_frag = self._no_fragment_counts.get(exited_key, 0) + 1
                        self._no_fragment_counts[exited_key] = no_frag
                        if no_frag == 3:
                            self._notify_download_failed(
                                creator_oid=labels.get("rplay.creator_oid") or "",
                                creator_name=labels.get("rplay.creator_name") or "",
                                title="",
                                key=exited_key,
                                detail=(
                                    "Recorder exited without recording fragments "
                                    "3 times in a row."
                                ),
                            )
                    else:
                        self._no_fragment_counts.pop(exited_key, None)
                        if exit_code is not None and exit_code != 1:
                            self._notify_download_failed(
                                creator_oid=labels.get("rplay.creator_oid") or "",
                                creator_name=labels.get("rplay.creator_name") or "",
                                title="",
                                key=exited_key,
                                detail=f"Recorder container exited with code {exit_code}.",
                            )
        self._remove_container(container_id)

    def _scan_containers(self, containers: list[dict], now: float) -> list[tuple[dict, dict]]:
        running: list[tuple[dict, dict]] = []
        for container in containers:
            labels = container.get("Labels") or {}
            if labels.get(self.LABEL) != "1":
                continue
            state = str(container.get("State", "")).lower()
            container_id = container.get("Id")
            if state == "created":
                # A crash between create and start can leave a stuck created container.
                if isinstance(container_id, str) and container_id:
                    self._remove_container(container_id)
            elif state in {"running", "restarting"}:
                running.append((container, labels))
            elif state in {"exited", "dead", "removing"}:
                self._handle_exited_container(container_id, labels, now)
        return running

    def poll_containers(self) -> None:
        """Process ended containers even when nobody is live."""
        try:
            containers = self.client.list_containers(all_containers=True)
        except Exception as exc:
            self.logger.warning(f"Could not query recorder containers: {exc}")
            return
        self._scan_containers(containers, self._clock())

    def ensure_recording(self, stream: Any, creator_name: str) -> bool:
        creator_oid = stream.creator_oid
        key = stream_key(creator_oid, stream.stream_start_time)
        if has_marker(
            self.state_dir,
            "blocked",
            key,
            max_age_seconds=self.BLOCKED_MARKER_TTL_SECONDS,
        ):
            self.logger.debug(
                f"Recorder skipped for {creator_name}: stream already blocked"
            )
            return False
        try:
            containers = self.client.list_containers(all_containers=True)
        except Exception as exc:
            self.logger.warning(f"Could not query recorder containers: {exc}")
            self._notify_start_failure(stream, creator_oid, creator_name, key)
            return False

        active = False
        now = self._clock()
        for container, labels in self._scan_containers(containers, now):
            if labels.get("rplay.creator_oid") != creator_oid:
                continue
            container_key = labels.get("rplay.stream_key") or ""
            instance_id = labels.get("rplay.instance_id") or ""
            marker_key = (
                f"{container_key}:{instance_id}" if instance_id else container_key
            )
            if container_key and has_marker(
                self.state_dir, "merging", marker_key
            ):
                continue
            active = True

        if active:
            self.logger.debug(f"Recorder container already active for {creator_name}")
            return False

        failures, next_allowed = self._attempts.get(key, (0, 0.0))
        if now < next_allowed:
            return False

        job = {
            "creator_oid": creator_oid,
            "creator_name": creator_name,
            "title": str(getattr(stream, "title", "") or ""),
            "stream_oid": str(getattr(stream, "oid", "") or ""),
            "stream_started_at": stream.stream_start_time.isoformat(),
            "api_base_url": self.api_base_url,
        }
        instance_id = uuid.uuid4().hex
        env = dict(self.base_env)
        env["RECORD_JOB"] = json.dumps(job, ensure_ascii=False)
        env["RECORD_INSTANCE_ID"] = instance_id
        labels = {
            self.LABEL: "1",
            "rplay.creator_oid": creator_oid,
            "rplay.creator_name": creator_name,
            "rplay.stream_oid": job["stream_oid"],
            "rplay.stream_key": key,
            "rplay.stream_started_at": job["stream_started_at"],
            "rplay.instance_id": instance_id,
        }
        binds = [
            f"{self.archive_source}:/app/archive",
            f"{self.runtime_source}:/run/rplay:ro",
            f"{self.state_source}:{self.state_target}",
        ]
        if self.staging_source:
            binds.append(f"{self.staging_source}:{self.staging_target}")
        name = f"rplay-rec-{creator_oid[:12]}-{int(time.time() * 1000)}"
        try:
            container_id = self.client.create_container(
                image=self.image,
                name=name,
                cmd=["python", "record_worker.py"],
                env=env,
                labels=labels,
                binds=binds,
            )
            try:
                self.client.start_container(container_id)
            except Exception:
                self._remove_container(container_id)
                raise
        except Exception as exc:
            self.logger.error(
                f"Failed to start recorder container for {creator_name}: {exc}"
            )
            failures += 1
            delay = min(
                self.max_restart_backoff_seconds,
                self.restart_cooldown_seconds * (2 ** (failures - 1)),
            )
            self._attempts[key] = (failures, now + delay)
            self._notify_start_failure(stream, creator_oid, creator_name, key)
            return False

        self.logger.info(
            f"Started recorder container {name} for {creator_name} "
            f"(stream {job['stream_oid'] or creator_oid})"
        )
        return True
