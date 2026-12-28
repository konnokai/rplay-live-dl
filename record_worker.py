"""One-shot recorder container entrypoint.

Reads RECORD_JOB from the environment, records the signed RPlay stream to raw
MPEG-TS fragments in the staging/archive volume, merges them to MP4, writes
notifications to the shared SQLite outbox (or sends them if SQLite is
unavailable), and exits.
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import subprocess
import sys
import threading
import traceback
from datetime import datetime, timezone
from pathlib import Path

from pathvalidate import sanitize_filename

from core.constants import (
    DEFAULT_MERGE_TIMEOUT_SECONDS,
    DEFAULT_RPLAY_API_BASE_URL,
    RECORDER_EXIT_ERROR,
    RECORDER_EXIT_NO_FRAGMENTS,
)
from core.disk_space import InsufficientMergeSpaceError, ensure_merge_space
from core.downloader import StreamDownloader
from core.env import load_env
from core.logger import configure_logging, setup_logger
from core.notification_store import NotificationStore
from core.notifications import (
    INSUFFICIENT_RECORDING_SPACE_DETAIL,
    INSUFFICIENT_SPACE_DETAIL,
    DiscordNotifierRouter,
)
from core.orphan_recovery import (
    install_merge_output_without_overwrite,
    publish_staged_output,
)
from core.recorder_state import (
    clear_marker,
    has_marker,
    set_marker,
    stream_key,
)
from core.recording_metadata import recording_metadata
from core.rplay import (
    RPlayAPI,
    RPlayAuthError,
    RPlayBrowserCheckError,
)
from core.utils import (
    fit_filename_component_bytes,
    format_merge_failure,
    merge_ts_files_to_mp4,
    terminate_child_processes,
)
from models.download import MergeJobSpec
from models.notification import Notification, NotificationKind


def _build_output_paths(
    creator_name: str,
    title: str,
    stream_start_time: datetime,
    output_dir: Path,
    archive_dir: Path | None = None,
) -> tuple[Path, Path]:
    safe_title = sanitize_filename(title, replacement_text="_") or "untitled"
    date_str = stream_start_time.astimezone().strftime("%Y-%m-%d")
    archive_dir = archive_dir or output_dir
    base = fit_filename_component_bytes(
        archive_dir / f"#{creator_name} {date_str} {safe_title}.mp4"
    )
    temp_seed = output_dir / f".{base.stem}.mp4"
    return base, fit_filename_component_bytes(temp_seed, appended_suffix=".merging")


def _adopt_part_files(output_dir: Path, session_prefix: str) -> list[Path]:
    """Rename leftover yt-dlp .ts.part files to .ts so the final merge includes them."""
    adopted: list[Path] = []
    for part in sorted(output_dir.glob(f"{session_prefix}*.ts.part")):
        try:
            if part.stat().st_size == 0:
                continue
        except OSError:
            continue
        target = part.with_suffix("")
        base = target
        suffix = 1
        while target.exists():
            target = base.with_name(f"{base.stem}_part{suffix}{base.suffix}")
            suffix += 1
        try:
            part.rename(target)
            adopted.append(target)
        except OSError:
            continue
    return adopted


def _collect_fragments(output_dir: Path, session_prefix: str) -> list[Path]:
    files: list[Path] = []
    for path in sorted(output_dir.glob(f"{session_prefix}*.ts")):
        try:
            if path.stat().st_size > 0:
                files.append(path)
            else:
                path.unlink(missing_ok=True)
        except OSError:
            continue
    return files


class _StopControl:
    """Stop recording children on SIGTERM, but let an active merge finish."""

    def __init__(self) -> None:
        self.stop_requested = threading.Event()
        self.merging = False
        self.downloader: StreamDownloader | None = None

    def handle_signal(self, signum, frame) -> None:
        self.stop_requested.set()
        if self.downloader is not None:
            self.downloader.request_stop()
        if not self.merging:
            terminate_child_processes()


def _safe_set_marker(state_dir: str, kind: str, key: str, logger) -> None:
    try:
        set_marker(state_dir, kind, key)
    except Exception as exc:
        logger.warning(f"Could not write {kind} recorder marker: {exc}")


def _is_normal_end_message(message: str) -> bool:
    lower = message.lower()
    return (
        not message.strip()
        or "not live" in lower
        or "produced no output file" in lower
    )


def _merge(
    ts_files: list[Path],
    output_dir: Path,
    archive_dir: Path,
    job: MergeJobSpec,
    *,
    staged: bool,
    reserve_gb: float,
    space_multiplier: float,
    logger,
) -> Path:
    base_path, temp_path = _build_output_paths(
        job.creator_name,
        job.title,
        job.stream_start_time,
        output_dir,
        archive_dir,
    )
    try:
        temp_path.unlink(missing_ok=True)
    except OSError as exc:
        raise RuntimeError(f"could not clear stale merge output: {exc}") from exc
    try:
        ensure_merge_space(ts_files, temp_path, reserve_gb, space_multiplier)
        merge_ts_files_to_mp4(
            ts_files,
            temp_path,
            lambda command: subprocess.run(
                command,
                check=True,
                timeout=DEFAULT_MERGE_TIMEOUT_SECONDS,
                capture_output=True,
                text=True,
            ),
            metadata=recording_metadata(job),
        )
        if not temp_path.is_file() or temp_path.stat().st_size == 0:
            raise RuntimeError("merge produced no output")
        if staged:
            output_path = publish_staged_output(
                logger,
                temp_path,
                base_path,
                reserve_bytes=int(reserve_gb * 1024**3),
            )
        else:
            output_path = install_merge_output_without_overwrite(
                logger, temp_path, base_path
            )
        if not output_path.is_file() or output_path.stat().st_size == 0:
            raise RuntimeError("installed merge output is invalid")
        for ts_file in ts_files:
            try:
                ts_file.unlink(missing_ok=True)
            except OSError as exc:
                logger.warning(f"Could not remove merged fragment {ts_file.name}: {exc}")
        return output_path
    except BaseException:
        try:
            temp_path.unlink(missing_ok=True)
        except OSError:
            pass
        raise


def main() -> int:
    try:
        env = load_env()
    except Exception as exc:
        print(f"Recorder configuration error: {exc}", file=sys.stderr)
        return RECORDER_EXIT_ERROR
    configure_logging(env)
    logger = setup_logger("Recorder")

    try:
        job = json.loads(os.environ["RECORD_JOB"])
    except Exception as exc:
        logger.error(f"Invalid RECORD_JOB: {exc}")
        return RECORDER_EXIT_ERROR

    creator_oid = str(job["creator_oid"])
    creator_name = str(job["creator_name"])
    title = str(job.get("title") or "")
    stream_oid = str(job.get("stream_oid") or "")
    api_base_url = str(job.get("api_base_url") or DEFAULT_RPLAY_API_BASE_URL).rstrip("/")
    try:
        started_raw = str(job["stream_started_at"]).replace("Z", "+00:00")
        stream_start_time = datetime.fromisoformat(started_raw)
        if stream_start_time.tzinfo is None:
            stream_start_time = stream_start_time.replace(tzinfo=timezone.utc)
    except Exception as exc:
        logger.error(f"Invalid stream_started_at in RECORD_JOB: {exc}")
        return RECORDER_EXIT_ERROR

    recording_started_at = datetime.now(timezone.utc)
    session_key = f"{creator_oid}:{int(recording_started_at.timestamp() * 1000)}"
    notify_key = stream_key(creator_oid, stream_start_time)
    instance_id = os.environ.get("RECORD_INSTANCE_ID", "").strip()
    merge_marker_key = (
        f"{notify_key}:{instance_id}" if instance_id else notify_key
    )
    state_dir = str(Path(env.state_db_path).parent)
    session_prefix = recording_started_at.astimezone().strftime("%Y%m%d_%H%M%S_")
    archive_dir = Path.cwd() / StreamDownloader.ARCHIVE_DIR / creator_name
    if env.staging_dir.strip():
        date_dir = recording_started_at.astimezone().strftime("%Y%m%d")
        output_dir = (
            Path(env.staging_dir.strip()) / date_dir / "rplay-live-dl" / creator_name
        )
    else:
        output_dir = archive_dir
    output_dir.mkdir(parents=True, exist_ok=True)

    store = None
    try:
        store = NotificationStore(env.state_db_path)
    except Exception as exc:
        logger.warning(f"Could not open notification state database: {exc}")
    notifier = DiscordNotifierRouter(
        alert_url=env.discord_webhook_url.get_secret_value(),
        events=env.discord_events,
        logger=logger,
        store=store,
        write_only=store is not None,
    )
    api = RPlayAPI(
        base_url=api_base_url,
        user_oid=env.user_oid,
        refresh_token=env.refresh_token,
        token_refresh_leeway_seconds=env.token_refresh_leeway_seconds,
        browser_pass_file=env.browser_pass_file,
    )

    def notify(event: Notification, *, key: str | None = None) -> None:
        notifier.notify(
            event,
            key=notify_key if key is None else key,
            cooldown=3600,
        )

    control = _StopControl()
    signal.signal(signal.SIGTERM, control.handle_signal)
    signal.signal(signal.SIGINT, control.handle_signal)

    try:
        if env.min_free_disk_gb > 0:
            free_bytes = shutil.disk_usage(output_dir).free
            if free_bytes < int(env.min_free_disk_gb * (1024**3)):
                logger.error(
                    f"[{creator_name}] Insufficient free disk space to start recording"
                )
                notify(
                    Notification(
                        NotificationKind.DOWNLOAD_FAILED,
                        creator=creator_name,
                        creator_oid=creator_oid,
                        title=title,
                        detail=INSUFFICIENT_RECORDING_SPACE_DETAIL,
                    )
                )
                return 1
        try:
            stream_url = api.get_stream_url(creator_oid)
        except RPlayBrowserCheckError:
            logger.error(f"[{creator_name}] Browser check required")
            notify(Notification(NotificationKind.BROWSER_CHECK), key="")
            return 1
        except RPlayAuthError:
            logger.error(f"[{creator_name}] Authentication failed")
            notify(Notification(NotificationKind.AUTH_FAILED), key="")
            return 1
        except Exception as exc:
            message = str(exc)
            if _is_normal_end_message(message):
                logger.info(
                    f"[{creator_name}] Stream ended before recording: {message}"
                )
                return RECORDER_EXIT_NO_FRAGMENTS
            logger.error(f"[{creator_name}] Could not get playback URL: {message}")
            if "playback denied" in message.lower():
                if has_marker(state_dir, "recorded", notify_key):
                    logger.warning(
                        f"[{creator_name}] Recorded stream now denied playback"
                    )
                    return RECORDER_EXIT_NO_FRAGMENTS
                _safe_set_marker(state_dir, "blocked", notify_key, logger)
                notify(
                    Notification(
                        NotificationKind.BLOCKED,
                        creator=creator_name,
                        creator_oid=creator_oid,
                        title=title,
                    )
                )
            else:
                notify(
                    Notification(
                        NotificationKind.DOWNLOAD_FAILED,
                        creator=creator_name,
                        creator_oid=creator_oid,
                        title=title,
                    )
                )
            return 1

        if control.stop_requested.is_set():
            return 0

        state = {"auth_failed": False, "blocked": False, "failure": ""}

        def on_auth_error(_event) -> None:
            state["auth_failed"] = True

        def on_failure(event) -> None:
            state["failure"] = str(getattr(event, "error_message", "") or "")

        def on_error(_message: str) -> None:
            state["blocked"] = True

        def on_complete(_event) -> None:
            pass

        downloader = StreamDownloader(
            creator_name=creator_name,
            on_download_error=on_error,
            on_download_auth_error=on_auth_error,
            session_key=session_key,
            output_dir=output_dir,
            output_extension=".ts",
            filename_prefix=session_prefix,
            on_download_complete=on_complete,
            on_download_failure=on_failure,
            stream_url_resolver=lambda: api.get_stream_url(creator_oid),
        )
        control.downloader = downloader
        logger.info(f'[{creator_name}] 🔴 Live (recorder container): "{title}"')
        downloader.download(stream_url, title)
        if downloader.download_thread is not None:
            downloader.download_thread.join()

        _adopt_part_files(output_dir, session_prefix)
        ts_files = _collect_fragments(output_dir, session_prefix)
        failure = state["failure"]
        failure_lower = failure.lower()
        if ts_files:
            _safe_set_marker(state_dir, "recorded", notify_key, logger)
        recorded = bool(ts_files) or has_marker(
            state_dir, "recorded", notify_key
        )
        blocked = (
            state["blocked"]
            or "playback denied" in failure_lower
            or "http error 403" in failure_lower
            or "http error 404" in failure_lower
        )
        if blocked and not recorded:
            _safe_set_marker(state_dir, "blocked", notify_key, logger)
            notify(
                Notification(
                    NotificationKind.BLOCKED,
                    creator=creator_name,
                    creator_oid=creator_oid,
                    title=title,
                )
            )
        if state["auth_failed"]:
            notify(Notification(NotificationKind.AUTH_FAILED), key="")
        if not ts_files:
            if state["auth_failed"]:
                return 1
            if blocked:
                if not recorded:
                    return 1
                logger.warning(
                    f"[{creator_name}] Recorded stream stopped producing fragments"
                )
                return RECORDER_EXIT_NO_FRAGMENTS
            if _is_normal_end_message(failure):
                logger.info(
                    f"[{creator_name}] Stream ended before recording produced fragments"
                )
                return RECORDER_EXIT_NO_FRAGMENTS
            logger.error(
                f"[{creator_name}] Recording produced no fragments: {failure}"
            )
            notify(
                Notification(
                    NotificationKind.DOWNLOAD_FAILED,
                    creator=creator_name,
                    creator_oid=creator_oid,
                    title=title,
                )
            )
            return 1

        merge_job = MergeJobSpec(
            session_key=session_key,
            creator_name=creator_name,
            title=title,
            stream_start_time=stream_start_time,
            output_dir=output_dir,
            session_prefix=session_prefix,
            creator_oid=creator_oid,
            stream_oid=stream_oid or None,
            recording_started_at=recording_started_at,
        )
        control.merging = True
        _safe_set_marker(state_dir, "merging", merge_marker_key, logger)
        try:
            try:
                output_path = _merge(
                    ts_files,
                    output_dir,
                    archive_dir,
                    merge_job,
                    staged=bool(env.staging_dir.strip()),
                    reserve_gb=env.merge_min_free_disk_gb,
                    space_multiplier=env.merge_space_multiplier,
                    logger=logger,
                )
            except Exception as exc:
                logger.error(
                    f"[{creator_name}] Merge failed: {format_merge_failure(exc)}"
                )
                notify(
                    Notification(
                        NotificationKind.MERGE_FAILED,
                        creator=creator_name,
                        creator_oid=creator_oid,
                        title=title,
                        detail=(
                            INSUFFICIENT_SPACE_DETAIL
                            if isinstance(exc, InsufficientMergeSpaceError)
                            else ""
                        ),
                    )
                )
                return 1
            logger.info(f"[{creator_name}] ✅ Merge completed: {output_path}")
            notify(
                Notification(
                    NotificationKind.MERGE_COMPLETED,
                    creator=creator_name,
                    creator_oid=creator_oid,
                    title=title,
                    output_file=output_path.name,
                )
            )
            return 0
        finally:
            clear_marker(state_dir, "merging", merge_marker_key)
    finally:
        try:
            notifier.close()
        finally:
            if store is not None:
                store.close()
            api.close()


def run() -> int:
    try:
        return main()
    except Exception:
        traceback.print_exc()
        return RECORDER_EXIT_ERROR


if __name__ == "__main__":
    sys.exit(run())
