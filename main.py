"""Entry point for rplay-live-dl."""

import logging
import os
import sys
import tomllib
from pathlib import Path

from dotenv import load_dotenv

from core.config import DEFAULT_CONFIG_PATH, ConfigError, read_app_config
from core.constants import DEFAULT_RPLAY_API_BASE_URL
from core.container_recorder import ContainerRecordingBackend
from core.downloader import StreamDownloader
from core.env import EnvConfig, EnvConfigError, load_env
from core.logger import cleanup_old_logs, configure_logging, setup_logger
from core.notification_store import NotificationStore
from core.notifications import STARTUP_AUTH_DETAIL, DiscordNotifierRouter
from core.orphan_recovery import recover_orphaned_sessions
from core.rplay import RPlayAPI, RPlayAPIError, RPlayAuthError, RPlayBrowserCheckError
from core.scheduler import run_scheduler
from models.notification import Notification, NotificationKind


def _read_version() -> str:
    pyproject_path = Path(__file__).parent / "pyproject.toml"
    with open(pyproject_path, "rb") as f:
        data = tomllib.load(f)
    return data["tool"]["poetry"]["version"]


__version__ = _read_version()


def _warn_about_orphaned_downloads(
    logger: logging.Logger, skip_creators: set[str] | None = None
) -> None:
    """List leftovers of interrupted recordings, which nothing else revisits."""
    # Runs after recovery, so it lists only what recovery could not fix. That
    # includes .part-FragN and .ytdl artifacts, which may be torn mid-write and
    # would merge into broken video.
    archive = Path.cwd() / StreamDownloader.ARCHIVE_DIR
    if not archive.is_dir():
        return

    # *.part* covers .part, .part-FragN and .part-FragN.part in one pattern,
    # so the three patterns are disjoint and need no dedup.
    patterns = ("[0-9]*_*.ts", "*.part*", "*.ytdl")
    orphans = sorted(
        path
        for pattern in patterns
        for path in archive.glob(f"*/{pattern}")
        if not skip_creators or path.parent.name not in skip_creators
    )
    if not orphans:
        return

    logger.warning(
        f"Found {len(orphans)} file(s) left behind by interrupted recordings:"
    )
    for path in orphans[:10]:
        logger.warning(f"  {path.relative_to(archive)}")
    if len(orphans) > 10:
        logger.warning(f"  ... and {len(orphans) - 10} more")


def main() -> None:
    load_dotenv()

    # Validate env before configuring logging so invalid values fail fast.
    try:
        env = load_env()
    except EnvConfigError as e:
        print(f"Configuration error: {e}", file=sys.stderr)
        sys.exit(1)
    except ValueError as e:
        print(f"Invalid configuration: {e}", file=sys.stderr)
        sys.exit(1)
    except Exception as e:
        print(f"Unexpected error loading configuration: {e}", file=sys.stderr)
        sys.exit(1)

    configure_logging(env)
    logger = setup_logger("Main")
    logger.info("Environment configuration loaded successfully")
    # configure_logging registered the webhook and tokens with the shared redactor.
    store = None
    try:
        store = NotificationStore(env.state_db_path)
    except Exception as exc:
        logger.warning(
            f"Could not open notification state database; falling back to memory: {exc}"
        )
    notifier = DiscordNotifierRouter(
        alert_url=env.discord_webhook_url.get_secret_value(),
        events=env.discord_events,
        logger=logger,
        store=store,
    )
    try:
        _run_application(env, logger, notifier)
    finally:
        notifier.close()
        if store is not None:
            store.close()


def _run_application(
    env: EnvConfig, logger: logging.Logger, notifier: DiscordNotifierRouter
) -> None:
    try:
        removed = cleanup_old_logs()
        if removed > 0:
            logger.info(f"Cleaned up {removed} old log file(s)")
    except Exception as e:
        logger.warning(f"Failed to cleanup old logs: {e}")

    # Same apiBaseUrl the monitor applies from config.yaml on each poll.
    try:
        api_base_url = read_app_config(DEFAULT_CONFIG_PATH).api_base_url
    except ConfigError as exc:
        # The scheduler owns hard config failures, so probe with the default URL.
        logger.warning(
            f"Could not load config for credential check "
            f"(using default API URL): {exc}"
        )
        api_base_url = DEFAULT_RPLAY_API_BASE_URL

    recording_backend = None
    if env.recording_backend == "container":
        recording_backend = ContainerRecordingBackend(
            image=env.recorder_image,
            archive_source=env.recorder_archive_source,
            runtime_source=env.recorder_runtime_source,
            state_source=env.recorder_state_source,
            staging_source=env.recorder_staging_source,
            base_env=_recorder_base_env(env),
            api_base_url=api_base_url,
            logger=logger,
            state_dir=str(Path(env.state_db_path).parent),
            notifier=notifier,
            socket_path=env.docker_socket_path,
        )

    # Before the scheduler polls: recover leftover fragments. Container mode
    # does not scan archive because a still-running legacy recorder may write it.
    skip_creators: set[str] | None = None
    if recording_backend is not None:
        try:
            skip_creators = recording_backend.active_creator_names()
        except Exception as e:
            logger.warning(f"Failed to list active recorder containers: {e}")
    try:
        recover_orphaned_sessions(
            logger,
            reserve_gb=env.merge_min_free_disk_gb,
            space_multiplier=env.merge_space_multiplier,
            notifier=notifier,
            staging_dir=env.staging_dir,
            include_archive=env.recording_backend != "container",
            skip_creators=skip_creators,
        )
    except Exception as e:
        # Recovery is best-effort housekeeping and must never block startup.
        logger.warning(f"Failed to recover orphaned recordings: {e}")

    if recording_backend is None or skip_creators is not None:
        _warn_about_orphaned_downloads(logger, skip_creators)

    api_client = RPlayAPI(
        base_url=api_base_url,
        user_oid=env.user_oid,
        refresh_token=env.refresh_token,
        token_refresh_leeway_seconds=env.token_refresh_leeway_seconds,
        browser_pass_file=env.browser_pass_file,
    )
    try:
        try:
            api_client.validate_credentials()
            logger.info("API credentials validated successfully")
        except RPlayAuthError as exc:
            notifier.notify(
                Notification(NotificationKind.AUTH_FAILED, detail=STARTUP_AUTH_DETAIL)
            )
            logger.error(
                f"Authentication failed: {exc}. "
                "Please update REFRESH_TOKEN and USER_OID in your .env file, then restart."
            )
            sys.exit(1)
        except RPlayBrowserCheckError as exc:
            logger.warning(
                f"Browser check failed at startup (continuing; will retry while running): {exc}"
            )
        except RPlayAPIError as exc:
            # RPlayConnectionError is an RPlayAPIError, the monitor owns retries.
            logger.warning(
                f"Could not verify credentials due to API error "
                f"(continuing; will retry while running): {exc}"
            )

        # Share the validated client so monitoring retains its acquired JWT.
        try:
            run_scheduler(
                env=env,
                logger=logger,
                version=__version__,
                api_client=api_client,
                notifier=notifier,
                recording_backend=recording_backend,
            )
        except Exception as e:
            logger.exception(f"Scheduler error: {e}")
            sys.exit(1)
    finally:
        api_client.close()


def _recorder_base_env(env: EnvConfig) -> dict[str, str]:
    values = {
        "USER_OID": env.user_oid,
        "REFRESH_TOKEN": env.refresh_token,
        "TOKEN_REFRESH_LEEWAY_SECONDS": env.token_refresh_leeway_seconds,
        "BROWSER_PASS_FILE": env.browser_pass_file,
        "STATE_DB_PATH": env.state_db_path,
        "STAGING_DIR": env.staging_dir,
        "DISCORD_WEBHOOK_URL": env.discord_webhook_url.get_secret_value(),
        "DISCORD_WEBHOOK_EVENTS": env.discord_webhook_events,
        "LOG_LEVEL": env.log_level,
        "LOG_MAX_SIZE_MB": env.log_max_size_mb,
        "LOG_BACKUP_COUNT": env.log_backup_count,
        "LOG_RETENTION_DAYS": env.log_retention_days,
        "LOG_YTDLP_INTERNAL": env.log_ytdlp_internal,
        "MIN_FREE_DISK_GB": env.min_free_disk_gb,
        "MERGE_MIN_FREE_DISK_GB": env.merge_min_free_disk_gb,
        "MERGE_SPACE_MULTIPLIER": env.merge_space_multiplier,
        "PYTHONUNBUFFERED": "1",
        "TZ": os.environ.get("TZ", ""),
    }
    return {
        key: str(value)
        for key, value in values.items()
        if value is not None and str(value) != ""
    }


if __name__ == "__main__":
    main()
