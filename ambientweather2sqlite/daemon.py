import json
import logging
import math
import shutil
import signal
import sqlite3
import sys
import threading
import time
from collections.abc import Callable, Generator, Iterable
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial
from http.client import HTTPException
from logging.handlers import RotatingFileHandler
from pathlib import Path
from types import FrameType

from ambientweather2sqlite.awparser import extract_station_time, extract_values
from ambientweather2sqlite.receiver_fetch import FetchRecord
from ambientweather2sqlite.server import Server

from .alerts import AlertNotifier
from .database import insert_observation, record_receiver_fetch
from .exceptions import InvalidTimestampError, ReceiverIdentityMismatch
from .ha_discovery import build_discovery_messages
from .metadata import CollectedPage, fetch_metadata
from .metadata_refresh import MetadataRefreshState
from .metadata_snapshot import MetadataSnapshot
from .models import (
    AlertConfig,
    ColumnUnitMap,
    IdentityStateReader,
    IdentityVerifier,
    LabelMap,
    LiveData,
    MqttConfig,
    Observation,
    ReceiverIdentityState,
    RecoveryConfig,
    RediscoveryConfig,
)
from .mqtt import MqttError, publish, publish_message
from .receiver_diagnostics import format_receiver_mismatch
from .recovery import monitor_collection
from .rediscovery import StationRediscovery, create_rediscovery
from .station_http import observe_fetches, station_get

# Cap the rotating daemon log so it cannot grow without bound on a
# long-running deployment: up to 4 files of ~5 MB each (~20 MB total).
_LOG_MAX_BYTES = 5 * 1024 * 1024
_LOG_BACKUP_COUNT = 3
# During an outage, double the wait after each consecutive failed attempt up
# to this cap, so a long outage costs the receiver one attempt per 10 minutes.
_MAX_FAILURE_BACKOFF_SECONDS = 600


class _JsonFormatter(logging.Formatter):
    """Format log records as single-line JSON (JSONL)."""

    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "timestamp": self.formatTime(record),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info and record.exc_info[0] is not None:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def _configure_logging(
    log_path: Path,
    *,
    log_format: str = "text",
) -> logging.Logger:
    """Set up rotating file logging with the requested format.

    A size-capped rotating handler keeps the daemon log bounded no matter how
    long the collector runs.
    """
    logger = logging.getLogger("ambientweather2sqlite")
    logger.setLevel(logging.INFO)
    # The logger is a process-global singleton, so drop any handler from a
    # previous call before adding a new one - otherwise repeated setup leaks
    # open files and duplicates every log line.
    for existing in list(logger.handlers):
        logger.removeHandler(existing)
        existing.close()

    handler = RotatingFileHandler(
        str(log_path),
        maxBytes=_LOG_MAX_BYTES,
        backupCount=_LOG_BACKUP_COUNT,
        encoding="utf-8",
    )
    if log_format == "json":
        handler.setFormatter(_JsonFormatter())
    else:
        handler.setFormatter(
            logging.Formatter(
                "%(asctime)s - %(name)s - %(levelname)s - %(message)s",
            ),
        )
    logger.addHandler(handler)
    return logger


def clear_lines(n: int) -> None:
    for _ in range(n):
        print("\033[A\033[K", end="")


def wait_for_next_update(deadline: float, *, show_countdown: bool = True) -> None:
    """Sleep until the monotonic deadline.

    On an interactive terminal a live countdown is redrawn on a single line
    with a carriage return. When stdout is captured to a file or the journal,
    those escapes accumulate as noise instead of overwriting the line, so
    non-interactive callers disable the countdown and simply sleep.
    """
    if not show_countdown:
        if (remaining := deadline - time.monotonic()) > 0:
            time.sleep(remaining)
        return
    while (remaining := deadline - time.monotonic()) > 0:
        print(f"\033[KNext update in {math.ceil(remaining)} seconds", end="\r")
        time.sleep(min(1.0, remaining))


def failure_backoff_seconds(period_seconds: int, consecutive_failures: int) -> int:
    """Return the wait after the nth consecutive failure: 1, 2, 4... periods.

    The cap is ten minutes, or the polling interval itself when that is longer.
    """
    doublings = min(max(consecutive_failures - 1, 0), 16)
    return min(
        period_seconds << doublings,
        max(period_seconds, _MAX_FAILURE_BACKOFF_SECONDS),
    )


def next_deadline(epoch: float, period_seconds: int, now: float) -> float:
    """Return the next fetch deadline aligned to epoch + n * period.

    Aligning deadlines to a fixed epoch keeps samples evenly spaced no matter
    how long each fetch takes, and skips any slots that were missed entirely.
    """
    intervals = math.floor((now - epoch) / period_seconds) + 1
    return epoch + intervals * period_seconds


@contextmanager
def _sigterm_handler(logger: logging.Logger | None = None) -> Generator[None]:
    """Translate SIGTERM into an interrupt while preserving a restorable handler."""
    active_logger = logger if logger is not None else logging.getLogger(__name__)
    if threading.current_thread() is not threading.main_thread():
        active_logger.warning(
            "SIGTERM translator not installed: daemon started outside the main "
            "thread; graceful SIGTERM shutdown depends on the main-thread handler",
        )
        yield
        return
    previous = signal.getsignal(signal.SIGTERM)
    if previous is None:
        active_logger.warning(
            "SIGTERM translator not installed: preserving an opaque native handler; "
            "graceful SIGTERM shutdown depends on that handler",
        )
        yield
        return

    def _raise_keyboard_interrupt(_signum: int, _frame: FrameType | None) -> None:
        raise KeyboardInterrupt

    try:
        signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)
        yield
    finally:
        signal.signal(signal.SIGTERM, previous)


def fetch_once(
    live_data_url: str,
    *,
    verify_identity: IdentityVerifier | None = None,
    config_path: Path | None = None,
) -> None:
    """Fetch a single observation and print it without writing to the DB."""
    try:
        body = station_get(live_data_url, verify_identity=verify_identity)
        live_data = extract_values(body)
    except (TimeoutError,):
        print("Error: Weather station timed out.", file=sys.stderr)
        sys.exit(1)
    except (ReceiverIdentityMismatch,) as error:
        print(f"Error: {format_receiver_mismatch(error, config_path)}", file=sys.stderr)
        sys.exit(1)
    except (HTTPException,) as e:
        print(f"Error: {e}", file=sys.stderr)
        sys.exit(1)
    if not live_data:
        print(
            "Warning: parsed 0 sensors - the station page format may have changed",
            file=sys.stderr,
        )
    print(json.dumps(live_data, indent=4))


def _print_observation(labels: dict[str, str], live_data: dict) -> int:
    """Print the labeled observation and return the line count to clear next."""
    header = f"Updated at: {datetime.now()}"
    print(header)
    labeled_data = {labels.get(key, key): value for key, value in live_data.items()}
    pretty_data = json.dumps(labeled_data, indent=4)
    print(pretty_data)
    columns = max(1, shutil.get_terminal_size().columns)
    return sum(
        max(1, math.ceil(len(line) / columns))
        for text in (header, pretty_data)
        for line in text.split("\n")
    )


def _status(message: str, *, interactive: bool) -> int:
    """Print a one-line status update, returning lines for the next redraw.

    Interactive callers clear the single status line before the next frame;
    captured streams never rewrite lines, so nothing needs clearing.
    """
    if interactive:
        width = max(0, shutil.get_terminal_size().columns - 1)
        message = message.encode("unicode_escape").decode("ascii")
        if len(message) > width:
            message = message[: max(0, width - 3)] + "." * min(3, width)
    print(message)
    return 1 if interactive else 0


def _emit_observation(
    labels: dict[str, str],
    live_data: dict,
    *,
    interactive: bool,
) -> int:
    """Show an observation, returning the line count for the next redraw.

    Interactive terminals get the full labeled JSON redrawn in place each
    cycle. Captured streams get one concise line so the log stays bounded.
    """
    if interactive:
        return _print_observation(labels, live_data)
    # A timezone-aware timestamp stays unambiguous in captured logs that may be
    # correlated across hosts in different timezones.
    print(f"Recorded {len(live_data)} sensors at {datetime.now().astimezone()}")
    return 0


def _publish_observation(
    logger: logging.Logger,
    mqtt_config: MqttConfig | None,
    live_data: dict,
) -> None:
    if mqtt_config is None:
        return
    try:
        publish(mqtt_config, json.dumps(live_data))
    except (MqttError, OSError) as e:
        logger.warning("MQTT publish failed: %s", e)


def _publish_discovery(
    logger: logging.Logger,
    mqtt_config: MqttConfig | None,
    labels: LabelMap,
    column_to_unit: ColumnUnitMap,
) -> None:
    """Publish retained Home Assistant discovery configs, once at startup."""
    if mqtt_config is None or not mqtt_config.discovery:
        return
    if not labels:
        logger.warning("Skipping MQTT discovery: no sensor metadata available")
        return
    try:
        for topic, payload in build_discovery_messages(
            labels,
            column_to_unit,
            mqtt_config,
        ):
            publish_message(mqtt_config, topic, payload, retain=True)
    except (MqttError, OSError) as e:
        logger.warning("MQTT discovery publish failed: %s", e)


def _refresh_metadata(  # noqa: PLR0913
    database_path: str,
    live_data_url: str,
    labels: LabelMap,
    column_to_unit: ColumnUnitMap,
    logger: logging.Logger,
    mqtt_config: MqttConfig | None,
    *,
    observed_sensor_names: Iterable[str] = (),
    verify_identity: IdentityVerifier | None = None,
    allow_database_seed: Callable[[], bool] | None = None,
    identity_state: IdentityStateReader | None = None,
    metadata_state: MetadataRefreshState | None = None,
    collected_page: CollectedPage | None = None,
) -> bool:
    """Refresh persisted metadata and discovery state after schema changes."""
    state = metadata_state or MetadataRefreshState(labels, column_to_unit)
    try:
        snapshot = fetch_metadata(
            database_path,
            live_data_url,
            previous=None if state.database_seed_allowed else state.snapshot,
            verify_identity=verify_identity,
            identity_state=identity_state,
            allow_database_seed=allow_database_seed,
            expected_sensor_names=set(observed_sensor_names),
            on_error=logger.info,
            priority="collector",
            collected_page=collected_page,
        )
    except (HTTPException, TimeoutError, sqlite3.Error, OSError) as error:
        logger.info("Metadata refresh failed: %s", error)
        return False
    if snapshot is None:
        return False
    state.apply(snapshot)
    _publish_discovery(logger, mqtt_config, labels, column_to_unit)
    return True


def _record_fetch_success(
    notifier: AlertNotifier | None,
    rediscovery: StationRediscovery | None,
) -> None:
    """Reset reachability failures after parsing a valid receiver page."""
    if notifier is not None:
        notifier.record_fetch_success()
    if rediscovery is not None:
        rediscovery.record_success()


def _relocate_if_needed(
    rediscovery: StationRediscovery | None,
    live_data_url: str,
    on_url_change: Callable[[str], None] | None,
    *,
    interactive: bool,
) -> tuple[str, int]:
    """Count a fetch failure and return the (possibly new) URL and status lines."""
    if rediscovery is None or (new_url := rediscovery.record_failure()) is None:
        return live_data_url, 0
    lines = _status(
        f"Station relocated: now polling {new_url}",
        interactive=interactive,
    )
    if on_url_change is not None:
        on_url_change(new_url)
    return new_url, lines


def _handle_failed_cycle(  # noqa: PLR0913
    notifier: AlertNotifier | None,
    rediscovery: StationRediscovery | None,
    on_url_change: Callable[[str], None] | None,
    live_data_url: str,
    period_seconds: int,
    *,
    interactive: bool = True,
    failure_reason: str | None = None,
    consecutive_failures: int = 1,
) -> tuple[str, int]:
    """Count a failed attempt and back off before the next one.

    The first failure waits one polling interval; each further consecutive
    failure doubles the wait, up to ten minutes. Returns the (possibly
    relocated) live data URL and the number of extra status lines printed for
    the interactive redraw.
    """
    if notifier is not None:
        notifier.record_failure(reason=failure_reason)
    live_data_url, extra_lines = _relocate_if_needed(
        rediscovery,
        live_data_url,
        on_url_change,
        interactive=interactive,
    )
    delay = failure_backoff_seconds(period_seconds, consecutive_failures)
    if delay > period_seconds:
        extra_lines += _status(
            f"Receiver unavailable after {consecutive_failures} attempts; "
            f"next attempt in {delay} s",
            interactive=interactive,
        )
    wait_for_next_update(
        time.monotonic() + delay,
        show_countdown=interactive,
    )
    return live_data_url, extra_lines


@dataclass(frozen=True, slots=True)
class _StoreResult:
    stored: bool
    added_sensor_names: tuple[str, ...] = ()


def _store_observation(
    database_path: str,
    live_data: Observation,
    logger: logging.Logger,
) -> _StoreResult:
    """Store one row, reporting schema changes to the metadata coordinator."""
    try:
        added_sensor_names = insert_observation(database_path, live_data)
    except (InvalidTimestampError, sqlite3.Error) as e:
        logger.warning("Failed to insert observation: %s", e)
        return _StoreResult(stored=False)
    return _StoreResult(stored=True, added_sensor_names=tuple(added_sensor_names))


def _is_stale_observation(
    previous_station_time: str | None,
    station_time: str | None,
    previous_live_data: LiveData | None,
    live_data: LiveData,
) -> bool:
    """Return True when a page merely repeats the last stored reading.

    The station's own reported time (e.g. `CurrTime`) advances only when the
    console refreshes, so an unchanged time marks a stale page whose identical
    data must not become a fabricated per-minute row. When the console exposes
    no such time, fall back to comparing every sensor value. The first poll
    after a (re)start has no previous reading, so the page is treated as fresh
    and stored normally.
    """
    if previous_live_data is None:
        return False
    if (
        station_time is not None
        and previous_station_time is not None
        and station_time != previous_station_time
    ):
        return False
    return live_data == previous_live_data


def _fetch_receiver_page(
    live_data_url: str,
    logger: logging.Logger,
    *,
    interactive: bool,
    verify_identity: IdentityVerifier | None = None,
) -> tuple[str, LiveData, int]:
    """Fetch and parse a page, retaining the diagnostic for each failure kind."""
    try:
        body = station_get(
            live_data_url, verify_identity=verify_identity, priority="collector"
        )
        live_data = extract_values(body)
    except (ReceiverIdentityMismatch,):
        raise
    except (TimeoutError,) as error:
        if str(error):
            logger.info("TimeoutError: %s", error)
        else:
            logger.info("TimeoutError")
        lines = (
            _status("Warming up weather station's server...", interactive=True)
            if interactive
            else 0
        )
        return "", {}, lines
    except (HTTPException, OSError) as error:
        logger.info("%s\n%s", type(error).__name__, error)
        return (
            "",
            {},
            _status(
                f"Error fetching live data: {error}",
                interactive=interactive,
            ),
        )
    if not live_data:
        logger.warning(
            "Parsed 0 sensors from %s - the station page format may have changed",
            live_data_url,
        )
        return (
            body,
            live_data,
            _status(
                "Warning: parsed 0 sensors from station page",
                interactive=interactive,
            ),
        )
    return body, live_data, 0


def _collection_page(
    url: str,
    logger: logging.Logger,
    *,
    interactive: bool,
    verify_identity: IdentityVerifier | None,
) -> tuple[str, LiveData, int, str | None]:
    """Keep identity rejection distinct from ordinary request failures."""
    try:
        body, data, lines = _fetch_receiver_page(
            url, logger, interactive=interactive, verify_identity=verify_identity
        )
    except (ReceiverIdentityMismatch,):
        lines = _status(
            "Receiver identity mismatch; retrying collection", interactive=interactive
        )
        return "", {}, lines, "identity_mismatch"
    return body, data, lines, None


@dataclass(slots=True)
class _PageIdentity:
    """Keep one cycle's identity evidence so metadata can reuse its page."""

    verify_identity: IdentityVerifier | None
    identity_state: IdentityStateReader | None
    mac: str | None = None
    identity_before: ReceiverIdentityState | None = field(init=False)

    def __post_init__(self) -> None:
        """Sample identity before the page is requested."""
        self.identity_before = (
            self.identity_state() if self.identity_state is not None else None
        )

    def verifier(self) -> IdentityVerifier | None:
        """Return a verifier that records the MAC it confirms, if verifying."""
        return None if self.verify_identity is None else self._verify

    def _verify(self, url: str) -> str | None:
        if self.verify_identity is not None:
            self.mac = self.verify_identity(url)
        return self.mac

    def page(self, url: str, body: str) -> CollectedPage:
        """Package the verified page for a metadata refresh in this cycle."""
        return CollectedPage(url, body, self.mac, self.identity_before)


def _metadata_status(metadata: MetadataRefreshState, *, interactive: bool) -> int:
    if interactive and metadata.stale:
        return _status(
            "Metadata refresh pending; retaining known labels or raw sensor names",
            interactive=True,
        )
    return 0


def _collect_forever(  # noqa: PLR0913
    live_data_url: str,
    database_path: str,
    labels: LabelMap,
    column_to_unit: ColumnUnitMap,
    logger: logging.Logger,
    mqtt_config: MqttConfig | None,
    period_seconds: int,
    notifier: AlertNotifier | None = None,
    rediscovery: StationRediscovery | None = None,
    *,
    on_url_change: Callable[[str], None] | None = None,
    interactive: bool = True,
    metadata_snapshot: MetadataSnapshot | None = None,
) -> None:
    """Fetch, print, store, and publish observations until interrupted."""
    remove_newlines = 0
    epoch = time.monotonic()
    collection_attempt = 0
    consecutive_failures = 0
    previous_station_time: str | None = None
    previous_live_data: LiveData | None = None
    verify_identity = rediscovery.verify_identity if rediscovery is not None else None
    identity_state = rediscovery.identity_state if rediscovery is not None else None
    metadata = MetadataRefreshState(labels, column_to_unit, snapshot=metadata_snapshot)

    def refresh_metadata(
        names: set[str],
        url: str | None = None,
        page: CollectedPage | None = None,
    ) -> bool:
        return _refresh_metadata(
            database_path,
            url if url is not None else live_data_url,
            labels,
            column_to_unit,
            logger,
            mqtt_config,
            observed_sensor_names=names,
            verify_identity=verify_identity,
            identity_state=identity_state,
            metadata_state=metadata,
            collected_page=page,
        )

    def apply_relocation(new_url: str) -> None:
        nonlocal previous_station_time, previous_live_data
        previous_station_time = None
        previous_live_data = None
        if on_url_change is not None:
            on_url_change(new_url)
        metadata.relocate(
            verified_mac=rediscovery.mac_address
            if rediscovery is not None and rediscovery.relocation_verified
            else None
        )
        metadata.refresh_if_due(
            collection_attempt,
            lambda names: refresh_metadata(names, new_url),
            force=True,
        )

    while True:
        collection_attempt += 1
        if interactive:
            clear_lines(remove_newlines)
        page_identity = _PageIdentity(verify_identity, identity_state)
        body, live_data, remove_newlines, failure_reason = _collection_page(
            live_data_url,
            logger,
            interactive=interactive,
            verify_identity=page_identity.verifier(),
        )
        if not live_data:
            consecutive_failures += 1
            live_data_url, extra_lines = _handle_failed_cycle(
                notifier,
                rediscovery,
                apply_relocation,
                live_data_url,
                period_seconds,
                interactive=interactive,
                failure_reason=failure_reason,
                consecutive_failures=consecutive_failures,
            )
            remove_newlines += extra_lines
            continue
        consecutive_failures = 0
        _record_fetch_success(notifier, rediscovery)
        metadata.observe(live_data)
        station_time = extract_station_time(body)
        stale = _is_stale_observation(
            previous_station_time,
            station_time,
            previous_live_data,
            live_data,
        )
        result = (
            _StoreResult(stored=False)
            if stale
            else _store_observation(database_path, live_data, logger)
        )
        metadata.refresh_if_due(
            collection_attempt,
            partial(refresh_metadata, page=page_identity.page(live_data_url, body)),
            force=bool(result.added_sensor_names),
        )
        if stale:
            logger.info("Skipping stale page; station reading unchanged")
            remove_newlines = _status(
                "Skipping stale (unchanged) observation", interactive=interactive
            )
        elif result.stored:
            if notifier is not None:
                notifier.record_success()
            remove_newlines = _emit_observation(
                labels, live_data, interactive=interactive
            )
            _publish_observation(logger, mqtt_config, live_data)
            previous_station_time = station_time
            previous_live_data = live_data
        remove_newlines += _metadata_status(metadata, interactive=interactive)
        wait_for_next_update(
            next_deadline(epoch, period_seconds, time.monotonic()),
            show_countdown=interactive,
        )


def _fetch_recorder(
    database_path: str, logger: logging.Logger
) -> Callable[[FetchRecord], None]:
    """Store every receiver request attempt in the observations database."""

    def record(fetch: FetchRecord) -> None:
        try:
            record_receiver_fetch(database_path, fetch)
        except (sqlite3.Error, OSError) as error:
            logger.warning("Failed to record receiver fetch: %s", error)

    return record


def start_daemon(  # noqa: PLR0913
    live_data_url: str,
    database_path: str,
    *,
    port: int | None = None,
    period_seconds: int = 60,
    log_format: str = "text",
    host: str = "localhost",
    auth_token: str | None = None,
    mqtt_config: MqttConfig | None = None,
    alert_config: AlertConfig | None = None,
    rediscovery_config: RediscoveryConfig | None = None,
    recovery_config: RecoveryConfig | None = None,
    interactive: bool | None = None,
    config_path: Path | None = None,
) -> None:
    # A non-tty stdout (Docker, systemd, launchd, a redirect) can't overwrite
    # lines, so the live countdown/observation redraw would otherwise pile up
    # forever. Fall back to concise, append-only output there.
    if interactive is None:
        interactive = sys.stdout.isatty()
    print(f"Observing {live_data_url}")
    print("Press Ctrl+C to stop")

    log_path = Path(database_path).parent / f"{Path(database_path).stem}_daemon.log"
    logger = _configure_logging(log_path, log_format=log_format)

    notifier = (
        AlertNotifier(alert_config, live_data_url, logger)
        if alert_config is not None
        else None
    )
    try:
        with (
            _sigterm_handler(logger),
            observe_fetches(_fetch_recorder(database_path, logger)),
            monitor_collection(
                database_path,
                recovery_config,
                logger,
                notifier.collection_event if notifier is not None else None,
            ),
        ):
            _serve_station(
                live_data_url,
                database_path,
                logger,
                notifier,
                port=port,
                period_seconds=period_seconds,
                host=host,
                auth_token=auth_token,
                mqtt_config=mqtt_config,
                rediscovery_config=rediscovery_config,
                interactive=interactive,
                config_path=config_path,
            )
    except (KeyboardInterrupt,):
        print(f"\nStopping... results saved to {database_path}")
        sys.exit(0)


def _serve_station(  # noqa: PLR0913
    live_data_url: str,
    database_path: str,
    logger: logging.Logger,
    notifier: AlertNotifier | None,
    *,
    port: int | None,
    period_seconds: int,
    host: str,
    auth_token: str | None,
    mqtt_config: MqttConfig | None,
    rediscovery_config: RediscoveryConfig | None,
    interactive: bool,
    config_path: Path | None = None,
) -> None:
    """Initialize metadata and the API, then collect until interrupted."""
    labels: dict[str, str] = {}
    column_to_unit: ColumnUnitMap = {}
    rediscovery = create_rediscovery(
        rediscovery_config or RediscoveryConfig(),
        live_data_url,
        database_path,
        logger,
        migrate_legacy=True,
        config_path=config_path,
    )
    verify_identity = rediscovery.verify_identity if rediscovery is not None else None
    snapshot = None
    try:
        snapshot = fetch_metadata(
            database_path,
            live_data_url,
            verify_identity=verify_identity,
            identity_state=rediscovery.identity_state
            if rediscovery is not None
            else None,
            on_error=logger.info,
            priority="collector",
        )
    except (HTTPException, TimeoutError, sqlite3.Error, OSError) as e:
        logger.info("%s\n%s", type(e).__name__, e)
    if snapshot is None:
        _status(
            "Startup metadata unavailable; collection will retry",
            interactive=interactive,
        )
    else:
        labels, column_to_unit = snapshot.display_labels(), dict(snapshot.units)

    _publish_discovery(logger, mqtt_config, labels, column_to_unit)

    server = None

    try:
        if port is not None:
            print(f"Starting JSON server on http://{host}:{port}")
            server = Server(
                live_data_url,
                database_path,
                port,
                host,
                auth_token,
                verify_identity=verify_identity,
            )
            server.start()

        def _apply_relocated_url(new_url: str) -> None:
            """Propagate a relocated station URL to the server and notifier."""
            if server is not None:
                server.update_live_data_url(new_url)
            if notifier is not None:
                notifier.station_url = new_url

        _collect_forever(
            live_data_url,
            database_path,
            labels,
            column_to_unit,
            logger,
            mqtt_config,
            period_seconds,
            notifier,
            rediscovery,
            on_url_change=_apply_relocated_url,
            interactive=interactive,
            metadata_snapshot=snapshot,
        )
    finally:
        if server is not None:
            server.shutdown()
