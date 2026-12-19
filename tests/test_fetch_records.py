"""Every receiver request attempt is recorded once, after the gate is free."""

# Gate state is module-private; these tests inspect it directly.
# ruff: noqa: SLF001

import sqlite3
import tempfile
from contextlib import closing
from datetime import UTC, datetime
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from ambientweather2sqlite import daemon, station_http
from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    insert_observation,
    inspect_database_migration,
    record_receiver_fetch,
)
from ambientweather2sqlite.receiver_fetch import (
    FetchRecord,
    FetchTrace,
    ReceiverBusyError,
)
from ambientweather2sqlite.station_http import observe_fetches, station_get

_GET = "ambientweather2sqlite.station_http.fetch_page"
_URL = "http://192.0.2.10/livedata.htm"
_PAGE = "<html><input name='outTemp' disabled value='70.0'></html>"


def _record(**changes: object) -> FetchRecord:
    fields: dict[str, object] = {
        "started_at": datetime(2026, 12, 18, 18, 30, 0, 250_000, tzinfo=UTC),
        "host": "192.0.2.10",
        "path": "/livedata.htm",
        "priority": "collector",
        "outcome": "ok",
        "phase": "done",
        "connect_seconds": 0.0123456,
        "first_byte_seconds": 0.8,
        "total_seconds": 1.1,
        "bytes_received": 18_234,
        "status": 200,
        "error": None,
    }
    fields.update(changes)
    return FetchRecord(**fields)  # type: ignore[arg-type]


class TestObservers(TestCase):
    def test_success_is_reported_with_host_path_and_priority(self) -> None:
        records: list[FetchRecord] = []
        with observe_fetches(records.append), patch(_GET, return_value=_PAGE):
            station_get("http://192.0.2.10:80/livedata.htm", priority="collector")
        [record] = records
        self.assertEqual(record.outcome, "ok")
        self.assertEqual(record.host, "192.0.2.10")
        self.assertEqual(record.path, "/livedata.htm")
        self.assertEqual(record.priority, "collector")
        self.assertIsNone(record.error)

    def test_each_attempt_of_a_retried_request_is_reported(self) -> None:
        records: list[FetchRecord] = []
        with (
            observe_fetches(records.append),
            patch(_GET, side_effect=[TimeoutError("timed out connecting"), _PAGE]),
        ):
            self.assertEqual(station_get(_URL, auto_retry=True), _PAGE)
        self.assertEqual([r.outcome for r in records], ["timeout", "ok"])
        self.assertEqual(records[0].error, "TimeoutError: timed out connecting")

    def test_failures_and_bad_pages_are_reported_before_the_error_surfaces(
        self,
    ) -> None:
        records: list[FetchRecord] = []
        undecodable = UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")
        with observe_fetches(records.append):
            for error, raised in (
                (ConnectionRefusedError(61, "refused"), HTTPException),
                (ReceiverBusyError("Receiver busy"), ReceiverBusyError),
                (undecodable, HTTPException),
            ):
                with patch(_GET, side_effect=error), self.assertRaises(raised):
                    station_get(_URL)
        self.assertEqual([r.outcome for r in records], ["refused", "busy", "error"])

    def test_observers_run_after_the_gate_is_released(self) -> None:
        gate_free: list[bool] = []

        def observer(_record: FetchRecord) -> None:
            gate = station_http._receiver_lock(_URL)
            acquired = gate.acquire(blocking=False)
            gate_free.append(acquired)
            if acquired:
                gate.release()

        with observe_fetches(observer), patch(_GET, return_value=_PAGE):
            station_get(_URL)
        self.assertEqual(gate_free, [True])

    def test_observer_is_removed_when_its_context_ends(self) -> None:
        records: list[FetchRecord] = []
        with observe_fetches(records.append), patch(_GET, return_value=_PAGE):
            station_get(_URL)
        with patch(_GET, return_value=_PAGE):
            station_get(_URL)
        self.assertEqual(len(records), 1)
        self.assertEqual(station_http._FETCH_OBSERVERS, [])

    def test_the_trace_handed_to_the_transport_becomes_the_record(self) -> None:
        records: list[FetchRecord] = []

        def get(_url: str, trace: FetchTrace) -> str:
            trace.connected()
            trace.responded(200)
            trace.bytes_received = len(_PAGE)
            trace.finished()
            return _PAGE

        with observe_fetches(records.append), patch(_GET, side_effect=get):
            station_get(_URL)
        [record] = records
        self.assertEqual((record.phase, record.status), ("done", 200))
        self.assertEqual(record.bytes_received, len(_PAGE))
        self.assertIsNotNone(record.first_byte_seconds)


class TestFetchLog(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)

    def rows(self) -> list[tuple[object, ...]]:
        with closing(sqlite3.connect(self.database)) as conn:
            return conn.execute("SELECT * FROM receiver_fetches").fetchall()

    def test_attempts_are_stored_in_utc_with_millisecond_durations(self) -> None:
        record_receiver_fetch(self.database, _record())
        record_receiver_fetch(
            self.database,
            _record(
                outcome="timeout",
                phase="wait",
                first_byte_seconds=None,
                total_seconds=30.0,
                bytes_received=0,
                status=None,
                error="TimeoutError: timed out",
            ),
        )
        self.assertEqual(
            self.rows(),
            [
                (
                    "2026-12-18 18:30:00.250000",
                    "192.0.2.10",
                    "/livedata.htm",
                    "collector",
                    "ok",
                    "done",
                    0.012,
                    0.8,
                    1.1,
                    18_234,
                    200,
                    None,
                ),
                (
                    "2026-12-18 18:30:00.250000",
                    "192.0.2.10",
                    "/livedata.htm",
                    "collector",
                    "timeout",
                    "wait",
                    0.012,
                    None,
                    30.0,
                    0,
                    None,
                    "TimeoutError: timed out",
                ),
            ],
        )

    def test_a_log_written_before_the_schema_does_not_block_creation(
        self,
    ) -> None:
        fresh = str(Path(self.database).with_name("fresh.db"))
        record_receiver_fetch(fresh, _record())
        self.assertTrue(create_database_if_not_exists(fresh))
        insert_observation(fresh, {"outTemp": 70.0})

    def test_the_extra_table_needs_no_migration(self) -> None:
        insert_observation(self.database, {"outTemp": 70.0})
        record_receiver_fetch(self.database, _record())
        self.assertFalse(create_database_if_not_exists(self.database))
        self.assertFalse(inspect_database_migration(self.database).required)


class TestDaemonRecorder(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)

    def test_recorder_writes_to_the_database(self) -> None:
        daemon._fetch_recorder(self.database, Mock())(_record())
        with closing(sqlite3.connect(self.database)) as conn:
            count = conn.execute("SELECT COUNT(*) FROM receiver_fetches").fetchone()
        self.assertEqual(count, (1,))

    def test_a_storage_failure_is_logged_not_raised(self) -> None:
        logger = Mock()
        with patch.object(
            daemon,
            "record_receiver_fetch",
            side_effect=sqlite3.OperationalError("disk I/O error"),
        ):
            daemon._fetch_recorder(self.database, logger)(_record())
        logger.warning.assert_called_once()
        self.assertIn("disk I/O error", str(logger.warning.call_args))

    def test_the_running_daemon_records_its_requests(self) -> None:
        def serve(*_args: object, **_kwargs: object) -> None:
            station_get(_URL, priority="collector")
            raise KeyboardInterrupt

        with (
            patch.object(daemon, "_serve_station", side_effect=serve),
            patch.object(daemon, "monitor_collection"),
            patch(_GET, return_value=_PAGE),
            patch("builtins.print"),
            self.assertRaises(SystemExit),
        ):
            daemon.start_daemon(_URL, self.database, interactive=False)
        with closing(sqlite3.connect(self.database)) as conn:
            rows = conn.execute(
                "SELECT outcome, priority FROM receiver_fetches"
            ).fetchall()
        self.assertEqual(rows, [("ok", "collector")])
        self.assertEqual(station_http._FETCH_OBSERVERS, [])
