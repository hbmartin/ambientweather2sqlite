"""Regressions for receiver priority, non-migrating reads, and metadata recovery."""

# Inspect the gate's condition to schedule actual queued requests deterministically.
# ruff: noqa: SLF001

import io
import logging
import os
import tempfile
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from hypothesis import given
from hypothesis import strategies as st

from ambientweather2sqlite import daemon
from ambientweather2sqlite.cli.commands import main
from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.metadata import (
    create_metadata,
    metadata_path,
)
from ambientweather2sqlite.metadata_refresh import MetadataRefreshState
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import RediscoveryConfig
from ambientweather2sqlite.receiver_state import (
    legacy_receiver_state_path,
    load_receiver_identity,
    receiver_state_path,
    save_receiver_identity,
)
from ambientweather2sqlite.rediscovery import StationRediscovery
from ambientweather2sqlite.station_http import (
    RequestPriority,
    _receiver_lock,
    station_get,
)

_A = "http://192.0.2.10/livedata.htm"
_B = "http://192.0.2.20/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER_MAC = "aa:bb:cc:dd:ee:02"
_PAGE = '<input name="outTemp" disabled value="72.5">'
_OTHER_PAGE = (
    '<table><tr><td>Other</td><td><input name="other" disabled value="1">'
    "</td></tr></table>"
)


class TestReceiverPriority(TestCase):
    def test_collectors_pass_queued_api_requests_fifo_after_active_verification(self):
        for _ in range(3):
            self._assert_priority_case()

    def _assert_priority_case(self) -> None:
        gate = _receiver_lock(_A)
        verifying = threading.Event()
        release = threading.Event()
        tags = ("api1", "api2", "collector1", "collector2")
        queued = {tag: threading.Event() for tag in tags}
        local = threading.local()
        order = []
        original_wait = gate._condition.wait_for

        def wait(predicate: Callable[[], bool], timeout: float | None = None) -> bool:
            if local.tag in queued:
                queued[local.tag].set()
            return original_wait(predicate, timeout)

        def get(url: str, **_kwargs: object) -> str:
            order.append(url.rsplit("/", 1)[1])
            return _PAGE

        def verify(_url: str) -> None:
            verifying.set()
            if not release.wait(timeout=3):
                raise TimeoutError

        def request(tag: str, priority: RequestPriority) -> str:
            local.tag = tag
            return station_get(
                f"http://192.0.2.10/{tag}",
                priority=priority,
                verify_identity=verify if tag == "active" else None,
            )

        with (
            patch.object(gate._condition, "wait_for", side_effect=wait),
            patch("ambientweather2sqlite.station_http.mureq.get", side_effect=get),
            ThreadPoolExecutor(max_workers=5) as pool,
        ):
            futures = [pool.submit(request, "active", "normal")]
            try:
                self.assertTrue(verifying.wait(timeout=1))
                for tag in tags:
                    priority = "collector" if tag.startswith("collector") else "normal"
                    futures.append(pool.submit(request, tag, priority))
                    self.assertTrue(queued[tag].wait(timeout=1))
                self.assertEqual(order, ["active"])
            finally:
                release.set()
            self.assertEqual(
                [future.result(timeout=2) for future in futures], [_PAGE] * 5
            )
        self.assertEqual(order, ["active", "collector1", "collector2", "api1", "api2"])

    def test_interrupted_waiters_and_request_errors_do_not_leave_gate_owned(self):
        for priority in ("collector", "normal"):
            gate = _receiver_lock(_A)
            gate.acquire()
            with (
                patch.object(
                    gate._condition, "wait_for", side_effect=KeyboardInterrupt
                ),
                self.assertRaises(KeyboardInterrupt),
            ):
                gate.acquire(priority=priority)
            self.assertFalse(gate.acquire(blocking=False))
            gate.release()
            self.assertTrue(gate.acquire(blocking=False))
            gate.release()
            with self.assertRaises(RuntimeError):
                gate.release()
            with self.assertRaises(ReceiverIdentityMismatch), gate.request(priority):
                raise ReceiverIdentityMismatch(_A, _MAC, _OTHER_MAC)
            self.assertTrue(gate.acquire(blocking=False))
            gate.release()


class TestMetadataCoordination(TestCase):
    def test_verified_move_preserves_snapshot_and_unverified_move_discards_it(self):
        labels, units = {"outTemp": "Old"}, {"outTemp": "fahrenheit"}
        state = MetadataRefreshState(labels, units)
        state.observe({"outTemp": 72.5})
        state.snapshot.label_macs["outTemp"] = _MAC
        state.snapshot.unit_macs["outTemp"] = _MAC
        state.relocate(verified_mac=_MAC)
        failed = Mock(return_value=False)
        state.refresh_if_due(2, failed, force=True)
        self.assertTrue(state.stale)
        self.assertEqual(labels, {"outTemp": "Old (degF)"})
        self.assertEqual(units, {"outTemp": "fahrenheit"})
        failed.assert_called_once_with({"outTemp"})
        state.relocate(verified_mac=None)
        self.assertEqual(labels, {"outTemp": "outTemp"})
        self.assertEqual(units, {})
        self.assertEqual(state.observed_names, {"outTemp"})

    def test_all_triggers_share_one_attempt_and_incomplete_success_remains_stale(self):
        labels = {"other": "Other"}
        state = MetadataRefreshState(labels, {})
        state.observe({"outTemp": 72.5})
        refresh = Mock(return_value=True)
        state.refresh_if_due(10, refresh)
        state.refresh_if_due(10, refresh, force=True)
        refresh.assert_called_once_with({"outTemp"})
        self.assertTrue(state.stale)
        state.refresh_if_due(11, refresh)
        self.assertEqual(refresh.call_count, 1)
        labels["outTemp"] = "Temperature"
        state.refresh_if_due(20, refresh)
        self.assertFalse(state.stale)
        self.assertEqual(refresh.call_count, 2)
        state.refresh_if_due(30, refresh)
        self.assertEqual(refresh.call_count, 2)

    def test_daemon_has_one_refresh_at_retry_boundary_for_incomplete_metadata(self):
        labels = {"outTemp": "Old"}
        units = {"outTemp": "F"}
        cycle = [0]
        attempts = []
        tracker = StationRediscovery(
            RediscoveryConfig(failure_threshold=1), _A, Mock(), mac_address=_MAC
        )
        original_refresh = daemon._refresh_metadata

        def page(*_args, **_kwargs: object) -> tuple[str, dict[str, float], int, None]:
            cycle[0] += 1
            return (
                ("", {}, 0, None)
                if cycle[0] == 1
                else (_PAGE, {"outTemp": float(cycle[0])}, 0, None)
            )

        def refresh(*args, **kwargs: object) -> bool:
            attempts.append((cycle[0], kwargs.get("observed_sensor_names")))
            if cycle[0] == 1:
                return False
            return original_refresh(*args, **kwargs)

        with (
            patch.object(daemon, "_collection_page", side_effect=page),
            patch(
                "ambientweather2sqlite.rediscovery.find_station_by_mac",
                return_value=(_B, _MAC),
            ),
            patch.object(daemon, "_refresh_metadata", side_effect=refresh),
            patch.object(
                daemon,
                "fetch_metadata",
                return_value=MetadataSnapshot(
                    {"other": "Other"}, sensor_names={"outTemp"}
                ),
            ) as metadata,
            patch.object(daemon, "insert_observation", return_value=[]),
            patch.object(
                daemon,
                "wait_for_next_update",
                side_effect=[None] * 9 + [KeyboardInterrupt],
            ),
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._collect_forever(
                _A,
                "unused.db",
                labels,
                units,
                Mock(),
                None,
                60,
                rediscovery=tracker,
                interactive=False,
            )
        self.assertEqual(attempts, [(1, set()), (10, {"outTemp"})])
        self.assertEqual(labels, {"other": "Other", "outTemp": "outTemp"})
        self.assertEqual(units, {})
        metadata.assert_called_once()

    def test_partial_response_preserves_prior_fields_and_saves_available_metadata(
        self,
    ) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        database = str(directory / "station.db")
        create_database_if_not_exists(database)
        persist_sensor_metadata(database, {"outTemp": "Old"}, {"outTemp": "fahrenheit"})
        with patch(
            "ambientweather2sqlite.station_http.mureq.get",
            side_effect=[_OTHER_PAGE, "<html/>"],
        ):
            labels, units = create_metadata(
                database, _A, expected_sensor_names={"outTemp"}
            )
        self.assertEqual(labels, {"other": "Other", "outTemp": "Old (degF)"})
        self.assertEqual(units, {"outTemp": "fahrenheit"})
        self.assertEqual(
            query_sensor_metadata(database),
            [
                ("other", "other", "Other", None),
                ("outTemp", "outTemp", "Old", "fahrenheit"),
            ],
        )
        self.assertTrue(metadata_path(database).exists())


class TestReadOnlyIdentity(TestCase):
    def setUp(self):
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.directory / "station.db")
        self.config = self.directory / "config.toml"
        self.config.write_text(
            f'live_data_url = "{_A}"\ndatabase_path = "{self.database}"\n'
        )

    def test_default_load_never_migrates_legacy_state(self):
        legacy = legacy_receiver_state_path(self.database)
        save_receiver_identity(legacy, _A, _MAC)
        with patch(
            "ambientweather2sqlite.receiver_state.save_receiver_identity"
        ) as save:
            self.assertEqual(
                load_receiver_identity(
                    receiver_state_path(self.database), _A, Mock(), legacy_path=legacy
                ),
                _MAC,
            )
        save.assert_not_called()
        self.assertTrue(legacy.exists())
        self.assertFalse(receiver_state_path(self.database).exists())

    def test_once_and_metadata_preserve_identity_and_report_mismatch_once(self):
        create_database_if_not_exists(self.database)
        legacy = legacy_receiver_state_path(self.database)
        save_receiver_identity(legacy, _A, _MAC)
        before = legacy.stat()
        data = legacy.read_bytes()
        logger = logging.getLogger("ambientweather2sqlite")
        for command in ("once", "metadata"):
            output, error = io.StringIO(), io.StringIO()
            with (
                patch(
                    "ambientweather2sqlite.rediscovery.get_mac_address",
                    return_value=_OTHER_MAC,
                ),
                patch(
                    "ambientweather2sqlite.station_http.mureq.get", return_value=_PAGE
                ),
                patch.object(logger, "warning") as warning,
                patch(
                    "ambientweather2sqlite.receiver_state.save_receiver_identity"
                ) as save,
                redirect_stdout(output),
                redirect_stderr(error),
                self.assertRaises(SystemExit) as stopped,
            ):
                main([command, "--config", str(self.config)])
            self.assertEqual(stopped.exception.code, 1)
            self.assertEqual(error.getvalue().count("Receiver identity mismatch"), 1)
            self.assertNotIn("rediscovering", error.getvalue())
            self.assertEqual(output.getvalue(), "")
            warning.assert_not_called()
            save.assert_not_called()
            self.assertEqual(legacy.read_bytes(), data)
            after = legacy.stat()
            self.assertEqual(
                (after.st_uid, after.st_mode, after.st_mtime_ns),
                (before.st_uid, before.st_mode, before.st_mtime_ns),
            )
            self.assertFalse(receiver_state_path(self.database).exists())

    def test_collector_startup_explicitly_migrates(self):
        legacy = legacy_receiver_state_path(self.database)
        save_receiver_identity(legacy, _A, _MAC)
        with (
            patch.object(daemon, "fetch_metadata", return_value=None),
            patch.object(daemon, "_collect_forever") as collect,
        ):
            daemon._serve_station(
                _A,
                self.database,
                Mock(),
                None,
                port=None,
                period_seconds=60,
                host="localhost",
                auth_token=None,
                mqtt_config=None,
                rediscovery_config=None,
                interactive=False,
            )
        self.assertFalse(legacy.exists())
        self.assertTrue(receiver_state_path(self.database).exists())
        self.assertEqual(collect.call_args.args[8].mac_address, _MAC)

    def test_metadata_transport_failure_has_one_command_owned_diagnostic(self):
        create_database_if_not_exists(self.database)
        output, error = io.StringIO(), io.StringIO()
        with (
            patch(
                "ambientweather2sqlite.station_http.mureq.get",
                side_effect=TimeoutError("receiver offline"),
            ),
            redirect_stdout(output),
            redirect_stderr(error),
            self.assertRaises(SystemExit) as stopped,
        ):
            main(["metadata", "--config", str(self.config)])
        self.assertEqual(stopped.exception.code, 1)
        self.assertEqual(output.getvalue(), "")
        self.assertEqual(len(error.getvalue().splitlines()), 1)
        self.assertIn("receiver offline", error.getvalue())


class TestCompactDisplay(TestCase):
    @given(st.text(), st.integers(min_value=1, max_value=120))
    def test_status_fits_one_row_and_escapes_controls(self, message, columns):
        with (
            patch.object(
                daemon.shutil,
                "get_terminal_size",
                return_value=os.terminal_size((columns, 24)),
            ),
            patch("builtins.print") as output,
        ):
            self.assertEqual(daemon._status(message, interactive=True), 1)
        rendered = output.call_args.args[0]
        self.assertLessEqual(len(rendered), columns - 1)
        self.assertTrue(rendered.isascii())
        self.assertTrue(all(character.isprintable() for character in rendered))

    def test_noninteractive_diagnostics_are_append_only_and_untruncated(self):
        message = "An informative error " * 20
        with patch("builtins.print") as output:
            self.assertEqual(daemon._status(message, interactive=False), 0)
        output.assert_called_once_with(message)

    def test_observation_counts_terminal_wraps_and_keeps_json_contents(self):
        label = "x" * 30
        with (
            patch.object(
                daemon.shutil,
                "get_terminal_size",
                return_value=os.terminal_size((20, 24)),
            ),
            patch("builtins.print") as output,
        ):
            self.assertEqual(daemon._print_observation({"raw": label}, {"raw": 1}), 6)
        self.assertIn(f'"{label}": 1', output.call_args.args[0])
