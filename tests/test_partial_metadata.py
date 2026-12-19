"""Partial metadata, field provenance, and collector-owned discovery requests."""

# The gate condition schedules real queued requests without sleep-based races.
# ruff: noqa: SLF001

import io
import json
import shlex
import tempfile
import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stderr, redirect_stdout
from http.client import HTTPException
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
from ambientweather2sqlite.metadata import fetch_metadata, metadata_path
from ambientweather2sqlite.metadata_refresh import MetadataRefreshState
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import MqttConfig, RediscoveryConfig
from ambientweather2sqlite.receiver_state import (
    receiver_state_path,
    save_receiver_identity,
)
from ambientweather2sqlite.rediscovery import StationRediscovery, find_station_by_mac
from ambientweather2sqlite.scanner import probe_weather_station
from ambientweather2sqlite.station_http import (
    RequestPriority,
    _receiver_lock,
    station_get,
)

_URL = "http://192.0.2.10/livedata.htm"
_NEW_URL = "http://192.0.2.20/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER = "aa:bb:cc:dd:ee:02"
_LIVE = (
    '<table><tr><td>Outdoor Temperature</td><td><input name="outTemp" disabled '
    'value="72.5"></td></tr></table><input name="orphan" disabled value="1">'
)
_UNITS = (
    '<div class="item_1">Temperature</div><select>'
    "<option selected>degF</option></select>"
)


class TestPartialMetadata(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        self.config = directory / "config.toml"
        self.config.write_text(
            f'live_data_url = "{_URL}"\ndatabase_path = "{self.database}"\n',
            encoding="utf-8",
        )
        create_database_if_not_exists(self.database)
        self.mac = self.enterContext(
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_MAC
            )
        )
        self.tracker = StationRediscovery(
            RediscoveryConfig(), _URL, Mock(), mac_address=_MAC
        )

    def fetch(
        self, live: str = _LIVE, *, previous: MetadataSnapshot | None = None
    ) -> MetadataSnapshot:
        with patch(
            "ambientweather2sqlite.station_http.fetch_page", side_effect=[live, _UNITS]
        ):
            snapshot = fetch_metadata(
                self.database,
                _URL,
                previous=previous,
                verify_identity=self.tracker.verify_identity,
            )
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        return snapshot

    def test_labeled_and_unlabeled_sensors_reach_all_consumers_without_retries(
        self,
    ) -> None:
        labels: dict[str, str] = {}
        units: dict[str, str] = {}
        state = MetadataRefreshState(labels, units)
        mqtt = MqttConfig(host="broker", topic="weather", discovery=True)
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[_LIVE, _UNITS],
            ) as get,
            patch("ambientweather2sqlite.daemon.publish_message") as publish,
        ):
            self.assertTrue(
                daemon._refresh_metadata(
                    self.database,
                    _URL,
                    labels,
                    units,
                    Mock(),
                    mqtt,
                    observed_sensor_names={"outTemp", "orphan"},
                    verify_identity=self.tracker.verify_identity,
                    metadata_state=state,
                )
            )
        self.assertEqual(get.call_count, 2)
        self.assertEqual(self.mac.call_count, 2)
        self.assertEqual(
            labels, {"outTemp": "Outdoor Temperature (degF)", "orphan": "orphan"}
        )
        self.assertEqual(units, {"outTemp": "fahrenheit"})
        self.assertEqual(
            query_sensor_metadata(self.database),
            [
                ("orphan", "orphan", None, None),
                ("outTemp", "outTemp", "Outdoor Temperature", "fahrenheit"),
            ],
        )
        sidecar = json.loads(metadata_path(self.database).read_text())
        columns = sidecar["databases"]["station"]["tables"]["observations"]["columns"]
        self.assertEqual(
            columns, {"orphan": "orphan", "outTemp": "Outdoor Temperature"}
        )
        self.assertEqual(
            {json.loads(call.args[2])["name"] for call in publish.call_args_list},
            {"orphan", "Outdoor Temperature"},
        )
        refresh = Mock(return_value=True)
        for cycle in range(1, 31):
            state.observe({"outTemp": 72.5, "orphan": 1})
            state.refresh_if_due(cycle, refresh)
        refresh.assert_not_called()

    def test_entirely_unlabeled_page_succeeds_and_later_labels_replace_fallbacks(
        self,
    ) -> None:
        first = self.fetch('<input name="outTemp" disabled value="72.5">')
        self.assertEqual(first.display_labels(), {"outTemp": "outTemp"})
        self.assertEqual(first.units, {})
        self.assertEqual(first.label_macs, {})
        second = self.fetch(previous=first)
        self.assertEqual(
            second.display_labels()["outTemp"], "Outdoor Temperature (degF)"
        )
        self.assertEqual(second.label_macs, {"outTemp": _MAC})
        self.assertEqual(second.unit_macs, {"outTemp": _MAC})

    def test_daemon_stops_retrying_missing_labels_and_looks_up_mac_once_per_page(
        self,
    ) -> None:
        def get(url: str, *_args: object, **_kwargs: object) -> str:
            return _UNITS if url.endswith("station.htm") else _LIVE

        labels: dict[str, str] = {}
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page", side_effect=get
            ) as http,
            patch.object(
                daemon,
                "wait_for_next_update",
                side_effect=[None] * 24 + [KeyboardInterrupt],
            ),
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._collect_forever(
                _URL,
                self.database,
                labels,
                {},
                Mock(),
                None,
                60,
                rediscovery=self.tracker,
                interactive=False,
            )
        # 25 collection pages and one settings page: the refresh reuses the
        # collected Live Data page instead of requesting it again.
        self.assertEqual(http.call_count, 26)
        self.assertEqual(self.mac.call_count, http.call_count)
        self.assertEqual(labels["orphan"], "orphan")
        self.assertEqual(labels["outTemp"], "Outdoor Temperature (degF)")

    def test_failed_refresh_after_relocation_keeps_only_verified_fields(self) -> None:
        snapshot = MetadataSnapshot(
            {"outTemp": "Verified", "orphan": "Uncertain"},
            {"outTemp": "fahrenheit"},
            {"outTemp", "orphan"},
            {"outTemp": _MAC},
            {"outTemp": _OTHER},
        )
        labels, units = snapshot.display_labels(), dict(snapshot.units)
        tracker = StationRediscovery(
            RediscoveryConfig(failure_threshold=1), _URL, Mock(), mac_address=_MAC
        )
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=TimeoutError,
            ),
            patch(
                "ambientweather2sqlite.rediscovery.find_station_by_mac",
                return_value=(_NEW_URL, _MAC),
            ),
            patch.object(daemon, "wait_for_next_update", side_effect=KeyboardInterrupt),
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._collect_forever(
                _URL,
                self.database,
                labels,
                units,
                Mock(),
                None,
                60,
                rediscovery=tracker,
                interactive=False,
                metadata_snapshot=snapshot,
            )
        self.assertEqual(labels, {"outTemp": "Verified", "orphan": "orphan"})
        self.assertEqual(units, {})

    def test_omitted_fields_preserve_values_and_unit_suffixes(self) -> None:
        first = self.fetch()
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[
                _LIVE.replace("Outdoor Temperature", "New Temperature"),
                "<html/>",
            ],
        ):
            second = fetch_metadata(self.database, _URL, previous=first)
        assert second is not None
        self.assertEqual(second.display_labels()["outTemp"], "New Temperature (degF)")
        self.assertEqual(second.label_macs, {})
        self.assertEqual(second.unit_macs, {"outTemp": _MAC})
        self.assertEqual(
            query_sensor_metadata(self.database)[1][2:],
            ("New Temperature", "fahrenheit"),
        )

    def test_both_responses_must_pass_before_any_fields_are_written(self) -> None:
        self.fetch()
        before = query_sensor_metadata(self.database)
        sidecar = metadata_path(self.database).read_bytes()
        for error in (
            TimeoutError("offline"),
            HTTPException("offline"),
            ReceiverIdentityMismatch(_URL, _MAC, _OTHER),
        ):
            with (
                self.subTest(error=type(error).__name__),
                patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    # A timeout is retried once after the cool-off.
                    side_effect=[_LIVE.replace("Outdoor", "Wrong"), error, error],
                ),
            ):
                if isinstance(error, ReceiverIdentityMismatch):
                    with self.assertRaises(ReceiverIdentityMismatch):
                        fetch_metadata(self.database, _URL)
                else:
                    self.assertIsNone(fetch_metadata(self.database, _URL))
            self.assertEqual(query_sensor_metadata(self.database), before)
            self.assertEqual(metadata_path(self.database).read_bytes(), sidecar)

    def test_response_evidence_is_independent_and_units_require_both_matches(
        self,
    ) -> None:
        for macs, label_mac, unit_mac in (
            ([_MAC, _MAC], _MAC, _MAC),
            ([_MAC, None], _MAC, None),
            ([None, _MAC], None, None),
            ([None, None], None, None),
        ):
            with self.subTest(macs=macs):
                self.mac.side_effect = macs
                snapshot = self.fetch()
                self.assertEqual(snapshot.label_macs.get("outTemp"), label_mac)
                self.assertEqual(snapshot.unit_macs.get("outTemp"), unit_mac)
        # Even if the expected identity changes between requests, units cannot
        # inherit the label response's earlier identity.
        verifier = Mock(side_effect=[_MAC, _OTHER])
        with patch(
            "ambientweather2sqlite.station_http.fetch_page", side_effect=[_LIVE, _UNITS]
        ):
            result = fetch_metadata(self.database, _URL, verify_identity=verifier)
        assert result is not None
        self.assertEqual(result.label_macs, {"outTemp": _MAC})
        self.assertEqual(result.unit_macs, {})

    def test_unverified_overwrite_is_dropped_and_database_cannot_restore_it(
        self,
    ) -> None:
        verified = self.fetch()
        self.mac.return_value = None
        uncertain = self.fetch(_LIVE.replace("Outdoor", "Uncertain"), previous=verified)
        self.assertEqual(uncertain.label_macs, {})
        labels, units = uncertain.display_labels(), dict(uncertain.units)
        state = MetadataRefreshState(labels, units, snapshot=uncertain)
        state.relocate(verified_mac=_MAC)
        self.assertEqual(labels, {"outTemp": "outTemp (degF)", "orphan": "orphan"})
        self.assertEqual(units, {"outTemp": "fahrenheit"})
        # SQLite still has the uncertain historic metadata; the collector's
        # next merge must use its filtered runtime snapshot instead.
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[
                '<input name="outTemp" disabled value="72.5">',
                _UNITS,
            ],
        ):
            self.assertTrue(
                daemon._refresh_metadata(
                    self.database,
                    _NEW_URL,
                    labels,
                    units,
                    Mock(),
                    None,
                    metadata_state=state,
                    verify_identity=self.tracker.verify_identity,
                )
            )
        self.assertEqual(labels["outTemp"], "outTemp (degF)")
        self.assertEqual(units, {"outTemp": "fahrenheit"})
        self.assertIn("Uncertain", query_sensor_metadata(self.database)[1][2])

    def test_startup_fills_gaps_from_database_without_claiming_verification(
        self,
    ) -> None:
        persist_sensor_metadata(
            self.database, {"orphan": "Stored"}, {"orphan": "percent"}
        )
        result = self.fetch()
        self.assertEqual(result.raw_labels["orphan"], "Stored")
        self.assertNotIn("orphan", result.label_macs)
        result.retain_verified(_MAC)
        self.assertEqual(result.display_labels()["orphan"], "orphan")
        self.assertNotIn("orphan", result.units)
        self.assertEqual(
            result.display_labels()["outTemp"], "Outdoor Temperature (degF)"
        )

    def test_real_startup_network_failures_report_one_status(self) -> None:
        for error in (TimeoutError("offline"), HTTPException("offline")):
            with (
                self.subTest(error=type(error).__name__),
                patch(
                    "ambientweather2sqlite.station_http.fetch_page", side_effect=error
                ),
                patch.object(daemon, "_collect_forever"),
                patch("builtins.print") as output,
            ):
                daemon._serve_station(
                    _URL,
                    self.database,
                    Mock(),
                    None,
                    port=None,
                    period_seconds=60,
                    host="localhost",
                    auth_token=None,
                    mqtt_config=None,
                    rediscovery_config=RediscoveryConfig(enabled=False),
                    interactive=False,
                )
            self.assertEqual(
                sum(
                    "Startup metadata unavailable" in str(call)
                    for call in output.call_args_list
                ),
                1,
            )

    def test_one_off_replacement_guidance_is_printed_once(self) -> None:
        save_receiver_identity(receiver_state_path(self.database), _URL, _MAC)
        self.mac.return_value = _OTHER
        for command in ("once", "metadata"):
            output = io.StringIO()
            with (
                patch(
                    "ambientweather2sqlite.station_http.fetch_page", return_value=_LIVE
                ),
                redirect_stderr(output),
                redirect_stdout(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                main([command, "--config", str(self.config)])
            self.assertEqual(
                output.getvalue().count(
                    shlex.join(
                        [
                            "aw2sqlite",
                            "receiver",
                            "reset",
                            "--config",
                            str(self.config.resolve()),
                        ]
                    )
                ),
                1,
            )


class TestMetadataEvidence(TestCase):
    @given(st.dictionaries(st.text(min_size=1, max_size=10), st.booleans(), max_size=8))
    def test_relocation_keeps_only_verified_fields(
        self, verified: dict[str, bool]
    ) -> None:
        snapshot = MetadataSnapshot(
            dict.fromkeys(verified, "Label"),
            dict.fromkeys(verified, "percent"),
            set(verified),
            {name: _MAC for name, value in verified.items() if value},
            dict.fromkeys(verified, _OTHER),
        )
        snapshot.retain_verified(_MAC)
        self.assertEqual(
            set(snapshot.raw_labels),
            {name for name, value in verified.items() if value},
        )
        self.assertEqual(snapshot.units, {})
        self.assertEqual(set(snapshot.display_labels()), set(verified))


class TestDiscoveryPriority(TestCase):
    def test_collector_discovery_passes_queued_api_requests(self) -> None:
        for _ in range(3):
            self._assert_schedule()

    def _assert_schedule(self) -> None:
        gate = _receiver_lock(_URL)
        queued = {"api": threading.Event(), "scan": threading.Event()}
        local = threading.local()
        order: list[str] = []
        original_wait = gate._condition.wait_for

        def wait(predicate: Callable[[], bool], timeout: float | None = None) -> bool:
            queued[local.kind].set()
            return original_wait(predicate, timeout)

        def get(_url: str, *_args: object, **_kwargs: object) -> str:
            order.append(local.kind)
            return _LIVE

        def api() -> str:
            local.kind = "api"
            return station_get(_URL)

        def scan() -> tuple[str, str | None] | None:
            return find_station_by_mac(_MAC, priority="collector")

        def probe_get(url: str, **kwargs: RequestPriority) -> str:
            # Probes run on the scanner's own worker threads.
            local.kind = "scan"
            return station_get(url, **kwargs)

        gate.acquire()
        with (
            patch.object(gate._condition, "wait_for", side_effect=wait),
            patch("ambientweather2sqlite.station_http.fetch_page", side_effect=get),
            patch("ambientweather2sqlite.scanner.station_get", side_effect=probe_get),
            patch(
                "ambientweather2sqlite.rediscovery.scan_port80",
                return_value=["192.0.2.10"],
            ),
            patch(
                "ambientweather2sqlite.rediscovery.detect_local_subnet",
                return_value="192.0.2.0/24",
            ),
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_MAC
            ),
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            try:
                first = pool.submit(api)
                self.assertTrue(queued["api"].wait(timeout=2))
                second = pool.submit(scan)
                self.assertTrue(queued["scan"].wait(timeout=2))
            finally:
                gate.release()
            self.assertEqual(second.result(timeout=3), (_URL, _MAC))
            self.assertEqual(first.result(timeout=3), _LIVE)
        self.assertEqual(order, ["scan", "api"])

    def test_standalone_probes_keep_normal_priority(self) -> None:
        with patch(
            "ambientweather2sqlite.scanner.station_get", return_value=_LIVE
        ) as get:
            self.assertEqual(probe_weather_station("192.0.2.10"), _URL)
        get.assert_called_once_with(_URL, priority="normal")
