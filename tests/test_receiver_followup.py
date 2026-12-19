"""PM2.5 discovery, identity-aware startup gap-fill, and shell diagnostics."""

# Exercise collector and HTTP-handler behavior without opening sockets.
# Unicode quotes below are intentional shell argument test data.
# ruff: noqa: SLF001, RUF001

import io
import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from threading import Event, get_ident
from unittest import TestCase
from unittest.mock import Mock, patch

from ambientweather2sqlite import daemon, ha_discovery
from ambientweather2sqlite.awparser import extract_units, extract_values
from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    persist_sensor_metadata,
)
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import fetch_metadata
from ambientweather2sqlite.metadata_refresh import MetadataRefreshState
from ambientweather2sqlite.models import MqttConfig, RediscoveryConfig
from ambientweather2sqlite.receiver_diagnostics import format_receiver_mismatch
from ambientweather2sqlite.receiver_state import (
    receiver_state_path,
    save_receiver_identity,
)
from ambientweather2sqlite.rediscovery import StationRediscovery
from ambientweather2sqlite.server import create_request_handler
from ambientweather2sqlite.units_mapping import Units

_URL = "http://192.0.2.10/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER = "aa:bb:cc:dd:ee:02"
_LIVE = '<input name="outHumi" disabled value="50">'
_SETTINGS = "<html></html>"
_MQTT = MqttConfig(host="unused", topic="weather", discovery=True)


class TestIdentityGapFill(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)
        persist_sensor_metadata(
            self.database,
            {"outHumi": "Stored humidity", "gone": "Retired"},
            {"outHumi": "percent", "gone": "celsius"},
        )
        self.mac = self.enterContext(
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=None
            )
        )
        self.tracker = StationRediscovery(
            RediscoveryConfig(), _URL, Mock(), mac_address=_MAC
        )
        self.state = MetadataRefreshState({}, {})

    def _conflict(self) -> None:
        with (
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_OTHER
            ),
            self.assertRaises(ReceiverIdentityMismatch),
        ):
            self.tracker.verify_identity(_URL)

    def _verify_match(self) -> None:
        with patch(
            "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_MAC
        ):
            self.assertEqual(self.tracker.verify_identity(_URL), _MAC)

    def _refresh(self) -> bool:
        return daemon._refresh_metadata(
            self.database,
            _URL,
            self.state.labels,
            self.state.units,
            Mock(),
            None,
            metadata_state=self.state,
            verify_identity=self.tracker.verify_identity,
            identity_state=self.tracker.identity_state,
        )

    def test_startup_mismatch_then_missing_macs_does_not_publish_database_fields(
        self,
    ) -> None:
        save_receiver_identity(receiver_state_path(self.database), _URL, _MAC)
        # Startup labels, collection, then the refresh's settings page: the
        # refresh reuses the collected Live Data page and its MAC evidence.
        self.mac.side_effect = [_OTHER, None, None]
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[_LIVE, _LIVE, _SETTINGS],
            ),
            patch.object(daemon, "wait_for_next_update", side_effect=KeyboardInterrupt),
            patch.object(daemon, "_emit_observation", return_value=0) as emit,
            patch.object(daemon, "_publish_observation") as observation,
            patch.object(daemon, "publish_message") as discovery,
            redirect_stdout(io.StringIO()),
            self.assertRaises(KeyboardInterrupt),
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
                mqtt_config=_MQTT,
                rediscovery_config=None,
                interactive=False,
            )
        self.assertEqual(emit.call_args.args[0], {})
        self.assertEqual(observation.call_args.args[2], {"outHumi": 50.0})
        discovery.assert_not_called()
        self.assertEqual(self.mac.call_count, 3)

    def test_conflict_on_either_metadata_response_survives_missing_macs(self) -> None:
        for mismatch_at in (0, 1):
            with self.subTest(response=mismatch_at):
                self.tracker = StationRediscovery(
                    RediscoveryConfig(), _URL, Mock(), mac_address=_MAC
                )
                self.state = MetadataRefreshState({}, {})
                self.assertTrue(self.tracker.allows_database_seed())
                self.mac.side_effect = [None] * mismatch_at + [_OTHER]
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[_LIVE, _SETTINGS],
                ):
                    self.assertFalse(self._refresh())
                self.assertTrue(self.state.database_seed_allowed)
                self.assertFalse(self.tracker.allows_database_seed())
                self.mac.side_effect = None
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[_LIVE, _SETTINGS],
                ):
                    self.assertFalse(self._refresh())
                self.assertEqual(self.state.labels, {})
                self.assertEqual(self.state.units, {})
                self.assertFalse(self.tracker.allows_database_seed())

    def test_verified_recovery_restores_only_an_open_seed_window(self) -> None:
        self._conflict()
        self._verify_match()
        self.assertTrue(self.tracker.allows_database_seed())
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LIVE, _SETTINGS],
        ):
            self.assertTrue(self._refresh())
        self.assertEqual(self.state.labels, {"outHumi": "Stored humidity (%)"})
        self.assertEqual(self.state.units, {"outHumi": "percent"})
        self.assertFalse(self.state.database_seed_allowed)

    def test_unverified_conflict_refresh_preserves_window_until_verified_recovery(
        self,
    ) -> None:
        self._conflict()
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LIVE, _SETTINGS],
        ):
            self.assertFalse(self._refresh())
        self.assertTrue(self.state.database_seed_allowed)
        self._verify_match()
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LIVE, _SETTINGS],
        ):
            self.assertTrue(self._refresh())
        self.assertEqual(self.state.labels, {"outHumi": "Stored humidity (%)"})
        self.assertEqual(self.state.units, {"outHumi": "percent"})
        self.assertFalse(self.state.database_seed_allowed)

    def test_relocation_cannot_be_undone_by_verified_recovery(self) -> None:
        for verified_mac in (None, _MAC):
            with self.subTest(verified_mac=verified_mac):
                self.state = MetadataRefreshState({}, {})
                self._conflict()
                self.state.relocate(verified_mac=verified_mac)
                self._verify_match()
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[_LIVE, _SETTINGS],
                ):
                    self.assertTrue(self._refresh())
                self.assertEqual(self.state.labels, {"outHumi": "outHumi"})
                self.assertEqual(self.state.units, {})

    def test_timeout_keeps_database_seed_window_open(self) -> None:
        with patch(
            "ambientweather2sqlite.station_http.fetch_page", side_effect=TimeoutError
        ):
            self.assertFalse(self._refresh())
        self.assertTrue(self.state.database_seed_allowed)
        self.assertTrue(self.tracker.allows_database_seed())
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LIVE, _SETTINGS],
        ):
            self.assertTrue(self._refresh())
        self.assertEqual(self.state.labels, {"outHumi": "Stored humidity (%)"})

    def test_api_conflict_between_metadata_requests_blocks_late_database_seed(
        self,
    ) -> None:
        main_thread = get_ident()

        def mac(_ip: str) -> str | None:
            return _OTHER if get_ident() == main_thread else None

        self.mac.side_effect = mac
        handler_type = create_request_handler(
            _URL, self.database, verify_identity=self.tracker.verify_identity
        )
        handler = object.__new__(handler_type)
        for _ in range(3):
            self._verify_match()
            between_requests = Event()
            release = Event()
            self.state = MetadataRefreshState({}, {})

            def values(
                body: str,
                *,
                entered: Event = between_requests,
                unblock: Event = release,
            ) -> dict[str, float | None]:
                entered.set()
                if not unblock.wait(timeout=4):
                    raise TimeoutError
                return extract_values(body)

            with (
                patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    return_value=_LIVE,
                ),
                patch(
                    "ambientweather2sqlite.metadata.extract_values", side_effect=values
                ),
                patch.object(handler, "_send_json") as send,
                ThreadPoolExecutor(max_workers=1) as executor,
            ):
                future = executor.submit(self._refresh)
                try:
                    self.assertTrue(between_requests.wait(timeout=4))
                    handler._send_live_data()
                    send.assert_called_once_with(
                        {"error": "Receiver identity mismatch"}, 503
                    )
                finally:
                    release.set()
                self.assertFalse(future.result(timeout=4))
            self.assertEqual(self.state.labels, {})
            self.assertEqual(self.state.units, {})


class TestDiscoveryFollowup(TestCase):
    def test_pm_fixture_without_unit_selector_has_canonical_discovery(self) -> None:
        fixtures = Path(__file__).parent / "fixtures"
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[
                    (fixtures / "livedata_ws2000_pm25.htm").read_text(),
                    (fixtures / "station_settings.htm").read_text(),
                ],
            ):
                snapshot = fetch_metadata(database, _URL)
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        messages = {
            topic.split("/")[-2]: json.loads(body)
            for topic, body in build_discovery_messages(
                snapshot.display_labels(), snapshot.units, _MQTT
            )
        }
        for name in ("pm25", "pm25_24h"):
            with self.subTest(sensor=name):
                self.assertEqual(snapshot.units[name], "microgram / meter ** 3")
                self.assertEqual(messages[name]["device_class"], "pm25")
                unit = messages[name]["unit_of_measurement"]
                self.assertEqual(unit, "μg/m³")
                self.assertEqual(ord(unit[0]), 0x03BC)

    def test_explicit_pm_setting_wins_over_default(self) -> None:
        settings = (
            '<div class="item_1">PM2.5</div><select>'
            "<option selected>mg/m3</option></select>"
        )
        self.assertEqual(extract_units(settings)[Units.PM2_5], "mg/m3")

    def test_all_mapped_classes_have_compatibility_entries(self) -> None:
        self.assertTrue(
            set(ha_discovery.UNIT_TO_DEVICE_CLASS.values()) - {None}
            <= ha_discovery._DEVICE_CLASS_UNITS.keys()
        )

    def test_unknown_future_device_class_remains_generic(self) -> None:
        with patch.dict(
            ha_discovery.UNIT_TO_DEVICE_CLASS, {Units.HUMIDITY: "future_class"}
        ):
            _, body = build_discovery_messages(
                {"outHumi": "Humidity"}, {"outHumi": "percent"}, _MQTT
            )[0]
        payload = json.loads(body)
        self.assertNotIn("device_class", payload)
        self.assertNotIn("unit_of_measurement", payload)

    def test_windows_guidance_labels_shell_and_preserves_all_quote_characters(
        self,
    ) -> None:
        error = ReceiverIdentityMismatch(_URL, _MAC, _OTHER)
        for path, escaped in (
            ("Harold's Station", "Harold''s Station"),
            ("Harold‘s Station", "Harold‘‘s Station"),
            ("Harold’s Station", "Harold’’s Station"),
            ("Harold‚s Station", "Harold‚‚s Station"),
            ("Harold‛s Station", "Harold‛‛s Station"),
            ("Harold's ‘Station’ ‚‛", "Harold''s ‘‘Station’’ ‚‚‛‛"),
        ):
            with self.subTest(path=path):
                config = Path(f"C:/{path}/config.toml")
                with patch("ambientweather2sqlite.receiver_diagnostics.os.name", "nt"):
                    message = format_receiver_mismatch(error, config)
                self.assertIn(
                    "run in PowerShell: & aw2sqlite receiver reset --config "
                    f"'C:/{escaped}/config.toml'",
                    message,
                )
