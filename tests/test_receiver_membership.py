"""Receiver membership, startup-only database fill, and contextual diagnostics."""

# Exercise collector transitions directly without a live HTTP server.
# ruff: noqa: SLF001

import io
import json
import shlex
import tempfile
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
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import fetch_metadata, metadata_path
from ambientweather2sqlite.metadata_refresh import MetadataRefreshState
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import MqttConfig, RediscoveryConfig
from ambientweather2sqlite.receiver_diagnostics import format_receiver_mismatch
from ambientweather2sqlite.receiver_state import (
    receiver_state_path,
    save_receiver_identity,
)
from ambientweather2sqlite.rediscovery import StationRediscovery

_A = "http://192.0.2.10/livedata.htm"
_B = "http://192.0.2.20/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER = "aa:bb:cc:dd:ee:02"
_LIVE = '<input name="outHumi" disabled value="50">'
_LABELED = (
    '<table><tr><td>Humidity</td><td><input name="outHumi" disabled value="50">'
    "</td></tr></table>"
)
_UNITS = (
    '<div class="item_1">Humidity</div><select><option selected>%</option></select>'
)
_MQTT = MqttConfig(host="unused", topic="weather", discovery=True)


class TestReceiverMembership(TestCase):
    def setUp(self) -> None:
        self.directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(self.directory / "station.db")
        create_database_if_not_exists(self.database)
        self.mac = self.enterContext(
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=None
            )
        )

    def test_startup_discovery_excludes_historical_sensor_but_preserves_history(
        self,
    ) -> None:
        persist_sensor_metadata(
            self.database,
            {"gone": "Retired", "outHumi": "Stored"},
            {"gone": "celsius", "outHumi": "percent"},
        )
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[_LIVE, _UNITS],
            ),
            patch.object(daemon, "_collect_forever") as collect,
            patch.object(daemon, "publish_message") as publish,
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
                mqtt_config=_MQTT,
                rediscovery_config=None,
                interactive=False,
            )
        self.assertEqual(collect.call_args.args[2], {"outHumi": "Stored (%)"})
        self.assertEqual(len(publish.call_args_list), 1)
        self.assertTrue(publish.call_args.args[1].endswith("/outHumi/config"))
        self.assertEqual(len(query_sensor_metadata(self.database)), 2)
        sidecar = json.loads(metadata_path(self.database).read_text())
        columns = sidecar["databases"]["station"]["tables"]["observations"]["columns"]
        self.assertEqual(columns, {"gone": "Retired", "outHumi": "Stored"})

    def test_unverified_fallback_does_not_send_or_publish_old_receiver_names(
        self,
    ) -> None:
        snapshot = MetadataSnapshot(
            {"outTemp": "Old temperature"}, {"outTemp": "fahrenheit"}, {"outTemp"}
        )
        labels, units = snapshot.display_labels(), dict(snapshot.units)
        tracker = StationRediscovery(RediscoveryConfig(failure_threshold=1), _A, Mock())

        def get(url: str, *_args: object, **_kwargs: object) -> str:
            if url == _A:
                raise TimeoutError
            return _UNITS if url.endswith("station.htm") else _LABELED

        with (
            patch("ambientweather2sqlite.station_http.fetch_page", side_effect=get),
            patch(
                "ambientweather2sqlite.rediscovery.find_station_by_mac",
                return_value=(_B, None),
            ),
            patch.object(daemon, "fetch_metadata", wraps=fetch_metadata) as fetch,
            patch.object(daemon, "publish_message") as publish,
            patch.object(
                daemon, "wait_for_next_update", side_effect=[None, KeyboardInterrupt]
            ),
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._collect_forever(
                _A,
                self.database,
                labels,
                units,
                Mock(),
                _MQTT,
                60,
                rediscovery=tracker,
                interactive=False,
                metadata_snapshot=snapshot,
            )
        self.assertEqual(fetch.call_args_list[0].kwargs["expected_sensor_names"], set())
        self.assertEqual(
            fetch.call_args_list[1].kwargs["expected_sensor_names"], {"outHumi"}
        )
        self.assertEqual(labels, {"outHumi": "Humidity (%)"})
        self.assertTrue(
            all(
                call.args[1].endswith("/outHumi/config")
                for call in publish.call_args_list
            )
        )
        self.assertEqual(units, {"outHumi": "percent"})

    def test_startup_timeout_then_recovery_fills_current_sensor_gaps(self) -> None:
        persist_sensor_metadata(
            self.database, {"outHumi": "Stored", "gone": "Gone"}, {"outHumi": "percent"}
        )
        first = True

        def get(url: str, *_args: object, **_kwargs: object) -> str:
            nonlocal first
            if first:
                first = False
                raise TimeoutError
            return _UNITS if url.endswith("station.htm") else _LIVE

        with (
            patch("ambientweather2sqlite.station_http.fetch_page", side_effect=get),
            patch.object(daemon, "wait_for_next_update", side_effect=KeyboardInterrupt),
            patch.object(daemon, "_emit_observation", return_value=0) as emit,
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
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
        self.assertEqual(emit.call_args.args[0], {"outHumi": "Stored (%)"})

    def test_failures_preserve_seed_eligibility_but_success_closes_it(self) -> None:
        labels: dict[str, str] = {}
        units: dict[str, str] = {}
        state = MetadataRefreshState(labels, units)
        for _ in range(2):
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=TimeoutError,
            ):
                self.assertFalse(
                    daemon._refresh_metadata(
                        self.database,
                        _A,
                        labels,
                        units,
                        Mock(),
                        None,
                        metadata_state=state,
                    )
                )
        self.assertTrue(state.database_seed_allowed)
        for _ in range(2):
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[_LIVE, _UNITS],
            ):
                self.assertTrue(
                    daemon._refresh_metadata(
                        self.database,
                        _A,
                        labels,
                        units,
                        Mock(),
                        None,
                        metadata_state=state,
                    )
                )
            self.assertFalse(state.database_seed_allowed)
            self.assertEqual(labels, {"outHumi": "outHumi"})
            persist_sensor_metadata(
                self.database, {"outHumi": "External metadata"}, {"outHumi": "percent"}
            )

    def test_any_relocation_before_first_success_revokes_database_fill(self) -> None:
        persist_sensor_metadata(
            self.database, {"outHumi": "Old source"}, {"outHumi": "percent"}
        )
        for matched in (None, _MAC):
            with self.subTest(matched=matched):
                labels: dict[str, str] = {}
                state = MetadataRefreshState(labels, {})
                state.relocate(verified_mac=matched)
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[_LIVE, _UNITS],
                ):
                    self.assertTrue(
                        daemon._refresh_metadata(
                            self.database,
                            _B,
                            labels,
                            state.units,
                            Mock(),
                            None,
                            metadata_state=state,
                        )
                    )
                self.assertEqual(labels, {"outHumi": "outHumi"})
                self.assertEqual(state.units, {})


class TestRetainedEvidence(TestCase):
    @given(st.text(min_size=1), st.text(min_size=1))
    def test_unchanged_unverified_fields_retain_only_existing_proof(
        self, label: str, unit: str
    ) -> None:
        old = MetadataSnapshot(
            {"sensor": label},
            {"sensor": unit},
            {"sensor"},
            {"sensor": _MAC},
            {"sensor": _MAC},
        )
        update = MetadataSnapshot({"sensor": label}, {"sensor": unit}, {"sensor"})
        merged = old.merged(update)
        merged.retain_verified(_MAC)
        self.assertEqual(merged.raw_labels, old.raw_labels)
        self.assertEqual(merged.units, old.units)
        old.retain_verified(None)
        unverified = old.merged(update)
        self.assertEqual(unverified.label_macs, {})
        self.assertEqual(unverified.unit_macs, {})

    def test_changed_fields_drop_evidence_independently_and_verified_updates_replace_it(
        self,
    ) -> None:
        old = MetadataSnapshot(
            {"sensor": "Old"},
            {"sensor": "percent"},
            {"sensor"},
            {"sensor": _MAC},
            {"sensor": _MAC},
        )
        for update, labels, units in (
            (MetadataSnapshot({"sensor": "New"}), {}, {"sensor": _MAC}),
            (MetadataSnapshot(units={"sensor": "celsius"}), {"sensor": _MAC}, {}),
            (
                MetadataSnapshot(
                    {"sensor": "Old"},
                    {"sensor": "percent"},
                    label_macs={"sensor": _OTHER},
                    unit_macs={"sensor": _OTHER},
                ),
                {"sensor": _OTHER},
                {"sensor": _OTHER},
            ),
        ):
            with self.subTest(update=update):
                merged = old.merged(update)
                self.assertEqual(merged.label_macs, labels)
                self.assertEqual(merged.unit_macs, units)


class TestCompatibleDiscovery(TestCase):
    @given(
        label=st.sampled_from(("outTemp", "outHumi", "AbsPress", "avgwind", "pm25")),
        unit=st.one_of(
            st.none(), st.sampled_from(("percent", "celsius", "mph", "UnknownUnit"))
        ),
    )
    def test_discovery_class_always_has_compatible_unit(
        self, label: str, unit: str | None
    ) -> None:
        payload = json.loads(
            build_discovery_messages(
                {"sensor": label}, {} if unit is None else {"sensor": unit}, _MQTT
            )[0][1]
        )
        pairs = {
            "outTemp": ("temperature", "°C"),
            "outHumi": ("humidity", "%"),
            "avgwind": ("wind_speed", "mph"),
        }
        actual = payload.get("device_class"), payload.get("unit_of_measurement")
        self.assertIn(actual, {(None, None), pairs.get(label, (None, None))})
        if unit is None:
            self.assertEqual(actual, (None, None))


class TestContextualDiagnostics(TestCase):
    def test_config_path_is_copyable_in_one_off_errors(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        config = directory / "receiver's config.toml"
        database = str(directory / "station.db")
        create_database_if_not_exists(database)
        config.write_text(f'live_data_url = "{_A}"\ndatabase_path = "{database}"\n')
        save_receiver_identity(receiver_state_path(database), _A, _MAC)
        for command in ("once", "metadata"):
            stderr = io.StringIO()
            with (
                patch(
                    "ambientweather2sqlite.rediscovery.get_mac_address",
                    return_value=_OTHER,
                ),
                patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    return_value=_LABELED,
                ),
                redirect_stderr(stderr),
                redirect_stdout(io.StringIO()),
                self.assertRaises(SystemExit),
            ):
                main([command, "--config", str(config)])
            self.assertEqual(stderr.getvalue().count("aw2sqlite receiver reset"), 1)
            instruction = (
                stderr.getvalue().split("run ", 1)[1].split(", then restart", 1)[0]
            )
            self.assertEqual(
                shlex.split(instruction),
                ["aw2sqlite", "receiver", "reset", "--config", str(config.resolve())],
            )

    def test_library_guidance_has_no_config_placeholder_and_windows_quotes_apostrophes(
        self,
    ) -> None:
        error = ReceiverIdentityMismatch(_A, _MAC, _OTHER)
        neutral = format_receiver_mismatch(error)
        self.assertNotIn("--config", neutral)
        self.assertIn("collector's configuration", neutral)
        self.assertNotIn("reset", str(error))
        path = Path("C:/Receiver's Station/config.toml")
        with patch("ambientweather2sqlite.receiver_diagnostics.os.name", "nt"):
            windows = format_receiver_mismatch(error, path)
        self.assertIn(
            "& aw2sqlite receiver reset --config 'C:/Receiver''s Station/config.toml'",
            windows,
        )

    def test_daemon_guidance_once_per_episode_with_throttling_and_unknown_mac(
        self,
    ) -> None:
        logger = Mock()
        tracker = StationRediscovery(
            RediscoveryConfig(),
            _A,
            logger,
            mac_address=_MAC,
            config_path=Path("/tmp/receiver's config.toml"),
        )
        with (
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address",
                side_effect=[
                    _OTHER,
                    _OTHER,
                    None,
                    _OTHER,
                    "aa:bb:cc:dd:ee:03",
                    _MAC,
                    _OTHER,
                ],
            ),
            patch(
                "ambientweather2sqlite.rediscovery.time.monotonic",
                side_effect=[0, 1, 301, 302, 303],
            ),
        ):
            for index in range(7):
                if index in (2, 5):
                    tracker.verify_identity(_A)
                else:
                    with self.assertRaises(ReceiverIdentityMismatch):
                        tracker.verify_identity(_A)
        warnings = [call.args[1] for call in logger.warning.call_args_list]
        self.assertEqual(len(warnings), 4)
        self.assertEqual(
            ["aw2sqlite receiver reset" in message for message in warnings],
            [True, False, False, True],
        )

    def test_daemon_entrypoint_passes_resolved_cli_config_to_warnings(self) -> None:
        path = Path("/tmp/receiver's config.toml")
        logger = Mock()

        def collect(*args: object, **_kwargs: object) -> None:
            tracker = args[8]
            with self.assertRaises(ReceiverIdentityMismatch):
                tracker.verify_identity(_A)
            raise KeyboardInterrupt

        with (
            patch.object(daemon, "_configure_logging", return_value=logger),
            patch.object(daemon, "fetch_metadata", return_value=None),
            patch.object(daemon, "_collect_forever", side_effect=collect),
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_OTHER
            ),
            patch("builtins.print"),
            self.assertRaises(SystemExit),
        ):
            # Provide a learned identity without writing anything outside the fixture.
            directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
            database = str(directory / "station.db")
            save_receiver_identity(receiver_state_path(database), _A, _MAC)
            daemon.start_daemon(_A, database, recovery_config=None, config_path=path)
        self.assertIn(shlex.quote(str(path)), logger.warning.call_args.args[1])
