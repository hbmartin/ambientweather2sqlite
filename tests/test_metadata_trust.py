"""Measurement-only metadata and request-scoped identity authorization."""

# Exercise collector transitions and simulate request boundaries directly.
# ruff: noqa: SLF001

import json
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event
from unittest import TestCase
from unittest.mock import Mock, patch

from hypothesis import given
from hypothesis import strategies as st

from ambientweather2sqlite import daemon, metadata
from ambientweather2sqlite.awparser import extract_values
from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import (
    fetch_metadata,
    metadata_path,
    write_metadata_from_database,
)
from ambientweather2sqlite.metadata_refresh import MetadataRefreshState
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import (
    ColumnUnitMap,
    LabelMap,
    MqttConfig,
    ReceiverIdentityState,
    RediscoveryConfig,
)
from ambientweather2sqlite.rediscovery import StationRediscovery
from ambientweather2sqlite.units_mapping import (
    Units,
    match_label_unit,
    units_for_columns,
)

_URL = "http://192.0.2.10/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER = "aa:bb:cc:dd:ee:02"
_LIVE = '<input name="outHumi" disabled value="50">'
_LABELED = (
    '<table><tr><td>Receiver humidity</td><td><input name="outHumi" disabled '
    'value="50"></td></tr></table>'
)
_SETTINGS = "<html></html>"
_MASS = "microgram / meter ** 3"
_PM_MASS_FORMS = (
    _MASS,
    "ug/m3",
    "\u03bcg/m³",
    "\u00b5g/m³",
    "mg/m3",
    "mg/m³",
    "milligram / meter ** 3",
)
_MQTT = MqttConfig(host="unused", topic="weather", discovery=True)


class TestMetadataTrust(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)
        persist_sensor_metadata(
            self.database, {"outHumi": "Known humidity"}, {"outHumi": "percent"}
        )
        write_metadata_from_database(self.database, _URL)
        self.mac = self.enterContext(
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=None
            )
        )
        self.tracker = self._tracker()

    def _tracker(self) -> StationRediscovery:
        return StationRediscovery(RediscoveryConfig(), _URL, Mock(), mac_address=_MAC)

    def _verify(self, mac: str) -> None:
        with patch(
            "ambientweather2sqlite.rediscovery.get_mac_address", return_value=mac
        ):
            if mac == _MAC:
                self.tracker.verify_identity(_URL)
            else:
                with self.assertRaises(ReceiverIdentityMismatch):
                    self.tracker.verify_identity(_URL)

    def _fetch(self, live: str = _LIVE) -> MetadataSnapshot | None:
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[live, _SETTINGS],
        ):
            return fetch_metadata(
                self.database,
                _URL,
                verify_identity=self.tracker.verify_identity,
                identity_state=self.tracker.identity_state,
            )

    def _refresh(self, state: MetadataRefreshState) -> bool:
        return daemon._refresh_metadata(
            self.database,
            _URL,
            state.labels,
            state.units,
            Mock(),
            _MQTT,
            metadata_state=state,
            verify_identity=self.tracker.verify_identity,
            identity_state=self.tracker.identity_state,
        )

    def test_conflict_generation_survives_matches_and_missing_macs(self) -> None:
        initial = self.tracker.identity_state()
        for _ in range(2):
            self._verify(_OTHER)
        conflict = self.tracker.identity_state()
        self.assertFalse(initial.conflict_active)
        self.assertTrue(conflict.conflict_active)
        self.assertEqual(conflict.conflict_generation, initial.conflict_generation + 2)
        self._verify(_MAC)
        matched = self.tracker.identity_state()
        self.assertFalse(matched.conflict_active)
        self.assertEqual(matched.conflict_generation, conflict.conflict_generation)
        self.tracker.verify_identity(_URL)
        self.assertEqual(self.tracker.identity_state(), matched)

    def test_unsafe_metadata_keeps_prior_fields_discovery_and_disk_unchanged(
        self,
    ) -> None:
        rows = query_sensor_metadata(self.database)
        sidecar = metadata_path(self.database).read_bytes()
        for has_prior in (False, True):
            with self.subTest(has_prior=has_prior):
                state = MetadataRefreshState(
                    {"outHumi": "Prior humidity (%)"} if has_prior else {},
                    {"outHumi": "percent"} if has_prior else {},
                )
                original_labels = dict(state.labels)
                self._verify(_OTHER)
                with (
                    patch(
                        "ambientweather2sqlite.station_http.fetch_page",
                        side_effect=[_LABELED, _SETTINGS],
                    ),
                    patch.object(daemon, "publish_message") as discovery,
                ):
                    state.refresh_if_due(
                        1, lambda _names, state=state: self._refresh(state), force=True
                    )
                self.assertTrue(state.stale)
                self.assertEqual(state.database_seed_allowed, not has_prior)
                self.assertEqual(state.labels, original_labels)
                discovery.assert_not_called()
                self.assertEqual(query_sensor_metadata(self.database), rows)
                self.assertEqual(metadata_path(self.database).read_bytes(), sidecar)
        self.tracker = self._tracker()
        restored = self._fetch()
        self.assertIsNotNone(restored)
        assert restored is not None
        self.assertEqual(restored.display_labels(), {"outHumi": "Known humidity (%)"})

    def test_own_verified_pair_can_recover_even_without_receiver_labels(self) -> None:
        self._verify(_OTHER)
        self.mac.return_value = _MAC
        snapshot = self._fetch()
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(snapshot.display_labels(), {"outHumi": "Known humidity (%)"})
        self.assertEqual(snapshot.label_macs, {})
        self.assertEqual(snapshot.unit_macs, {})
        self.assertFalse(self.tracker.identity_state().conflict_active)

    def test_one_verified_response_cannot_authorize_a_conflicted_fetch(self) -> None:
        for responses in ((_MAC, None), (None, _MAC)):
            with self.subTest(responses=responses):
                self.tracker = self._tracker()
                self._verify(_OTHER)
                self.mac.side_effect = responses
                self.assertIsNone(self._fetch(_LABELED))
                self.mac.side_effect = None
                self.assertEqual(
                    query_sensor_metadata(self.database)[0][2], "Known humidity"
                )

    def test_later_verified_recovery_retries_on_the_existing_schedule(self) -> None:
        state = MetadataRefreshState({}, {})
        self._verify(_OTHER)
        with (
            patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[_LABELED, _SETTINGS, _LABELED, _SETTINGS],
            ) as get,
            patch.object(daemon, "publish_message") as discovery,
        ):
            state.refresh_if_due(1, lambda _names: self._refresh(state), force=True)
            self.assertTrue(state.database_seed_allowed)
            self._verify(_MAC)
            for cycle in range(2, 10):
                state.refresh_if_due(cycle, lambda _names: self._refresh(state))
            self.assertEqual(get.call_count, 2)
            discovery.assert_not_called()
            state.refresh_if_due(10, lambda _names: self._refresh(state))
        self.assertFalse(state.stale)
        self.assertFalse(state.database_seed_allowed)
        self.assertEqual(state.labels, {"outHumi": "Receiver humidity (%)"})
        discovery.assert_called_once()

    def test_external_recovery_cannot_authorize_earlier_unverified_pages(self) -> None:
        original_values = metadata.extract_values
        original_units = metadata.units_for_columns
        rows = query_sensor_metadata(self.database)
        sidecar = metadata_path(self.database).read_bytes()
        for conflict_at_start in (False, True):
            for repeat in range(3):
                with self.subTest(conflict_at_start=conflict_at_start, repeat=repeat):
                    self.tracker = self._tracker()
                    if conflict_at_start:
                        self._verify(_OTHER)
                    first_page, continue_fetch = Event(), Event()
                    both_pages, continue_decision = Event(), Event()

                    def values(
                        body: str,
                        *,
                        entered: Event = first_page,
                        release: Event = continue_fetch,
                    ) -> dict[str, int | float | None]:
                        entered.set()
                        if not release.wait(timeout=4):
                            raise TimeoutError
                        return original_values(body)

                    def units(
                        labels: LabelMap,
                        settings: dict[Units, str],
                        *,
                        entered: Event = both_pages,
                        release: Event = continue_decision,
                    ) -> tuple[LabelMap, ColumnUnitMap]:
                        entered.set()
                        if not release.wait(timeout=4):
                            raise TimeoutError
                        return original_units(labels, settings)

                    with (
                        patch.object(metadata, "extract_values", side_effect=values),
                        patch.object(metadata, "units_for_columns", side_effect=units),
                        ThreadPoolExecutor(max_workers=1) as executor,
                    ):
                        future = executor.submit(self._fetch, _LABELED)
                        try:
                            self.assertTrue(first_page.wait(timeout=4))
                            if not conflict_at_start:
                                self._verify(_OTHER)
                            continue_fetch.set()
                            self.assertTrue(both_pages.wait(timeout=4))
                            self._verify(_MAC)
                        finally:
                            continue_fetch.set()
                            continue_decision.set()
                        self.assertIsNone(future.result(timeout=4))
                    self.assertEqual(query_sensor_metadata(self.database), rows)
                    self.assertEqual(metadata_path(self.database).read_bytes(), sidecar)

    def test_changed_expected_identity_rejects_the_metadata_fetch(self) -> None:
        reader = Mock(
            side_effect=[
                ReceiverIdentityState(
                    _MAC, conflict_active=False, conflict_generation=0
                ),
                ReceiverIdentityState(
                    _OTHER, conflict_active=False, conflict_generation=0
                ),
            ]
        )
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LABELED, _SETTINGS],
        ):
            result = fetch_metadata(self.database, _URL, identity_state=reader)
        self.assertIsNone(result)
        self.assertEqual(query_sensor_metadata(self.database)[0][2], "Known humidity")

    def test_legacy_seed_callback_only_adds_a_read_restriction(self) -> None:
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LIVE, _SETTINGS],
        ):
            snapshot = fetch_metadata(
                self.database, _URL, allow_database_seed=lambda: False
            )
        self.assertIsNotNone(snapshot)
        assert snapshot is not None
        self.assertEqual(snapshot.display_labels(), {"outHumi": "outHumi"})
        self._verify(_OTHER)
        with patch(
            "ambientweather2sqlite.station_http.fetch_page",
            side_effect=[_LABELED, _SETTINGS],
        ):
            rejected = fetch_metadata(
                self.database,
                _URL,
                verify_identity=self.tracker.verify_identity,
                identity_state=self.tracker.identity_state,
                allow_database_seed=lambda: True,
            )
        self.assertIsNone(rejected)
        self.assertEqual(query_sensor_metadata(self.database)[0][2], "Known humidity")


class TestMeasurementMetadata(TestCase):
    def test_fixture_metadata_and_discovery_only_include_collected_fields(self) -> None:
        fixtures = Path(__file__).parent / "fixtures"
        live = (fixtures / "livedata_ws2000_pm25.htm").read_text()
        live += '<table><tr><td>Setting</td><td><input name="setting" value="9"></td></tr></table>'
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[live, (fixtures / "station_settings.htm").read_text()],
            ):
                snapshot = fetch_metadata(database, _URL)
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            expected = set(extract_values(live))
            self.assertEqual(snapshot.sensor_names, expected)
            self.assertEqual(
                {row[0] for row in query_sensor_metadata(database)}, expected
            )
            messages = build_discovery_messages(
                snapshot.display_labels(), snapshot.units, _MQTT
            )
            self.assertEqual({topic.split("/")[-2] for topic, _ in messages}, expected)
            self.assertIn("soilmoisture1", expected)
            self.assertNotIn("pm25BattSta", snapshot.units)

    @given(
        label=st.sampled_from(("PM2.5", "PM25", "pm25_24h", "PM2.5 24h Average")),
        upper=st.integers(min_value=0),
    )
    def test_pm25_tokens_preserve_units_across_case(
        self, label: str, upper: int
    ) -> None:
        mixed = "".join(
            c.upper() if upper & (1 << i) else c.lower() for i, c in enumerate(label)
        )
        self.assertEqual(match_label_unit(mixed), Units.PM2_5)
        _, units = units_for_columns({"sensor": mixed}, {Units.PM2_5: "ug/m3"})
        self.assertEqual(units, {"sensor": _MASS})

    def test_pm10_ppm_and_unrelated_substrings_do_not_get_pm25_units(self) -> None:
        for label in ("PM10", "CO2 (ppm)", "rpm", "pm250", "xpm25", "pm25x"):
            with self.subTest(label=label):
                self.assertNotEqual(match_label_unit(label), Units.PM2_5)
                _, units = units_for_columns({"sensor": label}, {Units.PM2_5: "ug/m3"})
                self.assertEqual(units, {})

    def test_historical_invalid_pm_units_are_filtered_without_database_repair(
        self,
    ) -> None:
        for unit in _PM_MASS_FORMS:
            for variant in (unit, unit.upper(), f" {unit}\t"):
                with self.subTest(unit=variant):
                    self._assert_historical_pm_filter(variant)

    def _assert_historical_pm_filter(self, mass_unit: str) -> None:
        labels = {
            "pm25": "PM2.5",
            "pm25_24h": "PM2.5 24h Average",
            "PM10": "PM10",
            "CO2": "CO2 (ppm)",
            "outTemp": "Temperature",
        }
        units = dict.fromkeys(("pm25", "pm25_24h", "PM10", "CO2"), mass_unit)
        units["outTemp"] = "fahrenheit"
        retained = {
            "pm25": mass_unit,
            "pm25_24h": mass_unit,
            "PM10": mass_unit,
            "outTemp": "fahrenheit",
        }
        live = (
            "<table>"
            + "".join(
                f'<tr><td>{label}</td><td><input name="{name}" disabled value="1"></td></tr>'
                for name, label in labels.items()
                if name not in {"pm25", "pm25_24h"}
            )
            + '</table><input name="pm25" disabled value="1">'
            '<input name="pm25_24h" disabled value="1">'
        )
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            create_database_if_not_exists(database)
            persist_sensor_metadata(database, labels, units)
            before = query_sensor_metadata(database)
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[live, _SETTINGS],
            ):
                snapshot = fetch_metadata(database, _URL)
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            self.assertEqual(snapshot.units, retained)
            self.assertEqual(query_sensor_metadata(database), before)
            historical = json.loads(metadata_path(database).read_text())
            self.assertEqual(
                historical["databases"]["station"]["tables"]["observations"]["units"],
                units,
            )
        previous = MetadataSnapshot(
            labels | {"pm25BattSta": "PM2.5 Sensor Battery"},
            units | {"pm25BattSta": mass_unit},
            set(labels) | {"pm25BattSta"},
            unit_macs=dict.fromkeys((*units, "pm25BattSta"), _MAC),
        )
        merged = previous.merged(MetadataSnapshot())
        self.assertEqual(merged.units, snapshot.units)
        self.assertNotIn("pm25BattSta", merged.display_labels())
        self.assertEqual(set(merged.unit_macs), set(retained))
        self.assertEqual(previous.units, units | {"pm25BattSta": mass_unit})

    @given(
        unit=st.sampled_from(_PM_MASS_FORMS),
        uppercase=st.integers(min_value=0),
        padding=st.sampled_from(("", " ", "\t\n")),
    )
    def test_runtime_filter_preserves_retained_unit_strings_and_evidence(
        self, unit: str, uppercase: int, padding: str
    ) -> None:
        mixed = "".join(
            char.upper() if uppercase & (1 << i) else char.lower()
            for i, char in enumerate(unit)
        )
        original = padding + mixed + padding
        units = dict.fromkeys(("pm25", "pm25_24h", "PM10", "CO2"), original)
        units["outTemp"] = "fahrenheit"
        previous = MetadataSnapshot(
            {"PM10": "PM10", "CO2": "CO2 (ppm)"},
            units,
            set(units),
            unit_macs=dict.fromkeys(units, _MAC),
        )
        merged = previous.merged(MetadataSnapshot())
        self.assertEqual(
            merged.units,
            {
                "pm25": original,
                "pm25_24h": original,
                "PM10": original,
                "outTemp": "fahrenheit",
            },
        )
        self.assertEqual(set(merged.unit_macs), set(merged.units))
        self.assertEqual(previous.units, units)

    def test_explicit_milligram_setting_survives_runtime_filter(self) -> None:
        live = (
            '<table><tr><td>PM2.5</td><td><input name="pm25" disabled '
            'value="3.25"></td></tr></table>'
        )
        settings = (
            '<div class="item_1">PM2.5</div><select>'
            "<option selected>mg/m3</option></select>"
        )
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[live, settings],
            ):
                snapshot = fetch_metadata(database, _URL)
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            self.assertEqual(snapshot.units, {"pm25": "mg/m3"})
            self.assertEqual(query_sensor_metadata(database)[0][3], "mg/m3")
            payload = json.loads(
                build_discovery_messages(
                    snapshot.display_labels(), snapshot.units, _MQTT
                )[0][1]
            )
            self.assertEqual(payload["unit_of_measurement"], "mg/m³")
            self.assertNotIn("device_class", payload)
