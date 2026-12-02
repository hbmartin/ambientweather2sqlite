"""Concentration semantics survive parsing, metadata recovery, and discovery."""

import json
import sqlite3
import tempfile
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from hypothesis import given
from hypothesis import strategies as st

from ambientweather2sqlite import daemon
from ambientweather2sqlite.awparser import extract_units, extract_values
from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    insert_observation,
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import fetch_metadata, metadata_path
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import ColumnUnitMap, LabelMap, MqttConfig
from ambientweather2sqlite.units_mapping import filter_pm25_units, units_for_columns
from tests.discovery_helpers import assert_sensor_identity

_URL = "http://192.0.2.10/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_MQTT = MqttConfig(host="unused", topic="weather", discovery=True)
_MASS_ALIASES = (
    *(
        f"{prefix}g{suffix}"
        for prefix in ("u", "μ", "µ", "m")
        for suffix in ("/m3", "/m³", "/m^3", " / m3")
    ),
    "microgram / meter ** 3",
    "milligram / meter ** 3",
)
_PM25_LABELS = (
    "PM2.5",
    "PM25",
    "PM 2.5 Indoor",
    "PM-2.5",
    "PM_2.5",
    "PM2.5Out",
    "pm25in",
    "PM25Indoor",
    "PM2.5Outdoor_24h",
    "PM25_24h",
)
_CONCENTRATIONS = {
    "pm25in": "PM 2.5 Indoor",
    "pm10": "PM10",
    "hcho": "Formaldehyde",
    "tvoc": "Total Volatile Organic Compounds",
    "unknown": "Unclassified channel",
}
_INCOMPATIBLE = {
    "aqi_pm25": "PM2.5",
    "pm25_aqi": "PM2.5 AQI",
    "pm25_ppm": "PM2.5",
    "co2": "CO2 (ppm)",
    "outHumi": "Outdoor Humidity",
    "outTemp": "Outdoor Temperature",
    "wind": "Wind Speed",
    "rain": "Rainfall",
    "press": "Pressure",
    "solar": "Solar Radiation",
}


def _payloads(labels: LabelMap, units: ColumnUnitMap) -> dict[str, dict[str, object]]:
    return {
        topic.split("/")[-2]: json.loads(body)
        for topic, body in build_discovery_messages(labels, units, _MQTT)
    }


class TestConcentrationUnits(TestCase):
    @given(label=st.sampled_from(_PM25_LABELS), uppercase=st.integers(min_value=0))
    def test_pm25_variants_receive_default_and_discovery_class(
        self, label: str, uppercase: int
    ) -> None:
        mixed = "".join(
            char.upper() if uppercase & (1 << index) else char.lower()
            for index, char in enumerate(label)
        )
        display, units = units_for_columns({"sensor": mixed}, extract_units(""))
        self.assertEqual(units, {"sensor": "microgram / meter ** 3"})
        topic, body = build_discovery_messages(display, units, _MQTT)[0]
        payload = json.loads(body)
        assert_sensor_identity(self, "sensor", topic, payload, _MQTT)
        self.assertEqual(payload["device_class"], "pm25")
        self.assertEqual(payload["unit_of_measurement"], "μg/m³")

    def test_near_matches_and_other_concentrations_do_not_get_pm25_default(
        self,
    ) -> None:
        for label in ("PM250", "PM2.50", "xpm25", "pm25x", "PM10", "HCHO", "TVOC"):
            with self.subTest(label=label):
                _, units = units_for_columns({"sensor": label}, extract_units(""))
                self.assertEqual(units, {})

    def test_index_or_ratio_in_either_name_or_label_vetoes_pm_inference(self) -> None:
        for name, label in (
            ("pm25", "PM2.5 AQI"),
            ("aqi_pm25", "PM2.5"),
            ("pm25aqi", "PM2.5"),
            ("pm25", "PM2.5 Air Quality Index"),
            ("pm25", "PM2.5 (ppm)"),
            ("pm25_ppb", "PM2.5"),
            ("co2ppm", "PM2.5"),
            ("aqi_pm25", "Humidity"),
        ):
            with self.subTest(name=name, label=label):
                _, inferred = units_for_columns({name: label}, extract_units(""))
                self.assertEqual(inferred, {})
                for unit in _MASS_ALIASES:
                    supplied = {name: unit}
                    self.assertEqual(filter_pm25_units({name: label}, supplied), {})
                    payload = _payloads({name: label}, supplied)[name]
                    self.assertNotIn("unit_of_measurement", payload)
                    self.assertNotIn("device_class", payload)
                    self.assertEqual(supplied, {name: unit})

    @given(
        unit=st.sampled_from(_MASS_ALIASES),
        uppercase=st.integers(min_value=0),
        padding=st.sampled_from(("", " ", "\t\n")),
    )
    def test_mass_aliases_preserve_valid_fields_strings_and_evidence(
        self, unit: str, uppercase: int, padding: str
    ) -> None:
        mixed = "".join(
            char.upper() if uppercase & (1 << index) else char.lower()
            for index, char in enumerate(unit)
        )
        original = padding + mixed + padding
        labels = _CONCENTRATIONS | _INCOMPATIBLE
        units = dict.fromkeys(labels, original)
        previous = MetadataSnapshot(
            labels,
            units,
            set(labels),
            dict.fromkeys(labels, _MAC),
            dict.fromkeys(labels, _MAC),
        )
        before = deepcopy(previous)
        merged = previous.merged(MetadataSnapshot())
        self.assertEqual(merged.units, dict.fromkeys(_CONCENTRATIONS, original))
        self.assertEqual(merged.unit_macs, dict.fromkeys(_CONCENTRATIONS, _MAC))
        self.assertEqual(merged.label_macs, before.label_macs)
        self.assertEqual(previous, before)
        payloads = _payloads(merged.display_labels(), merged.units)
        expected = "mg/m³" if unit.startswith(("mg", "milligram")) else "μg/m³"
        for name in labels:
            payload = payloads[name]
            if name in _CONCENTRATIONS:
                self.assertEqual(payload["unit_of_measurement"], expected)
                if name == "pm25in" and expected == "μg/m³":
                    self.assertEqual(payload["device_class"], "pm25")
                else:
                    self.assertNotIn("device_class", payload)
            else:
                self.assertNotIn("unit_of_measurement", payload)
                self.assertNotIn("device_class", payload)
        self.assertEqual(merged.units, dict.fromkeys(_CONCENTRATIONS, original))

    def test_discovery_defensively_filters_mass_units_without_mutating_inputs(
        self,
    ) -> None:
        labels = _CONCENTRATIONS | _INCOMPATIBLE
        units = dict.fromkeys(labels, " ug/m3 ")
        before = dict(labels), dict(units)
        payloads = _payloads(labels, units)
        for name in _INCOMPATIBLE:
            self.assertNotIn("unit_of_measurement", payloads[name])
        for name in _CONCENTRATIONS:
            self.assertEqual(payloads[name]["unit_of_measurement"], "μg/m³")
        self.assertEqual((labels, units), before)

    def test_supported_discovery_units_allow_padding_without_rewriting_metadata(
        self,
    ) -> None:
        for label, unit, expected in (
            ("Temperature", " degF\t", "°F"),
            ("Humidity", " percent ", "%"),
            ("PM2.5", " MICROGRAM / METER ** 3 ", "μg/m³"),
        ):
            with self.subTest(unit=unit):
                units = {"sensor": unit}
                self.assertEqual(
                    _payloads({"sensor": label}, units)["sensor"][
                        "unit_of_measurement"
                    ],
                    expected,
                )
                self.assertEqual(units, {"sensor": unit})

    def test_every_mass_alias_has_canonical_discovery_units(self) -> None:
        for unit in _MASS_ALIASES:
            for variant in (unit, unit.upper(), f" {unit}\t"):
                with self.subTest(unit=variant):
                    units = {"pm25": variant, "pm10": variant}
                    payloads = _payloads({"pm25": "PM2.5", "pm10": "PM10"}, units)
                    expected = (
                        "mg/m³" if unit.startswith(("mg", "milligram")) else "μg/m³"
                    )
                    self.assertEqual(payloads["pm25"]["unit_of_measurement"], expected)
                    self.assertEqual(payloads["pm10"]["unit_of_measurement"], expected)
                    self.assertNotIn("device_class", payloads["pm10"])
                    self.assertEqual(units, {"pm25": variant, "pm10": variant})


class TestConcentrationRecovery(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)

    def test_restarts_filter_only_incompatible_runtime_units_and_preserve_history(
        self,
    ) -> None:
        labels = _CONCENTRATIONS | _INCOMPATIBLE | {"retired": "Retired"}
        units = dict.fromkeys(labels, " µg/m3 ")
        persist_sensor_metadata(self.database, labels, units)
        before = query_sensor_metadata(self.database)
        current = _CONCENTRATIONS | _INCOMPATIBLE
        live = "".join(f'<input name="{name}" disabled value="1">' for name in current)
        for _restart in range(2):
            with patch(
                "ambientweather2sqlite.station_http.mureq.get",
                side_effect=[live, "<html></html>"],
            ):
                snapshot = fetch_metadata(self.database, _URL)
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            self.assertEqual(snapshot.sensor_names, set(current))
            self.assertEqual(snapshot.units, dict.fromkeys(_CONCENTRATIONS, " µg/m3 "))
            self.assertEqual(snapshot.unit_macs, {})
            self.assertEqual(query_sensor_metadata(self.database), before)
            sidecar = json.loads(metadata_path(self.database).read_text())
            table = sidecar["databases"]["station"]["tables"]["observations"]
            self.assertEqual(table["units"], units)
            self.assertEqual(table["columns"], labels)
            self.assertEqual(
                set(_payloads(snapshot.display_labels(), snapshot.units)), set(current)
            )

    def test_empty_measurement_reaches_metadata_discovery_and_collection(self) -> None:
        live = (
            '<table><tr><td>PM2.5</td><td><input name="pm25" disabled value="">'
            '</td></tr></table><input name="pm25BattSta" disabled value="">'
            '<input name="IDTran" disabled value=""><input name="CurrTime" disabled value="">'
            '<input name="enabled" value=""><input name="missing" disabled>'
        )
        self.assertEqual(extract_values(live), {"pm25": None})
        with (
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=None
            ),
            patch(
                "ambientweather2sqlite.station_http.mureq.get",
                side_effect=[live, "", live, live, ""],
            ),
            patch(
                "ambientweather2sqlite.daemon.wait_for_next_update",
                side_effect=KeyboardInterrupt,
            ),
            patch(
                "ambientweather2sqlite.daemon.insert_observation",
                wraps=insert_observation,
            ) as insert,
            patch("ambientweather2sqlite.daemon.publish_message") as discovery,
            patch("ambientweather2sqlite.daemon.publish") as observation,
            patch("builtins.print"),
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._serve_station(  # noqa: SLF001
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
        insert.assert_called_once_with(self.database, {"pm25": None})
        self.assertIsNone(json.loads(observation.call_args.args[1])["pm25"])
        payload = json.loads(discovery.call_args.args[2])
        self.assertEqual(payload["device_class"], "pm25")
        self.assertEqual(payload["unit_of_measurement"], "μg/m³")
        self.assertEqual(
            query_sensor_metadata(self.database),
            [
                ("pm25", "pm25", "PM2.5", "microgram / meter ** 3"),
            ],
        )
        with closing(sqlite3.connect(self.database)) as connection:
            self.assertEqual(
                connection.execute("SELECT pm25 FROM observations").fetchall(),
                [(None,)],
            )
