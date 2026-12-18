"""Regression matrix for measurement roles, stale units, and angular discovery."""

import json
import tempfile
from copy import deepcopy
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from hypothesis import given
from hypothesis import strategies as st

from ambientweather2sqlite.awparser import extract_units
from ambientweather2sqlite.database import (
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import (
    fetch_metadata,
    metadata_path,
    write_metadata_from_database,
)
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import ColumnUnitMap, LabelMap, MqttConfig
from ambientweather2sqlite.units_mapping import (
    Units,
    filter_pm25_units,
    units_for_columns,
)
from tests.discovery_helpers import assert_sensor_identity

_URL = "http://192.0.2.10/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_MQTT = MqttConfig(
    host="unused", topic="weather", client_id="roof", discovery_prefix="ha"
)
_SELECTED = extract_units("") | {
    Units.TEMPERATURE: "degF",
    Units.WIND: "mph",
    Units.RAINFALL: "in",
    Units.PRESSURE: "hpa",
}
_BAD_FIELDS = {
    "aqiTemp": ("Temperature AQI", "fahrenheit"),
    "aqiHumi": ("AQI Humidity", "percent"),
    "period": ("PM2.5 AQI24h", "microgram / meter ** 3"),
    "ratioTemp": ("Temperature (ppm)", "°F"),
    "ratioHumi": ("Humidity (ppb)", "percent"),
    "ratioWind": ("Wind Speed (ppm)", "mph"),
    "aqiUnknown": ("AQI", "custom-unit"),
}


def _payloads(labels: LabelMap, units: ColumnUnitMap) -> dict[str, dict[str, object]]:
    return {
        topic.split("/")[-2]: json.loads(body)
        for topic, body in build_discovery_messages(labels, units, _MQTT)
    }


class TestSensorSemantics(TestCase):
    def test_label_local_index_or_ratio_precedes_physical_words(self) -> None:
        for label, _ in _BAD_FIELDS.values():
            with self.subTest(label=label):
                display, units = units_for_columns({"sensor": label}, _SELECTED)
                self.assertEqual(units, {})
                payload = _payloads(display, units)["sensor"]
                self.assertNotIn("device_class", payload)
                self.assertNotIn("unit_of_measurement", payload)
        display, units = units_for_columns({"aqi_pm25": "Humidity"}, _SELECTED)
        self.assertEqual(units, {"aqi_pm25": "percent"})
        self.assertEqual(
            _payloads(display, units)["aqi_pm25"]["device_class"], "humidity"
        )

    def test_aqi_channel_and_period_suffixes_do_not_match_hardware_names(self) -> None:
        for name in (
            "pm25_aqi2",
            "pm25_aqi24h",
            "pm25_AQI24h",
            "pm25aqi24h",
            "aqi2_pm25",
            "aqipm25",
        ):
            with self.subTest(name=name):
                _, units = units_for_columns({name: "PM2.5"}, _SELECTED)
                self.assertEqual(units, {})
                self.assertEqual(
                    filter_pm25_units({name: "PM2.5"}, {name: "ug/m3"}), {}
                )
        for name in ("pm25_in_aqin", "pm25_aqin24h", "pm25_aqinx", "pm25_iraqi"):
            with self.subTest(name=name):
                _, units = units_for_columns({name: "PM2.5"}, _SELECTED)
                self.assertEqual(units, {name: "microgram / meter ** 3"})

    def test_supported_companions_and_wind_chill_precede_family_keywords(self) -> None:
        for label in (
            "Rain Sensor Temperature",
            "Gust Probe Temperature",
            "Pressure Monitor Humidity",
            "Wind Direction Module Temperature",
            "Rain Rate Sensor Temperature",
            "Wind Chill",
            "wind_chill",
            "Wind-Chill",
            "Wind\u00a0Chill",
        ):
            with self.subTest(label=label):
                expected = "percent" if "Humidity" in label else "fahrenheit"
                display, units = units_for_columns({"sensor": label}, _SELECTED)
                self.assertEqual(units, {"sensor": expected})
                payload = _payloads(display, units)["sensor"]
                self.assertEqual(
                    payload["device_class"],
                    "humidity" if expected == "percent" else "temperature",
                )
        _, units = units_for_columns({"wind_chill": "Unknown"}, _SELECTED)
        self.assertEqual(units, {"wind_chill": "fahrenheit"})
        _, units = units_for_columns(
            {"sensor": "Temperature-compensated Pressure"}, _SELECTED
        )
        self.assertEqual(units, {"sensor": "1e2 * pascal"})

    @given(
        prefix=st.sampled_from(("Wind", "Gust", "Wind Gust")),
        separator=st.sampled_from((" ", "_", "-", "\u00a0", "")),
        uppercase=st.integers(min_value=0),
    )
    def test_direction_variants_use_angle_statistics_without_changing_identity(
        self, prefix: str, separator: str, uppercase: int
    ) -> None:
        label = prefix.replace(" ", separator) + separator + "Direction"
        label = "".join(
            char.upper() if uppercase & (1 << index) else char.lower()
            for index, char in enumerate(label)
        )
        display, units = units_for_columns({"bearing": label}, _SELECTED)
        self.assertEqual(units, {"bearing": "angular_degree"})
        topic, body = build_discovery_messages(display, units, _MQTT)[0]
        payload = json.loads(body)
        assert_sensor_identity(
            self, "bearing", topic, payload, _MQTT, state_class="measurement_angle"
        )
        self.assertEqual(payload["device_class"], "wind_direction")
        self.assertEqual(payload["unit_of_measurement"], "°")
        self.assertEqual(payload["name"], label)

    def test_direction_column_fallback_and_compatible_unit_guards(self) -> None:
        for column in ("gust_dir", "wind_direction", "windir"):
            with self.subTest(column=column):
                display, units = units_for_columns({column: "Unknown"}, _SELECTED)
                self.assertEqual(units, {column: "angular_degree"})
                self.assertEqual(
                    _payloads(display, units)[column]["state_class"],
                    "measurement_angle",
                )
        for unit in (None, "mph", "unknown"):
            with self.subTest(unit=unit):
                payload = _payloads(
                    {"windir": "Wind Direction"},
                    {} if unit is None else {"windir": unit},
                )["windir"]
                self.assertNotIn("device_class", payload)
                self.assertNotIn("unit_of_measurement", payload)
                self.assertEqual(payload["state_class"], "measurement")
        generic = _payloads({"bearing": "Direction"}, {"bearing": "angular_degree"})[
            "bearing"
        ]
        self.assertNotIn("device_class", generic)
        self.assertEqual(generic["state_class"], "measurement")

    def test_merging_removes_stale_units_and_evidence_without_mutating_previous(
        self,
    ) -> None:
        labels = {name: label for name, (label, _) in _BAD_FIELDS.items()}
        labels |= {
            "native": "CO2 (ppm)",
            "unknown": "Ratio (ppb)",
            "physical": "Humidity",
        }
        units = {name: unit for name, (_, unit) in _BAD_FIELDS.items()}
        units |= {"native": " ppm ", "unknown": "custom-unit", "physical": "percent"}
        previous = MetadataSnapshot(
            labels,
            units,
            set(labels),
            dict.fromkeys(labels, _MAC),
            dict.fromkeys(labels, _MAC),
        )
        before = deepcopy(previous)
        merged = previous.merged(MetadataSnapshot(labels, {}, set(labels)))
        expected = {name: units[name] for name in ("native", "unknown", "physical")}
        self.assertEqual(merged.units, expected)
        self.assertEqual(merged.unit_macs, dict.fromkeys(expected, _MAC))
        self.assertEqual(merged.label_macs, before.label_macs)
        self.assertEqual(previous, before)
        payloads = _payloads(merged.display_labels(), merged.units)
        for name in _BAD_FIELDS:
            self.assertNotIn("device_class", payloads[name])
            self.assertNotIn("unit_of_measurement", payloads[name])

    def test_restarts_filter_saved_wrong_units_without_repairing_history(self) -> None:
        labels = {name: label for name, (label, _) in _BAD_FIELDS.items()}
        units = {name: unit for name, (_, unit) in _BAD_FIELDS.items()}
        live = (
            "<table>"
            + "".join(
                f'<tr><td>{label}</td><td><input name="{name}" disabled value="1"></td></tr>'
                for name, label in labels.items()
            )
            + "</table>"
        )
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            persist_sensor_metadata(database, labels, units)
            write_metadata_from_database(database, _URL)
            before = query_sensor_metadata(database)
            sidecar = metadata_path(database).read_bytes()
            for _restart in range(2):
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[live, ""],
                ):
                    snapshot = fetch_metadata(database, _URL)
                self.assertIsNotNone(snapshot)
                assert snapshot is not None
                self.assertEqual(snapshot.units, {})
                self.assertEqual(query_sensor_metadata(database), before)
                self.assertEqual(metadata_path(database).read_bytes(), sidecar)
                self.assertTrue(
                    all(
                        "unit_of_measurement" not in payload
                        for payload in _payloads(
                            snapshot.display_labels(), snapshot.units
                        ).values()
                    )
                )
