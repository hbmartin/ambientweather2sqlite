"""Receiver HTML compatibility and measurement evidence boundaries."""

import json
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from ambientweather2sqlite.awparser import extract_labels, extract_units, extract_values
from ambientweather2sqlite.database import (
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import fetch_metadata
from ambientweather2sqlite.models import MqttConfig
from ambientweather2sqlite.units_mapping import (
    Units,
    filter_pm25_units,
    is_rain_rate,
    match_label_unit,
    units_for_columns,
)
from tests.discovery_helpers import assert_sensor_identity

_SELECTED = extract_units("") | {
    Units.TEMPERATURE: "degF",
    Units.WIND: "mph",
    Units.PRESSURE: "hpa",
    Units.RAINFALL: "in",
    Units.SOLAR_RADIATION: "w/m2",
}
_MQTT = MqttConfig(host="unused", topic="weather", client_id="roof")
_MAC = "aa:bb:cc:dd:ee:01"
_READINGS = (
    ("reading", "Outdoor Temperature Corrected (Humidity)", Units.TEMPERATURE),
    ("reading", "Outdoor Rain Corrected (Temperature)", Units.RAINFALL),
    ("reading", "Outdoor Temperature Compensated (Humidity)", Units.TEMPERATURE),
    ("reading", "Windowsill Temperature Corrected", Units.TEMPERATURE),
    ("reading", "Train Humidity Corrected", Units.HUMIDITY),
    ("reading", "Compressor Temperature Corrected", Units.TEMPERATURE),
    ("reading", "Temperature Sensor Windowsill", Units.TEMPERATURE),
    ("reading", "Humidity Sensor Train", Units.HUMIDITY),
    ("reading", "Rain Sensor Compressor", Units.RAINFALL),
    ("reading", "PM2.5 Sensor Template", Units.PM2_5),
    ("reading", "Outdoor (AQI) Sensor (Temperature)", Units.TEMPERATURE),
    ("reading", "Pool (ppm) Probe (Humidity)", Units.HUMIDITY),
    ("reading", "Pool (AQI) Probe (Temperature)", Units.TEMPERATURE),
    ("reading", "Pool (ppm) (Temperature) Probe", Units.TEMPERATURE),
    ("reading", "Pool (ppm) Probe (Outside (Humidity))", Units.HUMIDITY),
    ("temp", "Wind Shielded", Units.TEMPERATURE),
    ("inTemp", "Wind Shielded", Units.TEMPERATURE),
    ("humi", "Outdoor Sensor (Temperature Compensated)", Units.HUMIDITY),
    ("unknown", "Outdoor Temperature Compensated", Units.TEMPERATURE),
    ("reading", "Wind Sensor Temperature Corrected", Units.WIND),
    ("reading", "Pressure Sensor Temperature Compensated", Units.PRESSURE),
    ("reading", "Temperature Sensor Solar Shielded", Units.TEMPERATURE),
)
_ATTRIBUTES = {
    Units.TEMPERATURE: ("fahrenheit", "°F", "temperature"),
    Units.HUMIDITY: ("percent", "%", "humidity"),
    Units.PRESSURE: ("1e2 * pascal", "hPa", "pressure"),
    Units.WIND: ("mph", "mph", "wind_speed"),
    Units.RAINFALL: ("inch", "in", "precipitation"),
    Units.PM2_5: ("microgram / meter ** 3", "μg/m³", "pm25"),
    Units.WIND_DIRECTION: ("angular_degree", "°", "wind_direction"),
    Units.SOLAR_RADIATION: ("watt / meter ** 2", "W/m²", "irradiance"),
}


class TestScopedMeasurements(TestCase):
    def assert_discovery(
        self, column: str, label: str, unit: str, ha_unit: str, device_class: str
    ) -> None:
        display, units = units_for_columns({column: label}, _SELECTED)
        self.assertEqual(units, {column: unit})
        self.assertEqual(filter_pm25_units({column: label}, units), units)
        topic, body = build_discovery_messages(display, units, _MQTT)[0]
        payload = json.loads(body)
        assert_sensor_identity(self, column, topic, payload, _MQTT)
        self.assertEqual(payload["unit_of_measurement"], ha_unit)
        self.assertEqual(payload["device_class"], device_class)

    def test_scoped_evidence_preserves_measurements(self) -> None:
        for column, original, category in _READINGS:
            for separator in (" ", "_", "-", "\u00a0"):
                decorated = original.replace(" ", separator)
                for label in (decorated.upper(), decorated.lower()):
                    with self.subTest(column=column, label=label):
                        self.assertEqual(
                            match_label_unit(label, column=column), category
                        )
                        self.assert_discovery(column, label, *_ATTRIBUTES[category])

    def test_reading_and_column_index_markers_still_apply(self) -> None:
        for column, label in (
            ("reading", "Outdoor (AQI) Sensor (Temperature AQI)"),
            ("reading", "Outdoor (AQI) Sensor (Temperature) (ppm)"),
            ("reading", "Pool (Temperature ppm) Probe"),
            ("reading", "Pool (ppm (Temperature)) Probe"),
            ("reading", "Pool (AQI) Probe (Humidity ppb)"),
            ("pm25_aqi24hr", "Pool (AQI) Probe (PM2.5)"),
        ):
            with self.subTest(column=column, label=label):
                display, units = units_for_columns({column: label}, _SELECTED)
                self.assertEqual(units, {})
                self.assertEqual(
                    filter_pm25_units({column: label}, {column: "ug/m3"}), {}
                )
                payload = json.loads(
                    build_discovery_messages(display, units, _MQTT)[0][1]
                )
                self.assertNotIn("device_class", payload)
                self.assertNotIn("unit_of_measurement", payload)

    def test_accumulations_cannot_be_refined_to_rates_by_notes(self) -> None:
        for label in (
            "Rain Today (Rain Rate)",
            "Rain 24h (Rain Rate)",
            "Rain 24 hours (Rain Rate)",
            "Rain Storm (Rain Rate)",
            "Rain Accumulated (Rain Rate)",
            "Rain Cumulative (Rain Rate)",
            "Rain Since Midnight (Rain Rate)",
            "Rain Sensor Total (Rain Rate)",
            "Rain Rate Sensor Total (Rain Rate)",
            "Rain (Total) (Rain Rate)",
            "Rain Sensor (Total) (Rain Rate)",
            "Rain (Rain Rate Sensor)",
            "Sensor (Rain Rate Sensor)",
            "Rain Sensor (Rain Rate Corrected)",
        ):
            with self.subTest(label=label):
                self.assertFalse(is_rain_rate("rain", label))
                self.assert_discovery("rain", label, "inch", "in", "precipitation")
        for column, label in (
            ("rain", "Rain Sensor (Rain Rate ch2)"),
            ("rain", "Rain Sensor (Rain Rate in/h)"),
            ("rain", "Rain Total Sensor Rain Rate"),
            ("rain", "Hourly Rain Rate"),
            ("rainrate", "Hourly"),
            ("rainofhourly", "Event Rain"),
        ):
            with self.subTest(column=column, label=label):
                self.assertTrue(is_rain_rate(column, label))
                self.assert_discovery(
                    column, label, "inch / hour", "in/h", "precipitation_intensity"
                )

    def test_refresh_and_restart_keep_scopes_and_raw_observations(self) -> None:
        labels = {
            "temperature": "Outdoor Temperature Corrected (Humidity)",
            "humidity": "Pool (ppm) Probe (Humidity)",
            "eventrain": "Rain Sensor Total (Rain Rate)",
        }
        expected = {
            "temperature": "fahrenheit",
            "humidity": "percent",
            "eventrain": "inch",
        }
        live = (
            "<table>"
            + "".join(
                f'<tr><td>{label}</td><td><input name="{name}" disabled value="42"></td></tr>'
                for name, label in labels.items()
            )
            + "</table>"
        )
        settings = "".join(
            f'<div class="item_1">{category}</div><select><option selected>{unit}</option></select>'
            for category, unit in _SELECTED.items()
        )
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            persist_sensor_metadata(database, labels, dict.fromkeys(labels, "ug/m3"))
            for _restart in range(2):
                with patch(
                    "ambientweather2sqlite.station_http.fetch_page",
                    side_effect=[live, settings],
                ):
                    snapshot = fetch_metadata(
                        database,
                        "http://192.0.2.10/livedata.htm",
                        verify_identity=Mock(return_value=_MAC),
                    )
                self.assertIsNotNone(snapshot)
                assert snapshot is not None
                self.assertEqual(snapshot.units, expected)
                self.assertEqual(snapshot.unit_macs, dict.fromkeys(expected, _MAC))
                self.assertEqual(
                    {
                        name: unit
                        for name, _, _, unit in query_sensor_metadata(database)
                    },
                    expected,
                )
                self.assertEqual(extract_values(live), dict.fromkeys(labels, 42.0))
                for topic, body in build_discovery_messages(
                    snapshot.display_labels(), snapshot.units, _MQTT
                ):
                    payload = json.loads(body)
                    name = topic.split("/")[-2]
                    category = {
                        "temperature": Units.TEMPERATURE,
                        "humidity": Units.HUMIDITY,
                        "eventrain": Units.RAINFALL,
                    }[name]
                    assert_sensor_identity(self, name, topic, payload, _MQTT)
                    self.assertEqual(
                        payload["unit_of_measurement"], _ATTRIBUTES[category][1]
                    )
                    self.assertEqual(payload["device_class"], _ATTRIBUTES[category][2])

    def test_captured_receiver_form_keeps_its_observation_contract(self) -> None:
        html = (
            Path(__file__)
            .with_name("fixtures")
            .joinpath("livedata_receiver_capture.htm")
            .read_text()
        )
        values = extract_values(html)
        labels = extract_labels(html)
        expected = {
            "inTemp": Units.TEMPERATURE,
            "inHumi": Units.HUMIDITY,
            "AbsPress": Units.PRESSURE,
            "RelPress": Units.PRESSURE,
            "outTemp": Units.TEMPERATURE,
            "outHumi": Units.HUMIDITY,
            "windir": Units.WIND_DIRECTION,
            "avgwind": Units.WIND,
            "gustspeed": Units.WIND,
            "dailygust": Units.WIND,
            "solarrad": Units.SOLAR_RADIATION,
            "uv": None,
            "uvi": None,
            "pm25": Units.PM2_5,
            "rainofhourly": Units.RAINFALL,
            "eventrain": Units.RAINFALL,
        }
        self.assertEqual(set(values), set(expected))
        self.assertIsNone(values["pm25"])
        self.assertEqual(labels["gustspeed"], "Wind Gust")
        self.assertEqual(labels["dailygust"], "Max Daily Gust")
        for name, category in expected.items():
            with self.subTest(name=name):
                self.assertEqual(match_label_unit(labels[name], column=name), category)
        self.assertTrue(is_rain_rate("rainofhourly", labels["rainofhourly"]))
        self.assertFalse(is_rain_rate("eventrain", labels["eventrain"]))
        active_labels = {name: labels[name] for name in values}
        display, units = units_for_columns(active_labels, _SELECTED)
        expected_units = {
            "inTemp": "fahrenheit",
            "outTemp": "fahrenheit",
            "inHumi": "percent",
            "outHumi": "percent",
            "AbsPress": "1e2 * pascal",
            "RelPress": "1e2 * pascal",
            "windir": "angular_degree",
            "avgwind": "mph",
            "gustspeed": "mph",
            "dailygust": "mph",
            "solarrad": "watt / meter ** 2",
            "pm25": "microgram / meter ** 3",
            "rainofhourly": "inch / hour",
            "eventrain": "inch",
        }
        self.assertEqual(units, expected_units)
        settings = "".join(
            f'<div class="item_1">{category}</div><select><option selected>{unit}</option></select>'
            for category, unit in _SELECTED.items()
        )
        with tempfile.TemporaryDirectory() as directory:
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[html, settings],
            ):
                snapshot = fetch_metadata(
                    str(Path(directory) / "station.db"),
                    "http://192.0.2.10/livedata.htm",
                    verify_identity=Mock(return_value=_MAC),
                )
            assert snapshot is not None
            self.assertEqual(snapshot.sensor_names, set(expected))
            self.assertEqual(snapshot.units, expected_units)
        for topic, body in build_discovery_messages(display, units, _MQTT):
            payload = json.loads(body)
            name = topic.split("/")[-2]
            angular = name == "windir"
            assert_sensor_identity(
                self,
                name,
                topic,
                payload,
                _MQTT,
                state_class="measurement_angle" if angular else "measurement",
            )
            if name in ("uv", "uvi"):
                self.assertNotIn("unit_of_measurement", payload)
                self.assertNotIn("device_class", payload)
            else:
                category = expected[name]
                assert category is not None
                _, ha_unit, device_class = _ATTRIBUTES[category]
                if name == "rainofhourly":
                    ha_unit, device_class = "in/h", "precipitation_intensity"
                self.assertEqual(payload["unit_of_measurement"], ha_unit)
                self.assertEqual(payload["device_class"], device_class)
