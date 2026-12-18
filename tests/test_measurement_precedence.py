"""Physical measurements, device families, and AQI identifiers stay distinct."""

import json
import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from hypothesis import given
from hypothesis import strategies as st

from ambientweather2sqlite.awparser import extract_units, extract_values
from ambientweather2sqlite.database import (
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import fetch_metadata
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import ColumnUnitMap, LabelMap, MqttConfig
from ambientweather2sqlite.units_mapping import (
    Units,
    filter_pm25_units,
    is_pm25_measurement,
    match_label_unit,
    units_for_columns,
)

_MAC = "aa:bb:cc:dd:ee:01"
_URL = "http://192.0.2.10/livedata.htm"
_MQTT = MqttConfig(host="unused", topic="weather", discovery=True)
_SELECTED = {Units.TEMPERATURE: "degF", Units.WIND: "mph"} | extract_units("")
_PHYSICAL = (
    ("pm25_temp", "PM2.5 Sensor Temperature", "fahrenheit", "°F", "temperature"),
    ("pm25_humi", "PM2.5 Sensor Humidity", "percent", "%", "humidity"),
    ("tvoc_temp", "TVOC Sensor Temperature", "fahrenheit", "°F", "temperature"),
    ("tvoc_humi", "TVOC Sensor Humidity", "percent", "%", "humidity"),
    ("pm25", "Temperature", "fahrenheit", "°F", "temperature"),
    ("aqi_pm25", "Humidity", "percent", "%", "humidity"),
    ("pm25_extra_temp", "Unknown", "fahrenheit", "°F", "temperature"),
    (
        "pm_in_temp_aqin",
        "Indoor PM Sensor Temperature",
        "fahrenheit",
        "°F",
        "temperature",
    ),
    ("pm_in_humidity_aqin", "Humidity", "percent", "%", "humidity"),
)


def _payloads(labels: LabelMap, units: ColumnUnitMap) -> dict[str, dict[str, object]]:
    return {
        topic.split("/")[-2]: json.loads(body)
        for topic, body in build_discovery_messages(labels, units, _MQTT)
    }


class TestMeasurementPrecedence(TestCase):
    @given(case=st.sampled_from(_PHYSICAL), uppercase=st.integers(min_value=0))
    def test_physical_measurement_wins_over_family_and_column(
        self, case: tuple[str, str, str, str, str], uppercase: int
    ) -> None:
        name, label, expected_unit, ha_unit, device_class = case
        mixed = "".join(
            char.upper() if uppercase & (1 << index) else char.lower()
            for index, char in enumerate(label)
        )
        display, units = units_for_columns({name: mixed}, _SELECTED)
        self.assertEqual(units, {name: expected_unit})
        payload = _payloads(display, units)[name]
        self.assertEqual(payload["unit_of_measurement"], ha_unit)
        self.assertEqual(payload["device_class"], device_class)
        self.assertEqual(filter_pm25_units({name: mixed}, {name: "ug/m3"}), {})

    def test_concentration_label_precedes_column_physical_fallback(self) -> None:
        for label, expected in (("PM2.5", Units.PM2_5), ("TVOC", None)):
            with self.subTest(label=label):
                self.assertEqual(match_label_unit(label, column="pm25_temp"), expected)

    def test_aqin_is_not_an_index_but_genuine_aqi_stays_unitless(self) -> None:
        for name in ("pm25_in_aqin", "pm25_in_24h_aqin", "pm25aqin"):
            with self.subTest(name=name):
                display, units = units_for_columns({name: "PM2.5"}, _SELECTED)
                self.assertEqual(units, {name: "microgram / meter ** 3"})
                self.assertEqual(
                    _payloads(display, units)[name]["device_class"], "pm25"
                )
        for name in (
            "aqi_pm25_aqin",
            "aqi_pm10_aqin",
            "aqipm25",
            "pm25aqi",
            "aqi-pm25",
        ):
            with self.subTest(name=name):
                self.assertIsNone(match_label_unit("PM2.5", column=name))
                self.assertEqual(
                    filter_pm25_units({name: "PM2.5"}, {name: "ug/m3"}), {}
                )
                payload = _payloads({name: "PM2.5"}, {name: "ug/m3"})[name]
                self.assertNotIn("device_class", payload)
                self.assertNotIn("unit_of_measurement", payload)
        for name in ("aqin", "iraqi", "aqinx"):
            with self.subTest(name=name):
                self.assertEqual(
                    filter_pm25_units({name: "Unknown"}, {name: "ug/m3"}),
                    {name: "ug/m3"},
                )

    def test_pm_helper_describes_measurements_and_keeps_callable_compatibility(
        self,
    ) -> None:
        for label in ("PM2.5", "PM-2.5 Indoor", "PM25out", "PM2.5 AQIN"):
            with self.subTest(label=label):
                self.assertTrue(is_pm25_measurement(label))
        for label in (
            "PM2.5 Sensor Temperature",
            "PM2.5 Humidity",
            "PM2.5 AQI",
            "PM250",
            "PM10",
        ):
            with self.subTest(label=label):
                self.assertFalse(is_pm25_measurement(label))

    def test_direction_aliases_precede_wind_and_gust_speed(self) -> None:
        for label in (
            "Wind Direction",
            "wind dir",
            "WindDir",
            "windir",
            "WindDirection",
            "Wind Direction Gust",
        ):
            with self.subTest(label=label):
                self.assertEqual(match_label_unit(label), Units.WIND_DIRECTION)
                display, units = units_for_columns({"sensor": label}, _SELECTED)
                self.assertEqual(units, {"sensor": "angular_degree"})
                payload = _payloads(display, units)["sensor"]
                self.assertEqual(payload["unit_of_measurement"], "°")
                self.assertEqual(payload["device_class"], "wind_direction")
                self.assertEqual(payload["state_class"], "measurement_angle")
        for label in ("Wind Speed", "Gust Speed"):
            self.assertEqual(match_label_unit(label), Units.WIND)

    def test_metadata_replaces_bad_units_with_physical_units_and_new_evidence(
        self,
    ) -> None:
        labels = {name: label for name, label, *_ in _PHYSICAL}
        stale = dict.fromkeys(labels, "microgram / meter ** 3")
        previous = MetadataSnapshot(
            labels, stale, set(labels), unit_macs=dict.fromkeys(labels, "old")
        )
        live = (
            "<table>"
            + "".join(
                f'<tr><td>{label}</td><td><input name="{name}" disabled value="1"></td></tr>'
                for name, label in labels.items()
            )
            + "</table>"
        )
        settings = '<div class="item_1">Temperature</div><select><option selected>degF</option></select>'
        with tempfile.TemporaryDirectory() as directory:
            database = str(Path(directory) / "station.db")
            persist_sensor_metadata(database, labels, stale)
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[live, settings],
            ):
                snapshot = fetch_metadata(
                    database,
                    _URL,
                    previous=previous,
                    verify_identity=Mock(return_value=_MAC),
                )
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            expected = {name: unit for name, _, unit, *_ in _PHYSICAL}
            self.assertEqual(snapshot.units, expected)
            self.assertEqual(snapshot.unit_macs, dict.fromkeys(labels, _MAC))
            self.assertEqual(
                {name: unit for name, _, _, unit in query_sensor_metadata(database)},
                expected,
            )
            self.assertEqual(
                set(_payloads(snapshot.display_labels(), snapshot.units)), set(labels)
            )
            self.assertEqual(extract_values(live), dict.fromkeys(labels, 1.0))
            self.assertEqual(previous.units, stale)

    def test_observerip_fixture_publishes_direction_in_degrees(self) -> None:
        fixtures = Path(__file__).parent / "fixtures"
        live = (fixtures / "livedata_observerip.htm").read_text()
        settings = (fixtures / "station_settings.htm").read_text()
        with tempfile.TemporaryDirectory() as directory:
            with patch(
                "ambientweather2sqlite.station_http.fetch_page",
                side_effect=[live, settings],
            ):
                snapshot = fetch_metadata(str(Path(directory) / "station.db"), _URL)
            self.assertIsNotNone(snapshot)
            assert snapshot is not None
            payloads = _payloads(snapshot.display_labels(), snapshot.units)
            self.assertEqual(snapshot.units["windir"], "angular_degree")
            self.assertEqual(payloads["windir"]["unit_of_measurement"], "°")
            self.assertEqual(payloads["windir"]["device_class"], "wind_direction")
            self.assertEqual(payloads["windir"]["state_class"], "measurement_angle")
            self.assertEqual(payloads["avgwind"]["device_class"], "wind_speed")
            self.assertEqual(extract_values(live)["windir"], 271)
