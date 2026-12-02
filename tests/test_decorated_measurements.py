"""Decorations and device descriptions must not change a reading's identity."""

import json
import tempfile
from copy import deepcopy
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
from ambientweather2sqlite.metadata import fetch_metadata, metadata_path
from ambientweather2sqlite.metadata_snapshot import MetadataSnapshot
from ambientweather2sqlite.models import MqttConfig
from ambientweather2sqlite.units_mapping import (
    Units,
    filter_pm25_units,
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
_URL = "http://192.0.2.10/livedata.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_DIRECTIONS = (
    "WindDir10m",
    "10MinAvgWindDir",
    "winddiravg2m",
    "avgwinddir",
    "MeanGustDir",
    "WindDirectionChannel2",
    "ch3Windir10ft",
)
_READINGS = (
    ("AQI Sensor Temperature", "fahrenheit", "°F", "temperature"),
    ("AQI Monitor Humidity", "percent", "%", "humidity"),
    ("CO2 ppm Sensor Temperature", "fahrenheit", "°F", "temperature"),
    ("AQI Probe Outdoor Temperature ch2", "fahrenheit", "°F", "temperature"),
    ("AQI Module Indoor Temperature channel 2", "fahrenheit", "°F", "temperature"),
    ("AQI Sensor Temperature (Compensated)", "fahrenheit", "°F", "temperature"),
    ("AQI Sensor Humidity (Wind Shielded)", "percent", "%", "humidity"),
    ("Pressure Sensor (Temperature Compensated)", "1e2 * pascal", "hPa", "pressure"),
    ("Humidity Sensor (Wind Shielded)", "percent", "%", "humidity"),
    ("Wind Sensor (Temperature Compensated)", "mph", "mph", "wind_speed"),
    ("Rain Module Pressure", "1e2 * pascal", "hPa", "pressure"),
    ("Pressure Probe Wind Speed", "mph", "mph", "wind_speed"),
    ("Wind Monitor Rain Rate", "inch / hour", "in/h", "precipitation_intensity"),
    ("Rain Sensor Solar Radiation", "watt / meter ** 2", "W/m²", "irradiance"),
    (
        "Pressure Sensor Temperature (Outside (Compensated))",
        "fahrenheit",
        "°F",
        "temperature",
    ),
)
_INDEX_NAMES = (
    "pm25_aqi24hr",
    "pm25aqi24hr",
    "aqi2pm25",
    "aqi24hrpm25",
    "aqipm2524h",
    "aqipm2524hr",
    "aqi2pm1024hr",
)


class TestDecoratedMeasurements(TestCase):
    def assert_reading(
        self,
        column: str,
        label: str,
        unit: str,
        ha_unit: str,
        device_class: str,
        *,
        angular: bool = False,
    ) -> None:
        display, units = units_for_columns({column: label}, _SELECTED)
        self.assertEqual(units, {column: unit})
        self.assertEqual(filter_pm25_units({column: label}, units), units)
        messages = build_discovery_messages(display, units, _MQTT)
        self.assertEqual(len(messages), 1)
        topic, body = messages[0]
        payload = json.loads(body)
        assert_sensor_identity(
            self,
            column,
            topic,
            payload,
            _MQTT,
            state_class="measurement_angle" if angular else "measurement",
        )
        self.assertEqual(payload["unit_of_measurement"], ha_unit)
        self.assertEqual(payload["device_class"], device_class)

    @given(
        separator=st.sampled_from(("", " ", "_", "-", "\u00a0")),
        uppercase=st.integers(min_value=0),
    )
    def test_direction_decorations_work_in_labels_and_column_fallback(
        self, separator: str, uppercase: int
    ) -> None:
        for original in _DIRECTIONS:
            label = original.replace("WindDir", f"Wind{separator}Dir")
            label = "".join(
                char.upper() if uppercase & (1 << index) else char.lower()
                for index, char in enumerate(label)
            )
            for column, display in (("bearing", label), (label, "Unknown")):
                self.assert_reading(
                    column,
                    display,
                    "angular_degree",
                    "°",
                    "wind_direction",
                    angular=True,
                )

    def test_direction_decorations_are_not_arbitrary_substring_matches(self) -> None:
        for label in (
            "winddirectory",
            "somewinddirword",
            "winddirunexpected",
            "prewinddir",
        ):
            with self.subTest(label=label):
                self.assertEqual(match_label_unit(label), Units.WIND)
        for label in ("Wind Speed", "Gust Speed", "10MinAvgWindSpeed"):
            with self.subTest(label=label):
                self.assert_reading("speed", label, "mph", "mph", "wind_speed")

    @given(
        separator=st.sampled_from((" ", "_", "-", "\u00a0")),
        case=st.sampled_from(("upper", "lower")),
    )
    def test_companion_measurements_and_parenthetical_descriptions(
        self, separator: str, case: str
    ) -> None:
        for original, unit, ha_unit, device_class in _READINGS:
            label = original.replace(" ", separator)
            self.assert_reading(
                "reading",
                label.upper() if case == "upper" else label,
                unit,
                ha_unit,
                device_class,
            )
            self.assertEqual(
                filter_pm25_units({"reading": label}, {"reading": "ug/m3"}), {}
            )

    def test_reading_level_indices_still_override_companion_physical_words(
        self,
    ) -> None:
        for label in (
            "Temperature AQI",
            "Humidity (ppm)",
            "AQI Sensor Temperature AQI",
            "AQI Sensor Temperature (AQI24hr)",
            "AQI Monitor Humidity (ppm)",
            "CO2 ppm Sensor Temperature (ppb)",
            "Pressure Sensor (Temperature AQI)",
        ):
            with self.subTest(label=label):
                display, units = units_for_columns({"reading": label}, _SELECTED)
                self.assertEqual(units, {})
                self.assertEqual(
                    filter_pm25_units({"reading": label}, {"reading": "fahrenheit"}), {}
                )
                payload = json.loads(
                    build_discovery_messages(display, units, _MQTT)[0][1]
                )
                self.assertNotIn("device_class", payload)
                self.assertNotIn("unit_of_measurement", payload)
        self.assert_reading("aqi_pm25", "Humidity", "percent", "%", "humidity")
        self.assertEqual(
            filter_pm25_units({"ratio": "Humidity (ppm)"}, {"ratio": " ppm "}),
            {"ratio": " ppm "},
        )

    def test_only_complete_companion_phrases_override_legacy_priority(self) -> None:
        for label in (
            "Pressure Sensor Temperature Compensated",
            "Pressure Sensor Commentary Temperature",
            "Temperature-compensated Pressure",
        ):
            with self.subTest(label=label):
                self.assert_reading("reading", label, "1e2 * pascal", "hPa", "pressure")
        self.assertEqual(match_label_unit("Outdoor Temperature"), Units.TEMPERATURE)
        self.assertEqual(
            match_label_unit("PM2.5", column="aqi_sensor_temperature"), Units.PM2_5
        )
        self.assertEqual(
            match_label_unit("Unknown", column="aqi_sensor_temperature"),
            Units.TEMPERATURE,
        )

    def test_suffixed_wind_chill_uses_selected_units_without_converting_values(
        self,
    ) -> None:
        for label in (
            "windchillf",
            "WindChillF",
            "WindChillC",
            "wind_chill_f",
            "Wind-Chill-C",
        ):
            with self.subTest(label=label):
                self.assert_reading("chill", label, "fahrenheit", "°F", "temperature")
                _, units = units_for_columns(
                    {label: "Unknown"}, {Units.TEMPERATURE: "degC"}
                )
                self.assertEqual(units, {label: "celsius"})
        self.assertEqual(match_label_unit("windchillfan"), Units.WIND)

    def test_extended_aqi_forms_suppress_saved_units_but_aqin_does_not(self) -> None:
        for name in _INDEX_NAMES:
            for spelling in (name, name.upper(), name.replace("_", "-")):
                with self.subTest(name=spelling):
                    self.assertIsNone(match_label_unit("PM2.5", column=spelling))
                    _, units = units_for_columns({spelling: "PM2.5"}, _SELECTED)
                    self.assertEqual(units, {})
                    for unit in ("ug/m3", "percent", "unknown"):
                        self.assertEqual(
                            filter_pm25_units({spelling: "PM2.5"}, {spelling: unit}), {}
                        )
                    payload = json.loads(
                        build_discovery_messages(
                            {spelling: "PM2.5"}, {spelling: "ug/m3"}, _MQTT
                        )[0][1]
                    )
                    self.assertNotIn("unit_of_measurement", payload)
                    self.assertNotIn("device_class", payload)
        for name in (
            "pm25_in_aqin",
            "pm25_aqin24h",
            "pm25_aqinx",
            "pm25_iraqi",
            "pm25_aqi24history",
            "pm25_aqi2pm25x",
        ):
            with self.subTest(name=name):
                self.assert_reading(
                    name, "PM2.5", "microgram / meter ** 3", "μg/m³", "pm25"
                )

    def test_snapshot_merge_preserves_companion_evidence_and_filters_new_indices(
        self,
    ) -> None:
        labels = {"temperature": "AQI Sensor Temperature", "pm25_aqi24hr": "PM2.5"}
        units = {"temperature": "fahrenheit", "pm25_aqi24hr": "ug/m3"}
        previous = MetadataSnapshot(
            labels,
            units,
            set(labels),
            dict.fromkeys(labels, _MAC),
            dict.fromkeys(labels, _MAC),
        )
        before = deepcopy(previous)
        merged = previous.merged(MetadataSnapshot(labels, {}, set(labels)))
        self.assertEqual(merged.units, {"temperature": "fahrenheit"})
        self.assertEqual(merged.unit_macs, {"temperature": _MAC})
        self.assertEqual(merged.label_macs, previous.label_macs)
        self.assertEqual(previous, before)

    def test_restarts_refresh_current_metadata_and_keep_history_policy(self) -> None:
        labels = {f"bearing{index}": label for index, label in enumerate(_DIRECTIONS)}
        labels |= {
            "temperature": "AQI Sensor Temperature",
            "pressure": "Pressure Sensor (Temperature Compensated)",
            "pm25_aqi24hr": "PM2.5",
            "chill": "WindChillF",
        }
        saved = dict.fromkeys(labels, "angular_degree") | {
            "temperature": "ug/m3",
            "pressure": "fahrenheit",
            "pm25_aqi24hr": "ug/m3",
            "chill": "mph",
            "retired": "legacy-unit",
        }
        expected = dict.fromkeys(
            (name for name in labels if name.startswith("bearing")), "angular_degree"
        ) | {
            "temperature": "fahrenheit",
            "pressure": "1e2 * pascal",
            "chill": "fahrenheit",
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
            persist_sensor_metadata(database, labels | {"retired": "Retired"}, saved)
            for _restart in range(2):
                with patch(
                    "ambientweather2sqlite.station_http.mureq.get",
                    side_effect=[live, settings],
                ):
                    snapshot = fetch_metadata(
                        database, _URL, verify_identity=Mock(return_value=_MAC)
                    )
                self.assertIsNotNone(snapshot)
                assert snapshot is not None
                self.assertEqual(snapshot.units, expected)
                self.assertEqual(snapshot.unit_macs, dict.fromkeys(expected, _MAC))
                stored = {
                    name: unit for name, _, _, unit in query_sensor_metadata(database)
                }
                self.assertEqual({name: stored[name] for name in expected}, expected)
                self.assertEqual(stored["pm25_aqi24hr"], "ug/m3")
                self.assertEqual(stored["retired"], "legacy-unit")
                self.assertNotIn("retired", snapshot.sensor_names)
                sidecar = json.loads(metadata_path(database).read_text())
                self.assertEqual(
                    sidecar["databases"]["station"]["tables"]["observations"]["units"][
                        "pm25_aqi24hr"
                    ],
                    "ug/m3",
                )
                for topic, body in build_discovery_messages(
                    snapshot.display_labels(), snapshot.units, _MQTT
                ):
                    payload = json.loads(body)
                    name = topic.split("/")[-2]
                    self.assertEqual(
                        payload["value_template"], "{{ value_json." + name + " }}"
                    )
                    if name.startswith("bearing"):
                        self.assertEqual(payload["device_class"], "wind_direction")
                        self.assertEqual(payload["state_class"], "measurement_angle")
                    elif name == "pm25_aqi24hr":
                        self.assertNotIn("unit_of_measurement", payload)
                        self.assertNotIn("device_class", payload)
                self.assertEqual(extract_values(live), dict.fromkeys(labels, 42.0))
