import json
import sqlite3
import stat
import tempfile
from contextlib import closing
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from ambientweather2sqlite.database import (
    create_database_if_not_exists,
    insert_observation,
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.ha_discovery import build_discovery_messages
from ambientweather2sqlite.metadata import (
    _write_metadata_file,
    create_metadata,
    metadata_path,
    write_metadata_from_database,
)
from ambientweather2sqlite.models import MqttConfig
from ambientweather2sqlite.units_mapping import Units
from tests.discovery_helpers import assert_sensor_identity


class TestMetadata(TestCase):
    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_solar_metadata_discovery_preserves_values_and_regenerates_offline(
        self,
        mock_get: Mock,
    ) -> None:
        live = (
            "<table><tr><td>Solar Radiation</td><td>"
            '<input name="solarrad" disabled value="105.98"></td></tr></table>'
        )
        config = MqttConfig(host="broker.local", topic="weather/observations")
        for raw, canonical, pint_unit, device_class, ha_unit in (
            ("w/m2", "w/m2", "watt / meter ** 2", "irradiance", "W/m²"),
            ("W/m2", "w/m2", "watt / meter ** 2", "irradiance", "W/m²"),
            ("W/M2", "w/m2", "watt / meter ** 2", "irradiance", "W/m²"),
            ("lux", "lux", "lux", "illuminance", "lx"),
            ("LuX", "lux", "lux", "illuminance", "lx"),
            ("fc", "fc", "lumen / foot ** 2", None, "fc"),
            ("FC", "fc", "lumen / foot ** 2", None, "fc"),
        ):
            with self.subTest(unit=raw), tempfile.TemporaryDirectory() as temp_dir:
                db_path = str(Path(temp_dir) / "weather.db")
                create_database_if_not_exists(db_path)
                insert_observation(
                    db_path,
                    {"ts": "2026-10-12T12:00:00Z", "solarrad": 105.98},
                )
                mock_get.side_effect = [
                    live,
                    '<div class="item_1">Solar Radiation</div><select>'
                    f"<option selected>{raw}</option></select>",
                ]
                labels, units = create_metadata(db_path, "http://station/livedata.htm")
                self.assertEqual(labels, {"solarrad": f"Solar Radiation ({canonical})"})
                self.assertEqual(units, {"solarrad": pint_unit})
                stored = {row[0]: row[3] for row in query_sensor_metadata(db_path)}
                self.assertEqual(stored["solarrad"], pint_unit)
                messages = build_discovery_messages(labels, units, config)
                self.assertEqual(len(messages), 1)
                topic, body = messages[0]
                payload = json.loads(body)
                assert_sensor_identity(self, "solarrad", topic, payload, config)
                self.assertEqual(payload["name"], "Solar Radiation")
                self.assertEqual(payload["unit_of_measurement"], ha_unit)
                if device_class is None:
                    self.assertNotIn("device_class", payload)
                else:
                    self.assertEqual(payload["device_class"], device_class)
                self.assertEqual(units, {"solarrad": pint_unit})
                path = metadata_path(db_path)
                original = json.loads(path.read_text())
                path.unlink()
                write_metadata_from_database(db_path, "http://station/livedata.htm")
                self.assertEqual(json.loads(path.read_text()), original)
                self.assertEqual(
                    original["databases"]["weather"]["tables"]["observations"]["units"],
                    units,
                )
                with closing(sqlite3.connect(db_path)) as conn:
                    self.assertEqual(
                        conn.execute("SELECT solarrad FROM observations").fetchall(),
                        [(105.98,)],
                    )

    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_rain_rate_refresh_preserves_values_and_regenerates_offline(
        self,
        mock_get: Mock,
    ) -> None:
        live = (
            "<table><tr><td>Hourly Rain Rate</td><td>"
            '<input name="rainofhourly" disabled value="0.05"></td></tr>'
            "<tr><td>Calibrated Rainfall</td><td>"
            '<input name="eventrain" disabled value="0.02"></td></tr></table>'
        )
        config = MqttConfig(host="broker.local", topic="weather/observations")
        for raw, canonical, length in (
            ("in", "in", "inch"),
            ("iN", "in", "inch"),
            ("mm", "mm", "millimeter"),
            ("MM", "mm", "millimeter"),
        ):
            with self.subTest(unit=raw), tempfile.TemporaryDirectory() as temp_dir:
                db_path = str(Path(temp_dir) / "weather.db")
                create_database_if_not_exists(db_path)
                insert_observation(
                    db_path,
                    {
                        "ts": "2026-10-10T22:00:00Z",
                        "rainofhourly": 0.05,
                        "eventrain": 0.02,
                    },
                )
                persist_sensor_metadata(
                    db_path,
                    {"rainofhourly": "Hourly Rain Rate"},
                    {"rainofhourly": length},
                )
                mock_get.side_effect = [
                    live,
                    '<div class="item_1">Rainfall</div><select>'
                    f"<option selected>{raw}</option></select>",
                ]
                labels, units = create_metadata(db_path, "http://station/livedata.htm")
                self.assertEqual(
                    labels["rainofhourly"], f"Hourly Rain Rate ({canonical}/hr)"
                )
                self.assertEqual(units["rainofhourly"], f"{length} / hour")
                self.assertEqual(
                    labels["eventrain"], f"Calibrated Rainfall ({canonical})"
                )
                self.assertEqual(units["eventrain"], length)
                stored = {row[0]: row[3] for row in query_sensor_metadata(db_path)}
                self.assertEqual(stored["rainofhourly"], f"{length} / hour")
                self.assertEqual(stored["eventrain"], length)
                messages = build_discovery_messages(labels, units, config)
                self.assertEqual(len(messages), 2)
                for topic, body in messages:
                    column = topic.split("/")[-2]
                    payload = json.loads(body)
                    assert_sensor_identity(self, column, topic, payload, config)
                    if column == "rainofhourly":
                        self.assertEqual(
                            payload["device_class"], "precipitation_intensity"
                        )
                        self.assertEqual(
                            payload["unit_of_measurement"], f"{canonical}/h"
                        )
                    else:
                        self.assertEqual(payload["device_class"], "precipitation")
                        self.assertEqual(payload["unit_of_measurement"], canonical)
                with closing(sqlite3.connect(db_path)) as conn:
                    self.assertEqual(
                        conn.execute(
                            "SELECT rainofhourly, eventrain FROM observations"
                        ).fetchone(),
                        (0.05, 0.02),
                    )
                path = metadata_path(db_path)
                original = json.loads(path.read_text())
                path.unlink()
                write_metadata_from_database(db_path, "http://station/livedata.htm")
                self.assertEqual(json.loads(path.read_text()), original)
                self.assertEqual(
                    original["databases"]["weather"]["tables"]["observations"]["units"],
                    units,
                )

    def test_atomic_metadata_write_preserves_sidecar_mode(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            path = metadata_path(db_path)
            path.write_text("original", encoding="utf-8")
            path.chmod(0o640)

            _write_metadata_file(
                db_path,
                "http://127.0.0.1/livedata.htm",
                {"outTemp": "Outdoor Temperature"},
                {"outTemp": "fahrenheit"},
            )

            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o640)

    @patch("ambientweather2sqlite.metadata.extract_units", return_value={})
    @patch("ambientweather2sqlite.metadata.extract_labels", return_value={})
    @patch("ambientweather2sqlite.station_http.fetch_page", return_value="html")
    def test_empty_labels_preserve_existing_sidecar(
        self,
        mock_get: Mock,
        mock_extract_labels: Mock,
        mock_extract_units: Mock,
    ) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            create_database_if_not_exists(db_path)
            path = metadata_path(db_path)
            path.write_text("original", encoding="utf-8")

            result = create_metadata(
                db_path,
                "http://127.0.0.1/livedata.htm",
            )

            self.assertEqual(result, ({}, {}))
            self.assertEqual(path.read_text(encoding="utf-8"), "original")
            mock_get.assert_called()
            mock_extract_labels.assert_called_once()
            mock_extract_units.assert_called_once()

    def test_metadata_write_failure_preserves_existing_sidecar(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            path = metadata_path(db_path)
            path.write_text("original", encoding="utf-8")

            with (
                patch(
                    "ambientweather2sqlite.metadata.Path.replace",
                    side_effect=OSError("replace failed"),
                ),
                self.assertRaises(OSError),
            ):
                _write_metadata_file(
                    db_path,
                    "http://127.0.0.1/livedata.htm",
                    {"outTemp": "Outdoor Temperature"},
                    {"outTemp": "fahrenheit"},
                )

            self.assertEqual(path.read_text(encoding="utf-8"), "original")
            self.assertEqual(list(Path(temp_dir).glob(f".{path.name}.*")), [])

    def test_offline_refresh_preserves_sidecar_without_stored_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            create_database_if_not_exists(db_path)
            path = metadata_path(db_path)
            path.write_text("original", encoding="utf-8")

            result = write_metadata_from_database(
                db_path,
                "http://127.0.0.1/livedata.htm",
            )

            self.assertIsNone(result)
            self.assertEqual(path.read_text(encoding="utf-8"), "original")

    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_create_metadata_handles_network_failures(self, mock_get: Mock) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            create_database_if_not_exists(db_path)
            for error in (TimeoutError(), HTTPException("unavailable")):
                with self.subTest(error=type(error).__name__):
                    mock_get.side_effect = error
                    self.assertEqual(
                        create_metadata(
                            db_path,
                            "http://127.0.0.1/livedata.htm",
                        ),
                        ({}, {}),
                    )

    @patch("ambientweather2sqlite.metadata.extract_units")
    @patch("ambientweather2sqlite.metadata.extract_labels")
    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_create_metadata_skips_missing_units_without_crashing(
        self,
        mock_get: Mock,
        mock_extract_labels: Mock,
        mock_extract_units: Mock,
    ) -> None:
        mock_get.side_effect = [
            '<input name="outTemp" disabled value="72.5">'
            '<input name="outHumi" disabled value="50">',
            "station html",
        ]
        mock_extract_labels.return_value = {
            "outTemp": "Outdoor Temperature",
            "outHumi": "Outdoor Humidity",
        }
        mock_extract_units.return_value = {
            Units.HUMIDITY: "%",
        }

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")

            labels, column_to_unit = create_metadata(
                database_path=db_path,
                live_data_url="http://127.0.0.1/livedata.htm",
            )

        self.assertEqual(labels["outTemp"], "Outdoor Temperature")
        self.assertEqual(labels["outHumi"], "Outdoor Humidity (%)")
        self.assertEqual(column_to_unit, {"outHumi": "percent"})

    @patch("ambientweather2sqlite.metadata.extract_units", return_value={})
    @patch(
        "ambientweather2sqlite.metadata.extract_labels",
        return_value={"newSensor": "New Sensor"},
    )
    @patch("ambientweather2sqlite.station_http.fetch_page", return_value="html")
    def test_online_refresh_keeps_previously_persisted_sensors(
        self,
        mock_get: Mock,
        mock_extract_labels: Mock,
        mock_extract_units: Mock,
    ) -> None:
        mock_get.return_value = '<input name="newSensor" disabled value="1">'
        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            create_database_if_not_exists(db_path)
            persist_sensor_metadata(
                db_path,
                {"oldSensor": "Old Sensor"},
                {"oldSensor": "celsius"},
            )

            create_metadata(db_path, "http://127.0.0.1/livedata.htm")

            sidecar = json.loads(
                metadata_path(db_path).read_text(encoding="utf-8"),
            )

        table_metadata = sidecar["databases"]["weather"]["tables"]["observations"]
        self.assertEqual(
            table_metadata["columns"],
            {"newSensor": "New Sensor", "oldSensor": "Old Sensor"},
        )
        self.assertEqual(table_metadata["units"], {"oldSensor": "celsius"})
        self.assertEqual(mock_get.call_count, 2)
        mock_extract_labels.assert_called_once()
        mock_extract_units.assert_called_once()

    @patch("ambientweather2sqlite.metadata.extract_units")
    @patch("ambientweather2sqlite.metadata.extract_labels")
    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_metadata_uses_physical_columns_and_regenerates_offline(
        self,
        mock_get: Mock,
        mock_extract_labels: Mock,
        mock_extract_units: Mock,
    ) -> None:
        mock_get.side_effect = [
            '<input name="soil-moisture.1" disabled value="1">',
            "station html",
        ]
        mock_extract_labels.return_value = {
            "soil-moisture.1": "Soil Moisture",
        }
        mock_extract_units.return_value = {}

        with tempfile.TemporaryDirectory() as temp_dir:
            db_path = str(Path(temp_dir) / "weather.db")
            create_database_if_not_exists(db_path)
            create_metadata(db_path, "http://127.0.0.1/livedata.htm")
            path = metadata_path(db_path)
            original = json.loads(path.read_text(encoding="utf-8"))
            path.unlink()

            regenerated_path = write_metadata_from_database(
                db_path,
                "http://127.0.0.1/livedata.htm",
            )
            if regenerated_path is None:
                self.fail("Expected stored metadata to regenerate the sidecar")
            regenerated = json.loads(regenerated_path.read_text(encoding="utf-8"))

        columns = original["databases"]["weather"]["tables"]["observations"]["columns"]
        self.assertEqual(columns, {"soil_moisture_1": "Soil Moisture"})
        self.assertEqual(regenerated, original)
