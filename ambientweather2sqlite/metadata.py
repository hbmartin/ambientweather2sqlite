from __future__ import annotations

from dataclasses import dataclass
from http.client import HTTPException
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urljoin

from ambientweather2sqlite.awparser import extract_labels, extract_units, extract_values
from ambientweather2sqlite.database import (
    persist_sensor_metadata,
    query_sensor_metadata,
)
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.station_http import station_get
from ambientweather2sqlite.units_mapping import units_for_columns

if TYPE_CHECKING:
    from collections.abc import Callable, Collection

    from ambientweather2sqlite.station_http import RequestPriority

    from .models import (
        ColumnUnitMap,
        IdentityStateReader,
        IdentityVerifier,
        LabelMap,
        ReceiverIdentityState,
    )

from .file_io import atomic_write_json
from .metadata_snapshot import MetadataSnapshot


@dataclass(frozen=True, slots=True)
class CollectedPage:
    """A Live Data page the collector already fetched, with its identity evidence.

    ``identity_before`` is sampled before that fetch, so metadata built from the
    page is checked over the same identity window as a page fetched for it.
    """

    url: str
    body: str
    mac: str | None
    identity_before: ReceiverIdentityState | None


def metadata_path(database_path: str) -> Path:
    path = Path(database_path)
    return path.parent / f"{path.stem}_metadata.json"


def _metadata_document(
    database_path: str,
    live_data_url: str,
    labels: LabelMap,
    column_to_unit: ColumnUnitMap,
) -> dict[str, object]:
    database_name = Path(database_path).stem
    return {
        "title": "AmbientWeather Observations",
        "description": (
            "Weather observations collected from a local AmbientWeather station."
        ),
        "license": "GPL-3.0-or-later",
        "license_url": "https://www.gnu.org/licenses/gpl-3.0.html",
        "databases": {
            database_name: {
                "source": "AmbientWeather Station",
                "source_url": live_data_url,
                "about": "ambientweather2sqlite",
                "about_url": "https://github.com/hbmartin/ambientweather2sqlite",
                "tables": {
                    "observations": {
                        "description": "Minute-by-minute weather sensor readings.",
                        "sort_desc": "ts",
                        "columns": labels,
                        "units": column_to_unit,
                    },
                },
            },
        },
    }


def _write_metadata_file(
    database_path: str,
    live_data_url: str,
    labels: LabelMap,
    column_to_unit: ColumnUnitMap,
) -> Path:
    path = metadata_path(database_path)
    metadata = _metadata_document(
        database_path,
        live_data_url,
        labels,
        column_to_unit,
    )
    atomic_write_json(path, metadata, indent=4)
    return path


def write_metadata_from_database(
    database_path: str,
    live_data_url: str,
) -> Path | None:
    """Regenerate the Datasette sidecar from metadata stored in the database."""
    rows = query_sensor_metadata(database_path)
    if not rows:
        return None

    labels = {
        str(column_name): str(label) if label is not None else str(raw_name)
        for raw_name, column_name, label, _ in rows
    }
    column_to_unit = {
        str(column_name): str(unit)
        for _, column_name, _, unit in rows
        if unit is not None
    }
    return _write_metadata_file(
        database_path,
        live_data_url,
        labels,
        column_to_unit,
    )


def _usable_page(
    page: CollectedPage | None,
    live_data_url: str,
    identity_state: IdentityStateReader | None,
) -> CollectedPage | None:
    """Reuse a collected page only when it can carry the same identity checks."""
    if page is None or page.url != live_data_url:
        return None
    if identity_state is not None and page.identity_before is None:
        return None
    return page


def _fetch_update(
    live_data_url: str,
    verify_identity: IdentityVerifier | None,
    priority: RequestPriority,
    page: CollectedPage | None,
) -> tuple[MetadataSnapshot, tuple[str | None, str | None]]:
    evidence: list[str | None] = []

    def verify(url: str) -> str | None:
        mac = verify_identity(url) if verify_identity is not None else None
        evidence.append(mac)
        return mac

    if page is None:
        live_body = station_get(
            live_data_url, verify_identity=verify, priority=priority
        )
    else:
        live_body = page.body
        evidence.append(page.mac)
    names = set(extract_values(live_body))
    labels = {
        name: label
        for name, label in extract_labels(live_body).items()
        if name in names
    }
    units = extract_units(
        station_get(
            urljoin(live_data_url, "station.htm"),
            verify_identity=verify,
            priority=priority,
        )
    )
    _, column_units = units_for_columns(labels, units)
    label_mac, settings_mac = evidence
    snapshot = MetadataSnapshot(
        labels,
        column_units,
        names,
        dict.fromkeys(labels, label_mac) if label_mac is not None else {},
        dict.fromkeys(column_units, label_mac)
        if label_mac is not None and label_mac == settings_mac
        else {},
    )
    return snapshot, (label_mac, settings_mac)


def _metadata_is_trusted(
    before: ReceiverIdentityState | None,
    identity_state: IdentityStateReader | None,
    response_macs: tuple[str | None, str | None],
) -> bool:
    """Decide once from this request's history, before any metadata I/O."""
    if before is None or identity_state is None:
        return True
    after = identity_state()
    if before.expected_mac != after.expected_mac:
        return False
    if before.expected_mac is not None and response_macs == (
        before.expected_mac,
        before.expected_mac,
    ):
        return True
    return (
        not before.conflict_active
        and not after.conflict_active
        and before.conflict_generation == after.conflict_generation
    )


def _database_snapshot(
    database_path: str, sensor_names: Collection[str]
) -> MetadataSnapshot:
    """Read historical fields only for the current receiver's sensor names."""
    rows = [
        row for row in query_sensor_metadata(database_path) if row[0] in sensor_names
    ]
    return MetadataSnapshot(
        {name: label for name, _, label, _ in rows if label is not None},
        {name: unit for name, _, _, unit in rows if unit is not None},
        {name for name, _, _, _ in rows},
    )


def fetch_metadata(  # noqa: PLR0913
    database_path: str,
    live_data_url: str,
    *,
    previous: MetadataSnapshot | None = None,
    verify_identity: IdentityVerifier | None = None,
    identity_state: IdentityStateReader | None = None,
    allow_database_seed: Callable[[], bool] | None = None,
    expected_sensor_names: Collection[str] = (),
    on_error: Callable[[str], None] | None = None,
    priority: RequestPriority = "normal",
    collected_page: CollectedPage | None = None,
) -> MetadataSnapshot | None:
    """Authorize the complete fetch before metadata persistence or gap-fill.

    A ``collected_page`` for the same URL stands in for fetching the Live Data
    page again, so only the settings page is requested.
    """
    page = _usable_page(collected_page, live_data_url, identity_state)
    if page is not None:
        before = page.identity_before
    else:
        before = identity_state() if identity_state is not None else None
    try:
        update, response_macs = _fetch_update(
            live_data_url, verify_identity, priority, page
        )
    except (ReceiverIdentityMismatch,):
        raise
    except (HTTPException, TimeoutError) as error:
        if on_error is not None:
            on_error(f"Error fetching metadata labels: {error}")
        return None
    if not _metadata_is_trusted(before, identity_state, response_macs):
        if on_error is not None:
            on_error("Metadata identity unresolved; retaining prior labels and units")
        return None
    if not update.sensor_names:
        if on_error is not None:
            on_error("Error fetching metadata labels: parsed 0 sensor labels")
        return None
    update.sensor_names.update(expected_sensor_names)
    persist_sensor_metadata(
        database_path, update.raw_labels, update.units, sensor_names=update.sensor_names
    )
    if previous is None and (allow_database_seed is None or allow_database_seed()):
        previous = _database_snapshot(database_path, update.sensor_names)
    write_metadata_from_database(database_path, live_data_url)
    return (previous if previous is not None else MetadataSnapshot()).merged(update)


def create_metadata(  # noqa: PLR0913
    database_path: str,
    live_data_url: str,
    *,
    verify_identity: IdentityVerifier | None = None,
    identity_state: IdentityStateReader | None = None,
    expected_sensor_names: Collection[str] = (),
    on_error: Callable[[str], None] | None = None,
    priority: RequestPriority = "normal",
) -> tuple[LabelMap, ColumnUnitMap]:
    """Compatibility wrapper returning display labels and normalized units."""
    snapshot = fetch_metadata(
        database_path,
        live_data_url,
        verify_identity=verify_identity,
        identity_state=identity_state,
        expected_sensor_names=expected_sensor_names,
        on_error=on_error,
        priority=priority,
    )
    return ({}, {}) if snapshot is None else (snapshot.display_labels(), snapshot.units)
