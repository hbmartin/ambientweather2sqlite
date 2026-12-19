"""Persist one row per receiver request attempt for later diagnosis."""

from __future__ import annotations

from contextlib import closing
from typing import TYPE_CHECKING, Final

from .connection import _connect_database, _format_sqlite_timestamp

if TYPE_CHECKING:
    from ambientweather2sqlite.receiver_fetch import FetchRecord

RECEIVER_FETCH_TABLE: Final = "receiver_fetches"

# Durations are seconds from the start of the attempt; NULL means the attempt
# never reached that step.
_CREATE_TABLE: Final = f"""
CREATE TABLE IF NOT EXISTS {RECEIVER_FETCH_TABLE} (
    started_at TEXT NOT NULL,
    host TEXT NOT NULL,
    path TEXT NOT NULL,
    priority TEXT NOT NULL,
    outcome TEXT NOT NULL,
    phase TEXT NOT NULL,
    connect_seconds REAL,
    first_byte_seconds REAL,
    total_seconds REAL NOT NULL,
    bytes_received INTEGER NOT NULL,
    status INTEGER,
    error TEXT
)
"""
_CREATE_INDEX: Final = (
    "CREATE INDEX IF NOT EXISTS idx_receiver_fetches_started_at "
    f"ON {RECEIVER_FETCH_TABLE}(started_at)"
)
_INSERT: Final = (
    f"INSERT INTO {RECEIVER_FETCH_TABLE} (started_at, host, path, priority, "
    "outcome, phase, connect_seconds, first_byte_seconds, total_seconds, "
    "bytes_received, status, error) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
)


def _millisecond_precision(seconds: float | None) -> float | None:
    return None if seconds is None else round(seconds, 3)


def record_receiver_fetch(database_path: str, record: FetchRecord) -> None:
    """Append one attempt, creating the table on first use."""
    with closing(_connect_database(database_path, read_only=False)) as conn, conn:
        conn.execute(_CREATE_TABLE)
        conn.execute(_CREATE_INDEX)
        conn.execute(
            _INSERT,
            (
                _format_sqlite_timestamp(record.started_at),
                record.host,
                record.path,
                record.priority,
                record.outcome,
                record.phase,
                _millisecond_precision(record.connect_seconds),
                _millisecond_precision(record.first_byte_seconds),
                _millisecond_precision(record.total_seconds),
                record.bytes_received,
                record.status,
                record.error,
            ),
        )
