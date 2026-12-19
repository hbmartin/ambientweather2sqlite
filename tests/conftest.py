"""Shared pytest fixtures."""

from collections.abc import Iterator
from pathlib import Path
from unittest.mock import patch

import pytest

from ambientweather2sqlite import station_http


@pytest.fixture(autouse=True)
def _no_receiver_cooloff(tmp_path: Path) -> Iterator[None]:
    """Keep failure cool-offs from sleeping or leaking between tests.

    Tests of the cool-off itself patch ``FAILURE_COOLOFF_SECONDS`` back on.
    Cross-process receiver locks go to a per-test directory, never ``~/.cache``.
    """
    station_http._NEXT_REQUEST_AT.clear()  # noqa: SLF001
    with (
        patch.object(station_http, "FAILURE_COOLOFF_SECONDS", 0.0),
        patch.object(
            station_http,
            "_process_lock_directory",
            return_value=tmp_path / "receiver-locks",
        ),
    ):
        yield
    station_http._NEXT_REQUEST_AT.clear()  # noqa: SLF001
