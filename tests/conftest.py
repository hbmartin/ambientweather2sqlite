"""Shared pytest fixtures."""

from collections.abc import Iterator
from unittest.mock import patch

import pytest

from ambientweather2sqlite import station_http


@pytest.fixture(autouse=True)
def _no_receiver_cooloff() -> Iterator[None]:
    """Keep failure cool-offs from sleeping or leaking between tests.

    Tests of the cool-off itself patch ``FAILURE_COOLOFF_SECONDS`` back on.
    """
    station_http._NEXT_REQUEST_AT.clear()  # noqa: SLF001
    with patch.object(station_http, "FAILURE_COOLOFF_SECONDS", 0.0):
        yield
    station_http._NEXT_REQUEST_AT.clear()  # noqa: SLF001
