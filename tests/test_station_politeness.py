"""Receiver requests end quickly, never run back-to-back after a failure."""

# Cool-off bookkeeping is module state; tests inspect it directly.
# ruff: noqa: SLF001

import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import ANY, Mock, patch

from ambientweather2sqlite import station_http
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.receiver_fetch import (
    CONNECT_TIMEOUT_SECONDS,
    READ_TIMEOUT_SECONDS,
    TOTAL_TIMEOUT_SECONDS,
    FetchTrace,
)
from ambientweather2sqlite.scanner import probe_weather_station
from ambientweather2sqlite.station_http import FAILURE_COOLOFF_SECONDS, station_get

_GET = "ambientweather2sqlite.station_http.fetch_page"
_LIVE_URL = "http://192.0.2.10/livedata.htm"
_SETTINGS_URL = "http://192.0.2.10/station.htm"
_OTHER_URL = "http://192.0.2.11/livedata.htm"
_PAGE = "<html><input name='outTemp' value='70.0'></html>"
_STATION_PAGE = (
    Path(__file__).parent / "fixtures" / "livedata_observerip.htm"
).read_text(encoding="utf-8")
_COOLOFF = 10.0
# The receiver reboots if its first Live Data response after a boot is still
# unfinished when this countdown runs out and a Live Data connection then ends.
# Keep every attempt well inside it.
_RECEIVER_HTTP_TIMEOUT = 14.0


def _raised_as(error: BaseException) -> type[BaseException]:
    """Return what station_get raises for a transport failure from the fetch."""
    match error:
        case TimeoutError() | HTTPException():
            return type(error)
        case _:
            return HTTPException


class _FakeClock:
    """A monotonic clock that only moves when the code under test sleeps."""

    def __init__(self) -> None:
        self.now = 1_000.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _CooloffTestCase(TestCase):
    def setUp(self) -> None:
        self.clock = _FakeClock()
        self.enterContext(patch.object(station_http, "time", self.clock))
        self.enterContext(
            patch.object(station_http, "FAILURE_COOLOFF_SECONDS", _COOLOFF)
        )

    def fail_once(self, url: str, error: BaseException) -> None:
        with patch(_GET, side_effect=error), self.assertRaises(_raised_as(error)):
            station_get(url)


class TestRequestShape(TestCase):
    def test_every_attempt_ends_before_the_receivers_http_timeout(self) -> None:
        self.assertEqual(CONNECT_TIMEOUT_SECONDS, 3.0)
        self.assertEqual(READ_TIMEOUT_SECONDS, 3.0)
        self.assertEqual(TOTAL_TIMEOUT_SECONDS, 10.0)
        self.assertLess(TOTAL_TIMEOUT_SECONDS, _RECEIVER_HTTP_TIMEOUT)
        self.assertGreater(FAILURE_COOLOFF_SECONDS, 0)

    def test_every_request_is_one_traced_attempt(self) -> None:
        with patch(_GET, return_value=_PAGE) as get:
            self.assertEqual(station_get(_LIVE_URL), _PAGE)
        get.assert_called_once_with(_LIVE_URL, ANY)
        self.assertIsInstance(get.call_args.args[1], FetchTrace)

    def test_discovery_probes_use_the_same_bounded_fetch(self) -> None:
        with patch(_GET, return_value=_STATION_PAGE) as get:
            self.assertEqual(probe_weather_station("192.0.2.10"), _LIVE_URL)
        get.assert_called_once_with(_LIVE_URL, ANY)

    def test_connection_failures_reach_callers_as_http_exceptions(self) -> None:
        for error in (ConnectionRefusedError(61, "refused"), OSError("unreachable")):
            with self.subTest(error=type(error).__name__):
                station_http._NEXT_REQUEST_AT.clear()
                with patch(_GET, side_effect=error):
                    with self.assertRaises(HTTPException) as raised:
                        station_get(_LIVE_URL)
                self.assertIs(raised.exception.__cause__, error)
                self.assertEqual(str(raised.exception), str(error))


class TestAutomaticRetry(_CooloffTestCase):
    def test_timeout_is_retried_once_after_the_cooloff(self) -> None:
        attempted_at: list[float] = []

        def get(*_args: object, **_kwargs: object) -> str:
            attempted_at.append(self.clock.now)
            if len(attempted_at) == 1:
                raise TimeoutError
            return _PAGE

        with patch(_GET, side_effect=get):
            self.assertEqual(station_get(_LIVE_URL, auto_retry=True), _PAGE)
        self.assertEqual(attempted_at, [1_000.0, 1_000.0 + _COOLOFF])
        self.assertEqual(self.clock.sleeps, [_COOLOFF])

    def test_a_second_timeout_is_raised_without_a_third_attempt(self) -> None:
        with (
            patch(_GET, side_effect=[TimeoutError(), TimeoutError()]) as get,
            self.assertRaises(TimeoutError),
        ):
            station_get(_LIVE_URL, auto_retry=True)
        self.assertEqual(get.call_count, 2)
        self.assertEqual(self.clock.sleeps, [_COOLOFF])

    def test_without_auto_retry_a_timeout_is_not_retried(self) -> None:
        with patch(_GET, side_effect=TimeoutError) as get:
            with self.assertRaises(TimeoutError):
                station_get(_LIVE_URL)
        get.assert_called_once()
        self.assertEqual(self.clock.sleeps, [])

    def test_other_transport_failures_are_not_retried(self) -> None:
        for error in (HTTPException("reset"), ConnectionResetError("reset")):
            with self.subTest(error=type(error).__name__):
                station_http._NEXT_REQUEST_AT.clear()
                with patch(_GET, side_effect=error) as get:
                    with self.assertRaises(HTTPException):
                        station_get(_LIVE_URL, auto_retry=True)
                get.assert_called_once()


class TestCooloff(_CooloffTestCase):
    def test_failure_holds_off_every_caller_to_that_host_only(self) -> None:
        for error in (TimeoutError(), OSError("refused"), HTTPException("reset")):
            with self.subTest(error=type(error).__name__):
                station_http._NEXT_REQUEST_AT.clear()
                self.clock.sleeps.clear()
                self.fail_once(_LIVE_URL, error)
                self.clock.now += 4.0
                with patch(_GET, return_value=_PAGE):
                    station_get(_OTHER_URL)
                    self.assertEqual(self.clock.sleeps, [])
                    station_get(_SETTINGS_URL, priority="collector")
                self.assertEqual(self.clock.sleeps, [_COOLOFF - 4.0])

    def test_an_expired_cooloff_is_skipped_and_pruned(self) -> None:
        self.fail_once(_LIVE_URL, TimeoutError())
        self.clock.now += _COOLOFF + 1.0
        self.fail_once(_OTHER_URL, TimeoutError())
        self.assertNotIn("192.0.2.10", station_http._NEXT_REQUEST_AT)
        with patch(_GET, return_value=_PAGE):
            station_get(_LIVE_URL)
        self.assertEqual(self.clock.sleeps, [])

    def test_responses_and_local_errors_start_no_cooloff(self) -> None:
        with patch(_GET, return_value=_PAGE):
            station_get(_LIVE_URL)
        with patch(_GET) as get, self.assertRaises(HTTPException):
            station_get("ftp://192.0.2.10/livedata.htm")
        get.assert_not_called()
        undecodable = UnicodeDecodeError("utf-8", b"\xff", 0, 1, "invalid")
        with patch(_GET, side_effect=undecodable), self.assertRaises(HTTPException):
            station_get(_LIVE_URL)
        mismatch = ReceiverIdentityMismatch(_LIVE_URL, "a", "b")
        with (
            patch(_GET, return_value=_PAGE),
            self.assertRaises(ReceiverIdentityMismatch),
        ):
            station_get(_LIVE_URL, verify_identity=Mock(side_effect=mismatch))
        self.assertEqual(station_http._NEXT_REQUEST_AT, {})


def _eventually(condition: Callable[[], bool], timeout: float = 2.0) -> bool:
    """Poll ``condition`` on the real clock until it holds or ``timeout`` passes."""
    deadline = time.monotonic() + timeout
    while not condition():
        if time.monotonic() > deadline:
            return False
        threading.Event().wait(0.01)
    return True


class TestGateDuringCooloff(TestCase):
    def test_queued_requests_wait_while_the_holder_sleeps_out_a_failure(
        self,
    ) -> None:
        sleeping = threading.Event()
        wake = threading.Event()
        urls: list[str] = []

        def sleep(_seconds: float) -> None:
            sleeping.set()
            if not wake.wait(timeout=2):
                msg = "Cool-off sleep was never released"
                raise AssertionError(msg)

        def get(url: str, *_args: object) -> str:
            urls.append(url)
            if len(urls) == 1:
                raise TimeoutError
            return _PAGE

        clock = Mock(
            monotonic=Mock(return_value=1_000.0), sleep=Mock(side_effect=sleep)
        )
        with (
            patch.object(station_http, "time", clock),
            patch.object(station_http, "FAILURE_COOLOFF_SECONDS", _COOLOFF),
            patch(_GET, side_effect=get),
            ThreadPoolExecutor(max_workers=2) as executor,
        ):
            first = executor.submit(station_get, _LIVE_URL, auto_retry=True)
            try:
                self.assertTrue(sleeping.wait(timeout=2))
                gate = station_http._receiver_lock(_LIVE_URL)
                # The first caller holds the gate through its cool-off sleep...
                self.assertFalse(gate.acquire(blocking=False))
                second = executor.submit(station_get, _SETTINGS_URL)
                # ...so the second waits in the gate's queue, not in a sleep.
                self.assertTrue(_eventually(lambda: len(gate._queues["normal"]) == 1))
                self.assertEqual(urls, [_LIVE_URL])
            finally:
                wake.set()
            self.assertEqual(first.result(timeout=2), _PAGE)
            self.assertEqual(second.result(timeout=2), _PAGE)
        self.assertEqual(urls, [_LIVE_URL, _LIVE_URL, _SETTINGS_URL])
