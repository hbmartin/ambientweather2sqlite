"""Receiver requests are patient, never back-to-back after a failure, and close."""

# Cool-off bookkeeping is module state; tests inspect it directly.
# ruff: noqa: SLF001

import threading
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch

from ambientweather2sqlite import station_http
from ambientweather2sqlite.exceptions import ReceiverIdentityMismatch
from ambientweather2sqlite.scanner import probe_weather_station
from ambientweather2sqlite.station_http import (
    FAILURE_COOLOFF_SECONDS,
    STATION_TIMEOUT_SECONDS,
    station_get,
)

_GET = "ambientweather2sqlite.station_http.mureq.get"
_LIVE_URL = "http://192.0.2.10/livedata.htm"
_SETTINGS_URL = "http://192.0.2.10/station.htm"
_OTHER_URL = "http://192.0.2.11/livedata.htm"
_PAGE = "<html><input name='outTemp' value='70.0'></html>"
_STATION_PAGE = (
    Path(__file__).parent / "fixtures" / "livedata_observerip.htm"
).read_text(encoding="utf-8")
_COOLOFF = 10.0
_MINIMUM_TIMEOUT = 15.0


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
        with patch(_GET, side_effect=error), self.assertRaises(type(error)):
            station_get(url)


class TestRequestShape(TestCase):
    def test_defaults_give_the_receiver_time_and_room(self) -> None:
        self.assertGreaterEqual(STATION_TIMEOUT_SECONDS, _MINIMUM_TIMEOUT)
        self.assertGreater(FAILURE_COOLOFF_SECONDS, 0)

    def test_every_request_waits_fifteen_seconds_and_closes(self) -> None:
        with patch(_GET, return_value=_PAGE) as get:
            self.assertEqual(station_get(_LIVE_URL), _PAGE)
        get.assert_called_once_with(
            _LIVE_URL,
            timeout=STATION_TIMEOUT_SECONDS,
            headers={"Connection": "close"},
        )

    def test_discovery_probes_use_the_same_patient_timeout(self) -> None:
        with patch(_GET, return_value=_STATION_PAGE) as get:
            self.assertEqual(probe_weather_station("192.0.2.10"), _LIVE_URL)
        self.assertGreaterEqual(get.call_args.kwargs["timeout"], _MINIMUM_TIMEOUT)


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
                    with self.assertRaises(type(error)):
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


class TestGateDuringCooloff(TestCase):
    def test_queued_requests_wait_while_the_holder_sleeps_out_a_failure(
        self,
    ) -> None:
        sleeping = threading.Event()
        wake = threading.Event()
        queued = threading.Event()
        urls: list[str] = []

        def sleep(_seconds: float) -> None:
            sleeping.set()
            if not wake.wait(timeout=2):
                msg = "Cool-off sleep was never released"
                raise AssertionError(msg)

        def get(url: str, **_kwargs: object) -> str:
            urls.append(url)
            if len(urls) == 1:
                raise TimeoutError
            return _PAGE

        def queued_request() -> str:
            queued.set()
            return station_get(_SETTINGS_URL)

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
                second = executor.submit(queued_request)
                self.assertTrue(queued.wait(timeout=2))
                self.assertFalse(wake.wait(timeout=0.05))
                self.assertEqual(urls, [_LIVE_URL])
            finally:
                wake.set()
            self.assertEqual(first.result(timeout=2), _PAGE)
            self.assertEqual(second.result(timeout=2), _PAGE)
        self.assertEqual(urls, [_LIVE_URL, _LIVE_URL, _SETTINGS_URL])
