"""Outages, metadata refreshes and rescans send the receiver fewer requests."""

# Daemon helpers are module-private; these tests drive them directly.
# ruff: noqa: SLF001

import tempfile
from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, Mock, call, patch

from ambientweather2sqlite import daemon
from ambientweather2sqlite.database import create_database_if_not_exists
from ambientweather2sqlite.metadata import CollectedPage, fetch_metadata
from ambientweather2sqlite.models import ReceiverIdentityState, RediscoveryConfig
from ambientweather2sqlite.receiver_fetch import ReceiverBusyError
from ambientweather2sqlite.rediscovery import StationRediscovery, find_station_by_mac
from ambientweather2sqlite.scanner import scan_port80

_GET = "ambientweather2sqlite.station_http.fetch_page"
_URL = "http://192.0.2.10/livedata.htm"
_SETTINGS_URL = "http://192.0.2.10/station.htm"
_MAC = "aa:bb:cc:dd:ee:01"
_OTHER = "aa:bb:cc:dd:ee:02"
_LIVE = (
    '<table><tr><td>Outdoor Temperature</td><td><input name="outTemp" disabled '
    'value="72.5"></td></tr></table>'
)
_UNITS = (
    '<div class="item_1">Temperature</div><select>'
    "<option selected>degF</option></select>"
)
_FAILED = ("", {}, 0, None)
_COLLECTED = (_LIVE, {"outTemp": 72.5}, 0, None)


class TestFailureBackoff(TestCase):
    def test_waits_double_per_consecutive_failure_up_to_ten_minutes(self) -> None:
        cases = {
            (60, 0): 60,
            (60, 1): 60,
            (60, 2): 120,
            (60, 3): 240,
            (60, 4): 480,
            (60, 5): 600,
            (60, 10_000): 600,
            (900, 3): 900,
        }
        for (period, failures), expected in cases.items():
            with self.subTest(period=period, failures=failures):
                self.assertEqual(
                    daemon.failure_backoff_seconds(period, failures), expected
                )

    def test_collector_backs_off_during_an_outage_and_resets_on_success(
        self,
    ) -> None:
        with (
            patch.object(
                daemon,
                "_collection_page",
                side_effect=[_FAILED, _FAILED, _FAILED, _COLLECTED, _FAILED],
            ),
            patch.object(daemon.time, "monotonic", return_value=1_000.0),
            patch.object(
                daemon,
                "wait_for_next_update",
                side_effect=[None, None, None, None, KeyboardInterrupt],
            ) as wait,
            patch.object(
                daemon,
                "_store_observation",
                return_value=daemon._StoreResult(stored=True),
            ),
            patch.object(daemon, "_emit_observation", return_value=0),
            patch("builtins.print") as output,
            self.assertRaises(KeyboardInterrupt),
        ):
            daemon._collect_forever(
                _URL, "unused.db", {}, {}, Mock(), None, 60, interactive=False
            )
        self.assertEqual(
            [wait_call.args[0] - 1_000.0 for wait_call in wait.call_args_list],
            [60, 120, 240, 60, 60],
        )
        printed = [str(c.args[0]) for c in output.call_args_list if c.args]
        self.assertIn(
            "Receiver unavailable after 2 attempts; next attempt in 120 s", printed
        )
        self.assertIn(
            "Receiver unavailable after 3 attempts; next attempt in 240 s", printed
        )

    def test_a_detailed_timeout_is_logged_with_its_phase(self) -> None:
        logger = Mock()
        error = TimeoutError("timed out waiting for a response once connected")
        with patch(_GET, side_effect=error), patch("builtins.print"):
            daemon._fetch_receiver_page(_URL, logger, interactive=False)
        logger.info.assert_called_once_with("TimeoutError: %s", error)

    def test_a_busy_receiver_is_logged_as_busy(self) -> None:
        logger = Mock()
        error = ReceiverBusyError("Receiver busy: it reset the connection")
        with patch(_GET, side_effect=error), patch("builtins.print"):
            daemon._fetch_receiver_page(_URL, logger, interactive=False)
        logger.info.assert_called_once_with("%s\n%s", "ReceiverBusyError", error)


class _MetadataTestCase(TestCase):
    def setUp(self) -> None:
        directory = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.database = str(directory / "station.db")
        create_database_if_not_exists(self.database)
        self.mac = self.enterContext(
            patch(
                "ambientweather2sqlite.rediscovery.get_mac_address", return_value=_MAC
            )
        )
        self.tracker = StationRediscovery(
            RediscoveryConfig(), _URL, Mock(), mac_address=_MAC
        )

    def refresh(self, page: CollectedPage | None, **pages: object) -> Mock:
        get = Mock(side_effect=pages.get("side_effect", [_LIVE, _UNITS]))
        self.errors = Mock()
        with patch(_GET, get):
            self.snapshot = fetch_metadata(
                self.database,
                _URL,
                verify_identity=self.tracker.verify_identity,
                identity_state=self.tracker.identity_state,
                on_error=self.errors,
                collected_page=page,
            )
        return get


class TestMetadataReusesTheCollectedPage(_MetadataTestCase):
    def test_only_the_settings_page_is_requested(self) -> None:
        page = CollectedPage(_URL, _LIVE, _MAC, self.tracker.identity_state())
        get = self.refresh(page, side_effect=[_UNITS])
        self.assertEqual([c.args[0] for c in get.call_args_list], [_SETTINGS_URL])
        assert self.snapshot is not None
        self.assertEqual(
            self.snapshot.display_labels(),
            {"outTemp": "Outdoor Temperature (degF)"},
        )
        self.assertEqual(self.snapshot.label_macs, {"outTemp": _MAC})
        self.assertEqual(self.snapshot.unit_macs, {"outTemp": _MAC})
        self.assertEqual(self.mac.call_count, 1)

    def test_a_page_from_another_url_or_without_identity_is_not_reused(
        self,
    ) -> None:
        for page in (
            CollectedPage(
                "http://192.0.2.20/livedata.htm",
                _LIVE,
                _MAC,
                self.tracker.identity_state(),
            ),
            CollectedPage(_URL, _LIVE, _MAC, None),
        ):
            with self.subTest(page=page):
                get = self.refresh(page)
                self.assertEqual(
                    [c.args[0] for c in get.call_args_list], [_URL, _SETTINGS_URL]
                )

    def test_identity_is_checked_from_before_the_page_was_collected(self) -> None:
        page = CollectedPage(
            _URL,
            _LIVE,
            _MAC,
            ReceiverIdentityState(
                expected_mac=_OTHER, conflict_active=False, conflict_generation=0
            ),
        )
        self.refresh(page, side_effect=[_UNITS])
        self.assertIsNone(self.snapshot)
        self.errors.assert_called_once_with(
            "Metadata identity unresolved; retaining prior labels and units"
        )

    def test_metadata_requests_are_not_retried(self) -> None:
        get = self.refresh(None, side_effect=[TimeoutError()])
        self.assertIsNone(self.snapshot)
        get.assert_called_once()


class TestRescanLeavesTheKnownReceiverAlone(TestCase):
    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_excluded_addresses_are_never_connected(self, socket_class: Mock) -> None:
        sock = MagicMock()
        socket_class.return_value.__enter__ = lambda _s: sock
        socket_class.return_value.__exit__ = MagicMock(return_value=False)
        sock.connect_ex.return_value = 0
        self.assertEqual(
            scan_port80("10.0.0.0/30", workers=2, exclude=("10.0.0.1",)),
            ["10.0.0.2"],
        )
        self.assertEqual(sock.connect_ex.call_args_list, [call(("10.0.0.2", 80))])

    @patch("ambientweather2sqlite.rediscovery.get_mac_address", return_value=None)
    @patch("ambientweather2sqlite.rediscovery.probe_weather_station", return_value=None)
    @patch("ambientweather2sqlite.rediscovery.scan_port80", return_value=["10.0.0.9"])
    @patch(
        "ambientweather2sqlite.rediscovery.detect_local_subnet",
        return_value="10.0.0.0/24",
    )
    def test_skip_host_reaches_the_sweep(
        self, mock_subnet: Mock, scan: Mock, mock_probe: Mock, mock_mac: Mock
    ) -> None:
        find_station_by_mac(_MAC, skip_host="10.0.0.5")
        find_station_by_mac(_MAC)
        self.assertEqual(
            scan.call_args_list,
            [
                call("10.0.0.0/24", exclude=("10.0.0.5",)),
                call("10.0.0.0/24", exclude=()),
            ],
        )
