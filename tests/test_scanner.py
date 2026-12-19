import re
import threading
import time
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import MagicMock, patch

from ambientweather2sqlite.scanner import (
    _detect_local_ip,
    _detect_prefix_length,
    _ipv4_candidate,
    _is_non_loopback_ipv4,
    detect_local_subnet,
    probe_hosts,
    probe_weather_station,
    scan_for_stations,
    scan_port80,
)


class TestDetectLocalSubnet(TestCase):
    def test_returns_slash_24_subnet_when_prefix_unknown(self):
        with (
            patch(
                "ambientweather2sqlite.scanner._detect_prefix_length",
                return_value=None,
            ),
            patch(
                "ambientweather2sqlite.scanner._detect_local_ip",
                return_value="192.168.1.42",
            ),
        ):
            self.assertEqual(detect_local_subnet(), "192.168.1.0/24")

    def test_uses_detected_prefix_length(self):
        with (
            patch(
                "ambientweather2sqlite.scanner._detect_prefix_length",
                return_value=20,
            ),
            patch(
                "ambientweather2sqlite.scanner._detect_local_ip",
                return_value="192.168.16.42",
            ),
        ):
            self.assertEqual(detect_local_subnet(), "192.168.16.0/20")

    def test_respects_zero_prefix_length(self):
        with (
            patch(
                "ambientweather2sqlite.scanner._detect_prefix_length",
                return_value=0,
            ),
            patch(
                "ambientweather2sqlite.scanner._detect_local_ip",
                return_value="192.168.16.42",
            ),
        ):
            self.assertEqual(detect_local_subnet(), "0.0.0.0/0")


class TestDetectLocalIp(TestCase):
    @patch("ambientweather2sqlite.scanner.socket.getaddrinfo")
    @patch("ambientweather2sqlite.scanner.socket.gethostbyname_ex")
    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_falls_back_to_hostname_lookup_when_route_probe_fails(
        self,
        mock_socket_cls,
        mock_gethostbyname_ex,
        mock_getaddrinfo,
    ):
        mock_sock = MagicMock()
        mock_sock.connect.side_effect = OSError("no route")
        mock_socket_cls.return_value.__enter__.return_value = mock_sock
        mock_socket_cls.return_value.__exit__.return_value = False
        mock_gethostbyname_ex.return_value = (
            "host",
            [],
            ["127.0.0.1", "192.168.1.42"],
        )

        self.assertEqual(_detect_local_ip(), "192.168.1.42")
        mock_getaddrinfo.assert_not_called()

    @patch("ambientweather2sqlite.scanner.socket.getaddrinfo")
    @patch("ambientweather2sqlite.scanner.socket.gethostbyname_ex")
    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_falls_back_to_getaddrinfo_when_hostname_lookup_is_loopback_only(
        self,
        mock_socket_cls,
        mock_gethostbyname_ex,
        mock_getaddrinfo,
    ):
        mock_sock = MagicMock()
        mock_sock.connect.side_effect = OSError("no route")
        mock_socket_cls.return_value.__enter__.return_value = mock_sock
        mock_socket_cls.return_value.__exit__.return_value = False
        mock_gethostbyname_ex.return_value = ("host", [], ["127.0.0.1"])
        mock_getaddrinfo.return_value = [
            (
                2,
                1,
                6,
                "",
                ("10.0.0.5", 0),
            ),
        ]

        self.assertEqual(_detect_local_ip(), "10.0.0.5")

    @patch("ambientweather2sqlite.scanner.socket.getaddrinfo", return_value=[])
    @patch(
        "ambientweather2sqlite.scanner.socket.gethostbyname_ex",
        return_value=("host", [], ["127.0.0.1"]),
    )
    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_raises_when_no_non_loopback_ipv4_is_available(
        self,
        mock_socket_cls,
        mock_gethostbyname_ex,
        mock_getaddrinfo,
    ):
        mock_sock = MagicMock()
        mock_sock.connect.side_effect = OSError("no route")
        mock_socket_cls.return_value.__enter__.return_value = mock_sock
        mock_socket_cls.return_value.__exit__.return_value = False

        with self.assertRaisesRegex(OSError, "Unable to detect local IPv4 address"):
            _detect_local_ip()

        mock_gethostbyname_ex.assert_called_once()
        mock_getaddrinfo.assert_called_once()


class TestIpv4Helpers(TestCase):
    def test_is_non_loopback_ipv4_filters_loopback_and_non_strings(self):
        self.assertTrue(_is_non_loopback_ipv4("192.168.1.42"))
        self.assertFalse(_is_non_loopback_ipv4("127.0.0.1"))
        self.assertFalse(_is_non_loopback_ipv4(None))

    def test_ipv4_candidate_returns_only_non_loopback_ipv4_strings(self):
        self.assertEqual(_ipv4_candidate(("10.0.0.5", 0)), "10.0.0.5")
        self.assertIsNone(_ipv4_candidate(("127.0.0.1", 0)))
        self.assertIsNone(_ipv4_candidate((1234, 0)))
        self.assertIsNone(_ipv4_candidate(()))
        self.assertIsNone(_ipv4_candidate("10.0.0.5"))


class TestDetectPrefixLength(TestCase):
    @patch("ambientweather2sqlite.scanner.subprocess.run")
    def test_preserves_zero_prefix_length(self, mock_run):
        mock_run.return_value.stdout = "2: en0    inet 192.168.1.42/0 brd 192.168.1.255"

        self.assertEqual(_detect_prefix_length("192.168.1.42"), 0)


class TestScanPort80(TestCase):
    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_finds_open_hosts(self, mock_socket_cls):
        mock_sock = MagicMock()
        mock_socket_cls.return_value.__enter__ = lambda _s: mock_sock
        mock_socket_cls.return_value.__exit__ = MagicMock(return_value=False)

        def connect_ex(addr) -> int:
            return 0 if addr[0] == "10.0.0.1" else 1

        mock_sock.connect_ex.side_effect = connect_ex

        result = scan_port80("10.0.0.0/30", timeout=0.1, workers=2)

        self.assertIn("10.0.0.1", result)

    @patch("ambientweather2sqlite.scanner.socket.socket")
    def test_returns_empty_when_none_open(self, mock_socket_cls):
        mock_sock = MagicMock()
        mock_socket_cls.return_value.__enter__ = lambda _s: mock_sock
        mock_socket_cls.return_value.__exit__ = MagicMock(return_value=False)
        mock_sock.connect_ex.return_value = 1

        result = scan_port80("10.0.0.0/30", timeout=0.1, workers=2)

        self.assertEqual(result, [])

    def test_rejects_ipv6_subnets(self):
        with self.assertRaisesRegex(TypeError, "Only IPv4 subnets are supported"):
            scan_port80("2001:db8::/126")


class TestProbeWeatherStation(TestCase):
    def test_rejects_unrelated_empty_or_placeholder_pages(self) -> None:
        for page in (
            '<input name="csrf" disabled value="">',
            '<form name="router"><input name="csrf" disabled value="--"></form>',
            '<form name="livedata" action="settings.htm"><input name="pm25" disabled value=""></form>',
            '<form name="router" action="livedata.htm"><input name="pm25" disabled value=""></form>',
            '<form action="livedata.htm"><input name="pm25" disabled value=""></form>',
            '<form name="livedata" action="livedata.htm"></form><input name="pm25" disabled value="">',
            '<form name="livedata" action="livedata.htm"><input name="pm25" disabled></form>',
            '<form name="livedata" action="livedata.htm"><input name="pm25" value=""></form>',
            '<form name="livedata" action="livedata.htm"><input name="CurrTime" disabled value=""><input name="IDTran" disabled value="0x42"></form>',
            '<form name="livedata" action="http://[bad"><input name="pm25" disabled value=""></form>',
        ):
            with (
                self.subTest(page=page),
                patch(
                    "ambientweather2sqlite.scanner.station_get", return_value=page
                ) as get,
            ):
                self.assertIsNone(probe_weather_station("192.0.2.10"))
                get.assert_called_once_with(
                    "http://192.0.2.10/livedata.htm", priority="normal"
                )

    def test_accepts_all_unavailable_measurements_only_inside_livedata_form(
        self,
    ) -> None:
        for action in (
            "livedata.htm",
            "",
            "   ",
            " livedata.htm ",
            "?refresh=1",
            "./livedata.htm?update=1",
            "/LIVEDATA.HTM",
            "http://192.0.2.10/livedata.htm",
        ):
            for value in ("", "--"):
                page = f'<form name="LiveData" action="{action}"><input name="pm25" disabled value="{value}"></form>'
                with (
                    self.subTest(action=action, value=value),
                    patch(
                        "ambientweather2sqlite.scanner.station_get", return_value=page
                    ) as get,
                ):
                    self.assertEqual(
                        probe_weather_station("192.0.2.10", priority="collector"),
                        "http://192.0.2.10/livedata.htm",
                    )
                    get.assert_called_once_with(
                        "http://192.0.2.10/livedata.htm",
                        priority="collector",
                    )

    def test_numeric_zero_preserves_probe_compatibility_without_a_form(self) -> None:
        with patch(
            "ambientweather2sqlite.scanner.station_get",
            return_value='<input name="outTemp" disabled value="0">',
        ):
            self.assertEqual(
                probe_weather_station("192.0.2.10"), "http://192.0.2.10/livedata.htm"
            )

    def test_name_or_id_and_missing_action_are_supported(self) -> None:
        for attributes in (
            'name="livedata"',
            'id="LiveData"',
            'name="other" id="livedata"',
        ):
            page = f'<form {attributes}><input name="pm25" disabled value="--"></form>'
            with (
                self.subTest(attributes=attributes),
                patch(
                    "ambientweather2sqlite.scanner.station_get", return_value=page
                ) as get,
            ):
                self.assertEqual(
                    probe_weather_station("192.0.2.10"),
                    "http://192.0.2.10/livedata.htm",
                )
                get.assert_called_once_with(
                    "http://192.0.2.10/livedata.htm", priority="normal"
                )

    def test_numeric_shortcut_remains_available_for_unknown_fields(self) -> None:
        with patch(
            "ambientweather2sqlite.scanner.station_get",
            return_value='<input name="uptime" disabled value="123">',
        ):
            self.assertEqual(
                probe_weather_station("192.0.2.10"), "http://192.0.2.10/livedata.htm"
            )

    def test_real_fixtures_remain_discoverable_with_all_measurements_unavailable(
        self,
    ) -> None:
        fixtures = Path(__file__).parent / "fixtures"
        for name in (
            "livedata_observerip.htm",
            "livedata_ws2000_pm25.htm",
            "livedata_observerip_436.htm",
        ):
            page = re.sub(r'value="[^"]*"', 'value=""', (fixtures / name).read_text())
            with (
                self.subTest(name=name),
                patch("ambientweather2sqlite.scanner.station_get", return_value=page),
            ):
                self.assertEqual(
                    probe_weather_station("192.0.2.10"),
                    "http://192.0.2.10/livedata.htm",
                )

    @patch("ambientweather2sqlite.scanner.extract_values")
    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_returns_url_when_station_found(self, mock_get, mock_extract):
        mock_get.return_value = "<html>...</html>"
        mock_extract.return_value = {"outTemp": 72.0}

        result = probe_weather_station("192.168.1.10")

        self.assertEqual(result, "http://192.168.1.10/livedata.htm")

    @patch("ambientweather2sqlite.scanner.extract_values")
    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_returns_none_when_no_data(self, mock_get, mock_extract):
        mock_get.return_value = "<html></html>"
        mock_extract.return_value = {}

        result = probe_weather_station("192.168.1.10")

        self.assertIsNone(result)

    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_returns_none_on_timeout(self, mock_get):
        mock_get.side_effect = TimeoutError

        result = probe_weather_station("192.168.1.10")

        self.assertIsNone(result)

    @patch("ambientweather2sqlite.station_http.fetch_page")
    def test_returns_none_on_http_exception(self, mock_get):
        mock_get.side_effect = HTTPException("bad response")

        result = probe_weather_station("192.168.1.10")

        self.assertIsNone(result)


class TestScanForStations(TestCase):
    @patch("ambientweather2sqlite.scanner.probe_weather_station")
    @patch("ambientweather2sqlite.scanner.scan_port80")
    def test_returns_found_stations(self, mock_scan, mock_probe):
        mock_scan.return_value = ["192.168.1.1", "192.168.1.2"]
        mock_probe.side_effect = lambda ip, **_kwargs: (
            f"http://{ip}/livedata.htm" if ip == "192.168.1.1" else None
        )

        result = scan_for_stations("192.168.1.0/24")

        self.assertEqual(result, ["http://192.168.1.1/livedata.htm"])

    @patch("ambientweather2sqlite.scanner.scan_port80")
    def test_returns_empty_when_no_hosts_open(self, mock_scan):
        mock_scan.return_value = []

        result = scan_for_stations("192.168.1.0/24")

        self.assertEqual(result, [])

    @patch("ambientweather2sqlite.scanner.detect_local_subnet")
    def test_raises_when_subnet_autodetect_fails(self, mock_detect):
        mock_detect.side_effect = OSError("no route")

        with self.assertRaisesRegex(OSError, "no route"):
            scan_for_stations()


class _SlowProbes:
    """Stand in for probe_weather_station, counting how many run at once."""

    def __init__(self, seconds: float, instant: frozenset[str] = frozenset()) -> None:
        self._seconds = seconds
        self._instant = instant
        self._lock = threading.Lock()
        self._running = 0
        self.peak = 0
        self.probed: list[str] = []
        self.priorities: set[str] = set()

    def __call__(self, ip: str, *, priority: str) -> str:
        with self._lock:
            self.probed.append(ip)
            self.priorities.add(priority)
            self._running += 1
            self.peak = max(self.peak, self._running)
        if ip not in self._instant:
            time.sleep(self._seconds)
        with self._lock:
            self._running -= 1
        return f"http://{ip}/livedata.htm"


class TestProbeHosts(TestCase):
    def test_hosts_are_probed_four_at_a_time_and_returned_in_address_order(
        self,
    ) -> None:
        probes = _SlowProbes(0.2)
        hosts = [f"10.0.0.{n}" for n in (100, 3, 20, 7, 50, 9, 11, 2)]
        started = time.monotonic()
        with patch("ambientweather2sqlite.scanner.probe_weather_station", probes):
            found = probe_hosts(hosts, priority="collector")
        elapsed = time.monotonic() - started
        ordered = sorted(hosts, key=lambda ip: int(ip.rsplit(".", 1)[1]))
        self.assertEqual(found, [f"http://{ip}/livedata.htm" for ip in ordered])
        self.assertEqual(sorted(probes.probed), sorted(hosts))  # each host once
        self.assertEqual(probes.peak, 4)
        self.assertLess(elapsed, 0.7)  # 8 hosts x 0.2 s, 4 at a time ~ 0.4 s
        self.assertEqual(probes.priorities, {"collector"})

    def test_until_stops_the_scan_at_the_first_accepted_station(self) -> None:
        hosts = [f"10.0.0.{n}" for n in range(1, 13)]
        probes = _SlowProbes(0.2, instant=frozenset({"10.0.0.1"}))
        wanted = "http://10.0.0.1/livedata.htm"
        with patch("ambientweather2sqlite.scanner.probe_weather_station", probes):
            found = probe_hosts(hosts, until=lambda url: url == wanted)
        self.assertEqual(found, [wanted])
        # Only probes already running when it matched were allowed to finish.
        self.assertLessEqual(len(probes.probed), 6)

    def test_hosts_without_a_station_are_left_out(self) -> None:
        with patch(
            "ambientweather2sqlite.scanner.probe_weather_station",
            side_effect=lambda ip, **_kwargs: (
                f"http://{ip}/livedata.htm" if ip.endswith(".2") else None
            ),
        ):
            self.assertEqual(
                probe_hosts(["10.0.0.1", "10.0.0.2"], until=lambda _url: False),
                ["http://10.0.0.2/livedata.htm"],
            )
