"""The receiver transport closes every attempt well inside the receiver's 15 s."""

import socket
import threading
import time
from collections.abc import Callable
from http.client import HTTPSConnection, IncompleteRead
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

from ambientweather2sqlite import receiver_fetch
from ambientweather2sqlite.receiver_fetch import fetch_page

_PAGE = (Path(__file__).parent / "fixtures" / "livedata_observerip.htm").read_bytes()
_HEADERS = b"HTTP/1.0 200 OK\r\nContent-Type: text/html\r\n\r\n"

type Behavior = Callable[[socket.socket, threading.Event], None]


class _ScriptedReceiver:
    """Accept one connection, capture the request, then follow a script."""

    def __init__(self, behavior: Behavior) -> None:
        self._server = socket.create_server(("127.0.0.1", 0))
        self.port = self._server.getsockname()[1]
        self.request = b""
        self.finished = threading.Event()
        self._behavior = behavior
        self._thread = threading.Thread(target=self._serve, daemon=True)
        self._thread.start()

    @property
    def url(self) -> str:
        return f"http://127.0.0.1:{self.port}/livedata.htm?raw=1"

    def _serve(self) -> None:
        connection, _ = self._server.accept()
        with connection:
            while b"\r\n\r\n" not in self.request:
                if not (chunk := connection.recv(4096)):
                    break
                self.request += chunk
            self._behavior(connection, self.finished)

    def close(self) -> None:
        self.finished.set()
        self._thread.join(timeout=5)
        self._server.close()


def _send(*parts: bytes) -> Behavior:
    def behavior(connection: socket.socket, _finished: threading.Event) -> None:
        for part in parts:
            connection.sendall(part)

    return behavior


def _send_then_stall(*parts: bytes) -> Behavior:
    def behavior(connection: socket.socket, finished: threading.Event) -> None:
        for part in parts:
            connection.sendall(part)
        finished.wait(timeout=10)

    return behavior


def _trickle(connection: socket.socket, finished: threading.Event) -> None:
    connection.sendall(_HEADERS)
    while not finished.wait(timeout=0.05):
        try:
            connection.sendall(b"<!-- -->")
        except OSError:
            return


class _CloseWatch:
    """Send a script, then time how long the client takes to close its end.

    The receiver frees a connection record only when the client closes, so the
    client's FIN must follow the page's last byte promptly. ``half_close`` sends
    the receiver's own FIN first, as the real module does after every page.
    """

    def __init__(self, *parts: bytes, half_close: bool) -> None:
        self._parts = parts
        self._half_close = half_close
        self.seconds: float | None = None
        self.done = threading.Event()

    def __call__(self, connection: socket.socket, _finished: threading.Event) -> None:
        try:
            for part in self._parts:
                connection.sendall(part)
            last_byte = time.monotonic()
            if self._half_close:
                connection.shutdown(socket.SHUT_WR)
            connection.settimeout(5)
            while connection.recv(4096):
                pass
            self.seconds = time.monotonic() - last_byte
        finally:
            self.done.set()


class _ReceiverTestCase(TestCase):
    def receiver(self, behavior: Behavior) -> _ScriptedReceiver:
        receiver = _ScriptedReceiver(behavior)
        self.addCleanup(receiver.close)
        return receiver

    def short_timeouts(self, *, read: float, total: float) -> None:
        self.enterContext(patch.object(receiver_fetch, "READ_TIMEOUT_SECONDS", read))
        self.enterContext(patch.object(receiver_fetch, "TOTAL_TIMEOUT_SECONDS", total))


class TestPages(_ReceiverTestCase):
    def test_close_delimited_page_is_returned(self) -> None:
        receiver = self.receiver(_send(_HEADERS, _PAGE[:1000], _PAGE[1000:]))
        self.assertEqual(fetch_page(receiver.url), _PAGE.decode("utf-8"))

    def test_request_asks_the_receiver_to_close_and_names_the_client(self) -> None:
        receiver = self.receiver(_send(_HEADERS, _PAGE))
        fetch_page(receiver.url)
        request_line, *header_lines = receiver.request.decode().split("\r\n")
        self.assertEqual(request_line, "GET /livedata.htm?raw=1 HTTP/1.1")
        headers = {
            name.casefold(): value
            for name, _, value in (line.partition(": ") for line in header_lines)
            if name
        }
        self.assertEqual(headers["connection"], "close")
        self.assertEqual(headers["user-agent"], "aw2sqlite")
        self.assertEqual(headers["host"], f"127.0.0.1:{receiver.port}")

    def test_a_body_short_of_its_content_length_is_an_incomplete_read(self) -> None:
        headers = (
            b"HTTP/1.0 200 OK\r\nContent-Length: "
            + str(len(_PAGE)).encode()
            + b"\r\n\r\n"
        )
        receiver = self.receiver(_send(headers, _PAGE[:-100]))
        with self.assertRaises(IncompleteRead):
            fetch_page(receiver.url)


class TestClientClosesPromptly(_ReceiverTestCase):
    """aw2sqlite's FIN follows the end of the exchange, never a later timeout."""

    _PROMPT_SECONDS = 0.5

    def assert_closed_within(self, watch: _CloseWatch, seconds: float) -> None:
        self.assertTrue(watch.done.wait(timeout=5))
        self.assertIsNotNone(watch.seconds)
        self.assertLess(watch.seconds, seconds)

    def test_after_a_page_the_receiver_ends_with_its_own_close(self) -> None:
        watch = _CloseWatch(_HEADERS, _PAGE, half_close=True)
        receiver = self.receiver(watch)
        self.assertEqual(fetch_page(receiver.url), _PAGE.decode("utf-8"))
        self.assert_closed_within(watch, self._PROMPT_SECONDS)

    def test_after_a_content_length_page_on_a_connection_left_open(self) -> None:
        length = str(len(_PAGE)).encode()
        for status_line in (b"HTTP/1.0 200 OK", b"HTTP/1.1 200 OK"):
            with self.subTest(status_line=status_line.decode()):
                headers = status_line + b"\r\nContent-Length: " + length + b"\r\n\r\n"
                watch = _CloseWatch(headers, _PAGE, half_close=False)
                receiver = self.receiver(watch)
                self.assertEqual(fetch_page(receiver.url), _PAGE.decode("utf-8"))
                self.assert_closed_within(watch, self._PROMPT_SECONDS)

    def test_after_giving_up_on_a_silent_receiver(self) -> None:
        self.short_timeouts(read=0.2, total=5.0)
        watch = _CloseWatch(half_close=False)
        receiver = self.receiver(watch)
        with self.assertRaises(TimeoutError):
            fetch_page(receiver.url)
        self.assert_closed_within(watch, 0.2 + self._PROMPT_SECONDS)


class TestTimeouts(_ReceiverTestCase):
    def test_a_connected_receiver_that_never_answers_times_out(self) -> None:
        self.short_timeouts(read=0.2, total=5.0)
        receiver = self.receiver(_send_then_stall())
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            fetch_page(receiver.url)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_page_that_stalls_mid_body_times_out(self) -> None:
        self.short_timeouts(read=0.2, total=5.0)
        receiver = self.receiver(_send_then_stall(_HEADERS, _PAGE[:500]))
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            fetch_page(receiver.url)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_a_trickling_page_is_abandoned_at_the_overall_limit(self) -> None:
        self.short_timeouts(read=0.3, total=0.6)
        receiver = self.receiver(_trickle)
        started = time.monotonic()
        with self.assertRaises(TimeoutError):
            fetch_page(receiver.url)
        self.assertLess(time.monotonic() - started, 2.0)

    def test_reads_never_wait_past_the_overall_limit(self) -> None:
        with patch.object(receiver_fetch.time, "monotonic", return_value=100.0):
            self.assertEqual(receiver_fetch._time_left(110.0), 3.0)  # noqa: SLF001
            self.assertEqual(receiver_fetch._time_left(101.5), 1.5)  # noqa: SLF001
            with self.assertRaisesRegex(TimeoutError, "exceeded 10 s"):
                receiver_fetch._time_left(100.0)  # noqa: SLF001

    def test_refused_connection_is_an_os_error(self) -> None:
        with socket.create_server(("127.0.0.1", 0)) as placeholder:
            port = placeholder.getsockname()[1]
        with self.assertRaises(ConnectionRefusedError):
            fetch_page(f"http://127.0.0.1:{port}/livedata.htm")


class TestInputs(TestCase):
    def test_undecodable_page_raises_a_value_error(self) -> None:
        receiver = _ScriptedReceiver(_send(_HEADERS, b"<html>\xff</html>"))
        self.addCleanup(receiver.close)
        with self.assertRaises(UnicodeDecodeError):
            fetch_page(receiver.url)

    def test_https_receivers_use_tls(self) -> None:
        connection, target = receiver_fetch._open_connection(  # noqa: SLF001
            "https://receiver.local:8443/livedata.htm"
        )
        self.assertIsInstance(connection, HTTPSConnection)
        self.assertEqual((connection.host, connection.port), ("receiver.local", 8443))
        self.assertEqual(connection.timeout, 3.0)
        self.assertEqual(target, "/livedata.htm")

    def test_unusable_urls_are_value_errors(self) -> None:
        for url in ("ftp://192.0.2.10/livedata.htm", "http:///livedata.htm"):
            with self.subTest(url=url), self.assertRaises(ValueError):
                fetch_page(url)
