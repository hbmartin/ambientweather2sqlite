"""Fetch one receiver page on a fresh connection, within a hard time limit.

The receiver reboots itself if the first Live Data response after a boot stays
unfinished for 15 s and a Live Data connection then ends. aw2sqlite therefore
gives every attempt short timeouts and ends its connection well before 15 s,
including a page that keeps trickling in.
"""

from __future__ import annotations

import time
from http.client import HTTPConnection, HTTPSConnection, IncompleteRead
from typing import TYPE_CHECKING, Final
from urllib.parse import urlsplit

if TYPE_CHECKING:
    import socket
    from http.client import HTTPResponse

# A LAN connect takes milliseconds; one that has not happened by now won't.
CONNECT_TIMEOUT_SECONDS: Final = 3.0
# Silence tolerated between reads once connected. A normal page loads in
# about one second.
READ_TIMEOUT_SECONDS: Final = 3.0
# Bound on one attempt from connect to last byte, so aw2sqlite always ends its
# connection before the receiver's 15 s HTTP TIMEOUT.
TOTAL_TIMEOUT_SECONDS: Final = 10.0

_READ_CHUNK_BYTES: Final = 16_384
# Ask the receiver to close its socket as soon as it has answered.
_REQUEST_HEADERS: Final = {"Connection": "close", "User-Agent": "aw2sqlite"}


def _open_connection(url: str) -> tuple[HTTPConnection, str]:
    """Build an unconnected client and the request target for ``url``."""
    parts = urlsplit(url)
    if parts.hostname is None:
        msg = "URL is missing a hostname"
        raise ValueError(msg)
    target = (parts.path or "/") + (f"?{parts.query}" if parts.query else "")
    match parts.scheme:
        case "http":
            connection_class = HTTPConnection
        case "https":
            connection_class = HTTPSConnection
        case scheme:
            msg = f"Unsupported URL scheme: {scheme!r}"
            raise ValueError(msg)
    connection = connection_class(
        parts.hostname, parts.port, timeout=CONNECT_TIMEOUT_SECONDS
    )
    return connection, target


def _time_left(deadline: float) -> float:
    """Return the socket timeout for the next step, or give up at the deadline."""
    if (remaining := deadline - time.monotonic()) <= 0:
        msg = f"Receiver request exceeded {TOTAL_TIMEOUT_SECONDS:g} s"
        raise TimeoutError(msg)
    return min(READ_TIMEOUT_SECONDS, remaining)


def _read_body(response: HTTPResponse, sock: socket.socket, deadline: float) -> bytes:
    """Read to end of stream, one socket read at a time, within the deadline."""
    chunks: list[bytes] = []
    while True:
        sock.settimeout(_time_left(deadline))
        if not (chunk := response.read1(_READ_CHUNK_BYTES)):
            return b"".join(chunks)
        chunks.append(chunk)


def _exchange(connection: HTTPConnection, target: str, deadline: float) -> bytes:
    connection.connect()
    # The response keeps using this socket after http.client lets go of it.
    sock = connection.sock
    sock.settimeout(_time_left(deadline))
    connection.request("GET", target, headers=_REQUEST_HEADERS)
    response = connection.getresponse()
    try:
        body = _read_body(response, sock, deadline)
        if response.length:
            raise IncompleteRead(body, response.length)
        return body
    finally:
        response.close()


def fetch_page(url: str) -> str:
    """GET ``url`` on a fresh ``Connection: close`` connection.

    Raises:
        TimeoutError: connecting or a read went silent, or the whole attempt
            reached ``TOTAL_TIMEOUT_SECONDS``.
        HTTPException, OSError: any other transport failure.
        ValueError: the URL is unusable or the page is not UTF-8.

    """
    deadline = time.monotonic() + TOTAL_TIMEOUT_SECONDS
    connection, target = _open_connection(url)
    try:
        body = _exchange(connection, target, deadline)
    finally:
        connection.close()
    return body.decode("utf-8")
