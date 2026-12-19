"""Fetch one receiver page within a hard time limit, recording how far it got.

The receiver reboots itself if the first Live Data response after a boot is
still unfinished when its HTTP TIMEOUT countdown (about 14 s) runs out and a
Live Data connection then ends, so every attempt ends its connection well
before that, including a page that keeps trickling in.

The receiver also has only four connection records. It frees one only when the
client closes its end, or 29 s later, so a client that leaves its socket open
can exhaust them. Each attempt therefore opens its own connection only once the
request is ready to send, and closes it as soon as the page ends: never use a
connection pool or keep-alive session for the receiver.

Finally, the receiver ends a page only by closing the connection and sends no
Content-Length, so a page cut off mid-way looks like a complete response to a
generic HTTP client. This client times each phase, bounds the whole attempt,
and rejects a page that stops before its closing ``</html>``.
"""

from __future__ import annotations

import errno
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from http.client import (
    HTTPConnection,
    HTTPException,
    HTTPSConnection,
    IncompleteRead,
)
from typing import TYPE_CHECKING, Final, Literal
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
# connection well before the receiver's HTTP TIMEOUT countdown runs out.
TOTAL_TIMEOUT_SECONDS: Final = 10.0

_READ_CHUNK_BYTES: Final = 16_384
# A complete page carries its closing tag within this many trailing bytes.
_PAGE_TAIL_BYTES: Final = 512
_PAGE_END: Final = b"</html>"
# Connection: close is conventional and harmless; the receiver closes after
# every page anyway. What frees its connection record is aw2sqlite closing its
# own end, which fetch_page does as soon as the page ends.
_REQUEST_HEADERS: Final = {"Connection": "close", "User-Agent": "aw2sqlite"}
_RESETS: Final = (ConnectionResetError, ConnectionAbortedError, BrokenPipeError)
_UNREACHABLE_ERRNOS: Final = frozenset(
    {errno.EHOSTUNREACH, errno.EHOSTDOWN, errno.ENETUNREACH, errno.ENETDOWN}
)

type FetchPhase = Literal["connect", "wait", "body", "done"]
type FetchOutcome = Literal[
    "ok", "timeout", "partial", "busy", "refused", "reset", "unreachable", "error"
]

_PHASE_ACTIVITY: Final[dict[FetchPhase, str]] = {
    "connect": "connecting",
    "wait": "waiting for a response once connected",
    "body": "reading the page",
    "done": "finishing",
}


class IncompletePageError(HTTPException):
    """The receiver closed the connection before the page was complete."""


class ReceiverBusyError(HTTPException):
    """The receiver reset the connection after accepting it, before any response.

    It does this when all four of its connection records are taken, for
    example by a browser tab or another client that left its connection open.
    """


@dataclass(slots=True)
class FetchTrace:
    """How far one attempt got, filled in as it progresses."""

    started_at: datetime = field(init=False)
    started: float = field(init=False)
    phase: FetchPhase = "connect"
    connect_seconds: float | None = None
    first_byte_seconds: float | None = None
    total_seconds: float | None = None
    bytes_received: int = 0
    status: int | None = None

    def __post_init__(self) -> None:
        """Start the clock when the attempt is created."""
        self.started_at = datetime.now(UTC)
        self.started = time.monotonic()

    def elapsed(self) -> float:
        """Return seconds since the attempt started."""
        return time.monotonic() - self.started

    def connected(self) -> None:
        """Mark the TCP (and TLS) connection as established."""
        self.connect_seconds = self.elapsed()
        self.phase = "wait"

    def responded(self, status: int) -> None:
        """Mark the status line and headers as received."""
        self.first_byte_seconds = self.elapsed()
        self.status = status
        self.phase = "body"

    def finished(self) -> None:
        """Mark the page as read to the end of the stream."""
        self.total_seconds = self.elapsed()
        self.phase = "done"


@dataclass(frozen=True, slots=True)
class FetchRecord:
    """One finished attempt, ready to store."""

    started_at: datetime
    host: str
    path: str
    priority: str
    outcome: FetchOutcome
    phase: FetchPhase
    connect_seconds: float | None
    first_byte_seconds: float | None
    total_seconds: float
    bytes_received: int
    status: int | None
    error: str | None

    @classmethod
    def from_trace(
        cls,
        trace: FetchTrace,
        *,
        host: str,
        url: str,
        priority: str,
        error: BaseException | None,
    ) -> FetchRecord:
        """Summarize a trace once its attempt has succeeded or failed."""
        return cls(
            started_at=trace.started_at,
            host=host,
            path=urlsplit(url).path or "/",
            priority=priority,
            outcome=fetch_outcome(error),
            phase=trace.phase,
            connect_seconds=trace.connect_seconds,
            first_byte_seconds=trace.first_byte_seconds,
            total_seconds=(
                trace.total_seconds
                if trace.total_seconds is not None
                else trace.elapsed()
            ),
            bytes_received=trace.bytes_received,
            status=trace.status,
            error=None if error is None else _describe(error),
        )


def _describe(error: BaseException) -> str:
    return f"{type(error).__name__}: {error}" if str(error) else type(error).__name__


def fetch_outcome(error: BaseException | None) -> FetchOutcome:
    """Group an attempt's failure the way an outage investigation needs it."""
    outcome: FetchOutcome
    match error:
        case None:
            outcome = "ok"
        case IncompletePageError() | IncompleteRead():
            outcome = "partial"
        case ReceiverBusyError():
            outcome = "busy"
        case TimeoutError():
            outcome = "timeout"
        case ConnectionRefusedError():
            outcome = "refused"
        case ConnectionResetError() | ConnectionAbortedError() | BrokenPipeError():
            outcome = "reset"
        case OSError(errno=code) if code in _UNREACHABLE_ERRNOS:
            outcome = "unreachable"
        case _:
            outcome = "error"
    return outcome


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
        raise TimeoutError
    return min(READ_TIMEOUT_SECONDS, remaining)


def _read_body(
    response: HTTPResponse,
    sock: socket.socket,
    deadline: float,
    trace: FetchTrace,
) -> bytes:
    """Read to end of page, one socket read at a time, within the deadline.

    The page ends at end of stream, or once a Content-Length is satisfied, when
    http.client closes the response (and with it, possibly the socket).
    """
    chunks: list[bytes] = []
    while not response.isclosed():
        sock.settimeout(_time_left(deadline))
        if not (chunk := response.read1(_READ_CHUNK_BYTES)):
            break
        chunks.append(chunk)
        trace.bytes_received += len(chunk)
    return b"".join(chunks)


def _exchange(connection: HTTPConnection, target: str, trace: FetchTrace) -> bytes:
    deadline = trace.started + TOTAL_TIMEOUT_SECONDS
    connection.connect()
    trace.connected()
    # The response keeps using this socket after http.client lets go of it.
    sock = connection.sock
    sock.settimeout(_time_left(deadline))
    connection.request("GET", target, headers=_REQUEST_HEADERS)
    response = connection.getresponse()
    try:
        trace.responded(response.status)
        body = _read_body(response, sock, deadline, trace)
        if response.length:
            msg = f"Receiver sent {len(body)} bytes, short of its Content-Length"
            raise IncompletePageError(msg)
        return body
    finally:
        response.close()


def _require_complete_page(body: bytes) -> None:
    if _PAGE_END not in body[-_PAGE_TAIL_BYTES:].lower():
        msg = (
            f"Receiver closed the connection after {len(body)} bytes, "
            "before the page's closing </html>"
        )
        raise IncompletePageError(msg)


def fetch_page(url: str, trace: FetchTrace | None = None) -> str:
    """GET ``url`` on a fresh connection, closed as soon as the page ends.

    Raises:
        TimeoutError: a phase went silent, or the whole attempt ran too long.
        IncompletePageError: the page ended before its closing tag.
        ReceiverBusyError: the receiver reset the connection before responding.
        HTTPException, OSError: any other transport failure.
        ValueError: the URL is unusable or the page is not UTF-8.

    """
    attempt = trace if trace is not None else FetchTrace()
    connection, target = _open_connection(url)
    try:
        body = _exchange(connection, target, attempt)
    except (TimeoutError,) as error:  # noqa: B013
        msg = (
            f"timed out {_PHASE_ACTIVITY[attempt.phase]} "
            f"({attempt.elapsed():.1f} s, {attempt.bytes_received} bytes received)"
        )
        raise TimeoutError(msg) from error
    except _RESETS as error:
        if attempt.phase != "wait":
            raise
        msg = (
            "Receiver busy: it reset the connection right after accepting it, "
            "as it does when all four of its connection records are taken"
        )
        raise ReceiverBusyError(msg) from error
    finally:
        connection.close()
    attempt.finished()
    _require_complete_page(body)
    return body.decode("utf-8")
