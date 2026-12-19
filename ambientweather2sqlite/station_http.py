"""Serialize receiver requests, admitting waiting collectors before API traffic.

The receiver's embedded web server is fragile, so every request to it is
polite: one request per host at a time, across threads and across aw2sqlite
processes, a fresh connection per attempt that is closed as soon as the page
ends and always within 10 s, and a cool-off after any transport failure before
the next request to that host.
"""

from __future__ import annotations

import functools
import logging
import re
import sys
import time
from collections import deque
from contextlib import contextmanager
from dataclasses import dataclass, field
from http.client import HTTPException
from pathlib import Path
from threading import Condition, Lock
from typing import TYPE_CHECKING, BinaryIO, Final, Literal, Self
from weakref import WeakValueDictionary

from ambientweather2sqlite.receiver_fetch import FetchRecord, FetchTrace, fetch_page

from .http_validation import normalized_http_host

if sys.platform != "win32":
    import fcntl

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from types import TracebackType

    from .models import IdentityVerifier

type RequestPriority = Literal["collector", "normal"]
type FetchObserver = Callable[[FetchRecord], None]

# After a transport failure, leave the receiver alone this long before any
# caller sends it another request, including an automatic retry.
FAILURE_COOLOFF_SECONDS: Final = 10.0
# How long to wait for another aw2sqlite process to finish with the receiver:
# room for its attempt, cool-off and retry.
_PROCESS_LOCK_WAIT_SECONDS: Final = 120.0
_PROCESS_LOCK_POLL_SECONDS: Final = 0.25
_UNSAFE_FILENAME_CHARACTERS: Final = re.compile(r"[^A-Za-z0-9.-]")

_logger = logging.getLogger(__name__)


class _ReceiverGate:
    """A non-preemptive priority gate with FIFO ordering within each class."""

    def __init__(self, address: str) -> None:
        self.address = address
        self._condition = Condition()
        self._queues: dict[RequestPriority, deque[object]] = {
            "collector": deque(),
            "normal": deque(),
        }
        self._held = False

    def _has_turn(self, token: object, priority: RequestPriority) -> bool:
        return (
            not self._held
            and self._queues[priority][0] is token
            and (priority == "collector" or not self._queues["collector"])
        )

    def acquire(
        self, *, blocking: bool = True, priority: RequestPriority = "normal"
    ) -> bool:
        """Acquire a slot, cleaning up interrupted waiters before waking others."""
        with self._condition:
            if not blocking:
                if self._held or any(self._queues.values()):
                    return False
                self._held = True
                return True
            queue = self._queues[priority]
            token = object()
            queue.append(token)
            try:
                self._condition.wait_for(lambda: self._has_turn(token, priority))
            except (BaseException,):  # noqa: B013
                queue.remove(token)
                self._condition.notify_all()
                raise
            queue.popleft()
            self._held = True
            return True

    def release(self) -> None:
        """Release the active request and wake queued requests."""
        with self._condition:
            if not self._held:
                message = "release unlocked receiver gate"
                raise RuntimeError(message)
            self._held = False
            self._condition.notify_all()

    def __enter__(self) -> Self:
        self.acquire()
        return self

    def __exit__(
        self,
        _kind: type[BaseException] | None,
        _error: BaseException | None,
        _traceback: TracebackType | None,
    ) -> None:
        self.release()

    @contextmanager
    def request(self, priority: RequestPriority) -> Generator[None]:
        """Hold a slot across HTTP retries and verification."""
        self.acquire(priority=priority)
        try:
            yield
        finally:
            self.release()


_REGISTRY_LOCK = Lock()
_RECEIVER_LOCKS: WeakValueDictionary[str, _ReceiverGate] = WeakValueDictionary()
# Monotonic time before which a host that just failed must not be contacted.
# Kept apart from the weakly held gates so it survives between requests.
_NEXT_REQUEST_AT: dict[str, float] = {}
_FETCH_OBSERVERS: list[FetchObserver] = []


@contextmanager
def observe_fetches(observer: FetchObserver) -> Generator[None]:
    """Report every receiver request attempt to ``observer`` while active.

    Observers run on the requesting thread after the host's gate is released,
    so a slow observer never holds the receiver.
    """
    with _REGISTRY_LOCK:
        _FETCH_OBSERVERS.append(observer)
    try:
        yield
    finally:
        with _REGISTRY_LOCK:
            _FETCH_OBSERVERS.remove(observer)


def _notify_observers(records: list[FetchRecord]) -> None:
    with _REGISTRY_LOCK:
        observers = tuple(_FETCH_OBSERVERS)
    for record in records:
        for observer in observers:
            observer(record)


@dataclass(slots=True)
class _Request:
    """One ``station_get`` call: its target and the attempts it has made."""

    url: str
    address: str
    priority: RequestPriority
    records: list[FetchRecord] = field(default_factory=list)

    def record(self, trace: FetchTrace, error: BaseException | None) -> None:
        self.records.append(
            FetchRecord.from_trace(
                trace,
                host=self.address,
                url=self.url,
                priority=self.priority,
                error=error,
            )
        )


def _receiver_lock(url: str) -> _ReceiverGate:
    address = normalized_http_host(url)
    with _REGISTRY_LOCK:
        request_lock = _RECEIVER_LOCKS.get(address)
        if request_lock is None:
            request_lock = _ReceiverGate(address)
            _RECEIVER_LOCKS[address] = request_lock
        return request_lock


def _process_lock_directory() -> Path:
    """Return a per-user directory every aw2sqlite process agrees on.

    Deliberately ignores TMPDIR and XDG variables, which a service manager
    and an interactive shell commonly set differently.
    """
    return Path.home() / ".cache" / "aw2sqlite" / "locks"


@functools.cache
def _warn_process_lock_unavailable(directory: str, reason: str) -> None:
    _logger.warning(
        "Cannot lock receivers across processes in %s (%s); "
        "requests are serialized within this process only",
        directory,
        reason,
    )


def _open_process_lock(address: str) -> BinaryIO | None:
    directory = _process_lock_directory()
    name = _UNSAFE_FILENAME_CHARACTERS.sub("_", address)
    try:
        directory.mkdir(parents=True, exist_ok=True)
        return (directory / f"receiver-{name}.lock").open("ab")
    except (OSError,) as error:  # noqa: B013
        _warn_process_lock_unavailable(str(directory), str(error))
        return None


def _acquire_process_lock(handle: BinaryIO, address: str) -> None:
    give_up_at = time.monotonic() + _PROCESS_LOCK_WAIT_SECONDS
    while True:
        try:
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except (BlockingIOError,):  # noqa: B013
            if time.monotonic() >= give_up_at:
                msg = (
                    f"Another aw2sqlite process kept {address} busy for "
                    f"{_PROCESS_LOCK_WAIT_SECONDS:.0f} s"
                )
                raise TimeoutError(msg) from None
            time.sleep(_PROCESS_LOCK_POLL_SECONDS)
        else:
            return


@contextmanager
def _process_lock(address: str) -> Generator[None]:
    """Keep separate aw2sqlite processes off one receiver at the same time."""
    if sys.platform == "win32" or (handle := _open_process_lock(address)) is None:
        yield
        return
    with handle:
        _acquire_process_lock(handle, address)
        try:
            yield
        finally:
            fcntl.flock(handle, fcntl.LOCK_UN)


def _start_cooloff(address: str) -> None:
    """Hold every caller off this host, pruning cool-offs that have expired."""
    now = time.monotonic()
    with _REGISTRY_LOCK:
        for expired in [host for host, at in _NEXT_REQUEST_AT.items() if at <= now]:
            del _NEXT_REQUEST_AT[expired]
        _NEXT_REQUEST_AT[address] = now + FAILURE_COOLOFF_SECONDS


def _cooloff_remaining(address: str) -> float:
    with _REGISTRY_LOCK:
        next_request_at = _NEXT_REQUEST_AT.get(address)
    if next_request_at is None:
        return 0.0
    return max(0.0, next_request_at - time.monotonic())


def _wait_for_cooloff(address: str) -> None:
    """Sleep out a recent failure's cool-off while holding the host's gate."""
    if (remaining := _cooloff_remaining(address)) > 0:
        time.sleep(remaining)


def _fetch_once(request: _Request) -> str:
    """Send one request on a fresh connection; a transport failure starts a cool-off."""
    _wait_for_cooloff(request.address)
    trace = FetchTrace()
    try:
        body = fetch_page(request.url, trace)
    except (TimeoutError, HTTPException) as error:
        _start_cooloff(request.address)
        request.record(trace, error)
        raise
    except (OSError,) as error:  # noqa: B013
        _start_cooloff(request.address)
        request.record(trace, error)
        # Callers expect transport failures as HTTPException, as mureq gave them.
        raise HTTPException(str(error)) from error
    except (ValueError,) as error:  # noqa: B013
        request.record(trace, error)
        msg = f"Receiver request failed: {error}"
        raise HTTPException(msg) from error
    request.record(trace, None)
    return body


def _fetch_with_retry(request: _Request, *, auto_retry: bool) -> str:
    """Retry one timeout after the cool-off, never back-to-back."""
    try:
        return _fetch_once(request)
    except (TimeoutError,):  # noqa: B013
        if not auto_retry:
            raise
    return _fetch_once(request)


def station_get(
    url: str,
    *,
    auto_retry: bool = False,
    verify_identity: IdentityVerifier | None = None,
    priority: RequestPriority = "normal",
) -> str:
    """Fetch and verify a fresh response under the normalized host's gate."""
    try:
        request_lock = _receiver_lock(url)
    except (ValueError,) as error:  # noqa: B013
        msg = f"Invalid receiver URL: {error}"
        raise HTTPException(msg) from error
    request = _Request(url, request_lock.address, priority)
    try:
        with request_lock.request(priority), _process_lock(request_lock.address):
            body = _fetch_with_retry(request, auto_retry=auto_retry)
            if verify_identity is not None:
                verify_identity(url)
            return body
    finally:
        _notify_observers(request.records)
