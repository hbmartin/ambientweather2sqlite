"""Serialize receiver requests, admitting waiting collectors before API traffic.

The receiver's embedded web server is fragile, so every request to it is
polite: one request per host at a time, a generous timeout, a fresh
``Connection: close`` connection per attempt, and a cool-off after any
transport failure before the next request to that host.
"""

from __future__ import annotations

import time
from collections import deque
from contextlib import contextmanager
from http.client import HTTPException
from threading import Condition, Lock
from typing import TYPE_CHECKING, Final, Literal, Self
from weakref import WeakValueDictionary

from . import mureq
from .http_validation import normalized_http_host

if TYPE_CHECKING:
    from collections.abc import Generator
    from types import TracebackType

    from .models import IdentityVerifier

type RequestPriority = Literal["collector", "normal"]

# Give a busy receiver this long to answer before abandoning the request.
STATION_TIMEOUT_SECONDS: Final = 15.0
# After a transport failure, leave the receiver alone this long before any
# caller sends it another request, including an automatic retry.
FAILURE_COOLOFF_SECONDS: Final = 10.0
# Ask the receiver to close its socket as soon as it has answered.
_REQUEST_HEADERS: Final = {"Connection": "close"}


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


def _receiver_lock(url: str) -> _ReceiverGate:
    address = normalized_http_host(url)
    with _REGISTRY_LOCK:
        request_lock = _RECEIVER_LOCKS.get(address)
        if request_lock is None:
            request_lock = _ReceiverGate(address)
            _RECEIVER_LOCKS[address] = request_lock
        return request_lock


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


def _fetch_once(url: str, address: str) -> str:
    """Send one request on a fresh connection; a transport failure starts a cool-off."""
    _wait_for_cooloff(address)
    try:
        return mureq.get(
            url, timeout=STATION_TIMEOUT_SECONDS, headers=dict(_REQUEST_HEADERS)
        )
    except (TimeoutError, HTTPException, OSError):
        _start_cooloff(address)
        raise
    except (ValueError,) as error:  # noqa: B013
        msg = f"Receiver request failed: {error}"
        raise HTTPException(msg) from error


def _fetch_with_retry(url: str, address: str, *, auto_retry: bool) -> str:
    """Retry one timeout after the cool-off, never back-to-back."""
    try:
        return _fetch_once(url, address)
    except (TimeoutError,):  # noqa: B013
        if not auto_retry:
            raise
    return _fetch_once(url, address)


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
    with request_lock.request(priority):
        body = _fetch_with_retry(url, request_lock.address, auto_retry=auto_retry)
        if verify_identity is not None:
            verify_identity(url)
        return body
