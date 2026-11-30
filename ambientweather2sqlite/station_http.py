"""Serialize receiver requests, admitting waiting collectors before API traffic."""

from __future__ import annotations

from collections import deque
from contextlib import contextmanager
from http.client import HTTPException
from threading import Condition, Lock
from typing import TYPE_CHECKING, Literal, Self
from weakref import WeakValueDictionary

from . import mureq
from .http_validation import normalized_http_host

if TYPE_CHECKING:
    from collections.abc import Generator
    from types import TracebackType

    from .models import IdentityVerifier

type RequestPriority = Literal["collector", "normal"]


class _ReceiverGate:
    """A non-preemptive priority gate with FIFO ordering within each class."""

    def __init__(self) -> None:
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


def _receiver_lock(url: str) -> _ReceiverGate:
    address = normalized_http_host(url)
    with _REGISTRY_LOCK:
        request_lock = _RECEIVER_LOCKS.get(address)
        if request_lock is None:
            request_lock = _ReceiverGate()
            _RECEIVER_LOCKS[address] = request_lock
        return request_lock


def station_get(
    url: str,
    *,
    auto_retry: bool = False,
    timeout: float | None = None,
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
        try:
            if timeout is None:
                body = mureq.get(url, auto_retry=auto_retry)
            else:
                body = mureq.get(url, auto_retry=auto_retry, timeout=timeout)
        except (ValueError,) as error:  # noqa: B013
            msg = f"Receiver request failed: {error}"
            raise HTTPException(msg) from error
        if verify_identity is not None:
            verify_identity(url)
        return body
