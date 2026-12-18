"""Separate aw2sqlite processes never talk to one receiver at the same time."""

# The lock helpers are module-private; these tests drive them directly.
# ruff: noqa: SLF001

import subprocess
import sys
import textwrap
import threading
from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
from pathlib import Path
from unittest import TestCase
from unittest.mock import patch

import pytest

from ambientweather2sqlite import station_http
from ambientweather2sqlite.station_http import (
    _process_lock_directory as unpatched_lock_directory,
)
from ambientweather2sqlite.station_http import station_get

# Process locking is POSIX-only; station_http skips it on Windows.
fcntl = pytest.importorskip("fcntl", reason="process locks use POSIX flock")

_GET = "ambientweather2sqlite.station_http.fetch_page"
_URL = "http://192.0.2.10/livedata.htm"
_PAGE = "<html></html>"


class _LockTestCase(TestCase):
    def setUp(self) -> None:
        self.directory = station_http._process_lock_directory()
        self.lock_file = self.directory / "receiver-192.0.2.10.lock"

    def hold_lock(self) -> None:
        """Lock the receiver through a separate open file, as another process."""
        self.directory.mkdir(parents=True, exist_ok=True)
        handle = self.lock_file.open("ab")
        self.addCleanup(handle.close)
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        self.held = handle

    def release_lock(self) -> None:
        fcntl.flock(self.held, fcntl.LOCK_UN)


class TestProcessLock(_LockTestCase):
    def test_each_receiver_gets_its_own_lock_file(self) -> None:
        with patch(_GET, return_value=_PAGE):
            station_get(_URL)
            station_get("http://[2001:db8::1]:8080/livedata.htm")
        self.assertEqual(
            sorted(path.name for path in self.directory.iterdir()),
            ["receiver-192.0.2.10.lock", "receiver-2001_db8__1.lock"],
        )

    def test_a_request_waits_while_another_process_holds_the_receiver(
        self,
    ) -> None:
        self.hold_lock()
        fetched = threading.Event()

        def get(*_args: object) -> str:
            fetched.set()
            return _PAGE

        with (
            patch.object(station_http, "_PROCESS_LOCK_POLL_SECONDS", 0.01),
            patch(_GET, side_effect=get),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            request = pool.submit(station_get, _URL)
            self.assertFalse(fetched.wait(timeout=0.2))
            self.release_lock()
            self.assertEqual(request.result(timeout=2), _PAGE)
        self.assertTrue(fetched.is_set())

    def test_waiting_gives_up_as_a_timeout_without_contacting_the_receiver(
        self,
    ) -> None:
        self.hold_lock()
        with (
            patch.object(station_http, "_PROCESS_LOCK_WAIT_SECONDS", 0.05),
            patch.object(station_http, "_PROCESS_LOCK_POLL_SECONDS", 0.01),
            patch(_GET) as get,
            self.assertRaisesRegex(TimeoutError, "Another aw2sqlite process"),
        ):
            station_get(_URL)
        get.assert_not_called()

    def test_the_lock_is_released_after_a_failed_request(self) -> None:
        with (
            patch(_GET, side_effect=ConnectionResetError),
            self.assertRaises(HTTPException),
        ):
            station_get(_URL)
        self.hold_lock()  # would raise BlockingIOError if still held

    def test_an_unusable_lock_directory_falls_back_to_in_process_only(
        self,
    ) -> None:
        blocker = self.directory.parent / "not-a-directory"
        blocker.parent.mkdir(parents=True, exist_ok=True)
        blocker.write_text("", encoding="utf-8")
        station_http._warn_process_lock_unavailable.cache_clear()
        self.addCleanup(station_http._warn_process_lock_unavailable.cache_clear)
        with (
            patch.object(
                station_http, "_process_lock_directory", return_value=blocker / "x"
            ),
            patch.object(station_http, "_logger") as logger,
            patch(_GET, return_value=_PAGE),
        ):
            self.assertEqual(station_get(_URL), _PAGE)
            self.assertEqual(station_get(_URL), _PAGE)
        logger.warning.assert_called_once()

    def test_the_lock_directory_ignores_temporary_directory_settings(self) -> None:
        with patch.dict("os.environ", {"TMPDIR": "/elsewhere", "HOME": "/home/u"}):
            directory = unpatched_lock_directory()
        self.assertEqual(directory, Path("/home/u/.cache/aw2sqlite/locks"))


class TestAcrossProcesses(_LockTestCase):
    def test_a_second_process_waits_for_the_first(self) -> None:
        self.directory.mkdir(parents=True, exist_ok=True)
        script = textwrap.dedent(
            f"""
            import fcntl, sys, time
            with open({str(self.lock_file)!r}, "ab") as handle:
                fcntl.flock(handle, fcntl.LOCK_EX)
                print("locked", flush=True)
                sys.stdin.readline()
            """
        )
        holder = subprocess.Popen(  # noqa: S603
            [sys.executable, "-I", "-c", script],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        self.addCleanup(holder.wait, 5)
        assert holder.stdout is not None
        assert holder.stdin is not None
        self.assertEqual(holder.stdout.readline().strip(), "locked")
        fetched = threading.Event()

        def get(*_args: object) -> str:
            fetched.set()
            return _PAGE

        with (
            patch.object(station_http, "_PROCESS_LOCK_POLL_SECONDS", 0.01),
            patch(_GET, side_effect=get),
            ThreadPoolExecutor(max_workers=1) as pool,
        ):
            request = pool.submit(station_get, _URL)
            self.assertFalse(fetched.wait(timeout=0.3))
            holder.stdin.write("\n")
            holder.stdin.close()
            self.assertEqual(request.result(timeout=5), _PAGE)
