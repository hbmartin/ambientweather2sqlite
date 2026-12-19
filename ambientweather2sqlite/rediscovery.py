"""Automatically re-locate a weather station whose DHCP address changed."""

from __future__ import annotations

import ipaddress
import logging
import time
from dataclasses import dataclass, field
from threading import Lock
from typing import TYPE_CHECKING
from urllib.parse import urlparse

from .arp import get_mac_address
from .exceptions import ReceiverIdentityMismatch
from .models import ReceiverIdentityState
from .receiver_diagnostics import format_receiver_mismatch
from .receiver_state import (
    legacy_receiver_state_path,
    load_receiver_identity,
    receiver_state_path,
    save_receiver_identity,
)
from .scanner import detect_local_subnet, probe_hosts, scan_port80

if TYPE_CHECKING:
    from pathlib import Path

    from .models import AppConfig, IdentityVerifier, RediscoveryConfig
    from .station_http import RequestPriority

# Rescans sweep the subnet, so space them out even when the collection loop
# is failing (and retrying) every few seconds.
_RESCAN_COOLDOWN_SECONDS = 300.0
# Refuse to sweep networks larger than a /22 - a wider scan would block the
# collection loop for minutes on every cooldown expiry.
_MAX_SCAN_ADDRESSES = 1024


def _host_ip(url: str) -> str | None:
    """Return the URL's host when it is an IP literal, else None."""
    host = urlparse(url).hostname
    if host is None:
        return None
    try:
        ipaddress.ip_address(host)
    except (ValueError,):  # noqa: B013
        return None
    return host


def _probe_targets(
    subnet: str | None, current_host: str | None, *, include_current: bool
) -> list[str] | None:
    """Return the hosts to HTTP-probe, or None when the subnet can't be scanned.

    The TCP sweep never connects to ``current_host``: a bare connection would
    reach a receiver that just failed without waiting out its cool-off. With
    ``include_current`` it is added for an HTTP probe instead, which waits its
    turn at the host's gate.
    """
    try:
        subnet = subnet or detect_local_subnet()
        network = ipaddress.ip_network(subnet, strict=False)
        if network.num_addresses > _MAX_SCAN_ADDRESSES:
            return None
        hosts = scan_port80(
            subnet, exclude=(current_host,) if current_host is not None else ()
        )
    except (OSError, TypeError, ValueError):
        return None
    if (
        include_current
        and current_host is not None
        and ipaddress.ip_address(current_host) in network
    ):
        hosts = [*hosts, current_host]
    return hosts


def _find_known_station(
    hosts: list[str], mac_address: str, priority: RequestPriority
) -> tuple[str, str | None] | None:
    """Probe until a station answers with ``mac_address``, then stop."""
    matched: list[str] = []

    def is_ours(url: str) -> bool:
        if (ip := _host_ip(url)) and get_mac_address(ip) == mac_address:
            matched.append(url)
            return True
        return False

    probe_hosts(hosts, priority=priority, until=is_ours)
    # Once identity is known, an unreadable ARP cache is not evidence that
    # another device is ours. Retain the identity and retry later.
    return (matched[0], mac_address) if matched else None


def _find_single_station(
    hosts: list[str], priority: RequestPriority
) -> tuple[str, str | None] | None:
    """Before identity is known, relocate only when exactly one station answers."""
    candidates = probe_hosts(hosts, priority=priority)
    if len(candidates) != 1:
        return None
    url = candidates[0]
    return url, get_mac_address(ip) if (ip := _host_ip(url)) else None


def find_station_by_mac(
    mac_address: str | None,
    subnet: str | None = None,
    *,
    priority: RequestPriority = "normal",
    current_host: str | None = None,
) -> tuple[str, str | None] | None:
    """Scan the LAN and return (live_data_url, mac) for the matching station.

    Candidates are probed a few at a time and matched against ``mac_address``
    using the OS neighbor cache, which each probe's TCP connection freshly
    populates; the scan stops at the first match. Before identity has been
    established the single-candidate heuristic applies, so every station is
    probed. Once a MAC is known, only a positive identity match permits
    relocation.

    ``current_host`` is the receiver's configured address. It never gets a bare
    TCP connection from the sweep. With a known MAC it isn't contacted at all,
    since finding the station there would change nothing. Without one it gets
    an HTTP probe through the gate, after any cool-off, because the
    single-candidate heuristic needs to see every station.
    """
    hosts = _probe_targets(subnet, current_host, include_current=mac_address is None)
    if not hosts:
        return None
    if mac_address is not None:
        return _find_known_station(hosts, mac_address, priority)
    return _find_single_station(hosts, priority)


@dataclass(slots=True)
class StationRediscovery:
    """Track consecutive fetch failures and relocate the station by MAC.

    ``record_failure`` triggers a subnet rescan once the configured threshold
    is reached, rate-limited by a cooldown. A relocation only updates
    ``current_url`` in memory - the config file is never modified.
    """

    config: RediscoveryConfig
    current_url: str
    logger: logging.Logger
    mac_address: str | None = None
    consecutive_failures: int = 0
    state_path: Path | None = None
    legacy_state_path: Path | None = None
    migrate_legacy: bool = False
    log_mismatches: bool = True
    config_path: Path | None = None
    relocation_verified: bool = field(default=False, init=False)
    _last_scan: float = field(default=float("-inf"), init=False)
    _configured_url: str = field(init=False)
    _temporary_identity: bool = field(default=False, init=False)
    _identity_lock: Lock = field(default_factory=Lock, init=False, repr=False)
    _last_mismatch: tuple[str, str, str] | None = field(default=None, init=False)
    _conflict_generation: int = field(default=0, init=False)
    _last_mismatch_warning: float = field(default=float("-inf"), init=False)

    def __post_init__(self) -> None:
        """Load identity without changing the operator's configured URL."""
        self._configured_url = self.current_url
        if self.state_path is None or self.mac_address is not None:
            return
        self.mac_address = load_receiver_identity(
            self.state_path,
            self._configured_url,
            self.logger,
            legacy_path=self.legacy_state_path,
            migrate_legacy=self.migrate_legacy,
        )
        if self.mac_address is not None:
            self.logger.info("Restored receiver identity %s", self.mac_address)

    def _save_identity(self) -> None:
        if (
            self.state_path is None
            or self.mac_address is None
            or self._temporary_identity
        ):
            return
        try:
            save_receiver_identity(
                self.state_path, self._configured_url, self.mac_address
            )
        except (OSError,) as error:  # noqa: B013
            self.logger.warning("Cannot save receiver identity: %s", error)

    def allows_database_seed(self) -> bool:
        """Permit startup gap-fill unless an identity conflict remains active."""
        with self._identity_lock:
            return self._last_mismatch is None

    def identity_state(self) -> ReceiverIdentityState:
        """Sample identity and conflict history without a neighbor lookup."""
        with self._identity_lock:
            return ReceiverIdentityState(
                self.mac_address,
                self._last_mismatch is not None,
                self._conflict_generation,
            )

    def verify_identity(self, url: str) -> str | None:
        """Check the actual fetched URL against a snapshot of session identity."""
        with self._identity_lock:
            expected = self.mac_address
        if expected is None or (ip := _host_ip(url)) is None:
            return None
        mac = get_mac_address(ip)
        with self._identity_lock:
            if mac == expected:
                self._last_mismatch = None
            if mac is None or mac == expected:
                return mac
            self._conflict_generation += 1
            mismatch = (url, expected, mac)
            now = time.monotonic()
            if (
                mismatch != self._last_mismatch
                or now - self._last_mismatch_warning >= _RESCAN_COOLDOWN_SECONDS
            ):
                if self.log_mismatches:
                    self.logger.warning(
                        "%s",
                        format_receiver_mismatch(
                            ReceiverIdentityMismatch(*mismatch),
                            self.config_path,
                            include_guidance=self._last_mismatch is None,
                        ),
                    )
                self._last_mismatch_warning = now
            self._last_mismatch = mismatch
        raise ReceiverIdentityMismatch(*mismatch)

    def record_success(self) -> None:
        """Reset the failure count and capture the station's MAC once."""
        self.consecutive_failures = 0
        if self.mac_address is not None:
            return
        if (ip := _host_ip(self.current_url)) and (mac := get_mac_address(ip)):
            with self._identity_lock:
                self.mac_address = mac
            self._save_identity()
            self.logger.info("Captured station MAC %s for %s", mac, ip)

    def record_failure(self) -> str | None:
        """Count a failed fetch, returning the new URL if the station moved."""
        self.consecutive_failures += 1
        now = time.monotonic()
        if (
            not self.config.enabled
            or self.consecutive_failures < self.config.failure_threshold
            or now - self._last_scan < _RESCAN_COOLDOWN_SECONDS
        ):
            return None
        self._last_scan = now
        return self._rescan()

    def _rescan(self) -> str | None:
        # The sweep never opens a bare connection to the struggling receiver;
        # see find_station_by_mac for when it gets an HTTP probe instead.
        found = find_station_by_mac(
            self.mac_address,
            priority="collector",
            current_host=_host_ip(self.current_url),
        )
        if found is None:
            self.logger.info(
                "Rescan found no matching weather station; keeping %s",
                self.current_url,
            )
            return None
        new_url, new_mac = found
        if new_url == self.current_url:
            self.logger.info(
                "Rescan found the station still at %s",
                self.current_url,
            )
            return None
        matched_by = (
            f"MAC {new_mac}"
            if new_mac is not None and new_mac == self.mac_address
            else "single-station fallback"
        )
        self.logger.warning(
            "Weather station moved: switching from %s to %s (matched by %s); "
            "config file left unchanged",
            self.current_url,
            new_url,
            matched_by,
        )
        with self._identity_lock:
            self.relocation_verified = (
                self.mac_address is not None and self.mac_address == new_mac
            )
            if self.mac_address is None:
                self._temporary_identity = True
            self.current_url = new_url
            # A fallback without evidence can learn a session-only MAC later.
            self.mac_address = new_mac
        self._save_identity()
        return new_url


def create_rediscovery(  # noqa: PLR0913
    config: RediscoveryConfig,
    url: str,
    database_path: str,
    logger: logging.Logger,
    *,
    migrate_legacy: bool = False,
    log_mismatches: bool = True,
    config_path: Path | None = None,
) -> StationRediscovery | None:
    """Load a database's identity only when rediscovery is enabled."""
    if not config.enabled:
        return None
    return StationRediscovery(
        config,
        url,
        logger,
        state_path=receiver_state_path(database_path),
        legacy_state_path=legacy_receiver_state_path(database_path),
        migrate_legacy=migrate_legacy,
        log_mismatches=log_mismatches,
        config_path=config_path,
    )


def identity_tracker(config: AppConfig) -> StationRediscovery | None:
    """Build a read-only tracker; one-off commands own their diagnostics."""
    return create_rediscovery(
        config.rediscovery,
        config.live_data_url,
        config.database_path,
        logging.getLogger("ambientweather2sqlite"),
        log_mismatches=False,
    )


def identity_verifier(config: AppConfig) -> IdentityVerifier | None:
    """Keep the one-page verifier helper compatible with existing callers."""
    tracker = identity_tracker(config)
    return tracker.verify_identity if tracker is not None else None
