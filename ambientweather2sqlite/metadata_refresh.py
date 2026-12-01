"""Coordinate immediate invalidation and periodic metadata refresh attempts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .metadata_snapshot import MetadataSnapshot

if TYPE_CHECKING:
    from collections.abc import Callable

    from .models import ColumnUnitMap, LabelMap, LiveData

_RETRY_INTERVAL = 10


@dataclass(slots=True)
class MetadataRefreshState:
    """Own freshness and allow at most one refresh attempt per collector cycle."""

    labels: LabelMap
    units: ColumnUnitMap
    stale: bool = False
    observed_names: set[str] = field(default_factory=set)
    snapshot: MetadataSnapshot | None = None
    database_seed_allowed: bool = field(init=False)
    _last_attempt: int = field(default=-1, init=False)

    def __post_init__(self) -> None:
        """Treat imported display fields as unverified until fetched again."""
        self.database_seed_allowed = self.snapshot is None and not (
            self.labels or self.units
        )
        if self.snapshot is None:
            self.snapshot = MetadataSnapshot.from_display(self.labels, self.units)

    def apply(self, snapshot: MetadataSnapshot) -> None:
        """Update the display maps while retaining the individual field evidence."""
        self.database_seed_allowed = False
        snapshot.units = dict(snapshot.units)
        self.snapshot = snapshot
        self.labels.clear()
        self.labels.update(snapshot.display_labels())
        self.units.clear()
        self.units.update(snapshot.units)

    def observe(self, data: LiveData) -> None:
        """Validate freshness against the latest accepted receiver page."""
        self.observed_names = {name for name in data if name.casefold() != "ts"}
        if not self.observed_names.issubset(self.labels):
            self.stale = True

    def relocate(self, *, verified_mac: str | None) -> None:
        """Keep only fields acquired with positive evidence for this receiver."""
        self.database_seed_allowed = False
        if verified_mac is None:
            self.observed_names.clear()
            if self.snapshot is not None:
                self.snapshot.sensor_names.clear()
        if self.snapshot is not None:
            self.snapshot.retain_verified(verified_mac)
            self.apply(self.snapshot)
        self.stale = True

    def refresh_if_due(
        self,
        cycle: int,
        refresh: Callable[[set[str]], bool],
        *,
        force: bool = False,
    ) -> None:
        """Refresh stale state, sharing a single schedule across all triggers."""
        if force:
            self.stale = True
        if self._last_attempt == cycle or not self.stale:
            return
        if not force and cycle % _RETRY_INTERVAL:
            return
        self._last_attempt = cycle
        self.stale = not refresh(set(self.observed_names))
        if not self.observed_names.issubset(self.labels):
            self.stale = True
