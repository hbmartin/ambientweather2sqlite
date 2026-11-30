"""Coordinate immediate invalidation and periodic metadata refresh attempts."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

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
    _last_attempt: int = field(default=-1, init=False)

    def observe(self, data: LiveData) -> None:
        """Validate freshness against the latest accepted receiver page."""
        self.observed_names = {name for name in data if name.casefold() != "ts"}
        if not self.observed_names.issubset(self.labels):
            self.stale = True

    def relocate(self, *, verified: bool) -> None:
        """Keep the last snapshot only when the existing identity matched."""
        if not verified:
            self.labels.clear()
            self.units.clear()
            self.observed_names.clear()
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
