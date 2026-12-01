"""Runtime metadata and request-scoped identity evidence for individual fields."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from .awparser import is_measurement_name
from .units_mapping import PINT_UNIT_TO_AW_UNIT, filter_pm25_units

if TYPE_CHECKING:
    from .models import ColumnUnitMap, LabelMap


@dataclass(slots=True)
class MetadataSnapshot:
    raw_labels: LabelMap = field(default_factory=dict)
    units: ColumnUnitMap = field(default_factory=dict)
    sensor_names: set[str] = field(default_factory=set)
    label_macs: dict[str, str] = field(default_factory=dict)
    unit_macs: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_display(cls, labels: LabelMap, units: ColumnUnitMap) -> MetadataSnapshot:
        """Import an existing display without claiming evidence for its source."""
        raw_labels = dict(labels)
        for name, unit in units.items():
            suffix = f" ({PINT_UNIT_TO_AW_UNIT.get(unit, unit)})"
            if name in raw_labels:
                raw_labels[name] = raw_labels[name].removesuffix(suffix)
        return cls(raw_labels, dict(units), set(labels) | set(units))

    def display_labels(self) -> LabelMap:
        """Render known labels or raw names with their current unit suffixes."""
        labels: LabelMap = {}
        for name in sorted(self.sensor_names | self.raw_labels.keys()):
            label = self.raw_labels.get(name, name)
            if (unit := self.units.get(name)) is not None:
                label += f" ({PINT_UNIT_TO_AW_UNIT.get(unit, unit)})"
            labels[name] = label
        return labels

    def merged(self, update: MetadataSnapshot) -> MetadataSnapshot:
        """Merge supplied fields and preserve omitted fields and their evidence.

        Verified updates replace evidence. Unverified values retain existing
        evidence only when unchanged; changed values lose their old evidence.
        """
        result = MetadataSnapshot(
            self.raw_labels | update.raw_labels,
            self.units | update.units,
            self.sensor_names | update.sensor_names,
            dict(self.label_macs),
            dict(self.unit_macs),
        )
        for values, previous, evidence, incoming in (
            (update.raw_labels, self.raw_labels, result.label_macs, update.label_macs),
            (update.units, self.units, result.unit_macs, update.unit_macs),
        ):
            for name, value in values.items():
                if name in incoming:
                    evidence[name] = incoming[name]
                elif previous.get(name) != value:
                    evidence.pop(name, None)
        result._filter_runtime_fields()
        return result

    def _filter_runtime_fields(self) -> None:
        """Exclude nonmeasurements and invalid inferred PM units from runtime use."""
        for values in (self.raw_labels, self.units):
            for name in list(values):
                if not is_measurement_name(name):
                    del values[name]
        self.sensor_names = {
            name for name in self.sensor_names if is_measurement_name(name)
        }
        self.units = filter_pm25_units(self.raw_labels, self.units)
        for values, evidence in (
            (self.raw_labels, self.label_macs),
            (self.units, self.unit_macs),
        ):
            for name in list(evidence):
                if name not in values:
                    del evidence[name]

    def retain_verified(self, mac: str | None) -> None:
        """Discard fields whose acquisition was not verified against this MAC."""
        for values, evidence in (
            (self.raw_labels, self.label_macs),
            (self.units, self.unit_macs),
        ):
            for name in list(values):
                if mac is None or evidence.get(name) != mac:
                    del values[name]
                    evidence.pop(name, None)
