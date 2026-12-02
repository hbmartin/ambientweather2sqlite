from __future__ import annotations

import re
from enum import StrEnum
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from .models import ColumnUnitMap, LabelMap


class Units(StrEnum):
    WIND = "Wind"
    RAINFALL = "Rainfall"
    PRESSURE = "Pressure"
    TEMPERATURE = "Temperature"
    SOLAR_RADIATION = "Solar Radiation"
    PM2_5 = "PM2.5"
    HUMIDITY = "Humidity"
    WIND_DIRECTION = "Wind Direction"


LABEL_TO_UNIT: dict[str, Units] = {
    "gust": Units.WIND,
    "rain": Units.RAINFALL,
    "press": Units.PRESSURE,
    "temp": Units.TEMPERATURE,
    "solar": Units.SOLAR_RADIATION,
    "pm2.5": Units.PM2_5,
    "humi": Units.HUMIDITY,
    "winddir": Units.WIND_DIRECTION,
    "wind": Units.WIND,  # this line must be below winddir
}

_RAIN_RATE_LABEL = re.compile(r"\b(?:rain|rainfall)[\s_-]*rate\b", re.IGNORECASE)
_RAIN_UNIT_TO_RATE_UNIT: dict[str, str] = {"in": "in/hr", "mm": "mm/hr"}
_PARTICLE_SUFFIX = r"(?:in(?:door)?|out(?:door)?)?(?=$|[\W_])"
_PM25_LABEL = re.compile(
    rf"(?:^|[\W_])pm[\s_-]*(?:2\.5|25){_PARTICLE_SUFFIX}", re.IGNORECASE
)
_OTHER_CONCENTRATION = re.compile(
    rf"(?:^|[\W_])(?:pm[\s_-]*10{_PARTICLE_SUFFIX}|"
    r"(?:hcho|tvoc|formaldehyde|volatile[\s_-]+organic[\s_-]+compounds?)(?=$|[\W_]))",
    re.IGNORECASE,
)
_INDEX_OR_RATIO = re.compile(
    r"aqi|air[\s_-]+quality[\s_-]+index|pp[mb](?=$|[\W_])", re.IGNORECASE
)
_MASS_UNIT_TO_HA_UNIT: dict[str, str] = {
    alias.casefold(): ha_unit
    for ha_unit, aliases in (
        (
            "μg/m³",
            (
                "microgram / meter ** 3",
                *(
                    f"{prefix}g{suffix}"
                    for prefix in ("u", "μ", "µ")
                    for suffix in ("/m3", "/m³", "/m^3", " / m3")
                ),
            ),
        ),
        (
            "mg/m³",
            ("milligram / meter ** 3", "mg/m3", "mg/m³", "mg/m^3", "mg / m3"),
        ),
    )
    for alias in aliases
}

type _FieldCategory = Units | Literal["concentration", "index_or_ratio"] | None

# https://github.com/hgrecco/pint/blob/master/pint/default_en.txt
AW_UNIT_TO_PINT_UNIT: dict[str, str] = {
    "m/s": "mps",
    "km/h": "kph",
    "ft/s": "fps",
    "mph": "mph",
    "knot": "knot",
    "mm": "millimeter",
    "in": "inch",
    "in/hr": "inch / hour",
    "mm/hr": "millimeter / hour",
    "hpa": "1e2 * pascal",
    "inhg": "inch_Hg",
    "mmhg": "millimeter_Hg",
    "degC": "celsius",
    "degF": "fahrenheit",
    "lux": "lux",
    "w/m2": "watt / meter ** 2",
    "fc": "lumen / foot ** 2",
    "ug/m3": "microgram / meter ** 3",
    "%": "percent",
    "°": "angular_degree",
}

_AW_UNIT_BY_LOWERCASE: dict[str, str] = {
    aw_unit.lower(): aw_unit for aw_unit in AW_UNIT_TO_PINT_UNIT
}


# Pint unit names back to the station's raw unit strings (values are unique).
PINT_UNIT_TO_AW_UNIT: dict[str, str] = {
    pint_unit: aw_unit for aw_unit, pint_unit in AW_UNIT_TO_PINT_UNIT.items()
}


def _field_category(label: str, column: str = "") -> _FieldCategory:
    """Resolve measurement semantics before interpreting concentration units."""
    texts = (label, column)
    if any(_INDEX_OR_RATIO.search(text) for text in texts):
        return "index_or_ratio"
    if any(_PM25_LABEL.search(text) for text in texts):
        return Units.PM2_5
    if any(_OTHER_CONCENTRATION.search(text) for text in texts):
        return "concentration"
    for text in texts:
        for substring, unit in LABEL_TO_UNIT.items():
            if unit != Units.PM2_5 and substring.lower() in text.lower():
                return unit
    return None


def match_label_unit(label: str, *, column: str = "") -> Units | None:
    """Match supported categories with optional column context and index vetoes.

    LABEL_TO_UNIT is ordered so that "winddir" matches before "wind".
    """
    category = _field_category(label, column)
    return category if isinstance(category, Units) else None


def is_pm25_measurement(label: str) -> bool:
    """Recognize PM2.5 variants and location suffixes, excluding indices/ratios."""
    return _field_category(label) == Units.PM2_5


def mass_concentration_unit(unit: str) -> str | None:
    """Recognize finite mass aliases without rewriting stored unit strings."""
    return _MASS_UNIT_TO_HA_UNIT.get(unit.strip().casefold())


def filter_pm25_units(labels: LabelMap, units: ColumnUnitMap) -> ColumnUnitMap:
    """Suppress legacy mass units only on clearly incompatible measurements.

    Unknown fields and other concentrations retain their original unit strings.
    """
    return {
        name: unit
        for name, unit in units.items()
        if mass_concentration_unit(unit) is None
        or _field_category(labels.get(name, name), name)
        in (None, "concentration", Units.PM2_5)
    }


def is_rain_rate(column: str, label: str) -> bool:
    """Distinguish the ObserverIP rate field from accumulated hourly rain."""
    return column == "rainofhourly" or _RAIN_RATE_LABEL.search(label) is not None


def units_for_columns(
    labels: LabelMap,
    units: dict[Units, str],
) -> tuple[LabelMap, ColumnUnitMap]:
    column_to_unit: ColumnUnitMap = {}
    labels_with_units: LabelMap = {}
    for column, label in labels.items():
        labels_with_units[column] = label
        category = _field_category(label, column)
        rate = category != "index_or_ratio" and is_rain_rate(column, label)
        unit = Units.RAINFALL if rate else category
        if not isinstance(unit, Units):
            continue
        if (raw_unit := units.get(unit)) is None:
            continue
        raw_unit = _AW_UNIT_BY_LOWERCASE.get(raw_unit.lower(), raw_unit)
        if rate:
            raw_unit = _RAIN_UNIT_TO_RATE_UNIT.get(raw_unit, raw_unit)
        column_to_unit[column] = AW_UNIT_TO_PINT_UNIT.get(raw_unit, raw_unit)
        labels_with_units[column] = f"{label} ({raw_unit})"

    return labels_with_units, column_to_unit
