from __future__ import annotations

import re
from enum import StrEnum
from typing import TYPE_CHECKING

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
_PM25_LABEL = re.compile(r"(?:^|[\W_])pm(?:2\.5|25)(?=$|[\W_])", re.IGNORECASE)
_PM25_MASS_UNITS = frozenset(
    {
        "microgram / meter ** 3",
        "ug/m3",
        "\u03bcg/m³",
        "\u00b5g/m³",
        "milligram / meter ** 3",
        "mg/m3",
        "mg/m³",
    }
)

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


def match_label_unit(label: str) -> Units | None:
    """Match categories in precedence order, using bounded PM2.5 tokens.

    LABEL_TO_UNIT is ordered so that "winddir" matches before "wind".
    """
    normalized_label = label.lower()
    for substr, unit in LABEL_TO_UNIT.items():
        matches = (
            is_pm25_measurement(label)
            if unit == Units.PM2_5
            else substr.lower() in normalized_label
        )
        if matches:
            return unit
    return None


def is_pm25_measurement(label: str) -> bool:
    """Recognize PM2.5/PM25 measurements, including separator-delimited suffixes."""
    return _PM25_LABEL.search(label) is not None


def filter_pm25_units(labels: LabelMap, units: ColumnUnitMap) -> ColumnUnitMap:
    """Suppress known PM mass units outside the supported measurement category.

    Normalize only for recognition; retained unit strings remain unchanged.
    """
    return {
        name: unit
        for name, unit in units.items()
        if unit.strip().casefold() not in _PM25_MASS_UNITS
        or is_pm25_measurement(name)
        or is_pm25_measurement(labels.get(name, name))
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
        rate = is_rain_rate(column, label)
        if (unit := Units.RAINFALL if rate else match_label_unit(label)) is None:
            continue
        if (raw_unit := units.get(unit)) is None:
            continue
        raw_unit = _AW_UNIT_BY_LOWERCASE.get(raw_unit.lower(), raw_unit)
        if rate:
            raw_unit = _RAIN_UNIT_TO_RATE_UNIT.get(raw_unit, raw_unit)
        column_to_unit[column] = AW_UNIT_TO_PINT_UNIT.get(raw_unit, raw_unit)
        labels_with_units[column] = f"{label} ({raw_unit})"

    return labels_with_units, column_to_unit
