from __future__ import annotations

import re
from dataclasses import dataclass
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
    "humi": Units.HUMIDITY,
    "wind": Units.WIND,
}

_RAIN_RATE_LABEL = re.compile(
    r"(?:^|[\W_])(?:rain|rainfall)[\s_-]*rate\d*(?=$|[\W_])", re.IGNORECASE
)
_RAIN_TOTAL_LABEL = re.compile(
    r"(?:^|[\W_])(?:event|daily|hourly|weekly|monthly|yearly|total|today|storm|"
    r"accumulat(?:ion|ed)|cumulative|since|24[\W_]*(?:h|hours?))"
    r"(?=$|[\W_]|rain)"
)
_RAIN_UNIT_TO_RATE_UNIT: dict[str, str] = {"in": "in/hr", "mm": "mm/hr"}
_TEXT_SEPARATORS = re.compile(r"[\s_-]+")
_DEVICE_WORD = re.compile(r"\b(?:sensor|probe|monitor|module)\b")
_PARENTHETICAL = re.compile(r"\([^()]*\)")
_WIND_CHILL_PHRASE = r"wind[\W_]*chill(?:[\W_]*[fc])?"
_WIND_CHILL = re.compile(rf"(?:^|[\W_]){_WIND_CHILL_PHRASE}(?=$|[\W_])")
_DIRECTION_QUALIFIER = (
    r"(?:average|avg|mean|\d+(?:\.\d+)?[\W_]*(?:sec|min|hr|s|h|m|ft)|"
    r"(?:channel|ch)[\W_]*\d+)"
)
_DIRECTION_PHRASE = r"(?:(?:wind(?:[\W_]*gust)?|gust)[\W_]*dir(?:ection)?|windir)"
_WIND_DIRECTION = re.compile(
    rf"(?:^|[\W_])(?:{_DIRECTION_QUALIFIER}[\W_]*)*{_DIRECTION_PHRASE}"
    rf"(?:[\W_]*{_DIRECTION_QUALIFIER})*(?=$|[\W_])"
)
_MEASUREMENT_WORDS: dict[str, str] = {
    "gust": r"gust(?:[\W_]*speed)?",
    "rain": r"rain(?:fall)?(?:[\W_]*rate)?",
    "press": r"press(?:ure)?",
    "temp": r"temp(?:erature)?",
    "solar": r"solar(?:[\W_]*radiation)?",
    "humi": r"humi(?:dity)?",
    "wind": r"wind(?:[\W_]*(?:speed|gust))?",
}
_DESCRIPTIVE_PHRASE = re.compile(
    rf"(?P<reading>(?:^|[\W_])(?:{_WIND_CHILL_PHRASE}|{_DIRECTION_PHRASE}|"
    rf"{'|'.join(_MEASUREMENT_WORDS.values())}|pm[\s_-]*(?:2\.5|25|10)|"
    r"tvoc|hcho|formaldehyde|volatile[\s_-]+organic[\s_-]+compounds?)"
    r"(?:\d+|[fc])?)[\W_]*(?:shield(?:ed)?|protected|compensated|corrected)(?=$|[\W_])"
)
_DIRECTION_WORD = re.compile(r"(?:^|[\W_])dir(?:ection)?(?=$|[\W_])")
_SPEED_WORD = re.compile(r"(?:^|[\W_])speed(?=$|[\W_])")
_PARTICLE_SUFFIX = r"(?:in(?:door)?|out(?:door)?)?(?=$|[\W_])"
_PM25_LABEL = re.compile(
    rf"(?:^|[\W_])pm[\s_-]*(?:2\.5|25){_PARTICLE_SUFFIX}", re.IGNORECASE
)
_OTHER_CONCENTRATION = re.compile(
    rf"(?:^|[\W_])(?:pm[\s_-]*10{_PARTICLE_SUFFIX}|"
    r"(?:hcho|tvoc|formaldehyde|volatile[\s_-]+organic[\s_-]+compounds?)(?=$|[\W_]))",
    re.IGNORECASE,
)
_AQI_SUFFIX = r"(?:\d+(?:hr|h)?)?"
_AQI_PATTERN = rf"aqi{_AQI_SUFFIX}"
_PARTICLE_PATTERN = r"pm(?:2\.5|25|10)"
_AQI_LABEL = re.compile(
    rf"(?:^|[\W_])(?:{_AQI_PATTERN}(?:{_PARTICLE_PATTERN}{_AQI_SUFFIX})?|"
    rf"{_PARTICLE_PATTERN}{_AQI_PATTERN})(?=$|[\W_])"
    r"|air[\s_-]+quality[\s_-]+index",
    re.IGNORECASE,
)
_RATIO_LABEL = re.compile(r"pp[mb](?=$|[\W_])", re.IGNORECASE)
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

type _IndexCategory = Literal["aqi", "ratio"]
type _FieldCategory = Units | Literal["concentration"] | _IndexCategory | None


@dataclass(frozen=True, slots=True)
class _Parenthetical:
    start: int
    text: str


@dataclass(frozen=True, slots=True)
class _ReadingCandidate:
    text: str
    scope: str
    rain_context: str
    notes: tuple[str, ...]
    source: Literal["reading", "prefix", "note"]
    descriptive: bool = False


@dataclass(frozen=True, slots=True)
class _ResolvedMeasurement:
    category: _FieldCategory
    rain_rate: bool = False
    descriptive: bool = False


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
_KNOWN_PHYSICAL_UNITS = frozenset(
    unit.casefold()
    for unit in (
        *AW_UNIT_TO_PINT_UNIT,
        *AW_UNIT_TO_PINT_UNIT.values(),
        "°C",
        "°F",
        "kn",
        "W/m²",
        "lx",
        "in/h",
        "mm/h",
    )
)


def _basic_physical_category(normalized_text: str) -> Units | None:
    """Match normalized text, with explicit aliases before legacy keywords."""
    if _WIND_CHILL.search(normalized_text):
        return Units.TEMPERATURE
    if _WIND_DIRECTION.search(normalized_text):
        return Units.WIND_DIRECTION
    return next(
        (
            unit
            for keyword, unit in LABEL_TO_UNIT.items()
            if keyword.casefold() in normalized_text
        ),
        None,
    )


def _without_parentheticals(normalized_text: str) -> str:
    """Mask notes and rendered units while preserving device-word offsets."""
    while (
        without := _PARENTHETICAL.sub(_blank_match, normalized_text)
    ) != normalized_text:
        normalized_text = without
    return normalized_text


def _blank_match(match: re.Match[str]) -> str:
    return " " * len(match[0])


def _retain_reading(match: re.Match[str]) -> str:
    """Preserve the sole measurement noun without changing matching offsets."""
    return match["reading"].ljust(len(match[0]))


def _reading_parts(text: str, *, other: str = "") -> tuple[str, bool]:
    """Only bounded outside evidence may suppress a descriptive reading."""
    masked = _DESCRIPTIVE_PHRASE.sub(_blank_match, text)
    if (
        _named_category(masked) is not None
        or _named_category(_DESCRIPTIVE_PHRASE.sub(_blank_match, other)) is not None
    ):
        return masked, False
    retained = _DESCRIPTIVE_PHRASE.sub(_retain_reading, text)
    return retained, retained != text


def _parenthetical_groups(text: str) -> tuple[_Parenthetical, ...]:
    """Keep independent groups separate, retaining nested qualifiers in each."""
    groups: list[_Parenthetical] = []
    depth = 0
    start = 0
    for position, char in enumerate(text):
        if char == "(":
            if depth == 0:
                start = position
            depth += 1
        elif char == ")" and depth:
            depth -= 1
            if depth == 0:
                groups.append(_Parenthetical(start, text[start + 1 : position]))
    return tuple(groups)


def _index_category(text: str) -> _IndexCategory | None:
    """Distinguish unitless indices from explicit parts-per-unit ratios."""
    if _AQI_LABEL.search(text):
        return "aqi"
    if _RATIO_LABEL.search(text):
        return "ratio"
    return None


def _concentration_category(text: str) -> Units | Literal["concentration"] | None:
    """Recognize a concentration family without inferring companion readings."""
    if _PM25_LABEL.search(text):
        return Units.PM2_5
    if _OTHER_CONCENTRATION.search(text):
        return "concentration"
    return None


def _named_category(
    normalized_text: str, *, wind_context: bool = False
) -> _FieldCategory:
    """Match bounded physical aliases and decorated forms before families."""
    if _WIND_CHILL.search(normalized_text):
        return Units.TEMPERATURE
    if _WIND_DIRECTION.search(normalized_text) or (
        wind_context and _DIRECTION_WORD.search(normalized_text)
    ):
        return Units.WIND_DIRECTION
    if wind_context and _SPEED_WORD.search(normalized_text):
        return Units.WIND
    for keyword, category in LABEL_TO_UNIT.items():
        pattern = _MEASUREMENT_WORDS.get(
            keyword.casefold(), re.escape(keyword.casefold())
        )
        if re.search(rf"(?:^|[\W_]){pattern}(?:\d+|[fc])?(?=$|[\W_])", normalized_text):
            return category
    return _concentration_category(normalized_text)


def _reading_candidates(normalized_text: str) -> tuple[_ReadingCandidate, ...]:
    """Keep each physical candidate paired with its own index/ratio scope."""
    outside = _without_parentheticals(normalized_text)
    groups = _parenthetical_groups(normalized_text)
    notes = tuple(_reading_parts(group.text, other=outside)[0] for group in groups)

    def candidate(
        text: str,
        scope: str,
        rain_context: str,
        source: Literal["reading", "prefix", "note"],
        *,
        other: str = "",
    ) -> _ReadingCandidate:
        text, descriptive = _reading_parts(text, other=other)
        return _ReadingCandidate(text, scope, rain_context, notes, source, descriptive)

    candidates: list[_ReadingCandidate] = []
    cutoff = 0
    if devices := tuple(_DEVICE_WORD.finditer(outside)):
        device = devices[-1]
        cutoff = device.end()
        scope = normalized_text[cutoff:]
        clause = outside[cutoff:]
        prefix = outside[: device.start()]
        candidates.extend(
            (
                candidate(clause, scope, clause, "reading", other=prefix),
                candidate(prefix, normalized_text, clause, "prefix", other=clause),
            )
        )
    else:
        scope = normalized_text
        candidates.append(candidate(outside, scope, outside, "reading"))
    candidates.extend(
        candidate(
            group.text,
            scope if group.start >= cutoff else group.text + " " + scope,
            outside,
            "note",
            other=outside,
        )
        for group in groups
    )
    return tuple(candidates)


def _reading_is_rain_rate(candidate: _ReadingCandidate) -> bool:
    """Use reading qualifiers before interpreting a note as a rate measurement."""
    if candidate.source == "prefix" and _RAIN_TOTAL_LABEL.search(
        candidate.rain_context
    ):
        return False
    if candidate.source != "note" and _RAIN_RATE_LABEL.search(candidate.text):
        return True
    if _RAIN_TOTAL_LABEL.search(candidate.text + " " + candidate.rain_context) or any(
        _RAIN_TOTAL_LABEL.search(note) for note in candidate.notes
    ):
        return False
    return any(
        _RAIN_RATE_LABEL.search(note) is not None and not _DEVICE_WORD.search(note)
        for note in candidate.notes
    )


def _resolve_text(
    normalized_text: str, *, wind_context: bool = False
) -> _ResolvedMeasurement:
    """Resolve text normalized by _resolve_field; preserve index evidence in notes."""
    candidates = _reading_candidates(normalized_text)
    context = wind_context or any(
        candidate.source == "prefix"
        and _named_category(candidate.text) in (Units.WIND, Units.WIND_DIRECTION)
        for candidate in candidates
    )
    for candidate in candidates:
        if (
            category := _named_category(candidate.text, wind_context=context)
        ) is not None:
            return _resolve_candidate(candidate, category)
    for candidate in candidates:
        if (category := _basic_physical_category(candidate.text)) is not None:
            return _resolve_candidate(candidate, category)
    return _ResolvedMeasurement(_index_category(normalized_text))


def _resolve_candidate(
    candidate: _ReadingCandidate, category: _FieldCategory
) -> _ResolvedMeasurement:
    index = _index_category(candidate.scope)
    selected = index or category
    return _ResolvedMeasurement(
        selected,
        selected == Units.RAINFALL and _reading_is_rain_rate(candidate),
        candidate.descriptive and index is None,
    )


def _resolve_field(label: str, column: str = "") -> _ResolvedMeasurement:
    """Normalize once and share category and rainfall subtype across consumers.

    Device-prefix indices do not veto a named companion reading. Otherwise
    label-local indices win; a column's index can disambiguate concentrations.
    """
    label, column = (
        _TEXT_SEPARATORS.sub(" ", text.casefold()) for text in (label, column)
    )
    column_reading = _resolve_text(column)
    label_reading = _resolve_text(
        label,
        wind_context=column_reading.category in (Units.WIND, Units.WIND_DIRECTION),
    )
    if label_reading.descriptive and column_reading.category is not None:
        selected = column_reading
    elif label_reading.category not in (None, "concentration", Units.PM2_5):
        selected = label_reading
    elif column_reading.category in ("aqi", "ratio") or label_reading.category is None:
        selected = column_reading
    else:
        selected = label_reading
    return _ResolvedMeasurement(
        selected.category,
        selected.category == Units.RAINFALL
        and (selected.rain_rate or column == "rainofhourly"),
    )


def _field_category(label: str, column: str = "") -> _FieldCategory:
    return _resolve_field(label, column).category


def match_label_unit(label: str, *, column: str = "") -> Units | None:
    """Match supported categories with optional column context and index vetoes.

    Explicit measurement aliases precede the legacy LABEL_TO_UNIT fallback.
    """
    category = _field_category(label, column)
    return category if isinstance(category, Units) else None


def is_pm25_measurement(label: str) -> bool:
    """Classify PM2.5 labels, excluding companion readings and indices/ratios."""
    return _field_category(label) == Units.PM2_5


def mass_concentration_unit(unit: str) -> str | None:
    """Recognize finite mass aliases without rewriting stored unit strings."""
    return _MASS_UNIT_TO_HA_UNIT.get(unit.strip().casefold())


def _unit_is_compatible(category: _FieldCategory, unit: str) -> bool:
    """Filter previously inferred units without repairing historical storage."""
    if category == "aqi":
        return False
    mass_unit = mass_concentration_unit(unit)
    if category == "ratio":
        return (
            mass_unit is None and unit.strip().casefold() not in _KNOWN_PHYSICAL_UNITS
        )
    return mass_unit is None or category in (None, "concentration", Units.PM2_5)


def filter_pm25_units(labels: LabelMap, units: ColumnUnitMap) -> ColumnUnitMap:
    """Suppress incompatible inferred units, including on indices and ratios.

    Unknown fields and other concentrations retain their original unit strings.
    """
    return {
        name: unit
        for name, unit in units.items()
        if _unit_is_compatible(_field_category(labels.get(name, name), name), unit)
    }


def is_rain_rate(column: str, label: str) -> bool:
    """Distinguish the ObserverIP rate field from accumulated hourly rain."""
    return column == "rainofhourly" or _resolve_field(label, column).rain_rate


def units_for_columns(
    labels: LabelMap,
    units: dict[Units, str],
) -> tuple[LabelMap, ColumnUnitMap]:
    column_to_unit: ColumnUnitMap = {}
    labels_with_units: LabelMap = {}
    for column, label in labels.items():
        labels_with_units[column] = label
        resolved = _resolve_field(label, column)
        category = resolved.category
        rate = resolved.rain_rate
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
