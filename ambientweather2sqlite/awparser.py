from __future__ import annotations

from html.parser import HTMLParser
from typing import TYPE_CHECKING, override

from .units_mapping import Units

if TYPE_CHECKING:
    from .models import LabelMap, LiveData


def is_measurement_name(name: str) -> bool:
    """Use the collector's name policy for numeric sensor fields."""
    return not any(part in name for part in ("Time", "Batt", "ID"))


class DisabledInputParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.filtered_values: LiveData = {}
        # The station's own reported observation time, captured separately so it
        # can flag stale/unchanged pages without polluting the numeric sensors.
        self.station_time: str | None = None

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag != "input":
            return
        # Convert attrs list to dict for easier access
        attr_dict = dict(attrs)
        # Check if input is disabled (disabled attribute present)
        if "disabled" not in attr_dict:
            return
        name = attr_dict.get("name")
        value = attr_dict.get("value")
        if name and value is not None:
            self._record_disabled_input(name, value)

    def _record_disabled_input(self, name: str, value: str) -> None:
        """Route a disabled input to the sensor map or the station-time slot."""
        # The station's own reported time (e.g. `CurrTime` = "14:47 9/21/2021")
        # is kept out of the numeric sensors but captured once for stale-page
        # detection; battery-status and sensor-ID fields are discarded outright.
        if "Time" in name:
            if value and self.station_time is None:
                self.station_time = value
            return
        if not is_measurement_name(name):
            return
        try:
            self.filtered_values[name] = float(value)
        except (ValueError,):  # noqa: B013
            self.filtered_values[name] = None


def extract_values(html_content: str) -> LiveData:
    """Extracts values from disabled input fields in HTML content.

    Args:
        html_content (str): The HTML content as a string.

    Returns:
        dict: A dictionary where keys are the 'name' attributes of the input fields
              and values are their 'value' attributes, filtered as described.

    """
    parser = DisabledInputParser()
    parser.feed(html_content)
    return parser.filtered_values


def extract_station_time(html_content: str) -> str | None:
    """Return the station's own reported observation time, if the page has one.

    The livedata page exposes a disabled `Time`-named input (e.g. `CurrTime`
    holding "14:47 9/21/2021"). It carries no timezone or seconds, so it is not
    a reliable absolute instant, but it advances only when the console refreshes
    its reading - a dependable signal for detecting a stale/unchanged page.

    Args:
        html_content (str): The HTML content as a string.

    Returns:
        str | None: The raw station time string, or None when the page has no
        `Time`-named field.

    """
    parser = DisabledInputParser()
    parser.feed(html_content)
    return parser.station_time


class LabeledInputParser(HTMLParser):
    """A custom HTML parser to extract input names and their corresponding
    labels from the livedata.htm file.
    """

    def __init__(self) -> None:
        super().__init__()
        self.in_td = False
        self.is_label_cell = False
        self.row_cell_count = 0
        self.current_label = ""
        self.current_row_inputs: list[str] = []
        self.data_dict: LabelMap = {}

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        # Reset row-specific state when a new table row starts
        if tag == "tr":
            self.row_cell_count = 0
            self.current_label = ""
            self.current_row_inputs = []

        # Track when we enter a table data cell
        elif tag == "td":
            self.in_td = True
            self.row_cell_count += 1
            # The first cell in a row with 2 cells is the label
            if self.row_cell_count == 1:
                self.is_label_cell = True

        # If we find an input tag, extract its name
        elif tag == "input" and not self.is_label_cell:
            attrs_dict = dict(attrs)
            if input_name := attrs_dict.get("name"):
                self.current_row_inputs.append(input_name)

    @override
    def handle_data(self, data: str) -> None:
        # If we are inside the first td of a row, capture the text as a label
        if self.in_td and self.is_label_cell:
            self.current_label += data.strip()

    @override
    def handle_endtag(self, tag: str) -> None:
        if tag == "td":
            self.in_td = False
            # Once we leave the first cell, the next ones are not labels
            if self.row_cell_count == 1:
                self.is_label_cell = False

        # At the end of a row, process the collected data
        elif tag == "tr":
            if self.current_label and self.current_row_inputs:
                for input_name in self.current_row_inputs:
                    self.data_dict[input_name] = self.current_label


def extract_labels(html_content: str) -> LabelMap:
    """Parses the HTML content from livedata.htm to extract input names
    and their corresponding labels using Python's html.parser.

    Args:
        html_content (str): The HTML content of the file.

    Returns:
        dict: A dictionary mapping input names to the text of the
              preceding <td> element.

    """
    parser = LabeledInputParser()
    parser.feed(html_content)
    return parser.data_dict


class UnitsHTMLParser(HTMLParser):
    """A parser to extract selected weather station units from an HTML file.

    This parser identifies sections for each unit type as defined in the Units
    enum, finds the corresponding <select> element, and extracts the text from
    the <option> tag that has the 'selected' attribute.
    """

    def __init__(self, *, convert_charrefs: bool = True) -> None:
        super().__init__(convert_charrefs=convert_charrefs)
        self._all_unit_values = {member.value for member in Units}
        self._is_in_unit_label_div = False
        self._is_in_selected_option = False
        self._current_unit_label: str | None = None
        self.extracted_units: dict[Units, str] = {}

    @override
    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        """Processes start tags to identify relevant sections and selected options."""
        attributes = dict(attrs)
        # Check if we are entering a <div> that contains a unit label.
        if tag == "div" and attributes.get("class") == "item_1":
            self._is_in_unit_label_div = True

        # Check if we have found an <option> tag that is selected.
        # This must happen after a valid unit label has been identified.
        elif (
            tag == "option"
            and self._current_unit_label is not None
            and "selected" in attributes
        ):
            self._is_in_selected_option = True

    @override
    def handle_endtag(self, tag: str) -> None:
        """Processes end tags to reset state flags."""
        if tag == "div":
            self._is_in_unit_label_div = False
        elif tag == "option":
            self._is_in_selected_option = False
        # When a <select> tag closes, we are done with the current unit.
        elif tag == "select" and self._current_unit_label:
            self._current_unit_label = None

    @override
    def handle_data(self, data: str) -> None:
        """Processes the text content within tags to extract labels and values."""
        # If inside a unit label div, check if the text corresponds to a
        # unit type we are interested in.
        if self._is_in_unit_label_div and data.strip() in self._all_unit_values:
            self._current_unit_label = data.strip()

        # If we are inside a selected option for a tracked unit, extract its text.
        elif (
            self._is_in_selected_option
            and self._current_unit_label
            and (unit_value := data.strip())
        ):
            # Map the found label (e.g., "Solar Radiation") to the Enum member
            unit_enum_member = next(
                (
                    member
                    for member in Units
                    if member.value == self._current_unit_label
                ),
                None,
            )
            if unit_enum_member:
                self.extracted_units[unit_enum_member] = unit_value
            # Reset the flag to ensure we only capture one value.
            self._is_in_selected_option = False


def extract_units(html_content: str) -> dict[Units, str]:
    """Parses the HTML content from station.htm to extract selected units.

    Args:
        html_content (str): The HTML content of the file.

    Returns:
        dict: A dictionary mapping Units enum members to the text of the
              selected option.

    """
    parser = UnitsHTMLParser()
    parser.feed(html_content)
    found_units = parser.extracted_units
    if Units.HUMIDITY not in found_units:
        found_units[Units.HUMIDITY] = "%"
    if Units.WIND_DIRECTION not in found_units:
        found_units[Units.WIND_DIRECTION] = "°"
    found_units.setdefault(Units.PM2_5, "ug/m3")
    return found_units
