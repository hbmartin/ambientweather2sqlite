from http.client import HTTPException


class ReceiverIdentityMismatch(HTTPException):
    """A response came from a different readable receiver identity."""

    def __init__(self, url: str, expected_mac: str, observed_mac: str) -> None:
        self.url = url
        self.expected_mac = expected_mac
        self.observed_mac = observed_mac
        super().__init__(
            f"Receiver identity mismatch at {url}: expected {expected_mac}, "
            f"found {observed_mac}. If you intentionally replaced the receiver, "
            "confirm its configured URL, stop collection, run "
            "'aw2sqlite receiver reset --config PATH', then restart collection."
        )


class Aw2SqliteError(Exception):
    pass


class InvalidTimezoneError(Aw2SqliteError):
    def __init__(self, tz: str):
        super().__init__(f"Invalid timezone: {tz}")


class MissingTimezoneError(InvalidTimezoneError):
    def __init__(self):
        super().__init__("tz query parameter is required e.g. ?tz=UTC")


class InvalidPriorDaysError(Aw2SqliteError):
    def __init__(self, prior_days: str):
        super().__init__(f"prior_days must be an integer, got {prior_days}")


class InvalidFormatError(Aw2SqliteError):
    def __init__(self, field: str):
        super().__init__(
            f"Invalid aggregation field: {field}. Expected format: 'function_column'",
        )


class InvalidColumnNameError(Aw2SqliteError):
    def __init__(self, column_name: str):
        super().__init__(
            f"Invalid column name: {column_name}.",
        )


class InvalidDateError(Aw2SqliteError):
    def __init__(self, date: str):
        super().__init__(f"Invalid date: {date}. Expected a valid YYYY-MM-DD date")


class InvalidDateRangeError(Aw2SqliteError):
    def __init__(self, start_date: str, end_date: str):
        super().__init__(
            "Invalid date range: "
            f"end_date ({end_date}) must be on or after start_date ({start_date})",
        )


class MissingAggregationFieldsError(Aw2SqliteError):
    def __init__(self):
        super().__init__(
            "At least one aggregation field must be provided e.g. /daily?q=avg_outHumi",
        )


class UnexpectedEmptyDictionaryError(Aw2SqliteError):
    def __init__(self):
        super().__init__("Dictionary is unexpectedly empty")


class InvalidTimestampError(Aw2SqliteError):
    def __init__(self, timestamp: str) -> None:
        super().__init__(
            f"Invalid timestamp: {timestamp!r}. Expected an ISO 8601 date or datetime",
        )


class MigrationRequiredError(Aw2SqliteError):
    def __init__(self, current_version: int, target_version: int) -> None:
        super().__init__(
            "Database migration required "
            f"(schema version {current_version} -> {target_version}); "
            "run 'aw2sqlite migrate --check' and then 'aw2sqlite migrate'",
        )


class UnsupportedSchemaVersionError(Aw2SqliteError):
    def __init__(self, current_version: int, supported_version: int) -> None:
        super().__init__(
            f"Database schema version {current_version} is newer than the "
            f"supported version {supported_version}; upgrade ambientweather2sqlite",
        )


class NullTimestampMigrationError(Aw2SqliteError):
    def __init__(self, row_count: int, backup_path: str) -> None:
        super().__init__(
            f"Cannot require timestamps while {row_count} observation row(s) have "
            f"a NULL timestamp; repair the source database and retry. A backup was "
            f"written to {backup_path}",
        )
