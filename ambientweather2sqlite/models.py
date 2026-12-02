from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import TypedDict

type SensorValue = int | float | None
type LiveData = dict[str, SensorValue]
type ObservationValue = str | SensorValue
type Observation = Mapping[str, ObservationValue]
type LabelMap = dict[str, str]
type ColumnUnitMap = dict[str, str]
type IdentityVerifier = Callable[[str], str | None]
type AggregationField = tuple[str, str, str]
type AggregatedValue = str | int | float | None
type AggregatedRow = dict[str, AggregatedValue]
type HourlyAggregatedData = dict[str, list[AggregatedRow | None]]
type QueryParams = dict[str, list[str]]


@dataclass(frozen=True, slots=True)
class ReceiverIdentityState:
    """Identity history sampled under StationRediscovery._identity_lock.

    This tracker-state lock is separate from the per-host HTTP request gate.
    """

    expected_mac: str | None
    conflict_active: bool
    conflict_generation: int


type IdentityStateReader = Callable[[], ReceiverIdentityState]


@dataclass(frozen=True, slots=True)
class MqttConfig:
    host: str
    topic: str
    port: int = 1883
    username: str | None = None
    password: str | None = None
    client_id: str = "aw2sqlite"
    tls: bool = False
    discovery: bool = False
    discovery_prefix: str = "homeassistant"


@dataclass(frozen=True, slots=True)
class AlertConfig:
    webhook_url: str
    failure_threshold: int = 3
    timeout_seconds: float = 5.0


@dataclass(frozen=True, slots=True)
class RediscoveryConfig:
    enabled: bool = True
    failure_threshold: int = 2


@dataclass(frozen=True, slots=True)
class RecoveryConfig:
    enabled: bool = True
    stale_seconds: int = 300
    check_interval_seconds: int = 60
    recovery_observations: int = 3


@dataclass(frozen=True, slots=True)
class AppConfig:
    live_data_url: str
    database_path: str
    port: int | None = None
    log_format: str = "text"
    host: str = "localhost"
    auth_token: str | None = None
    mqtt: MqttConfig | None = None
    alerts: AlertConfig | None = None
    rediscovery: RediscoveryConfig = RediscoveryConfig()
    recovery: RecoveryConfig = RecoveryConfig()


class LiveDataMetadata(TypedDict):
    labels: LabelMap


class LiveDataPayload(TypedDict):
    data: LiveData
    metadata: LiveDataMetadata


class DailyAggregatedPayload(TypedDict):
    data: list[AggregatedRow]


class HourlyAggregatedPayload(TypedDict):
    data: HourlyAggregatedData


class RangeAggregatedPayload(TypedDict):
    data: AggregatedRow


class ErrorPayload(TypedDict):
    error: str


class HealthPayload(TypedDict):
    status: str
    last_observation_ts: str | None
    age_seconds: float | None
    row_count: int


class DbMetrics(TypedDict):
    row_count: int
    db_file_size_bytes: int
    earliest_ts: str | None
    latest_ts: str | None
    column_count: int


class ObservationGap(TypedDict):
    """A span without observations; `end` is None when the gap is ongoing."""

    start: str
    end: str | None
    duration_seconds: float


type JsonResponse = (
    LiveDataPayload
    | DailyAggregatedPayload
    | HourlyAggregatedPayload
    | RangeAggregatedPayload
    | ErrorPayload
    | HealthPayload
    | DbMetrics
)


def build_live_data_payload(data: LiveData, labels: LabelMap) -> LiveDataPayload:
    return {
        "data": data,
        "metadata": {
            "labels": labels,
        },
    }


def build_daily_aggregated_payload(
    data: list[AggregatedRow],
) -> DailyAggregatedPayload:
    return {"data": data}


def build_hourly_aggregated_payload(
    data: HourlyAggregatedData,
) -> HourlyAggregatedPayload:
    return {"data": data}


def build_range_aggregated_payload(
    data: AggregatedRow,
) -> RangeAggregatedPayload:
    return {"data": data}


def build_error_payload(message: str) -> ErrorPayload:
    return {"error": message}
