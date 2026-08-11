"""PIPE / RCA / HEAL 공용 데이터 모델. dataclass만 사용."""
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum


def utc_now_str() -> str:
    """ClickHouse DateTime64(3) 포맷 UTC 문자열."""
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%d %H:%M:%S.") + f"{now.microsecond // 1000:03d}"


def to_clickhouse_ts(unix_ts: float) -> str:
    dt = datetime.fromtimestamp(unix_ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


@dataclass
class GpuMetricRecord:
    """observability.gpu_metrics 한 행."""
    event_time: str  # DateTime64(3)
    node_id: str
    gpu_id: str
    metric_name: str
    value: float

    def to_ch_dict(self) -> dict:
        return asdict(self)

    @staticmethod
    def from_raw(data: dict) -> "GpuMetricRecord":
        from src.config import ALLOWED_METRIC_NAMES

        required = ("timestamp", "node_id", "gpu_id", "metric_name", "value")
        missing = [f for f in required if f not in data]
        if missing:
            raise ValueError(f"missing required field(s): {', '.join(missing)}")

        metric_name = str(data["metric_name"])
        if metric_name not in ALLOWED_METRIC_NAMES:
            raise ValueError(f"metric_name not allowed: {metric_name!r}")

        try:
            value = float(data["value"])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"value is not numeric: {data['value']}") from exc

        try:
            event_time = to_clickhouse_ts(float(data["timestamp"]))
        except (TypeError, ValueError, OSError, OverflowError) as exc:
            raise ValueError(f"invalid timestamp: {data['timestamp']}") from exc

        return GpuMetricRecord(
            event_time=event_time,
            node_id=str(data["node_id"]),
            gpu_id=str(data["gpu_id"]),
            metric_name=metric_name,
            value=value,
        )


@dataclass
class AnomalyEventRecord:
    """Alertmanager 웹훅 alert 1건. observability.anomaly_events 스키마."""
    event_time: str  # firing이면 startsAt, resolved면 endsAt
    received_at: str
    status: str  # firing | resolved
    alertname: str
    severity: str
    fingerprint: str
    starts_at: str
    ends_at: str | None
    labels: dict
    annotations: dict
    raw_payload: str  # 원본 JSON, 재처리용

    def to_ch_dict(self) -> dict:
        # labels/annotations는 Map(String, String). JSONEachRow가 dict를 그대로 받음.
        return asdict(self)


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class AnomalyType(str, Enum):
    GPU_TEMP_HIGH = "RULE-GPU-TEMP-HIGH"
    GPU_MEM_LEAK = "RULE-GPU-MEM-LEAK"
    GPU_STALL = "RULE-GPU-STALL"
    POD_OOM = "RULE-POD-OOM"
    ALERT_FIRING = "ALERT-FIRING"
    UNKNOWN = "UNKNOWN"


@dataclass
class AnomalyContext:
    """RCA 결과 1건. 할당 모듈로 그대로 POST되는 계약이기도 함."""
    anomaly_id: str
    detected_at: str
    anomaly_type: AnomalyType
    severity: Severity
    node_id: str
    gpu_id: str | None
    confidence: float  # 규칙 기반이라 1차년도엔 항상 1.0
    rule_id: str
    description: str
    evidence: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        d = asdict(self)
        d["anomaly_type"] = self.anomaly_type.value
        d["severity"] = self.severity.value
        return d


class HealActionType(str, Enum):
    POD_RESTART = "pod_restart"
    NODE_CORDON = "node_cordon"
    ALERT_NOTIFY = "alert_notify"
    NO_ACTION = "no_action"


class HealStatus(str, Enum):
    PENDING = "pending"
    EXECUTING = "executing"
    SUCCESS = "success"
    FAILED = "failed"
    ROLLED_BACK = "rolled_back"


@dataclass
class HealAction:
    action_id: str
    action_type: HealActionType
    anomaly_context: AnomalyContext
    namespace: str = "default"
    target_pod: str | None = None
    target_node: str | None = None
    status: HealStatus = HealStatus.PENDING
    result: dict = field(default_factory=dict)
    created_at: str = field(default_factory=utc_now_str)
    executed_at: str | None = None
    verified_at: str | None = None
