import math
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum


def utc_now_str() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%d %H:%M:%S.") + f"{now.microsecond // 1000:03d}"


def to_clickhouse_ts(unix_ts: float) -> str:
    dt = datetime.fromtimestamp(unix_ts, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def from_clickhouse_ts(value: str) -> float:
    dt = datetime.strptime(value, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc)
    return dt.timestamp()


@dataclass
class GpuMetricRecord:
    event_time: str
    node_id: str
    gpu_id: str
    metric_name: str
    value: float
    pod: str = ""
    namespace: str = ""

    def to_ch_dict(self) -> dict:
        row = asdict(self)
        del row["pod"], row["namespace"]
        return row

    @staticmethod
    def from_raw(data: dict) -> "GpuMetricRecord":
        from src.config import ALLOWED_METRIC_NAMES

        if not isinstance(data, dict):
            raise ValueError("metric must be a JSON object")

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
        if not math.isfinite(value):
            raise ValueError(f"value must be finite: {data['value']}")

        try:
            event_time = to_clickhouse_ts(float(data["timestamp"]))
        except (TypeError, ValueError, OSError, OverflowError) as exc:
            raise ValueError(f"invalid timestamp: {data['timestamp']}") from exc

        node_id = str(data["node_id"]).strip()
        gpu_id = str(data["gpu_id"]).strip()
        if not node_id or not gpu_id:
            raise ValueError("node_id and gpu_id must be non-empty")

        return GpuMetricRecord(
            event_time=event_time,
            node_id=node_id,
            gpu_id=gpu_id,
            metric_name=metric_name,
            value=value,
            pod=str(data.get("pod") or ""),
            namespace=str(data.get("namespace") or ""),
        )


@dataclass
class AnomalyEventRecord:
    event_time: str
    received_at: str
    status: str
    alertname: str
    severity: str
    fingerprint: str
    starts_at: str
    ends_at: str | None
    labels: dict
    annotations: dict
    raw_payload: str

    def to_ch_dict(self) -> dict:
        return asdict(self)


class Severity(str, Enum):
    INFO = "info"
    WARNING = "warning"
    CRITICAL = "critical"


class AnomalyType(str, Enum):
    GPU_TEMP_HIGH = "RULE-GPU-TEMP-HIGH"
    GPU_MEM_LEAK = "RULE-GPU-MEM-LEAK"
    GPU_STALL = "RULE-GPU-STALL"
    GPU_VRAM_OOM_RISK = "RULE-GPU-VRAM-OOM-RISK"
    GPU_THROTTLE = "RULE-GPU-THROTTLE"
    GPU_PCIE_REPLAY = "RULE-GPU-PCIE-REPLAY"
    GPU_POWER_SENSOR = "RULE-GPU-POWER-SENSOR"
    GPU_XID_FATAL = "RULE-GPU-XID-FATAL"
    GPU_XID_WARNING = "RULE-GPU-XID-WARNING"
    GPU_ROW_REMAP = "RULE-GPU-ROW-REMAP"
    GPU_DRIVER_RECOVERY = "RULE-GPU-DRIVER-RECOVERY"
    POD_OOM = "RULE-POD-OOM"
    GPU_METRIC_BLACKOUT = "RULE-GPU-METRIC-BLACKOUT"
    PIPE_INTEGRITY = "RULE-PIPE-INTEGRITY"
    ALERT_GPU_XID_CRITICAL = "ALERT-GPU-XID-CRITICAL"
    ALERT_GPU_XID_WARNING = "ALERT-GPU-XID-WARNING"
    ALERT_GPU_PCIE_REPLAY = "ALERT-GPU-PCIE-REPLAY"
    ALERT_GPU_POWER_SENSOR = "ALERT-GPU-POWER-SENSOR"
    ALERT_GPU_LOW_UTIL = "ALERT-GPU-LOW-UTIL"
    ALERT_GPU_VRAM_OOM_RISK = "ALERT-GPU-VRAM-OOM-RISK"
    ALERT_GPU_MEMCOPY_HIGH = "ALERT-GPU-MEMCOPY-HIGH"
    ALERT_SYNTHETIC_GPU_VRAM_OOM_RISK = "ALERT-SYNTHETIC-GPU-VRAM-OOM-RISK"
    ALERT_SYNTHETIC_GPU_MEMCOPY_HIGH = "ALERT-SYNTHETIC-GPU-MEMCOPY-HIGH"
    POD_CRASHLOOP = "RULE-POD-CRASHLOOP"
    POD_NOT_HEALTHY = "RULE-POD-NOT-HEALTHY"
    POD_EVICTED = "RULE-POD-EVICTED"
    NODE_NOT_READY = "RULE-NODE-NOT-READY"
    NODE_PRESSURE = "RULE-NODE-PRESSURE"
    KUBELET_DOWN = "RULE-KUBELET-DOWN"
    JOB_FAILED = "RULE-JOB-FAILED"
    JOB_NOT_STARTING = "RULE-JOB-NOT-STARTING"
    JOB_SLOW = "RULE-JOB-SLOW-COMPLETION"
    ROLLOUT_STUCK = "RULE-ROLLOUT-STUCK"
    REPLICAS_MISMATCH = "RULE-REPLICAS-MISMATCH"
    GENERATION_MISMATCH = "RULE-GENERATION-MISMATCH"
    DAEMONSET_MISSCHEDULED = "RULE-DAEMONSET-MISSCHEDULED"
    PV_ERROR = "RULE-PV-ERROR"
    PVC_PENDING = "RULE-PVC-PENDING"
    VOLUME_FULL = "RULE-VOLUME-FULL"
    QUOTA_EXCEEDED = "RULE-QUOTA-EXCEEDED"
    QUOTA_FULL = "RULE-QUOTA-FULL"
    HPA_SCALE_INABILITY = "RULE-HPA-SCALE-INABILITY"
    K8S_API_ABSENT = "RULE-K8S-API-ABSENT"
    K8S_API_ERRORS = "RULE-K8S-API-ERRORS"
    K8S_API_LATENCY = "RULE-K8S-API-LATENCY"
    HOST_CPU_HIGH = "RULE-HOST-CPU-HIGH"
    HOST_OOM = "RULE-HOST-OOM"
    HOST_DISK_FULL = "RULE-HOST-DISK-FULL"
    NET_ERRORS = "RULE-NET-ERRORS"
    NET_BOND_DEGRADED = "RULE-NET-BOND-DEGRADED"
    HW_EVENT = "RULE-HW-EVENT"
    COLLECTOR_DOWN = "RULE-COLLECTOR-DOWN"
    HOST_UNDERUTILIZED = "RULE-HOST-UNDERUTILIZED"
    HOST_DISK_IO = "RULE-HOST-DISK-IO"
    KUBELET_CERT_RENEWAL = "RULE-KUBELET-CERT-RENEWAL"
    KUBELET_PLEG_SLOW = "RULE-KUBELET-PLEG-SLOW"
    CPU_THROTTLING = "RULE-CPU-THROTTLING"
    ALERT_FIRING = "ALERT-FIRING"
    UNKNOWN = "UNKNOWN"


@dataclass
class AnomalyContext:
    anomaly_id: str
    detected_at: str
    anomaly_type: AnomalyType
    severity: Severity
    node_id: str
    gpu_id: str | None
    confidence: float
    rule_id: str
    description: str
    evidence: dict = field(default_factory=dict)
    status: str = "firing"
    episode_id: str | None = None
    taxonomy: str = ""
    model_version: str = "rule-v1"
    source_path: str = "metric"
    operator_label: str | None = None

    def to_dict(self) -> dict:
        d = asdict(self)
        d["anomaly_type"] = self.anomaly_type.value
        d["severity"] = self.severity.value
        return d

    @staticmethod
    def from_dict(data: dict) -> "AnomalyContext":
        try:
            anomaly_type = AnomalyType(str(data.get("anomaly_type", "")))
        except ValueError:
            anomaly_type = AnomalyType.UNKNOWN
        try:
            severity = Severity(str(data.get("severity", "")).lower())
        except ValueError:
            severity = Severity.WARNING
        gpu_id = data.get("gpu_id")
        episode_id = data.get("episode_id")
        label = data.get("operator_label")
        return AnomalyContext(
            anomaly_id=str(data["anomaly_id"]),
            detected_at=str(data.get("detected_at") or utc_now_str()),
            anomaly_type=anomaly_type,
            severity=severity,
            node_id=str(data.get("node_id", "unknown")),
            gpu_id=None if gpu_id is None else str(gpu_id),
            confidence=float(data.get("confidence", 1.0)),
            rule_id=str(data.get("rule_id", anomaly_type.value)),
            description=str(data.get("description", "")),
            evidence=dict(data.get("evidence") or {}),
            status=str(data.get("status") or "firing"),
            episode_id=None if episode_id is None else str(episode_id),
            taxonomy=str(data.get("taxonomy") or ""),
            model_version=str(data.get("model_version") or "rule-v1"),
            source_path=str(data.get("source_path") or "metric"),
            operator_label=None if label is None else str(label),
        )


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
