import os

_MODULE_DIR = os.path.dirname(os.path.dirname(__file__))
_DATA_DIR = os.path.join(_MODULE_DIR, "data")

CLICKHOUSE_HTTP_URL = os.environ.get("CLICKHOUSE_HTTP_URL", "http://127.0.0.1:8123/")
CLICKHOUSE_GPU_TABLE = os.environ.get("CLICKHOUSE_GPU_TABLE", "observability.gpu_metrics")
CLICKHOUSE_ANOMALY_TABLE = os.environ.get("CLICKHOUSE_ANOMALY_TABLE", "observability.anomaly_events")
ANOMALY_DEDUP_ENABLED = os.environ.get("ANOMALY_DEDUP_ENABLED", "true").lower() == "true"
CLICKHOUSE_LOG_TABLE = os.environ.get("CLICKHOUSE_LOG_TABLE", "observability.gpu_logs")
XID_LOG_ENABLED = os.environ.get("XID_LOG_ENABLED", "true").lower() == "true"
XID_LOG_SOURCE = os.environ.get("XID_LOG_SOURCE", "nvidia-kernel")
XID_LOG_POLL_SECONDS = float(os.environ.get("XID_LOG_POLL_SECONDS", "15"))
CLICKHOUSE_INSERT_RETRIES = int(os.environ.get("CLICKHOUSE_INSERT_RETRIES", "3"))
CLICKHOUSE_RETRY_SLEEP_SECONDS = float(os.environ.get("CLICKHOUSE_RETRY_SLEEP_SECONDS", "1.0"))

METRIC_RECEIVER_HOST = os.environ.get("METRIC_RECEIVER_HOST", "0.0.0.0")
METRIC_RECEIVER_PORT = int(os.environ.get("METRIC_RECEIVER_PORT", "18080"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "20"))
FLUSH_INTERVAL_SECONDS = float(os.environ.get("FLUSH_INTERVAL_SECONDS", "1.0"))
MAX_BODY_BYTES = int(os.environ.get("MAX_BODY_BYTES", "1048576"))
INGEST_TOKEN = os.environ.get("INGEST_TOKEN", "")
FAILED_METRICS_PATH = os.environ.get(
    "FAILED_METRICS_PATH", os.path.join(_DATA_DIR, "failed-metrics.jsonl")
)
DLQ_MIN_FREE_RATIO = float(os.environ.get("DLQ_MIN_FREE_RATIO", "0.05"))
FAILED_METRICS_ARCHIVE_PATH = os.environ.get(
    "FAILED_METRICS_ARCHIVE_PATH", os.path.join(_DATA_DIR, "failed-metrics.archive.jsonl")
)

WEBHOOK_RECEIVER_HOST = os.environ.get("WEBHOOK_RECEIVER_HOST", "0.0.0.0")
WEBHOOK_RECEIVER_PORT = int(os.environ.get("WEBHOOK_RECEIVER_PORT", "18081"))
FAILED_ALERTS_PATH = os.environ.get(
    "FAILED_ALERTS_PATH", os.path.join(_DATA_DIR, "failed-alerts.jsonl")
)
FAILED_ALERTS_ARCHIVE_PATH = os.environ.get(
    "FAILED_ALERTS_ARCHIVE_PATH", os.path.join(_DATA_DIR, "failed-alerts.archive.jsonl")
)

PROMETHEUS_FEDERATE_URL = os.environ.get("PROMETHEUS_FEDERATE_URL", "http://127.0.0.1:9090/federate")
FEDERATE_JOB = os.environ.get("FEDERATE_JOB", "dcgm-exporter")
DATA_NODE_URL = os.environ.get("DATA_NODE_URL", "http://172.31.45.33:18080/metrics")
FORWARD_INTERVAL_SECONDS = float(os.environ.get("FORWARD_INTERVAL_SECONDS", "10.0"))
FORWARDER_DEFAULT_NODE_ID = os.environ.get("FORWARDER_DEFAULT_NODE_ID", "gpu-worker-01")
FORWARDER_FORCE_NODE_ID = os.environ.get("FORWARDER_FORCE_NODE_ID", "")
FORWARD_BATCH_SIZE = int(os.environ.get("FORWARD_BATCH_SIZE", "50"))
DCGM_METRIC_MAP = {
    "DCGM_FI_DEV_GPU_UTIL": "gpu_utilization",
    "DCGM_FI_DEV_FB_USED": "gpu_memory_used",
    "DCGM_FI_DEV_GPU_TEMP": "gpu_temperature",
    "DCGM_FI_DEV_POWER_USAGE": "gpu_power_usage",
    "DCGM_FI_DEV_SM_CLOCK": "gpu_sm_clock",
    "DCGM_FI_DEV_MEM_CLOCK": "gpu_mem_clock",
    "DCGM_FI_DEV_MEMORY_TEMP": "gpu_memory_temperature",
    "DCGM_FI_DEV_MEM_COPY_UTIL": "gpu_mem_copy_utilization",
    "DCGM_FI_DEV_PCIE_REPLAY_COUNTER": "gpu_pcie_replay_counter",
    "DCGM_FI_DEV_XID_ERRORS": "gpu_xid_errors",
    "DCGM_FI_DEV_UNCORRECTABLE_REMAPPED_ROWS": "gpu_remapped_rows_uncorrectable",
    "DCGM_FI_DEV_CORRECTABLE_REMAPPED_ROWS": "gpu_remapped_rows_correctable",
    "DCGM_FI_DEV_ROW_REMAP_FAILURE": "gpu_row_remap_failure",
}

DCGM_FB_FREE_METRIC = "DCGM_FI_DEV_FB_FREE"
DERIVED_MEMORY_PCT_METRIC = "gpu_memory_used_pct"

GPUORC_ENABLED = os.environ.get("GPUORC_ENABLED", "false").lower() == "true"
GPUORC_STANDARD_NAME_MAP = {
    "gpu.utilization": "gpu_utilization",
    "gpu.memory.used": "gpu_memory_used",
    "gpu.memory.free": "__fb_free__",
    "gpu.temperature": "gpu_temperature",
    "gpu.memory.temperature": "gpu_memory_temperature",
    "gpu.power": "gpu_power_usage",
    "gpu.power.usage": "gpu_power_usage",
    "gpu.clock.sm": "gpu_sm_clock",
    "gpu.clock.memory": "gpu_mem_clock",
    "gpu.memory.copy_utilization": "gpu_mem_copy_utilization",
    "gpu.pcie.replay": "gpu_pcie_replay_counter",
    "gpu.xid": "gpu_xid_errors",
    "gpu.remapped_rows.uncorrectable": "gpu_remapped_rows_uncorrectable",
    "gpu.remapped_rows.correctable": "gpu_remapped_rows_correctable",
    "gpu.row_remap_failure": "gpu_row_remap_failure",
}
GPUORC_NODE_FIELDS = tuple(
    k.strip() for k in os.environ.get("GPUORC_NODE_FIELDS", "node_id,node,host,hostname").split(",") if k.strip()
)
PSEUDONYM_MAP_PATH = os.environ.get("PSEUDONYM_MAP_PATH", os.path.join(_DATA_DIR, "pseudonym-map.json"))
_B9_DEFAULT_MAP = {
    "sw_thermal": "gpu_sw_thermal",
    "hw_thermal": "gpu_hw_thermal",
    "power_brake": "gpu_power_brake",
    "pstate": "gpu_pstate",
}
B9_COLUMN_MAP = dict(_B9_DEFAULT_MAP)
for _pair in os.environ.get("B9_COLUMN_MAP", "").split(","):
    if "=" in _pair:
        _col, _metric = _pair.split("=", 1)
        if _col.strip() and _metric.strip():
            B9_COLUMN_MAP[_col.strip()] = _metric.strip()
B9_CSV_PATH = os.environ.get("B9_CSV_PATH", "")
B9_CSV_POLL_SECONDS = float(os.environ.get("B9_CSV_POLL_SECONDS", "1.0"))
B9_TS_COLUMN = os.environ.get("B9_TS_COLUMN", "ts")
B9_GPU_COLUMN = os.environ.get("B9_GPU_COLUMN", "gpu")

RULE_CATALOG_PATH = os.environ.get(
    "RULE_CATALOG_PATH", os.path.join(_MODULE_DIR, "rules", "anomaly-catalog.json")
)

REPLAY_BATCH_SIZE = int(os.environ.get("REPLAY_BATCH_SIZE", "100"))
REPLAY_MAX_ATTEMPTS = int(os.environ.get("REPLAY_MAX_ATTEMPTS", "10"))
REPLAY_SYSTEMIC_STOP_AFTER = int(os.environ.get("REPLAY_SYSTEMIC_STOP_AFTER", "3"))
REPLAY_CHUNK_LINES = int(os.environ.get("REPLAY_CHUNK_LINES", "10000"))
REPLAY_STALE_LOCK_SECONDS = float(os.environ.get("REPLAY_STALE_LOCK_SECONDS", "1800"))


RULE_GPU_TEMP_HIGH_CELSIUS = float(os.environ.get("RULE_GPU_TEMP_HIGH_CELSIUS", "85.0"))
RULE_GPU_MEM_LEAK_THRESHOLD_PCT = float(os.environ.get("RULE_GPU_MEM_LEAK_THRESHOLD_PCT", "90.0"))
RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES", "5"))
RULE_GPU_STALL_UTIL_LOW = float(os.environ.get("RULE_GPU_STALL_UTIL_LOW", "5.0"))
RULE_GPU_STALL_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_STALL_CONSECUTIVE_SAMPLES", "6"))
RULE_GPU_MEM_LEAK_MIN_GROWTH_PCT = float(os.environ.get("RULE_GPU_MEM_LEAK_MIN_GROWTH_PCT", "1.0"))
RULE_GPU_VRAM_OOM_RISK_PCT = float(os.environ.get("RULE_GPU_VRAM_OOM_RISK_PCT", "95.0"))
RULE_GPU_VRAM_OOM_RISK_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_VRAM_OOM_RISK_CONSECUTIVE_SAMPLES", "1"))
RULE_GPU_PCIE_REPLAY_MIN_INCREASE = float(os.environ.get("RULE_GPU_PCIE_REPLAY_MIN_INCREASE", "20"))
RULE_GPU_PCIE_REPLAY_MIN_SAMPLES = int(os.environ.get("RULE_GPU_PCIE_REPLAY_MIN_SAMPLES", "5"))
RULE_GPU_POWER_SENSOR_MIN_W = float(os.environ.get("RULE_GPU_POWER_SENSOR_MIN_W", "1.0"))
RULE_GPU_POWER_SENSOR_MAX_W = float(os.environ.get("RULE_GPU_POWER_SENSOR_MAX_W", "1500.0"))
RULE_GPU_POWER_SENSOR_MIN_UTIL = float(os.environ.get("RULE_GPU_POWER_SENSOR_MIN_UTIL", "10.0"))
RULE_GPU_POWER_SENSOR_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_POWER_SENSOR_CONSECUTIVE_SAMPLES", "3"))
RULE_GPU_THROTTLE_FLAG_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_THROTTLE_FLAG_CONSECUTIVE_SAMPLES", "6"))
RULE_GPU_THROTTLE_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_THROTTLE_CONSECUTIVE_SAMPLES", "3"))
RULE_GPU_THROTTLE_TEMP_CELSIUS = float(os.environ.get("RULE_GPU_THROTTLE_TEMP_CELSIUS", "83.0"))
RULE_GPU_THROTTLE_CLOCK_DROP_RATIO = float(os.environ.get("RULE_GPU_THROTTLE_CLOCK_DROP_RATIO", "0.8"))
RULE_GPU_XID_FATAL_CODES = frozenset(
    int(c) for c in os.environ.get(
        "RULE_GPU_XID_FATAL_CODES", "48,74,79,94,95,119,120,140"
    ).split(",") if c.strip().isdigit()
)
RULE_GPU_XID_WARNING_CODES = frozenset(
    int(c) for c in os.environ.get(
        "RULE_GPU_XID_WARNING_CODES",
        "31,32,38,39,42,43,54,56,57,58,60,61,62,63,64,67,73,78,93,121,137",
    ).split(",") if c.strip().isdigit()
)
RULE_GPU_RECOVERY_ACTION_ABNORMAL = frozenset(
    int(c) for c in os.environ.get("RULE_GPU_RECOVERY_ACTION_ABNORMAL", "1,2").split(",") if c.strip().isdigit()
)
RULE_GPU_ROW_REMAP_MIN_INCREASE = float(os.environ.get("RULE_GPU_ROW_REMAP_MIN_INCREASE", "1"))

RULE_GPU_TEMP_CLEAR_CELSIUS = float(os.environ.get("RULE_GPU_TEMP_CLEAR_CELSIUS", "80.0"))
RULE_GPU_MEM_CLEAR_PCT = float(os.environ.get("RULE_GPU_MEM_CLEAR_PCT", "85.0"))
RULE_GPU_STALL_UTIL_CLEAR = float(os.environ.get("RULE_GPU_STALL_UTIL_CLEAR", "10.0"))
RULE_GPU_VRAM_OOM_RISK_CLEAR_PCT = float(os.environ.get("RULE_GPU_VRAM_OOM_RISK_CLEAR_PCT", "90.0"))
RULE_GPU_THROTTLE_CLEAR_CELSIUS = float(os.environ.get("RULE_GPU_THROTTLE_CLEAR_CELSIUS", "78.0"))

RCA_RULE_FOR_SECONDS = float(os.environ.get("RCA_RULE_FOR_SECONDS", "60.0"))
RCA_RULE_RESOLVE_FOR_SECONDS = float(os.environ.get("RCA_RULE_RESOLVE_FOR_SECONDS", "300.0"))
RCA_SAMPLE_STALE_SECONDS = float(os.environ.get("RCA_SAMPLE_STALE_SECONDS", "60.0"))
RCA_MODEL_VERSION = os.environ.get("RCA_MODEL_VERSION", "rule-v1")

RULE_GPU_BLACKOUT_SECONDS = float(os.environ.get("RULE_GPU_BLACKOUT_SECONDS", "120"))
RULE_GPU_BLACKOUT_CHECK_SECONDS = float(os.environ.get("RULE_GPU_BLACKOUT_CHECK_SECONDS", "30"))
VIRTUAL_NODE_PREFIX = "verify-"
PIPE_INTEGRITY_REGRESSION_SECONDS = float(os.environ.get("PIPE_INTEGRITY_REGRESSION_SECONDS", "60"))
PIPE_INTEGRITY_FUTURE_SECONDS = float(os.environ.get("PIPE_INTEGRITY_FUTURE_SECONDS", "300"))
PIPE_INTEGRITY_WINDOW_SECONDS = float(os.environ.get("PIPE_INTEGRITY_WINDOW_SECONDS", "60"))
PIPE_INTEGRITY_MIN_ENTITIES = int(os.environ.get("PIPE_INTEGRITY_MIN_ENTITIES", "2"))
PIPE_INTEGRITY_STATE_TTL_SECONDS = float(os.environ.get("PIPE_INTEGRITY_STATE_TTL_SECONDS", "3600"))
MONOTONIC_METRICS = frozenset({
    "gpu_pcie_replay_counter",
    "gpu_remapped_rows_uncorrectable",
    "gpu_remapped_rows_correctable",
})

HEAL_ENABLED = os.environ.get("HEAL_ENABLED", "true").lower() == "true"
HEAL_AUTO_POD_RESTART = os.environ.get("HEAL_AUTO_POD_RESTART", "false").lower() == "true"
HEAL_SHUTDOWN_GRACE_SECONDS = float(os.environ.get("HEAL_SHUTDOWN_GRACE_SECONDS", "30"))
FAILED_ANOMALY_QUEUE_PATH = os.environ.get(
    "FAILED_ANOMALY_QUEUE_PATH", os.path.join(_DATA_DIR, "failed-anomaly-queue.jsonl")
)
FAILED_ANOMALY_QUEUE_ARCHIVE_PATH = os.environ.get(
    "FAILED_ANOMALY_QUEUE_ARCHIVE_PATH", os.path.join(_DATA_DIR, "failed-anomaly-queue.archive.jsonl")
)

K8S_API_URL = os.environ.get("K8S_API_URL", "https://172.31.37.0:6443")
_DEFAULT_K8S_TOKEN = ""
K8S_TOKEN = os.environ.get("K8S_TOKEN", _DEFAULT_K8S_TOKEN)
K8S_VERIFY_SSL = os.environ.get("K8S_VERIFY_SSL", "false").lower() == "true"
HEAL_VERIFY_TIMEOUT_SECONDS = int(os.environ.get("HEAL_VERIFY_TIMEOUT_SECONDS", "60"))
HEAL_VERIFY_POLL_SECONDS = int(os.environ.get("HEAL_VERIFY_POLL_SECONDS", "10"))

MANAGEMENT_FORWARD_ENABLED = os.environ.get("MANAGEMENT_FORWARD_ENABLED", "true").lower() == "true"
MANAGEMENT_EVENT_URL = os.environ.get("MANAGEMENT_EVENT_URL", "http://127.0.0.1:18082/events/anomaly")
MANAGEMENT_FORWARD_TIMEOUT_SECONDS = float(os.environ.get("MANAGEMENT_FORWARD_TIMEOUT_SECONDS", "5.0"))
MANAGEMENT_API_TOKEN = os.environ.get("MANAGEMENT_API_TOKEN", "")
FAILED_MANAGEMENT_EVENTS_PATH = os.environ.get(
    "FAILED_MANAGEMENT_EVENTS_PATH", os.path.join(_DATA_DIR, "failed-management-events.jsonl")
)
FAILED_MANAGEMENT_EVENTS_ARCHIVE_PATH = os.environ.get(
    "FAILED_MANAGEMENT_EVENTS_ARCHIVE_PATH",
    os.path.join(_DATA_DIR, "failed-management-events.archive.jsonl"),
)

NOTIFY_WEBHOOK_URL = os.environ.get("NOTIFY_WEBHOOK_URL", "")
NOTIFY_TIMEOUT_SECONDS = float(os.environ.get("NOTIFY_TIMEOUT_SECONDS", "5.0"))
NOTIFY_SMTP_HOST = os.environ.get("NOTIFY_SMTP_HOST", "")
NOTIFY_SMTP_PORT = int(os.environ.get("NOTIFY_SMTP_PORT", "587"))
NOTIFY_SMTP_USER = os.environ.get("NOTIFY_SMTP_USER", "")
NOTIFY_SMTP_PASSWORD = os.environ.get("NOTIFY_SMTP_PASSWORD", "")
NOTIFY_SMTP_FROM = os.environ.get("NOTIFY_SMTP_FROM", "")
NOTIFY_SMTP_TO = os.environ.get("NOTIFY_SMTP_TO", "")
NOTIFY_SMTP_STARTTLS = os.environ.get("NOTIFY_SMTP_STARTTLS", "true").lower() == "true"

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s %(levelname)-8s [%(name)s] %(message)s"

ALLOWED_METRIC_NAMES = frozenset(
    os.environ.get(
        "ALLOWED_METRIC_NAMES",
        ",".join(sorted(set(DCGM_METRIC_MAP.values()) | {"gpu_memory_used_pct", "gpu_recovery_action"} | set(_B9_DEFAULT_MAP.values()))),
    ).split(",")
)
