# 전역 설정. 전부 환경변수로 오버라이드 가능.
import os

_DATA_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "data")

# ClickHouse
CLICKHOUSE_HTTP_URL = os.environ.get("CLICKHOUSE_HTTP_URL", "http://127.0.0.1:8123/")
CLICKHOUSE_GPU_TABLE = os.environ.get("CLICKHOUSE_GPU_TABLE", "observability.gpu_metrics")
CLICKHOUSE_ANOMALY_TABLE = os.environ.get("CLICKHOUSE_ANOMALY_TABLE", "observability.anomaly_events")
CLICKHOUSE_INSERT_RETRIES = int(os.environ.get("CLICKHOUSE_INSERT_RETRIES", "3"))
CLICKHOUSE_RETRY_SLEEP_SECONDS = float(os.environ.get("CLICKHOUSE_RETRY_SLEEP_SECONDS", "1.0"))

# metric receiver (:18080)
METRIC_RECEIVER_HOST = os.environ.get("METRIC_RECEIVER_HOST", "0.0.0.0")
METRIC_RECEIVER_PORT = int(os.environ.get("METRIC_RECEIVER_PORT", "18080"))
BATCH_SIZE = int(os.environ.get("BATCH_SIZE", "20"))
FLUSH_INTERVAL_SECONDS = float(os.environ.get("FLUSH_INTERVAL_SECONDS", "1.0"))
MAX_BODY_BYTES = int(os.environ.get("MAX_BODY_BYTES", "1048576"))  # 1MB
FAILED_METRICS_PATH = os.environ.get(
    "FAILED_METRICS_PATH", os.path.join(_DATA_DIR, "failed-metrics.jsonl")
)
FAILED_METRICS_ARCHIVE_PATH = os.environ.get(
    "FAILED_METRICS_ARCHIVE_PATH", os.path.join(_DATA_DIR, "failed-metrics.archive.jsonl")
)

# webhook receiver (:18081)
WEBHOOK_RECEIVER_HOST = os.environ.get("WEBHOOK_RECEIVER_HOST", "0.0.0.0")
WEBHOOK_RECEIVER_PORT = int(os.environ.get("WEBHOOK_RECEIVER_PORT", "18081"))
FAILED_ALERTS_PATH = os.environ.get(
    "FAILED_ALERTS_PATH", os.path.join(_DATA_DIR, "failed-alerts.jsonl")
)

# GPU 포워더 (DCGM 스크랩 → receiver)
GPU_METRICS_URL = os.environ.get("GPU_METRICS_URL", "http://172.31.23.129:9400/metrics")
DATA_NODE_URL = os.environ.get("DATA_NODE_URL", "http://172.31.45.33:18080/metrics")
FORWARD_INTERVAL_SECONDS = float(os.environ.get("FORWARD_INTERVAL_SECONDS", "10.0"))
FORWARDER_DEFAULT_NODE_ID = os.environ.get("FORWARDER_DEFAULT_NODE_ID", "gpu-worker-01")
# 비어있지 않으면 DCGM 라벨 대신 이 값을 node_id로 사용
FORWARDER_FORCE_NODE_ID = os.environ.get("FORWARDER_FORCE_NODE_ID", "")
DCGM_METRIC_MAP = {
    "DCGM_FI_DEV_GPU_UTIL": "gpu_utilization",
    "DCGM_FI_DEV_FB_USED": "gpu_memory_used",
    "DCGM_FI_DEV_GPU_TEMP": "gpu_temperature",
    "DCGM_FI_DEV_POWER_USAGE": "gpu_power_usage",
}

# replay (DLQ 재처리)
REPLAY_BATCH_SIZE = int(os.environ.get("REPLAY_BATCH_SIZE", "100"))

# RCA 규칙 임계치
RULE_GPU_TEMP_HIGH_CELSIUS = float(os.environ.get("RULE_GPU_TEMP_HIGH_CELSIUS", "85.0"))
RULE_GPU_MEM_LEAK_THRESHOLD_PCT = float(os.environ.get("RULE_GPU_MEM_LEAK_THRESHOLD_PCT", "90.0"))
RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES = int(os.environ.get("RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES", "5"))
RULE_GPU_STALL_UTIL_LOW = float(os.environ.get("RULE_GPU_STALL_UTIL_LOW", "5.0"))
# 동일 (node, gpu, rule) 재탐지 억제 시간
RCA_COOLDOWN_SECONDS = float(os.environ.get("RCA_COOLDOWN_SECONDS", "300.0"))

# HEAL
HEAL_ENABLED = os.environ.get("HEAL_ENABLED", "true").lower() == "true"
# true일 때만 POD_OOM 자동 재시작. false면 전부 ALERT_NOTIFY.
HEAL_AUTO_POD_RESTART = os.environ.get("HEAL_AUTO_POD_RESTART", "false").lower() == "true"

K8S_API_URL = os.environ.get("K8S_API_URL", "https://172.31.37.0:6443")
# dataplane-admin ServiceAccount 토큰. 비어 있으면 K8s 호출이 401로 실패하므로 K8S_TOKEN 환경변수 필수.
_DEFAULT_K8S_TOKEN = ""  # 저장소에는 토큰을 두지 않는다. /etc/default/aae-detection에서 K8S_TOKEN 주입
K8S_TOKEN = os.environ.get("K8S_TOKEN", _DEFAULT_K8S_TOKEN)
K8S_VERIFY_SSL = os.environ.get("K8S_VERIFY_SSL", "false").lower() == "true"
HEAL_VERIFY_TIMEOUT_SECONDS = int(os.environ.get("HEAL_VERIFY_TIMEOUT_SECONDS", "60"))
HEAL_VERIFY_POLL_SECONDS = int(os.environ.get("HEAL_VERIFY_POLL_SECONDS", "10"))

# 자원 할당 모듈 연계 (Gateway API :18082)
ALLOCATION_FORWARD_ENABLED = os.environ.get("ALLOCATION_FORWARD_ENABLED", "true").lower() == "true"
ALLOCATION_EVENT_URL = os.environ.get("ALLOCATION_EVENT_URL", "http://127.0.0.1:18082/events/anomaly")
ALLOCATION_FORWARD_TIMEOUT_SECONDS = float(os.environ.get("ALLOCATION_FORWARD_TIMEOUT_SECONDS", "5.0"))
FAILED_ALLOCATION_EVENTS_PATH = os.environ.get(
    "FAILED_ALLOCATION_EVENTS_PATH", os.path.join(_DATA_DIR, "failed-allocation-events.jsonl")
)

LOG_LEVEL = os.environ.get("LOG_LEVEL", "INFO")
LOG_FORMAT = "%(asctime)s %(levelname)-8s [%(name)s] %(message)s"

ALLOWED_METRIC_NAMES = frozenset(
    os.environ.get(
        "ALLOWED_METRIC_NAMES",
        "gpu_utilization,gpu_memory_used,gpu_temperature,gpu_power_usage",
    ).split(",")
)
