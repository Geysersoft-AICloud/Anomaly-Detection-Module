import os
import sys
import tempfile

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config as _config

TMPDIR = tempfile.mkdtemp(prefix="detection-test-")

for _name in (
    "FAILED_METRICS_PATH", "FAILED_METRICS_ARCHIVE_PATH",
    "FAILED_ALERTS_PATH", "FAILED_ALERTS_ARCHIVE_PATH",
    "FAILED_MANAGEMENT_EVENTS_PATH", "FAILED_MANAGEMENT_EVENTS_ARCHIVE_PATH",
    "FAILED_ANOMALY_QUEUE_PATH", "FAILED_ANOMALY_QUEUE_ARCHIVE_PATH",
):
    setattr(_config, _name, os.path.join(TMPDIR, os.path.basename(getattr(_config, _name))))

_config.HEAL_ENABLED = False
_config.ANOMALY_DEDUP_ENABLED = False
_config.MANAGEMENT_FORWARD_ENABLED = False
_config.NOTIFY_WEBHOOK_URL = ""
_config.NOTIFY_SMTP_HOST = ""
_config.INGEST_TOKEN = ""
_NOWHERE = "http://127.0.0.1:9"
_config.CLICKHOUSE_HTTP_URL = _NOWHERE + "/"
_config.PROMETHEUS_FEDERATE_URL = _NOWHERE + "/federate"
_config.DATA_NODE_URL = _NOWHERE + "/metrics"
_config.MANAGEMENT_EVENT_URL = _NOWHERE + "/events/anomaly"
_config.K8S_API_URL = "https://127.0.0.1:9"
_config.K8S_TOKEN = ""


def data_dir_clean(module_root: str) -> bool:
    return not os.path.exists(os.path.join(module_root, "data"))
