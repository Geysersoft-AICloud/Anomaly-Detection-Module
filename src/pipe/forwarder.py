"""DCGM exporter(:9400) 스크랩 → 표준 메트릭 이름으로 바꿔 receiver(:18080)에 POST."""
import json
import logging
import re
import time
import urllib.request
from urllib.request import Request

from src import config

logger = logging.getLogger(__name__)

# METRIC{label="v",...} value
_METRIC_LINE_RE = re.compile(
    r"^(?P<name>[A-Za-z_:][A-Za-z0-9_:]*)\{(?P<labels>[^}]*)\}\s+(?P<value>[0-9.eE+\-]+|NaN)\s*$",
    re.MULTILINE,
)
_LABEL_RE = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def fetch_metrics_text(url: str | None = None, timeout: float = 5.0) -> str:
    target = url or config.GPU_METRICS_URL
    with urllib.request.urlopen(target, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace")


def _parse_labels(labels_text):
    return {m.group(1): m.group(2) for m in _LABEL_RE.finditer(labels_text)}


def extract_metrics(metrics_text: str) -> list[dict]:
    """DCGM_METRIC_MAP에 있는 메트릭만 GPU별로 뽑아 receiver 입력 포맷으로."""
    now = int(time.time())
    records: list[dict] = []

    for match in _METRIC_LINE_RE.finditer(metrics_text):
        dcgm_name = match.group("name")
        metric_name = config.DCGM_METRIC_MAP.get(dcgm_name)
        if metric_name is None:
            continue
        try:
            value = float(match.group("value"))
        except ValueError:
            continue

        labels = _parse_labels(match.group("labels"))
        # DCGM의 Hostname 라벨은 EC2 호스트네임(ip-x-x-x-x)이라 k8s 노드명과 안 맞는다.
        # 데이터 노드에서 원격 스크랩할 때는 FORWARDER_FORCE_NODE_ID로 노드명을 박아준다.
        records.append({
            "timestamp": now,
            "node_id": config.FORWARDER_FORCE_NODE_ID
                or labels.get("hostname", labels.get("Hostname", config.FORWARDER_DEFAULT_NODE_ID)),
            "gpu_id": labels.get("gpu", labels.get("GPU", "0")),
            "metric_name": metric_name,
            "value": value,
        })

    return records


def send_metric(metric: dict, url: str | None = None, timeout: float = 5.0) -> int:
    target = url or config.DATA_NODE_URL
    body = json.dumps(metric, separators=(",", ":")).encode("utf-8")
    request = Request(
        target,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=timeout) as response:
        response.read()
        return response.status


def forward_once() -> tuple[int, int]:
    """(성공, 실패) 건수 반환."""
    text = fetch_metrics_text()
    records = extract_metrics(text)
    if not records:
        logger.warning("forwarder_no_metrics url=%s", config.GPU_METRICS_URL)
        return (0, 0)

    ok, failed = 0, 0
    for record in records:
        try:
            status = send_metric(record)
            if 200 <= status < 300:
                ok += 1
            else:
                failed += 1
                logger.warning("forward_bad_status status=%d metric=%s", status, record["metric_name"])
        except Exception as exc:
            failed += 1
            logger.error("forward_send_failed metric=%s err=%s", record["metric_name"], exc)

    logger.info("forward_cycle_done sent=%d failed=%d", ok, failed)
    return (ok, failed)


def run_loop():
    logger.info(
        "forwarder_started source=%s sink=%s interval=%.1fs metrics=%s",
        config.GPU_METRICS_URL, config.DATA_NODE_URL,
        config.FORWARD_INTERVAL_SECONDS, sorted(config.DCGM_METRIC_MAP.values()),
    )
    while True:
        try:
            forward_once()
        except Exception as exc:
            logger.error("forward_cycle_error err=%s", exc)
        time.sleep(config.FORWARD_INTERVAL_SECONDS)
