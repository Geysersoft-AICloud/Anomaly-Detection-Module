import json
import logging
import math
import re
import time
import urllib.request
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request

from src import config
from src.pipe.auth import ingest_headers

logger = logging.getLogger(__name__)

_METRIC_LINE_RE = re.compile(
    r"^(?P<name>[A-Za-z_:][A-Za-z0-9_:]*)\{(?P<labels>[^}]*)\}\s+(?P<value>\S+)(?:\s+(?P<ts>-?\d+))?\s*$",
    re.MULTILINE,
)
_LABEL_RE = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')

_DCGM_FB_USED = "DCGM_FI_DEV_FB_USED"
_DCGM_FB_FREE = "DCGM_FI_DEV_FB_FREE"
_METRIC_MEMORY_USED_PCT = "gpu_memory_used_pct"

_last_sent: dict[tuple[str, str, str], float] = {}
_last_not_exposed: set[str] | None = None


def reset_state():
    global _last_not_exposed
    _last_sent.clear()
    _last_not_exposed = None


def federate_url() -> str:
    names = "|".join(sorted(set(config.DCGM_METRIC_MAP) | {_DCGM_FB_FREE}))
    matchers = [f'job="{config.FEDERATE_JOB}"', f'__name__=~"{names}"']
    if config.FORWARDER_FORCE_NODE_ID:
        matchers.append(f'node="{config.FORWARDER_FORCE_NODE_ID}"')
    return config.PROMETHEUS_FEDERATE_URL + "?" + urlencode({"match[]": "{" + ",".join(matchers) + "}"})


def fetch_federate_text(timeout: float = 5.0) -> str:
    with urllib.request.urlopen(federate_url(), timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace")


def _parse_labels(labels_text):
    return {m.group(1): m.group(2) for m in _LABEL_RE.finditer(labels_text)}


def _node_gpu_key(labels: dict) -> tuple[str, str]:
    node_id = labels.get("node") or config.FORWARDER_FORCE_NODE_ID or config.FORWARDER_DEFAULT_NODE_ID
    gpu_id = labels.get("gpu", labels.get("GPU", "0"))
    return node_id, gpu_id


def _is_finite(value: float | None) -> bool:
    return value is not None and math.isfinite(value)


def _memory_used_pct(values: dict, node_id: str, gpu_id: str) -> float | None:
    used = values.get(_DCGM_FB_USED)
    free = values.get(_DCGM_FB_FREE)
    if not _is_finite(used) or not _is_finite(free):
        logger.warning(
            "forwarder_memory_pct_skipped node=%s gpu=%s used=%s free=%s",
            node_id, gpu_id, used, free,
        )
        return None
    total = used + free
    if total <= 0:
        logger.warning("forwarder_memory_pct_zero_total node=%s gpu=%s", node_id, gpu_id)
        return None
    return used / total * 100


def _record(ts: float, node_id: str, gpu_id: str, metric_name: str, value: float,
            target: tuple[str, str] | None = None) -> dict:
    record = {
        "timestamp": ts,
        "node_id": node_id,
        "gpu_id": gpu_id,
        "metric_name": metric_name,
        "value": value,
    }
    if target:
        record["pod"], record["namespace"] = target
    return record


def _log_not_exposed(seen: set[str]):
    global _last_not_exposed
    not_exposed = (set(config.DCGM_METRIC_MAP) | {_DCGM_FB_FREE}) - seen
    if not_exposed == _last_not_exposed:
        return
    _last_not_exposed = not_exposed
    if not_exposed:
        logger.warning("forward_not_exposed dcgm_fields=%s", sorted(not_exposed))
    else:
        logger.info("forward_all_fields_exposed")


def extract_metrics(metrics_text: str) -> list[dict]:
    now = time.time()
    raw: dict[tuple[str, str], dict[str, tuple[float, float]]] = {}
    targets: dict[tuple[str, str], tuple[str, str]] = {}
    seen: set[str] = set()

    for match in _METRIC_LINE_RE.finditer(metrics_text):
        dcgm_name = match.group("name")
        if dcgm_name not in config.DCGM_METRIC_MAP and dcgm_name != _DCGM_FB_FREE:
            continue
        seen.add(dcgm_name)
        try:
            value = float(match.group("value"))
        except ValueError:
            continue
        ts = int(match.group("ts")) / 1000 if match.group("ts") else now

        labels = _parse_labels(match.group("labels"))
        key = _node_gpu_key(labels)
        raw.setdefault(key, {})[dcgm_name] = (value, ts)
        if labels.get("pod"):
            targets[key] = (labels["pod"], labels.get("namespace", "default"))

    if metrics_text.strip():
        _log_not_exposed(seen)

    records: list[dict] = []
    for (node_id, gpu_id), samples in raw.items():
        target = targets.get((node_id, gpu_id))
        for dcgm_name, metric_name in config.DCGM_METRIC_MAP.items():
            value, ts = samples.get(dcgm_name, (None, None))
            if not _is_finite(value):
                continue
            records.append(_record(ts, node_id, gpu_id, metric_name, value, target))

        values = {name: v for name, (v, _) in samples.items()}
        pct = _memory_used_pct(values, node_id, gpu_id)
        if pct is not None:
            ts = max(samples[_DCGM_FB_USED][1], samples[_DCGM_FB_FREE][1])
            records.append(_record(ts, node_id, gpu_id, _METRIC_MEMORY_USED_PCT, pct, target))

    return records


def _key(record: dict) -> tuple[str, str, str]:
    return record["node_id"], record["gpu_id"], record["metric_name"]


def new_records(records: list[dict]) -> list[dict]:
    return [r for r in records if r["timestamp"] > _last_sent.get(_key(r), float("-inf"))]


def _mark_sent(records: list[dict]):
    for r in records:
        _last_sent[_key(r)] = max(r["timestamp"], _last_sent.get(_key(r), float("-inf")))


def send_batch(metrics: list[dict], url: str | None = None, timeout: float = 5.0) -> tuple[int, int]:
    target = url or config.DATA_NODE_URL
    body = json.dumps(metrics, separators=(",", ":")).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    headers.update(ingest_headers())
    request = Request(target, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            raw = response.read()
    except HTTPError as exc:
        if exc.code == 400:
            detail = exc.read().decode("utf-8", errors="replace")[:200]
            logger.warning("forward_batch_rejected count=%d detail=%s", len(metrics), detail)
            return 0, len(metrics)
        raise
    try:
        result = json.loads(raw.decode("utf-8"))
        accepted = int(result.get("accepted", len(metrics)))
        rejected = int(result.get("rejected", 0))
        if rejected:
            logger.warning("forward_batch_partial accepted=%d rejected=%d first=%s",
                           accepted, rejected, (result.get("errors") or [{}])[0])
        return accepted, rejected
    except (ValueError, AttributeError):
        return len(metrics), 0


def forward_once() -> tuple[int, int]:
    records = new_records(extract_metrics(fetch_federate_text()))
    if not records:
        logger.debug("forwarder_no_new_samples node=%s", config.FORWARDER_FORCE_NODE_ID or "*")
        return (0, 0)

    ok, failed = 0, 0
    batch_size = max(1, int(config.FORWARD_BATCH_SIZE))
    for start in range(0, len(records), batch_size):
        chunk = records[start:start + batch_size]
        try:
            accepted, rejected = send_batch(chunk)
        except Exception as exc:
            failed += len(chunk)
            logger.error("forward_batch_failed count=%d err=%s", len(chunk), exc)
            continue
        _mark_sent(chunk)
        ok += accepted
        failed += rejected

    logger.info("forward_cycle_done sent=%d failed=%d", ok, failed)
    return (ok, failed)


def run_loop():
    logger.info(
        "forwarder_started source=%s node=%s sink=%s interval=%.1fs batch=%d metrics=%s",
        config.PROMETHEUS_FEDERATE_URL, config.FORWARDER_FORCE_NODE_ID or "*", config.DATA_NODE_URL,
        config.FORWARD_INTERVAL_SECONDS, config.FORWARD_BATCH_SIZE, sorted(config.DCGM_METRIC_MAP.values()),
    )
    while True:
        try:
            forward_once()
        except Exception as exc:
            logger.error("forward_cycle_error err=%s", exc)
        time.sleep(config.FORWARD_INTERVAL_SECONDS)
