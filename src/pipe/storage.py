import json
import logging
import threading
import time
from collections import OrderedDict
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src import config
from src.pipe import dlq_guard

logger = logging.getLogger(__name__)


class ClickHouseError(RuntimeError):

    def __init__(self, message: str, http_status: int, code: int | None):
        super().__init__(message)
        self.http_status = http_status
        self.code = code


def _ch_request(query: str, body: bytes = b"", timeout: int = 5) -> bytes:
    sep = "&" if "?" in config.CLICKHOUSE_HTTP_URL else "?"
    url = config.CLICKHOUSE_HTTP_URL + sep + urlencode({"query": query})
    req = Request(url, data=body, method="POST")
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raw_code = (exc.headers.get("X-ClickHouse-Exception-Code") or "").strip() if exc.headers else ""
        code = int(raw_code) if raw_code.isdigit() else None
        raise ClickHouseError(f"ClickHouse HTTP {exc.code}: {detail}", exc.code, code) from exc


def clickhouse_ping(timeout: int = 3) -> bool:
    try:
        sep = "&" if "?" in config.CLICKHOUSE_HTTP_URL else "?"
        url = config.CLICKHOUSE_HTTP_URL + sep + urlencode({"query": "SELECT 1"})
        req = Request(url, method="GET")
        with urlopen(req, timeout=timeout) as resp:
            return resp.read().decode().strip() == "1"
    except Exception:
        return False


def bulk_insert(table: str, rows: list[dict]):
    if not rows:
        return
    query = f"INSERT INTO {table} FORMAT JSONEachRow"
    body = (
        "".join(json.dumps(r, separators=(",", ":"), ensure_ascii=False) + "\n" for r in rows)
    ).encode("utf-8")
    _ch_request(query, body)


def bulk_insert_with_retry(table: str, rows: list[dict]):
    last_exc: Exception | None = None
    for attempt in range(1, config.CLICKHOUSE_INSERT_RETRIES + 1):
        try:
            bulk_insert(table, rows)
            if attempt > 1:
                logger.info("ch_insert_ok_after_retry rows=%d attempt=%d", len(rows), attempt)
            return
        except Exception as exc:
            last_exc = exc
            logger.warning(
                "ch_insert_retry table=%s rows=%d attempt=%d/%d reason=%s",
                table, len(rows), attempt, config.CLICKHOUSE_INSERT_RETRIES, exc,
            )
            if attempt < config.CLICKHOUSE_INSERT_RETRIES:
                time.sleep(config.CLICKHOUSE_RETRY_SLEEP_SECONDS)
    raise last_exc


_ANOMALY_KEY_CACHE_MAX = 10000
_anomaly_key_lock = threading.Lock()
_anomaly_keys_seen: "OrderedDict[tuple, None]" = OrderedDict()


def _anomaly_key(row: dict) -> tuple:
    labels = row.get("labels") or {}
    return (labels.get("source", ""), row.get("fingerprint", ""), row.get("status", ""), row.get("starts_at", ""))


def _stored_anomaly_keys(table: str, keys: list[tuple]) -> set[tuple]:
    fingerprints = sorted({k[1] for k in keys})
    quoted = ",".join("'" + fp.replace("\\", "\\\\").replace("'", "\\'") + "'" for fp in fingerprints)
    query = (
        f"SELECT labels['source'], fingerprint, status, toString(starts_at) FROM {table} "
        f"WHERE fingerprint IN ({quoted}) FORMAT TSV"
    )
    found = set()
    for line in _ch_request(query, timeout=3).decode("utf-8").splitlines():
        parts = line.split("\t")
        if len(parts) == 4:
            found.add(tuple(parts))
    return found


def new_anomaly_rows(table: str, rows: list[dict]) -> list[dict]:
    if not rows or not config.ANOMALY_DEDUP_ENABLED:
        return rows
    with _anomaly_key_lock:
        fresh, batch_keys = [], set()
        for row in rows:
            key = _anomaly_key(row)
            if key in _anomaly_keys_seen or key in batch_keys:
                continue
            batch_keys.add(key)
            fresh.append(row)
    if fresh:
        try:
            stored = _stored_anomaly_keys(table, list(batch_keys))
        except Exception as exc:
            logger.warning("anomaly_dedup_lookup_failed rows=%d reason=%s", len(fresh), exc)
            stored = set()
        if stored:
            remember_anomaly_rows([r for r in fresh if _anomaly_key(r) in stored])
            fresh = [r for r in fresh if _anomaly_key(r) not in stored]
    if len(fresh) < len(rows):
        logger.info("anomaly_dedup_skipped table=%s skipped=%d kept=%d", table, len(rows) - len(fresh), len(fresh))
    return fresh


def remember_anomaly_rows(rows: list[dict]):
    if not config.ANOMALY_DEDUP_ENABLED:
        return
    with _anomaly_key_lock:
        for row in rows:
            key = _anomaly_key(row)
            _anomaly_keys_seen[key] = None
            _anomaly_keys_seen.move_to_end(key)
        while len(_anomaly_keys_seen) > _ANOMALY_KEY_CACHE_MAX:
            _anomaly_keys_seen.popitem(last=False)


def save_failed_metrics(rows: list[dict], reason: str):
    _append_jsonl(config.FAILED_METRICS_PATH, rows, reason)


def save_failed_alerts(rows: list[dict], payload: Any, reason: str):
    if not dlq_guard.allow(config.FAILED_ALERTS_PATH, 1):
        return
    path = Path(config.FAILED_ALERTS_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {"failed_at": _now_iso(), "reason": reason, "rows": rows, "payload": payload}
    with path.open("a", encoding="utf-8") as fp:
        fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    logger.error("failed_alert_saved rows=%d path=%s", len(rows), path)


def _append_jsonl(path_str: str, rows: list[dict], reason: str):
    if not dlq_guard.allow(path_str, len(rows)):
        return
    path = Path(path_str)
    path.parent.mkdir(parents=True, exist_ok=True)
    failed_at = _now_iso()
    with path.open("a", encoding="utf-8") as fp:
        for row in rows:
            record = {"failed_at": failed_at, "reason": reason, "row": row}
            fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    logger.error("failed_metric_saved rows=%d path=%s", len(rows), path)


def _now_iso() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def save_anomaly_context(ctx: Any):
    from src.models import utc_now_str

    ctx_dict = ctx.to_dict()
    resolved = ctx.status != "firing"
    row = {
        "event_time": ctx.detected_at,
        "received_at": utc_now_str(),
        "status": ctx.status,
        "alertname": ctx.rule_id,
        "severity": ctx.severity.value,
        "fingerprint": ctx.anomaly_id,
        "starts_at": ctx.detected_at,
        "ends_at": ctx.detected_at if resolved else None,
        "labels": {
            "source": "aae-rca",
            "rule_id": ctx.rule_id,
            "anomaly_type": ctx.anomaly_type.value,
            "node": ctx.node_id,
            "gpu": ctx.gpu_id or "",
            "episode_id": ctx.episode_id or "",
            "taxonomy": ctx.taxonomy or "",
            "source_path": ctx.source_path or "",
            "model_version": ctx.model_version or "",
            "manual_items": ",".join(ctx.evidence.get("manual_items") or []),
        },
        "annotations": {
            "summary": ctx.description,
            "confidence": str(ctx.confidence),
        },
        "raw_payload": json.dumps(ctx_dict, separators=(",", ":"), ensure_ascii=False),
    }
    try:
        rows = new_anomaly_rows(config.CLICKHOUSE_ANOMALY_TABLE, [row])
        if not rows:
            return
        bulk_insert_with_retry(config.CLICKHOUSE_ANOMALY_TABLE, rows)
        remember_anomaly_rows(rows)
        logger.info("rca_anomaly_saved anomaly_id=%s rule=%s", ctx.anomaly_id, ctx.rule_id)
    except Exception as exc:
        logger.error("rca_anomaly_save_failed anomaly_id=%s reason=%s", ctx.anomaly_id, exc)


def get_latest_metric_value(
    node_id: str,
    metric_name: str,
    gpu_id: str | None = None,
    minutes: int = 5,
    timeout: int = 5,
) -> float | None:
    query = (
        f"SELECT value FROM {config.CLICKHOUSE_GPU_TABLE} "
        "WHERE node_id = {node:String} AND metric_name = {metric:String} "
    )
    params = {
        "query": query,
        "param_node": node_id,
        "param_metric": metric_name,
        "param_minutes": str(int(minutes)),
    }
    if gpu_id is not None:
        params["query"] = query + "AND gpu_id = {gpu:String} "
        params["param_gpu"] = gpu_id
    params["query"] += (
        "AND event_time >= now() - INTERVAL {minutes:UInt32} MINUTE "
        "ORDER BY event_time DESC LIMIT 1"
    )

    sep = "&" if "?" in config.CLICKHOUSE_HTTP_URL else "?"
    url = config.CLICKHOUSE_HTTP_URL + sep + urlencode(params)
    try:
        req = Request(url, method="GET")
        with urlopen(req, timeout=timeout) as resp:
            result = resp.read().decode().strip()
            if result and result != "\\N":
                return float(result)
    except Exception as exc:
        logger.warning(
            "ch_latest_metric_query_failed node=%s metric=%s reason=%s",
            node_id, metric_name, exc,
        )
    return None
