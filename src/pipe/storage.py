"""ClickHouse HTTP 접근 + 실패분 로컬 jsonl 백업."""
import json
import logging
import time
from pathlib import Path
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src import config

logger = logging.getLogger(__name__)


def _ch_request(query: str, body: bytes = b"", timeout: int = 5) -> bytes:
    sep = "&" if "?" in config.CLICKHOUSE_HTTP_URL else "?"
    url = config.CLICKHOUSE_HTTP_URL + sep + urlencode({"query": query})
    req = Request(url, data=body, method="POST")
    try:
        with urlopen(req, timeout=timeout) as resp:
            return resp.read()
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"ClickHouse HTTP {exc.code}: {detail}") from exc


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


def save_failed_metrics(rows: list[dict], reason: str):
    _append_jsonl(config.FAILED_METRICS_PATH, rows, reason)


def save_failed_alerts(rows: list[dict], payload: Any, reason: str):
    path = Path(config.FAILED_ALERTS_PATH)
    path.parent.mkdir(parents=True, exist_ok=True)
    record = {"failed_at": _now_iso(), "reason": reason, "rows": rows, "payload": payload}
    with path.open("a", encoding="utf-8") as fp:
        fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    logger.error("failed_alert_saved rows=%d path=%s", len(rows), path)


def _append_jsonl(path_str: str, rows: list[dict], reason: str):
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
    """
    RCA 결과를 웹훅 alert와 같은 anomaly_events 스키마로 저장 (labels.source=aae-rca).
    할당 모듈이 한 테이블에서 같이 조회할 수 있게 하려는 것. 실패해도 raise 안 함.
    """
    from src.models import utc_now_str

    ctx_dict = ctx.to_dict()
    row = {
        "event_time": ctx.detected_at,
        "received_at": utc_now_str(),
        "status": "firing",
        "alertname": ctx.rule_id,
        "severity": ctx.severity.value,
        "fingerprint": ctx.anomaly_id,
        "starts_at": ctx.detected_at,
        "ends_at": None,
        "labels": {
            "source": "aae-rca",
            "rule_id": ctx.rule_id,
            "anomaly_type": ctx.anomaly_type.value,
            "node": ctx.node_id,
            "gpu": ctx.gpu_id or "",
        },
        "annotations": {
            "summary": ctx.description,
            "confidence": str(ctx.confidence),
        },
        "raw_payload": json.dumps(ctx_dict, separators=(",", ":"), ensure_ascii=False),
    }
    try:
        bulk_insert_with_retry(config.CLICKHOUSE_ANOMALY_TABLE, [row])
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
    """최근 N분 내 최신값. 없거나 실패면 None. 값은 전부 파라미터 바인딩."""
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
