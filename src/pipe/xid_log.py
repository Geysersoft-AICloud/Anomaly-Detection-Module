import json
import logging
import re
import threading
import time
from datetime import datetime, timezone
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src import config
from src.models import GpuMetricRecord

logger = logging.getLogger(__name__)

_XID_RE = re.compile(r"NVRM: Xid \(PCI:([0-9A-Fa-f:.]+)\): (\d+)")
_RECOVERY_RE = re.compile(r"recovery action changed from 0x[0-9A-Fa-f]+(?: \([^)]*\))? to 0x([0-9A-Fa-f]+)")
_DRIVER_LOAD = "NVRM: loading NVIDIA"
METRIC = "gpu_xid_errors"
RECOVERY_METRIC = "gpu_recovery_action"
XID_RECOVERY = 154

_lock = threading.Lock()
_held: dict[tuple[str, str, str], int] = {}
_zero_until: dict[tuple[str, str, str], float] = {}
_watermark: str | None = None
_seen_at_watermark: set[str] = set()


def reset_state(start: float | None = None):
    global _watermark
    with _lock:
        _held.clear()
        _zero_until.clear()
        _seen_at_watermark.clear()
        _watermark = _ch_time(time.time() if start is None else start)


def _ch_time(epoch: float) -> str:
    dt = datetime.fromtimestamp(epoch, tz=timezone.utc)
    return dt.strftime("%Y-%m-%d %H:%M:%S.") + f"{dt.microsecond // 1000:03d}"


def _epoch(ch_time: str) -> float:
    return datetime.strptime(ch_time, "%Y-%m-%d %H:%M:%S.%f").replace(tzinfo=timezone.utc).timestamp()


def parse_line(message: str) -> tuple[str, str, int] | None:
    m = _XID_RE.search(message)
    if m:
        return "xid", m.group(1).lower(), int(m.group(2))
    if _DRIVER_LOAD in message:
        return "reset", "", 0
    return None


def recovery_action(message: str) -> int | None:
    m = _RECOVERY_RE.search(message)
    return int(m.group(1), 16) if m else None


def fetch_lines(since: str) -> list[dict]:
    query = (
        "SELECT toString(received_at) AS received, toString(event_time) AS logged, event_id, node, message "
        f"FROM {config.CLICKHOUSE_LOG_TABLE} "
        "WHERE source = {src:String} AND received_at >= {since:DateTime64(3, 'UTC')} "
        "AND (position(message, 'NVRM: Xid') > 0 OR position(message, {load:String}) > 0) "
        "ORDER BY received_at, event_time, event_id FORMAT JSONEachRow"
    )
    sep = "&" if "?" in config.CLICKHOUSE_HTTP_URL else "?"
    url = config.CLICKHOUSE_HTTP_URL + sep + urlencode({
        "query": query, "param_src": config.XID_LOG_SOURCE, "param_since": since, "param_load": _DRIVER_LOAD,
    })
    with urlopen(Request(url, method="GET"), timeout=5) as resp:
        return [json.loads(line) for line in resp.read().decode("utf-8").splitlines() if line.strip()]


def _record(ts: float, node: str, gpu_id: str, code: int, metric: str = METRIC) -> GpuMetricRecord:
    return GpuMetricRecord.from_raw({"timestamp": ts, "node_id": node, "gpu_id": gpu_id,
                                     "metric_name": metric, "value": code})


def poll_once(now: float | None = None) -> list[GpuMetricRecord]:
    global _watermark
    now = time.time() if now is None else now
    records: list[GpuMetricRecord] = []
    emitted: set[tuple[str, str, str]] = set()
    last_ts: dict[tuple[str, str, str], float] = {}
    try:
        rows = fetch_lines(_watermark or _ch_time(now))
    except Exception as exc:
        logger.warning("xid_log_fetch_failed err=%s", exc)
        rows = []

    with _lock:
        for row in rows:
            if row["received"] == _watermark and row["event_id"] in _seen_at_watermark:
                continue
            if row["received"] != _watermark:
                _watermark = row["received"]
                _seen_at_watermark.clear()
            _seen_at_watermark.add(row["event_id"])

            parsed = parse_line(row["message"])
            if parsed is None:
                continue
            kind, pci, code = parsed
            node, ts = row["node"], _epoch(row["logged"])
            if kind == "xid":
                values = [(METRIC, code)]
                action = recovery_action(row["message"]) if code == XID_RECOVERY else None
                if action is not None:
                    values.append((RECOVERY_METRIC, action))
                for metric, value in values:
                    key = (node, f"PCI:{pci}", metric)
                    if value == 0 and metric == RECOVERY_METRIC:
                        _zero_until[key] = ts + 2 * config.RCA_RULE_RESOLVE_FOR_SECONDS
                    else:
                        _zero_until.pop(key, None)
                    _held[key] = value
                    records.append(_record(ts, node, key[1], value, metric))
                    emitted.add(key)
                    last_ts[key] = ts
                logger.warning("xid_log_line node=%s gpu=PCI:%s code=%d%s", node, pci, code,
                               f" recovery_action={action}" if action is not None else "")
            else:
                for key in [k for k, v in _held.items() if k[0] == node and v != 0]:
                    _held[key] = 0
                    _zero_until[key] = ts + 2 * config.RCA_RULE_RESOLVE_FOR_SECONDS
                    records.append(_record(ts, node, key[1], 0, key[2]))
                    emitted.add(key)
                    last_ts[key] = ts
                    logger.info("xid_log_reset node=%s gpu=%s metric=%s", node, key[1], key[2])

        for key, code in list(_held.items()):
            if code == 0 and now > _zero_until.get(key, 0):
                del _held[key]
                _zero_until.pop(key, None)
            elif key not in emitted:
                records.append(_record(max(now, last_ts.get(key, 0) + 0.001), key[0], key[1], code, key[2]))
    return records


def run_loop(ingest, stopping: threading.Event):
    reset_state()
    logger.info("xid_log_started table=%s source=%s interval=%.0fs",
                config.CLICKHOUSE_LOG_TABLE, config.XID_LOG_SOURCE, config.XID_LOG_POLL_SECONDS)
    while not stopping.wait(config.XID_LOG_POLL_SECONDS):
        try:
            records = poll_once()
            if records:
                ingest(records)
        except Exception as exc:
            logger.error("xid_log_cycle_error err=%s", exc)
