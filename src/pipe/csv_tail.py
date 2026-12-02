import csv
import io
import logging
import os
import re
import threading
import time

from src import config
from src.models import from_clickhouse_ts
from src.pipe.forwarder import send_batch
from src.pipe.normalizer import parse_iso_to_ch

logger = logging.getLogger(__name__)

_TRUE = {"1", "true", "yes", "on", "y", "t"}
_FALSE = {"0", "false", "no", "off", "n", "f"}
_PSTATE_RE = re.compile(r"^[Pp](\d+)$")


def parse_header(line: str) -> list[str]:
    row = next(csv.reader([line]))
    return [c.strip() for c in row]


def _parse_ts(raw: str, fallback: float) -> float:
    raw = (raw or "").strip()
    if not raw:
        return fallback
    try:
        value = float(raw)
        return value / 1000.0 if value > 1e12 else value
    except ValueError:
        pass
    try:
        return from_clickhouse_ts(parse_iso_to_ch(raw))
    except ValueError:
        return fallback


def _flag_value(raw: str) -> float | None:
    text = (raw or "").strip().lower()
    if not text:
        return None
    if text in _TRUE:
        return 1.0
    if text in _FALSE:
        return 0.0
    m = _PSTATE_RE.match(text)
    if m:
        return float(m.group(1))
    try:
        return float(text)
    except ValueError:
        return None


def row_to_metrics(header: list[str], row: list[str], node_id: str, now: float | None = None) -> list[dict]:
    now = time.time() if now is None else now
    values = dict(zip(header, row))
    timestamp = _parse_ts(values.get(config.B9_TS_COLUMN, ""), now)
    gpu_id = (values.get(config.B9_GPU_COLUMN) or "0").strip() or "0"
    out: list[dict] = []
    for column, metric_name in config.B9_COLUMN_MAP.items():
        if column not in values:
            continue
        value = _flag_value(values[column])
        if value is None:
            continue
        out.append({
            "timestamp": timestamp,
            "node_id": node_id,
            "gpu_id": gpu_id,
            "metric_name": metric_name,
            "value": value,
        })
    return out


class CsvTailer:

    def __init__(self, path: str, from_start: bool = False, poll_seconds: float | None = None):
        self.path = path
        self.from_start = from_start
        self.poll_seconds = config.B9_CSV_POLL_SECONDS if poll_seconds is None else poll_seconds
        self._fp: io.TextIOWrapper | None = None
        self._inode: int | None = None
        self._pos = 0
        self.header: list[str] | None = None

    def _open(self, seek_end: bool):
        self.close()
        self._fp = open(self.path, "r", encoding="utf-8", errors="replace", newline="")
        st = os.fstat(self._fp.fileno())
        self._inode = st.st_ino
        self.header = None
        first = self._fp.readline()
        if first:
            self.header = parse_header(first)
        if seek_end:
            self._fp.seek(0, os.SEEK_END)
        self._pos = self._fp.tell()
        logger.info("b9_csv_opened path=%s header=%s from_end=%s", self.path, self.header, seek_end)

    def close(self):
        if self._fp is not None:
            self._fp.close()
            self._fp = None

    def _rotated(self) -> bool:
        try:
            st = os.stat(self.path)
        except OSError:
            return False
        return (self._inode is not None and st.st_ino != self._inode) or st.st_size < self._pos

    def read_new_rows(self) -> list[list[str]]:
        if self._fp is None:
            if not os.path.exists(self.path):
                return []
            self._open(seek_end=not self.from_start)
            self.from_start = False
        elif self._rotated():
            logger.info("b9_csv_rotated path=%s reopening", self.path)
            self._open(seek_end=False)
        rows: list[list[str]] = []
        assert self._fp is not None
        while True:
            line = self._fp.readline()
            if not line:
                break
            if not line.endswith("\n"):
                self._fp.seek(self._pos)
                break
            self._pos = self._fp.tell()
            text = line.strip()
            if not text:
                continue
            if self.header is None:
                self.header = parse_header(text)
                continue
            row = next(csv.reader([text]))
            if [c.strip() for c in row] == self.header:
                continue
            rows.append(row)
        return rows


def run(path: str | None = None, node_id: str | None = None, stop: threading.Event | None = None,
        from_start: bool = False, once: bool = False, sink=send_batch) -> tuple[int, int]:
    path = path or config.B9_CSV_PATH
    node_id = node_id or config.FORWARDER_FORCE_NODE_ID or config.FORWARDER_DEFAULT_NODE_ID
    if not path:
        raise ValueError("B9_CSV_PATH (or --file) is required")
    stop = stop or threading.Event()
    tailer = CsvTailer(path, from_start=from_start or once)
    logger.info("b9_csv_forwarder_started path=%s node=%s columns=%s sink=%s",
                path, node_id, sorted(config.B9_COLUMN_MAP), config.DATA_NODE_URL)
    total_ok, total_failed = 0, 0
    try:
        while not stop.is_set():
            rows = tailer.read_new_rows()
            if rows and tailer.header:
                metrics: list[dict] = []
                for row in rows:
                    metrics.extend(row_to_metrics(tailer.header, row, node_id))
                for start in range(0, len(metrics), max(1, config.FORWARD_BATCH_SIZE)):
                    chunk = metrics[start:start + max(1, config.FORWARD_BATCH_SIZE)]
                    try:
                        ok, failed = sink(chunk)
                        total_ok += ok
                        total_failed += failed
                    except Exception as exc:
                        total_failed += len(chunk)
                        logger.error("b9_csv_send_failed count=%d err=%s", len(chunk), exc)
                logger.info("b9_csv_rows_forwarded rows=%d metrics=%d", len(rows), len(metrics))
            if once:
                break
            stop.wait(tailer.poll_seconds)
    finally:
        tailer.close()
    return total_ok, total_failed
