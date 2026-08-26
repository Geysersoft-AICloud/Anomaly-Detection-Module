"""
메트릭 수신 서버 (:18080).
받은 메트릭은 버퍼에 쌓아 ClickHouse에 배치 INSERT하고, 동시에 RCA 윈도우에 넣어 규칙을 바로 평가한다.
"""
import atexit
import json
import logging
import signal
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from src import config
from src.heal.pipeline import ensure_worker_started, submit_anomaly
from src.models import GpuMetricRecord
from src.pipe.storage import (
    bulk_insert_with_retry,
    clickhouse_ping,
    save_failed_metrics,
)
from src.rca.analyzer import ingest_metric

logger = logging.getLogger(__name__)

_buffer: list[dict] = []
_buffer_lock = threading.Lock()
_flush_event = threading.Event()
_stopping = threading.Event()


def _flush_rows(rows: list[dict]):
    if not rows:
        return
    try:
        bulk_insert_with_retry(config.CLICKHOUSE_GPU_TABLE, rows)
        logger.info("ch_batch_insert_ok rows=%d", len(rows))
    except Exception as exc:
        logger.error("ch_batch_insert_failed rows=%d reason=%s", len(rows), exc)
        try:
            save_failed_metrics(rows, str(exc))
            logger.warning("failed_metrics_saved rows=%d", len(rows))
        except Exception as save_exc:
            logger.error("failed_to_save_failed_metrics reason=%s", save_exc)


def _drain_buffer():
    with _buffer_lock:
        rows = list(_buffer)
        _buffer.clear()
    _flush_rows(rows)


def _flush_loop():
    while not _stopping.is_set():
        _flush_event.wait(config.FLUSH_INTERVAL_SECONDS)
        _flush_event.clear()
        with _buffer_lock:
            rows = list(_buffer)
            _buffer.clear()
        _flush_rows(rows)
    _drain_buffer()


class MetricHandler(BaseHTTPRequestHandler):

    def do_GET(self):
        if self.path == "/healthz":
            self._reply(200, "ok")
        elif self.path == "/readyz":
            if clickhouse_ping():
                self._reply(200, "ready")
            else:
                self._reply(503, "clickhouse unavailable")
        else:
            self._reply(404, "not found")

    def do_POST(self):
        if self.path != "/metrics":
            self._reply(404, "not found")
            return

        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > config.MAX_BODY_BYTES:
            self._reply(400, "invalid content length")
            return

        body = self.rfile.read(length)
        try:
            data = json.loads(body)
            record = GpuMetricRecord.from_raw(data)
        except json.JSONDecodeError as exc:
            logger.warning("invalid_json from=%s err=%s", self.client_address[0], exc)
            self._reply(400, "invalid json")
            return
        except ValueError as exc:
            logger.warning("validation_failed from=%s err=%s", self.client_address[0], exc)
            self._reply(400, str(exc))
            return

        with _buffer_lock:
            _buffer.append(record.to_ch_dict())
            queued = len(_buffer)
            if queued >= config.BATCH_SIZE:
                _flush_event.set()

        # RCA는 인메모리라 여기서 바로 돌려도 싸다. 탐지 건은 큐로 넘기고 응답은 바로 준다.
        try:
            anomalies = ingest_metric(record)
            for ctx in anomalies:
                submit_anomaly(ctx)
        except Exception as exc:
            logger.error("rca_ingest_error node=%s err=%s", record.node_id, exc)

        logger.info(
            "metric_received event_time=%s node=%s gpu=%s metric=%s value=%s queued=%d",
            record.event_time, record.node_id, record.gpu_id,
            record.metric_name, record.value, queued,
        )
        self._reply(200, "ok")

    def _reply(self, status: int, message: str):
        data = (message + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        logger.debug("http " + fmt, *args)


def _shutdown_handler(signum, frame):
    logger.info("signal=%d received, stopping", signum)
    _stopping.set()
    _flush_event.set()
    sys.exit(0)


def run_server():
    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)
    atexit.register(_drain_buffer)

    threading.Thread(target=_flush_loop, daemon=True, name="flush-loop").start()
    ensure_worker_started()

    server = ThreadingHTTPServer(
        (config.METRIC_RECEIVER_HOST, config.METRIC_RECEIVER_PORT),
        MetricHandler,
    )
    logger.info(
        "metric_receiver_started host=%s port=%d batch_size=%d flush_interval=%.1fs "
        "heal_enabled=%s allocation_forward=%s",
        config.METRIC_RECEIVER_HOST, config.METRIC_RECEIVER_PORT,
        config.BATCH_SIZE, config.FLUSH_INTERVAL_SECONDS,
        config.HEAL_ENABLED, config.ALLOCATION_FORWARD_ENABLED,
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
