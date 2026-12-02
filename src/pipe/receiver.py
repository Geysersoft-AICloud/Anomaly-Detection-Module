import atexit
import json
import logging
import signal
import socket
import sys
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse

from src import config
from src.heal import pipeline
from src.heal.pipeline import ensure_worker_started, submit_anomaly
from src.models import GpuMetricRecord
from src.pipe import gpuorc_adapter, pseudonym, xid_log
from src.pipe.auth import ingest_token_ok, read_content_length
from src.pipe.storage import (
    bulk_insert_with_retry,
    clickhouse_ping,
    save_failed_metrics,
)
from src.rca import blackout, catalog, integrity
from src.rca.analyzer import ingest_metric

logger = logging.getLogger(__name__)

_buffer: list[dict] = []
_buffer_lock = threading.Lock()
_flush_event = threading.Event()
_stopping = threading.Event()

_counters = {
    "metrics_accepted": 0, "metrics_rejected": 0, "batches": 0, "anomalies_submitted": 0,
    "gpuorc_envelopes": 0, "gpuorc_missing_values": 0, "gpuorc_policy_absent": 0,
}
_counters_lock = threading.Lock()


def _count(key: str, n: int = 1):
    with _counters_lock:
        _counters[key] += n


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


def _submit(contexts: list) -> int:
    for ctx in contexts:
        submit_anomaly(ctx)
    if contexts:
        _count("anomalies_submitted", len(contexts))
    return len(contexts)


def run_checks() -> int:
    submitted = 0
    for check in (blackout.check, integrity.check):
        try:
            submitted += _submit(check())
        except Exception as exc:
            logger.error("receiver_check_error check=%s err=%s", check.__module__, exc)
    return submitted


def _checker_loop():
    while not _stopping.wait(config.RULE_GPU_BLACKOUT_CHECK_SECONDS):
        run_checks()


def ingest_records(records: list[GpuMetricRecord], observe: bool = True) -> int:
    with _buffer_lock:
        _buffer.extend(r.to_ch_dict() for r in records)
        queued = len(_buffer)
        if queued >= config.BATCH_SIZE:
            _flush_event.set()

    for record in records:
        if observe and not record.node_id.startswith(config.VIRTUAL_NODE_PREFIX):
            try:
                recovered = blackout.observe(record.node_id, record.gpu_id)
                _submit([recovered] if recovered else [])
                integrity.observe(record)
            except Exception as exc:
                logger.error("observability_observe_error node=%s err=%s", record.node_id, exc)
        try:
            _submit(ingest_metric(record))
        except Exception as exc:
            logger.error("rca_ingest_error node=%s err=%s", record.node_id, exc)
    _count("metrics_accepted", len(records))
    return queued


def _ingest_xid(records: list[GpuMetricRecord]) -> int:
    return ingest_records(records, observe=False)


def _start_xid_log():
    if config.XID_LOG_ENABLED:
        threading.Thread(target=xid_log.run_loop, args=(_ingest_xid, _stopping), daemon=True, name="xid-log").start()


def parse_metrics_body(data) -> tuple[list[GpuMetricRecord], list[dict]]:
    items = data if isinstance(data, list) else [data]
    records: list[GpuMetricRecord] = []
    errors: list[dict] = []
    for idx, item in enumerate(items):
        try:
            records.append(GpuMetricRecord.from_raw(item))
        except (ValueError, TypeError) as exc:
            errors.append({"index": idx, "error": str(exc)})
    return records, errors


def build_stats() -> dict:
    with _counters_lock:
        counters = dict(_counters)
    with _buffer_lock:
        buffered = len(_buffer)
    return {
        "counters": counters,
        "buffered_rows": buffered,
        "blackout": blackout.snapshot(),
        "integrity": integrity.snapshot(),
        "gpuorc_enabled": config.GPUORC_ENABLED,
        "pseudonym": pseudonym.snapshot(),
        "allowed_metrics": sorted(config.ALLOWED_METRIC_NAMES),
    }


class MetricHandler(BaseHTTPRequestHandler):
    timeout = 10

    def do_GET(self):
        path = urlparse(self.path).path.rstrip("/") or "/"
        if path == "/healthz":
            self._reply(200, "ok")
        elif path == "/readyz":
            if clickhouse_ping():
                self._reply(200, "ready")
            else:
                self._reply(503, "clickhouse unavailable")
        elif path == "/stats":
            self._reply_json(200, build_stats())
        elif path == "/catalog":
            data = catalog.load_catalog()
            self._reply_json(200, {"summary": catalog.coverage_summary(data), **data})
        elif path == "/catalog/summary":
            self._reply_json(200, catalog.coverage_summary())
        else:
            self._reply(404, "not found")

    def do_POST(self):
        path = urlparse(self.path).path.rstrip("/")
        if path != "/metrics" and not (path == "/gpuorc" and config.GPUORC_ENABLED):
            self._reply(404, "not found")
            return
        if not ingest_token_ok(self.headers):
            logger.warning("metric_unauthorized from=%s path=%s", self.client_address[0], path)
            self._reply(401, "unauthorized")
            return

        length = read_content_length(self.headers)
        if length is None or length <= 0 or length > config.MAX_BODY_BYTES:
            self._reply(400, "invalid content length")
            return

        try:
            body = self.rfile.read(length)
        except (socket.timeout, OSError):
            self._reply(408, "request body timeout")
            return
        try:
            data = json.loads(body)
        except ValueError as exc:
            logger.warning("invalid_json from=%s err=%s", self.client_address[0], exc)
            self._reply(400, "invalid json")
            return

        if path == "/gpuorc":
            self._handle_gpuorc(data)
            return
        if isinstance(data, list):
            self._handle_batch(data)
            return

        records, errors = parse_metrics_body(data)
        if errors:
            _count("metrics_rejected")
            logger.warning("validation_failed from=%s err=%s", self.client_address[0], errors[0]["error"])
            self._reply(400, errors[0]["error"])
            return
        record = records[0]
        queued = ingest_records(records)
        logger.info(
            "metric_received event_time=%s node=%s gpu=%s metric=%s value=%s queued=%d",
            record.event_time, record.node_id, record.gpu_id,
            record.metric_name, record.value, queued,
        )
        self._reply(200, "ok")

    def _handle_batch(self, data: list):
        if not data:
            self._reply_json(400, {"accepted": 0, "rejected": 0, "errors": [{"index": -1, "error": "empty array"}]})
            return
        records, errors = parse_metrics_body(data)
        if records:
            queued = ingest_records(records)
            _count("batches")
            logger.info(
                "metric_batch_received count=%d rejected=%d node=%s queued=%d",
                len(records), len(errors), records[0].node_id, queued,
            )
        if errors:
            _count("metrics_rejected", len(errors))
            logger.warning("metric_batch_rejected count=%d first=%s", len(errors), errors[0]["error"])
        self._reply_json(200 if records else 400,
                         {"accepted": len(records), "rejected": len(errors), "errors": errors[:20]})

    def _handle_gpuorc(self, data):
        try:
            parsed = gpuorc_adapter.parse_envelope(data)
        except ValueError as exc:
            logger.warning("gpuorc_validation_failed from=%s err=%s", self.client_address[0], exc)
            self._reply_json(400, {"error": str(exc)})
            return
        _count("gpuorc_envelopes")
        records, errors = parse_metrics_body(parsed["metrics"]) if parsed["metrics"] else ([], [])
        if records:
            ingest_records(records)
        for kind in parsed["quality_signals"]:
            integrity.report(kind, parsed["node_id"], parsed["gpu_id"])
        if parsed["missing"]:
            _count("gpuorc_missing_values", len(parsed["missing"]))
            policy_absent = sum(1 for m in parsed["missing"] if m["policy_absence"])
            if policy_absent:
                _count("gpuorc_policy_absent", policy_absent)
        if errors:
            _count("metrics_rejected", len(errors))
        logger.info(
            "gpuorc_envelope_received record_type=%s node=%s gpu=%s metrics=%d missing=%d quality=%s",
            parsed["record_type"], parsed["node_id"], parsed["gpu_id"], len(records), len(parsed["missing"]),
            parsed["quality_signals"],
        )
        self._reply_json(200, {
            "accepted": len(records),
            "rejected": len(errors),
            "missing": len(parsed["missing"]),
            "quality_signals": parsed["quality_signals"],
            "entity": parsed["entity"],
            "errors": errors[:20],
        })

    def _reply_json(self, status: int, payload: dict):
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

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
    threading.Thread(target=_checker_loop, daemon=True, name="obs-checker").start()
    _start_xid_log()
    ensure_worker_started()

    server = ThreadingHTTPServer(
        (config.METRIC_RECEIVER_HOST, config.METRIC_RECEIVER_PORT),
        MetricHandler,
    )
    logger.info(
        "metric_receiver_started host=%s port=%d batch_size=%d flush_interval=%.1fs "
        "heal_enabled=%s management_forward=%s ingest_auth=%s allowed_metrics=%d blackout=%.0fs gpuorc=%s",
        config.METRIC_RECEIVER_HOST, config.METRIC_RECEIVER_PORT,
        config.BATCH_SIZE, config.FLUSH_INTERVAL_SECONDS,
        config.HEAL_ENABLED, config.MANAGEMENT_FORWARD_ENABLED,
        "on" if config.INGEST_TOKEN else "off",
        len(config.ALLOWED_METRIC_NAMES), config.RULE_GPU_BLACKOUT_SECONDS,
        "on" if config.GPUORC_ENABLED else "off",
    )
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        try:
            pipeline.shutdown()
        except Exception as exc:
            logger.error("pipeline_shutdown_error err=%s", exc)
        logger.info("metric_receiver_stopped")
