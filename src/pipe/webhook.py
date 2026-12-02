import json
import logging
import signal
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from src import config
from src.heal import pipeline
from src.heal.pipeline import ensure_worker_started, submit_anomaly
from src.pipe.normalizer import parse_alertmanager_payload
from src.pipe.storage import (
    bulk_insert_with_retry,
    clickhouse_ping,
    new_anomaly_rows,
    remember_anomaly_rows,
    save_failed_alerts,
)
from src.rca.analyzer import analyze_alert_event

logger = logging.getLogger(__name__)

STORE_ONLY_CATEGORIES = frozenset({"pipeline_health"})


def dispatch_records(records) -> tuple[int, int]:
    dispatched = 0
    resolved = 0
    for record in records:
        if record.labels.get("category") in STORE_ONLY_CATEGORIES:
            logger.info("webhook_store_only alert=%s category=%s status=%s", record.alertname, record.labels["category"], record.status)
            continue
        try:
            submit_anomaly(analyze_alert_event(record))
            dispatched += 1
            if record.status != "firing":
                resolved += 1
        except Exception as exc:
            logger.error(
                "webhook_rca_dispatch_error alert=%s status=%s err=%s",
                record.alertname, record.status, exc,
            )
    return dispatched, resolved


class WebhookHandler(BaseHTTPRequestHandler):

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
        if self.path != "/alerts":
            self._reply(404, "not found")
            return

        length = int(self.headers.get("Content-Length", "0"))
        if length <= 0 or length > config.MAX_BODY_BYTES:
            self._reply(400, "invalid content length")
            return

        body = self.rfile.read(length)
        try:
            payload = json.loads(body)
            records = parse_alertmanager_payload(payload)
        except (json.JSONDecodeError, ValueError, TypeError) as exc:
            logger.warning("webhook_validation_failed err=%s", exc)
            self._reply(400, str(exc))
            return

        rows = [r.to_ch_dict() for r in records]
        stored = _store_rows(rows, payload)

        dispatched, resolved = dispatch_records(records)
        logger.info(
            "webhook_insert_ok rows=%d stored=%s dispatched=%d resolved=%d",
            len(rows), stored, dispatched, resolved,
        )
        self._reply(202, "accepted" if stored else "accepted (queued for replay)")

    def _reply(self, status: int, message: str):
        data = (message + "\n").encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        logger.debug("http " + fmt, *args)


def _store_rows(rows: list[dict], payload) -> bool:
    if not rows:
        return True
    try:
        rows = new_anomaly_rows(config.CLICKHOUSE_ANOMALY_TABLE, rows)
        if not rows:
            return True
        bulk_insert_with_retry(config.CLICKHOUSE_ANOMALY_TABLE, rows)
        remember_anomaly_rows(rows)
        return True
    except Exception as exc:
        try:
            save_failed_alerts(rows, payload, str(exc))
        except Exception as save_exc:
            logger.error("failed_to_save_failed_alerts reason=%s", save_exc)
        return False


def _shutdown_handler(signum, frame):
    logger.info("signal=%d received, stopping webhook server", signum)
    sys.exit(0)


def run_server():
    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)

    ensure_worker_started()

    server = ThreadingHTTPServer(
        (config.WEBHOOK_RECEIVER_HOST, config.WEBHOOK_RECEIVER_PORT),
        WebhookHandler,
    )
    logger.info(
        "webhook_receiver_started host=%s port=%d heal_enabled=%s management_forward=%s",
        config.WEBHOOK_RECEIVER_HOST, config.WEBHOOK_RECEIVER_PORT,
        config.HEAL_ENABLED, config.MANAGEMENT_FORWARD_ENABLED,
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
        logger.info("webhook_receiver_stopped")
