#!/usr/bin/env python3
# 실제 서버 띄워서 HTTP로 치는 스모크 테스트. ClickHouse(127.0.0.1:8123) 필요.
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import json
import threading
import time
import unittest
import urllib.request
from urllib.parse import urlencode
from urllib.request import urlopen, Request

# 운영 포트(18080/18081)와 충돌 안 나게
TEST_METRIC_PORT = 18090
TEST_WEBHOOK_PORT = 18091

os.environ["METRIC_RECEIVER_PORT"] = str(TEST_METRIC_PORT)
os.environ["WEBHOOK_RECEIVER_PORT"] = str(TEST_WEBHOOK_PORT)
os.environ["CLICKHOUSE_GPU_TABLE"] = "observability.gpu_metrics"
os.environ["CLICKHOUSE_ANOMALY_TABLE"] = "observability.anomaly_events"
# 할당 모듈(:18082)이 안 떠 있으면 connection refused 로그 + data/failed-allocation-events.jsonl이 생기므로 끔
os.environ["HEAL_ENABLED"] = "false"
os.environ["ALLOCATION_FORWARD_ENABLED"] = "false"


def _post(url: str, payload: dict) -> tuple[int, str]:
    body = json.dumps(payload).encode()
    req = Request(url, data=body, headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urlopen(req, timeout=3) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _get(url: str) -> tuple[int, str]:
    try:
        with urlopen(url, timeout=3) as resp:
            return resp.status, resp.read().decode()
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode()


def _ch_count(table: str, where: str = "1=1") -> int:
    url = "http://127.0.0.1:8123/?" + urlencode({"query": f"SELECT count() FROM {table} WHERE {where}"})
    with urlopen(url, timeout=5) as resp:
        return int(resp.read().decode().strip())


class TestMetricReceiverE2E(unittest.TestCase):
    _server = None
    _thread = None

    @classmethod
    def setUpClass(cls):
        import logging
        logging.basicConfig(level=logging.WARNING)

        from http.server import ThreadingHTTPServer
        from src.pipe.receiver import MetricHandler

        cls._server = ThreadingHTTPServer(("127.0.0.1", TEST_METRIC_PORT), MetricHandler)
        cls._thread = threading.Thread(target=cls._server.serve_forever, daemon=True)
        cls._thread.start()
        time.sleep(0.3)

    @classmethod
    def tearDownClass(cls):
        if cls._server:
            cls._server.shutdown()

    def test_healthz(self):
        code, body = _get(f"http://127.0.0.1:{TEST_METRIC_PORT}/healthz")
        self.assertEqual(code, 200)
        self.assertIn("ok", body)

    def test_readyz(self):
        code, body = _get(f"http://127.0.0.1:{TEST_METRIC_PORT}/readyz")
        self.assertIn(code, [200, 503])  # CH 상태에 따라

    def test_post_valid_metric(self):
        payload = {
            "timestamp": time.time(),
            "node_id": "e2e-node-01",
            "gpu_id": "0",
            "metric_name": "gpu_utilization",
            "value": 55.0,
        }
        code, body = _post(f"http://127.0.0.1:{TEST_METRIC_PORT}/metrics", payload)
        self.assertEqual(code, 200)
        self.assertIn("ok", body)

    def test_post_invalid_metric_name(self):
        payload = {
            "timestamp": time.time(),
            "node_id": "e2e-node-01",
            "gpu_id": "0",
            "metric_name": "not_allowed_metric",
            "value": 55.0,
        }
        code, body = _post(f"http://127.0.0.1:{TEST_METRIC_PORT}/metrics", payload)
        self.assertEqual(code, 400)
        self.assertIn("not allowed", body)

    def test_post_invalid_path(self):
        code, _ = _post(f"http://127.0.0.1:{TEST_METRIC_PORT}/wrong", {})
        self.assertEqual(code, 404)

    def test_metric_stored_in_clickhouse(self):
        ts = time.time()
        payload = {
            "timestamp": ts,
            "node_id": "e2e-smoke-node",
            "gpu_id": "99",
            "metric_name": "gpu_temperature",
            "value": 42.0,
        }
        _post(f"http://127.0.0.1:{TEST_METRIC_PORT}/metrics", payload)
        time.sleep(5.0)  # flush interval + async insert 대기
        count = _ch_count("observability.gpu_metrics", "node_id='e2e-smoke-node' AND gpu_id='99'")
        self.assertGreater(count, 0, "메트릭이 ClickHouse에 저장되지 않았습니다.")


class TestWebhookReceiverE2E(unittest.TestCase):
    _server = None

    @classmethod
    def setUpClass(cls):
        from http.server import ThreadingHTTPServer
        from src.pipe.webhook import WebhookHandler
        import logging
        logging.basicConfig(level=logging.WARNING)

        cls._server = ThreadingHTTPServer(("127.0.0.1", TEST_WEBHOOK_PORT), WebhookHandler)
        cls._thread = threading.Thread(target=cls._server.serve_forever, daemon=True)
        cls._thread.start()
        time.sleep(0.3)

    @classmethod
    def tearDownClass(cls):
        if cls._server:
            cls._server.shutdown()

    def _alert_payload(self, status="firing"):
        return {
            "alerts": [{
                "status": status,
                "labels": {"alertname": "E2ETestAlert", "severity": "warning", "instance": "e2e-node"},
                "annotations": {"summary": "E2E test alert"},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "0001-01-01T00:00:00Z" if status == "firing" else "2026-09-01T04:10:00.000Z",
                "fingerprint": "e2efingerprint01",
            }]
        }

    def test_healthz(self):
        code, body = _get(f"http://127.0.0.1:{TEST_WEBHOOK_PORT}/healthz")
        self.assertEqual(code, 200)

    def test_post_valid_alert(self):
        code, body = _post(f"http://127.0.0.1:{TEST_WEBHOOK_PORT}/alerts", self._alert_payload())
        self.assertIn(code, [200, 202])

    def test_post_invalid_alert(self):
        code, body = _post(f"http://127.0.0.1:{TEST_WEBHOOK_PORT}/alerts", {"alerts": []})
        self.assertEqual(code, 400)


if __name__ == "__main__":
    unittest.main(verbosity=2)
