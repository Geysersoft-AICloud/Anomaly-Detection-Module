#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import patch

from src import config
from src.models import GpuMetricRecord
from src.pipe import webhook
from src.pipe.normalizer import parse_alertmanager_payload


def _raw(**kwargs):
    base = {"timestamp": 1756700000, "node_id": "gpu-worker-01", "gpu_id": "0",
            "metric_name": "gpu_utilization", "value": 72.5}
    base.update(kwargs)
    return base


class TestMetricInputGuard(unittest.TestCase):

    def test_non_finite_value_rejected(self):
        for bad in ("NaN", "Infinity", float("inf")):
            with self.assertRaises(ValueError, msg=str(bad)):
                GpuMetricRecord.from_raw(_raw(value=bad))

    def test_non_object_rejected(self):
        with self.assertRaises(ValueError):
            GpuMetricRecord.from_raw([1, 2, 3])

    def test_empty_ids_rejected(self):
        for field in ("node_id", "gpu_id"):
            with self.assertRaises(ValueError, msg=field):
                GpuMetricRecord.from_raw(_raw(**{field: " "}))

    def test_target_pod_still_carried(self):
        rec = GpuMetricRecord.from_raw(_raw(pod="wl-abc", namespace="gpu-demo"))
        self.assertEqual((rec.pod, rec.namespace), ("wl-abc", "gpu-demo"))


def _payload(status="firing", starts_at="2026-09-01T04:00:00.000Z", ends_at=None):
    if ends_at is None:
        ends_at = "0001-01-01T00:00:00Z" if status == "firing" else "2026-09-01T04:10:00.000Z"
    return {"alerts": [{
        "status": status,
        "labels": {"alertname": "GPULowUtilization", "severity": "info", "node": "gpu-worker-01"},
        "annotations": {"summary": "idle"},
        "startsAt": starts_at,
        "endsAt": ends_at,
        "fingerprint": "abc123def456",
    }]}


class TestAlertTimestamps(unittest.TestCase):

    def test_firing_with_future_ends_at_is_ignored(self):
        records = parse_alertmanager_payload(_payload("firing", ends_at="2026-09-01T04:04:00.000Z"))
        self.assertIsNone(records[0].ends_at)
        self.assertEqual(records[0].event_time, records[0].starts_at)

    def test_resolved_keeps_ends_at(self):
        records = parse_alertmanager_payload(_payload("resolved"))
        self.assertEqual(records[0].event_time, records[0].ends_at)

    def test_rfc3339nano_fractions(self):
        for raw, expected in (
            ("2026-09-01T04:00:05.123456789Z", "2026-09-01 04:00:05.123"),
            ("2026-09-01T04:00:05.1Z", "2026-09-01 04:00:05.100"),
            ("2026-09-01T04:00:05Z", "2026-09-01 04:00:05.000"),
            ("2026-09-01T13:00:05.5+09:00", "2026-09-01 04:00:05.500"),
        ):
            records = parse_alertmanager_payload(_payload("firing", starts_at=raw))
            self.assertEqual(records[0].starts_at, expected, raw)


class TestWebhookStoreFailure(unittest.TestCase):

    def setUp(self):
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), webhook.WebhookHandler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}/alerts"
        if os.path.exists(config.FAILED_ALERTS_PATH):
            os.remove(config.FAILED_ALERTS_PATH)

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()

    def _post(self, payload):
        req = urllib.request.Request(self.url, data=json.dumps(payload).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status, resp.read().decode().strip()

    def test_insert_failure_queues_dlq_but_still_dispatches(self):
        with patch.object(webhook, "bulk_insert_with_retry", side_effect=RuntimeError("ch down")), \
             patch.object(webhook, "submit_anomaly") as submit:
            status, body = self._post(_payload("resolved"))
        self.assertEqual(status, 202)
        self.assertIn("queued for replay", body)
        self.assertEqual(submit.call_count, 1)
        self.assertEqual(submit.call_args.args[0].status, "resolved")
        with open(config.FAILED_ALERTS_PATH, encoding="utf-8") as fp:
            self.assertEqual(len(json.loads(fp.readline())["rows"]), 1)

    def test_dlq_write_failure_still_dispatches(self):
        with patch.object(webhook, "bulk_insert_with_retry", side_effect=RuntimeError("ch down")), \
             patch.object(webhook, "save_failed_alerts", side_effect=OSError("disk full")), \
             patch.object(webhook, "submit_anomaly") as submit:
            status, _ = self._post(_payload("firing"))
        self.assertEqual(status, 202)
        self.assertEqual(submit.call_count, 1)

    def test_success_path_unchanged(self):
        with patch.object(webhook, "bulk_insert_with_retry") as insert, \
             patch.object(webhook, "submit_anomaly"):
            status, body = self._post(_payload("firing"))
        self.assertEqual((status, body), (202, "accepted"))
        insert.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
