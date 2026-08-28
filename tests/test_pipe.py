#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from src.models import GpuMetricRecord
from src.pipe.normalizer import parse_alertmanager_payload
from src.pipe.storage import clickhouse_ping


class TestGpuMetricRecord(unittest.TestCase):

    def _make_raw(self, **kwargs):
        base = {
            "timestamp": 1756700000,
            "node_id": "gpu-node-01",
            "gpu_id": "0",
            "metric_name": "gpu_utilization",
            "value": 72.5,
        }
        base.update(kwargs)
        return base

    def test_parse_valid(self):
        rec = GpuMetricRecord.from_raw(self._make_raw())
        self.assertEqual(rec.node_id, "gpu-node-01")
        self.assertEqual(rec.gpu_id, "0")
        self.assertEqual(rec.metric_name, "gpu_utilization")
        self.assertAlmostEqual(rec.value, 72.5)
        self.assertIn("2025", rec.event_time)

    def test_missing_field(self):
        raw = self._make_raw()
        del raw["metric_name"]
        with self.assertRaises(ValueError) as ctx:
            GpuMetricRecord.from_raw(raw)
        self.assertIn("missing required field", str(ctx.exception))

    def test_invalid_metric_name(self):
        with self.assertRaises(ValueError) as ctx:
            GpuMetricRecord.from_raw(self._make_raw(metric_name="unknown_metric"))
        self.assertIn("not allowed", str(ctx.exception))

    def test_invalid_value(self):
        with self.assertRaises(ValueError):
            GpuMetricRecord.from_raw(self._make_raw(value="not_a_number"))

    def test_invalid_timestamp(self):
        with self.assertRaises(ValueError):
            GpuMetricRecord.from_raw(self._make_raw(timestamp="bad_ts"))

    def test_all_allowed_metrics(self):
        from src import config
        for name in config.ALLOWED_METRIC_NAMES:
            rec = GpuMetricRecord.from_raw(self._make_raw(metric_name=name))
            self.assertEqual(rec.metric_name, name)


class TestAlertmanagerPayload(unittest.TestCase):

    def _make_payload(self, status="firing"):
        return {
            "version": "4",
            "receiver": "aae-webhook",
            "status": status,
            "alerts": [
                {
                    "status": status,
                    "labels": {
                        "alertname": "GPUTemperatureHigh",
                        "severity": "critical",
                        "instance": "gpu-node-01",
                    },
                    "annotations": {
                        "summary": "GPU temperature exceeded threshold",
                        "description": "GPU temperature is above 85°C",
                    },
                    "startsAt": "2026-09-01T04:00:00.000Z",
                    "endsAt": "0001-01-01T00:00:00Z" if status == "firing" else "2026-09-01T04:10:00.000Z",
                    "fingerprint": "abc123def456",
                }
            ],
        }

    def test_parse_firing(self):
        records = parse_alertmanager_payload(self._make_payload("firing"))
        self.assertEqual(len(records), 1)
        r = records[0]
        self.assertEqual(r.status, "firing")
        self.assertEqual(r.alertname, "GPUTemperatureHigh")
        self.assertEqual(r.severity, "critical")
        self.assertIsNone(r.ends_at)

    def test_parse_resolved(self):
        records = parse_alertmanager_payload(self._make_payload("resolved"))
        self.assertEqual(len(records), 1)
        r = records[0]
        self.assertEqual(r.status, "resolved")
        self.assertIsNotNone(r.ends_at)
        self.assertEqual(r.event_time, r.ends_at)  # resolved면 event_time = ends_at

    def test_invalid_payload_not_dict(self):
        with self.assertRaises(ValueError):
            parse_alertmanager_payload([])

    def test_empty_alerts(self):
        with self.assertRaises(ValueError):
            parse_alertmanager_payload({"alerts": []})

    def test_invalid_status(self):
        p = self._make_payload()
        p["alerts"][0]["status"] = "unknown"
        with self.assertRaises(ValueError):
            parse_alertmanager_payload(p)

    def test_missing_alertname(self):
        p = self._make_payload()
        del p["alerts"][0]["labels"]["alertname"]
        with self.assertRaises(ValueError):
            parse_alertmanager_payload(p)

    def test_to_ch_dict(self):
        # labels/annotations가 dict 그대로 나가야 함 (Map 컬럼)
        records = parse_alertmanager_payload(self._make_payload())
        d = records[0].to_ch_dict()
        self.assertIsInstance(d["labels"], dict)
        self.assertEqual(d["labels"]["alertname"], "GPUTemperatureHigh")


class TestClickHousePing(unittest.TestCase):

    def test_ping(self):
        result = clickhouse_ping()
        self.assertTrue(result, "ClickHouse ping failed — is ClickHouse running at 127.0.0.1:8123?")


if __name__ == "__main__":
    unittest.main(verbosity=2)
