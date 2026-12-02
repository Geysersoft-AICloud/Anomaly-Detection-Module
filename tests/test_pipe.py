#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from unittest.mock import patch

from src import config
from src.models import GpuMetricRecord
from src.pipe import forwarder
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
        self.assertEqual(r.event_time, r.ends_at)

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
        records = parse_alertmanager_payload(self._make_payload())
        d = records[0].to_ch_dict()
        self.assertIsInstance(d["labels"], dict)
        self.assertEqual(d["labels"]["alertname"], "GPUTemperatureHigh")


class TestForwarderExtractMetrics(unittest.TestCase):

    def _find(self, records, gpu_id, metric_name):
        for r in records:
            if r["gpu_id"] == gpu_id and r["metric_name"] == metric_name:
                return r
        return None

    def test_emits_both_raw_mib_and_pct(self):
        text = (
            'DCGM_FI_DEV_GPU_UTIL{gpu="0",hostname="gpu-worker-01"} 42\n'
            'DCGM_FI_DEV_FB_USED{gpu="0",hostname="gpu-worker-01"} 4096\n'
            'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="gpu-worker-01"} 12288\n'
            'DCGM_FI_DEV_GPU_TEMP{gpu="0",hostname="gpu-worker-01"} 65\n'
            'DCGM_FI_DEV_POWER_USAGE{gpu="0",hostname="gpu-worker-01"} 70.5\n'
        )
        records = forwarder.extract_metrics(text)

        mib = self._find(records, "0", "gpu_memory_used")
        self.assertIsNotNone(mib)
        self.assertAlmostEqual(mib["value"], 4096.0)
        self.assertEqual(mib["node_id"], "gpu-worker-01")

        pct = self._find(records, "0", "gpu_memory_used_pct")
        self.assertIsNotNone(pct)
        self.assertAlmostEqual(pct["value"], 25.0)

        self.assertAlmostEqual(self._find(records, "0", "gpu_utilization")["value"], 42.0)

    def test_fb_free_is_never_sent(self):
        text = (
            'DCGM_FI_DEV_FB_USED{gpu="0",hostname="gpu-worker-01"} 4096\n'
            'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="gpu-worker-01"} 12288\n'
        )
        records = forwarder.extract_metrics(text)

        names = {r["metric_name"] for r in records}
        self.assertEqual(names, {"gpu_memory_used", "gpu_memory_used_pct"})
        for name in names:
            self.assertIn(name, config.ALLOWED_METRIC_NAMES)

    def test_fb_free_missing_keeps_mib_and_skips_pct(self):
        text = (
            'DCGM_FI_DEV_GPU_UTIL{gpu="1",hostname="gpu-worker-01"} 10\n'
            'DCGM_FI_DEV_FB_USED{gpu="1",hostname="gpu-worker-01"} 2048\n'
        )
        records = forwarder.extract_metrics(text)

        self.assertAlmostEqual(self._find(records, "1", "gpu_memory_used")["value"], 2048.0)
        self.assertIsNone(self._find(records, "1", "gpu_memory_used_pct"))
        self.assertIsNotNone(self._find(records, "1", "gpu_utilization"))

    def test_two_gpus_paired_by_gpu_label(self):
        text = (
            'DCGM_FI_DEV_FB_USED{gpu="0",hostname="gpu-worker-01"} 8192\n'
            'DCGM_FI_DEV_FB_USED{gpu="1",hostname="gpu-worker-01"} 1024\n'
            'DCGM_FI_DEV_FB_FREE{gpu="1",hostname="gpu-worker-01"} 15360\n'
            'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="gpu-worker-01"} 8192\n'
        )
        records = forwarder.extract_metrics(text)

        self.assertAlmostEqual(self._find(records, "0", "gpu_memory_used_pct")["value"], 50.0)
        self.assertAlmostEqual(self._find(records, "1", "gpu_memory_used_pct")["value"], 6.25)

    def test_nan_and_zero_total_are_skipped(self):
        text = (
            'DCGM_FI_DEV_GPU_TEMP{gpu="0",hostname="gpu-worker-01"} NaN\n'
            'DCGM_FI_DEV_FB_USED{gpu="0",hostname="gpu-worker-01"} NaN\n'
            'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="gpu-worker-01"} 12288\n'
            'DCGM_FI_DEV_FB_USED{gpu="1",hostname="gpu-worker-01"} 0\n'
            'DCGM_FI_DEV_FB_FREE{gpu="1",hostname="gpu-worker-01"} 0\n'
        )
        records = forwarder.extract_metrics(text)

        self.assertIsNone(self._find(records, "0", "gpu_temperature"))
        self.assertIsNone(self._find(records, "0", "gpu_memory_used"))
        self.assertIsNone(self._find(records, "0", "gpu_memory_used_pct"))

        self.assertAlmostEqual(self._find(records, "1", "gpu_memory_used")["value"], 0.0)
        self.assertIsNone(self._find(records, "1", "gpu_memory_used_pct"))


class TestClickHousePing(unittest.TestCase):

    def test_ping(self):
        result = clickhouse_ping()
        self.assertTrue(result, "ClickHouse ping failed — is ClickHouse running at 127.0.0.1:8123?")


class TestWebhookDispatch(unittest.TestCase):

    def _records(self, *statuses):
        payload = {"alerts": [
            {
                "status": status,
                "labels": {
                    "alertname": "GPUCriticalXIDError",
                    "severity": "critical",
                    "node": "gpu-worker-01",
                },
                "annotations": {},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "2026-09-01T05:00:00.000Z",
                "fingerprint": f"dispatchfp{idx:02d}",
            }
            for idx, status in enumerate(statuses)
        ]}
        return parse_alertmanager_payload(payload)

    def test_both_firing_and_resolved_are_dispatched(self):
        from src.pipe import webhook
        with patch.object(webhook, "submit_anomaly") as submit:
            dispatched, resolved = webhook.dispatch_records(
                self._records("firing", "resolved")
            )
        self.assertEqual((dispatched, resolved), (2, 1))
        self.assertEqual(
            [c.args[0].status for c in submit.call_args_list],
            ["firing", "resolved"],
        )

    def test_one_failure_does_not_stop_the_rest(self):
        from src.pipe import webhook
        with patch.object(webhook, "submit_anomaly", side_effect=[RuntimeError("boom"), None]) as submit:
            dispatched, resolved = webhook.dispatch_records(
                self._records("firing", "resolved")
            )
        self.assertEqual((dispatched, resolved), (1, 1))
        self.assertEqual(submit.call_count, 2)

    def test_pipeline_health_is_store_only(self):
        from src.pipe import webhook
        records = self._records("firing", "resolved", "firing")
        for r in records[:2]:
            r.labels["category"] = "pipeline_health"
        records[2].labels["category"] = "gpu_hardware"
        with patch.object(webhook, "submit_anomaly") as submit:
            dispatched, resolved = webhook.dispatch_records(records)
        self.assertEqual((dispatched, resolved), (1, 0))
        self.assertEqual([c.args[0].status for c in submit.call_args_list], ["firing"])
        self.assertEqual(webhook.STORE_ONLY_CATEGORIES, frozenset({"pipeline_health"}))


if __name__ == "__main__":
    unittest.main(verbosity=2)
