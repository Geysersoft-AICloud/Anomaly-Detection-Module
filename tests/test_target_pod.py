#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from unittest.mock import patch

from src.models import AnomalyType, GpuMetricRecord
from src.pipe import forwarder
from src.rca.analyzer import ingest_metric, reset_state

_ASSIGNED = (
    'DCGM_FI_DEV_GPU_UTIL{gpu="0",hostname="ip-1",container="workload",namespace="gpu-demo",pod="wl-abc"} 0\n'
    'DCGM_FI_DEV_FB_USED{gpu="0",hostname="ip-1",container="workload",namespace="gpu-demo",pod="wl-abc"} 9500\n'
    'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="ip-1",container="workload",namespace="gpu-demo",pod="wl-abc"} 500\n'
)
_UNASSIGNED = (
    'DCGM_FI_DEV_GPU_UTIL{gpu="0",hostname="ip-2"} 0\n'
    'DCGM_FI_DEV_FB_USED{gpu="0",hostname="ip-2"} 9500\n'
    'DCGM_FI_DEV_FB_FREE{gpu="0",hostname="ip-2"} 500\n'
)


class TestForwarderCarriesTarget(unittest.TestCase):

    def test_assigned_gpu_records_carry_pod_and_namespace(self):
        records = forwarder.extract_metrics(_ASSIGNED)
        self.assertTrue(records)
        for r in records:
            with self.subTest(metric=r["metric_name"]):
                self.assertEqual((r["pod"], r["namespace"]), ("wl-abc", "gpu-demo"))

    def test_unassigned_gpu_records_are_unchanged(self):
        for r in forwarder.extract_metrics(_UNASSIGNED):
            with self.subTest(metric=r["metric_name"]):
                self.assertEqual(set(r), {"timestamp", "node_id", "gpu_id", "metric_name", "value"})


class TestRecordKeepsTargetOutOfTable(unittest.TestCase):

    def _raw(self, **extra):
        raw = {"timestamp": 1756700000, "node_id": "gpu-worker-01", "gpu_id": "0",
               "metric_name": "gpu_utilization", "value": 0.0}
        raw.update(extra)
        return raw

    def test_from_raw_reads_target(self):
        rec = GpuMetricRecord.from_raw(self._raw(pod="wl-abc", namespace="gpu-demo"))
        self.assertEqual((rec.pod, rec.namespace), ("wl-abc", "gpu-demo"))

    def test_target_is_optional(self):
        rec = GpuMetricRecord.from_raw(self._raw())
        self.assertEqual((rec.pod, rec.namespace), ("", ""))

    def test_gpu_metrics_row_has_no_target_columns(self):
        row = GpuMetricRecord.from_raw(self._raw(pod="wl-abc", namespace="gpu-demo")).to_ch_dict()
        self.assertEqual(set(row), {"event_time", "node_id", "gpu_id", "metric_name", "value"})


@patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
class TestRuleEventEvidence(unittest.TestCase):

    def setUp(self):
        reset_state()

    def tearDown(self):
        reset_state()

    def _stall(self, **target):
        ctxs = []
        for i in range(6):
            for name, value in (("gpu_memory_used_pct", 95.0), ("gpu_utilization", 0.0)):
                ctxs += ingest_metric(GpuMetricRecord.from_raw({
                    "timestamp": 1756700000 + i * 15, "node_id": "gpu-worker-01", "gpu_id": "0",
                    "metric_name": name, "value": value, **target,
                }))
        return [c for c in ctxs if c.anomaly_type == AnomalyType.GPU_STALL]

    def test_firing_event_names_target_pod(self):
        [ctx] = self._stall(pod="wl-abc", namespace="gpu-demo")
        self.assertEqual(ctx.evidence["pod"], "wl-abc")
        self.assertEqual(ctx.evidence["namespace"], "gpu-demo")
        self.assertIn("gpu_utilization", ctx.evidence)

    def test_no_target_keeps_evidence_as_before(self):
        [ctx] = self._stall()
        self.assertNotIn("pod", ctx.evidence)
        self.assertNotIn("namespace", ctx.evidence)


if __name__ == "__main__":
    unittest.main(verbosity=2)
