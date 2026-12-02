#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from unittest.mock import patch

from src.models import AnomalyType, GpuMetricRecord, Severity
from src.rca.analyzer import ingest_metric, reset_state


def _make_metric(metric_name: str, value: float,
                 node: str = "gpu-node-01", gpu: str = "0",
                 ts: float = 1756700000.0) -> GpuMetricRecord:
    return GpuMetricRecord.from_raw({
        "timestamp": ts,
        "node_id": node,
        "gpu_id": gpu,
        "metric_name": metric_name,
        "value": value,
    })


_no_duration = patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)


def _feed(records) -> list:
    collected = []
    for rec in records:
        collected.extend(ingest_metric(rec))
    return collected


class TestRcaGpuTempHigh(unittest.TestCase):

    def setUp(self):
        self.node = "test-temp-node"
        self.gpu = "0"
        reset_state()

    def test_no_anomaly_below_threshold(self):
        rec = _make_metric("gpu_temperature", 70.0, self.node, self.gpu)
        anomalies = ingest_metric(rec)
        temp_anomalies = [a for a in anomalies if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        self.assertEqual(len(temp_anomalies), 0)

    @_no_duration
    def test_anomaly_above_threshold(self):
        rec = _make_metric("gpu_temperature", 90.0, self.node, self.gpu)
        anomalies = ingest_metric(rec)
        temp_anomalies = [a for a in anomalies if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        self.assertEqual(len(temp_anomalies), 1)
        ctx = temp_anomalies[0]
        self.assertEqual(ctx.severity, Severity.WARNING)
        self.assertEqual(ctx.confidence, 1.0)
        self.assertIn("RULE-GPU-TEMP-HIGH", ctx.rule_id)
        self.assertEqual(ctx.node_id, self.node)
        self.assertEqual(ctx.gpu_id, self.gpu)


class TestRcaGpuMemLeak(unittest.TestCase):

    def setUp(self):
        self.node = "test-mem-node"
        self.gpu = "1"
        reset_state()

    def test_no_anomaly_insufficient_samples(self):
        collected = []
        for i in range(3):
            collected.extend(ingest_metric(_make_metric("gpu_memory_used_pct", 95.0, self.node, self.gpu, ts=float(1756700000 + i))))
        mem_anomalies = [a for a in collected if a.anomaly_type == AnomalyType.GPU_MEM_LEAK]
        self.assertEqual(len(mem_anomalies), 0)

    @_no_duration
    def test_anomaly_sustained_high_memory(self):
        collected = _feed(
            _make_metric("gpu_memory_used_pct", 91.0 + i, self.node, self.gpu, ts=float(1756700010 + i))
            for i in range(6)
        )
        mem_anomalies = [a for a in collected if a.anomaly_type == AnomalyType.GPU_MEM_LEAK]
        self.assertGreater(len(mem_anomalies), 0)
        self.assertEqual(mem_anomalies[0].severity, Severity.WARNING)


class TestRcaGpuStall(unittest.TestCase):

    def setUp(self):
        self.node = "test-stall-node"
        self.gpu = "2"
        reset_state()

    @_no_duration
    def test_stall_detected(self):
        for i in range(6):
            ingest_metric(_make_metric("gpu_memory_used_pct", 95.0, self.node, self.gpu, ts=float(1756710000 + i)))
        anomalies = _feed(
            _make_metric("gpu_utilization", 1.0, self.node, self.gpu, ts=float(1756710010 + i))
            for i in range(6)
        )
        stall = [a for a in anomalies if a.anomaly_type == AnomalyType.GPU_STALL]
        self.assertGreater(len(stall), 0)
        self.assertIn("RULE-GPU-STALL", stall[0].rule_id)


if __name__ == "__main__":
    unittest.main(verbosity=2)
