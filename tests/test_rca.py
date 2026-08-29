#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from src.models import AnomalyType, GpuMetricRecord, Severity
from src.rca.analyzer import ingest_metric, analyze_alert_event, reset_state
from src.pipe.normalizer import parse_alertmanager_payload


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

    def test_anomaly_above_threshold(self):
        rec = _make_metric("gpu_temperature", 90.0, self.node, self.gpu)
        anomalies = ingest_metric(rec)
        temp_anomalies = [a for a in anomalies if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        self.assertEqual(len(temp_anomalies), 1)
        ctx = temp_anomalies[0]
        self.assertEqual(ctx.severity, Severity.CRITICAL)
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
        for i in range(3):  # CONSECUTIVE_SAMPLES=5 미만
            collected.extend(ingest_metric(_make_metric("gpu_memory_used", 95.0, self.node, self.gpu, ts=float(1756700000 + i))))
        mem_anomalies = [a for a in collected if a.anomaly_type == AnomalyType.GPU_MEM_LEAK]
        self.assertEqual(len(mem_anomalies), 0)

    def test_anomaly_sustained_high_memory(self):
        # 쿨다운 때문에 5번째 샘플에서 한 번만 나오므로 루프 전체를 모아서 본다
        collected = []
        for i in range(6):
            collected.extend(ingest_metric(_make_metric("gpu_memory_used", 95.0, self.node, self.gpu, ts=float(1756700010 + i))))
        mem_anomalies = [a for a in collected if a.anomaly_type == AnomalyType.GPU_MEM_LEAK]
        self.assertGreater(len(mem_anomalies), 0)
        self.assertEqual(mem_anomalies[0].severity, Severity.WARNING)


class TestRcaCooldown(unittest.TestCase):

    def setUp(self):
        self.node = "test-cooldown-node"
        self.gpu = "3"
        reset_state()

    def test_duplicate_detection_suppressed(self):
        first = ingest_metric(_make_metric("gpu_temperature", 90.0, self.node, self.gpu, ts=1756720000.0))
        second = ingest_metric(_make_metric("gpu_temperature", 91.0, self.node, self.gpu, ts=1756720001.0))
        temp_first = [a for a in first if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        temp_second = [a for a in second if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        self.assertEqual(len(temp_first), 1)
        self.assertEqual(len(temp_second), 0)

    def test_different_gpu_not_suppressed(self):
        first = ingest_metric(_make_metric("gpu_temperature", 90.0, self.node, "0", ts=1756720010.0))
        other = ingest_metric(_make_metric("gpu_temperature", 92.0, self.node, "1", ts=1756720011.0))
        self.assertEqual(len([a for a in first if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]), 1)
        self.assertEqual(len([a for a in other if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]), 1)


class TestRcaGpuStall(unittest.TestCase):

    def setUp(self):
        self.node = "test-stall-node"
        self.gpu = "2"
        reset_state()

    def test_stall_detected(self):
        for i in range(6):
            ingest_metric(_make_metric("gpu_memory_used", 95.0, self.node, self.gpu, ts=float(1756710000 + i)))
        anomalies = ingest_metric(_make_metric("gpu_utilization", 1.0, self.node, self.gpu, ts=1756710010.0))
        stall = [a for a in anomalies if a.anomaly_type == AnomalyType.GPU_STALL]
        self.assertGreater(len(stall), 0)
        self.assertIn("RULE-GPU-STALL", stall[0].rule_id)


class TestRcaAlertEvent(unittest.TestCase):

    def _make_payload(self):
        return {
            "alerts": [{
                "status": "firing",
                "labels": {"alertname": "GPUTemperatureHigh", "severity": "critical", "instance": "node-01"},
                "annotations": {"summary": "GPU temp high"},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "0001-01-01T00:00:00Z",
                "fingerprint": "testfp0001",
            }]
        }

    def test_alert_event_to_anomaly_context(self):
        records = parse_alertmanager_payload(self._make_payload())
        ctx = analyze_alert_event(records[0])
        self.assertEqual(ctx.anomaly_type, AnomalyType.ALERT_FIRING)
        self.assertEqual(ctx.severity, Severity.CRITICAL)
        self.assertIn("GPUTemperatureHigh", ctx.description)
        self.assertEqual(ctx.confidence, 1.0)
        self.assertEqual(ctx.node_id, "node-01")


if __name__ == "__main__":
    unittest.main(verbosity=2)
