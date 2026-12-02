#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest

from src.models import AnomalyType, Severity
from src.pipe.normalizer import parse_alertmanager_payload
from src.rca.analyzer import analyze_alert_event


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


class TestRcaAlertTypeMapping(unittest.TestCase):

    def _ctx(self, alertname: str, severity: str = "critical"):
        payload = {
            "alerts": [{
                "status": "firing",
                "labels": {
                    "alertname": alertname,
                    "severity": severity,
                    "node": "gpu-worker-01",
                    "gpu": "0",
                },
                "annotations": {"summary": alertname + " fired"},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "0001-01-01T00:00:00Z",
                "fingerprint": "mapfp000001",
            }]
        }
        return analyze_alert_event(parse_alertmanager_payload(payload)[0])

    def test_all_seven_production_alerts_get_distinct_types(self):
        expected = {
            "GPUCriticalXIDError": AnomalyType.ALERT_GPU_XID_CRITICAL,
            "GPUWarningXIDError": AnomalyType.ALERT_GPU_XID_WARNING,
            "GPUPCIeReplayIncrease": AnomalyType.ALERT_GPU_PCIE_REPLAY,
            "GPUPowerSensorMissingOrInvalid": AnomalyType.ALERT_GPU_POWER_SENSOR,
            "GPULowUtilization": AnomalyType.ALERT_GPU_LOW_UTIL,
            "GPUVRAMOOMRisk": AnomalyType.ALERT_GPU_VRAM_OOM_RISK,
            "GPUMemoryCopyUtilizationHigh": AnomalyType.ALERT_GPU_MEMCOPY_HIGH,
        }
        for alertname, anomaly_type in expected.items():
            with self.subTest(alertname=alertname):
                self.assertEqual(self._ctx(alertname).anomaly_type, anomaly_type)
        self.assertEqual(len(set(expected.values())), 7)

    def test_rule_id_carries_actual_alertname(self):
        ctx = self._ctx("GPUPCIeReplayIncrease")
        self.assertEqual(ctx.rule_id, "GPUPCIeReplayIncrease")

    def test_unmapped_alert_falls_back_to_alert_firing(self):
        ctx = self._ctx("SomeNewAlertNobodyMapped")
        self.assertEqual(ctx.anomaly_type, AnomalyType.ALERT_FIRING)
        self.assertEqual(ctx.rule_id, "SomeNewAlertNobodyMapped")

    def test_severity_still_comes_from_alert_label(self):
        self.assertEqual(self._ctx("GPULowUtilization", severity="info").severity, Severity.INFO)
        self.assertEqual(self._ctx("GPUVRAMOOMRisk", severity="critical").severity, Severity.CRITICAL)


class TestRcaPodOomClassification(unittest.TestCase):

    def _ctx(self, alertname: str, extra_labels: dict | None = None):
        payload = {
            "alerts": [{
                "status": "firing",
                "labels": {
                    "alertname": alertname,
                    "severity": "critical",
                    "node": "gpu-worker-01",
                    **(extra_labels or {}),
                },
                "annotations": {"summary": alertname},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "0001-01-01T00:00:00Z",
                "fingerprint": "oomfp000001",
            }]
        }
        return analyze_alert_event(parse_alertmanager_payload(payload)[0])

    def test_reason_label_classifies_as_pod_oom(self):
        ctx = self._ctx("KubePodContainerTerminated", {"reason": "OOMKilled", "pod": "trainer-abc"})
        self.assertEqual(ctx.anomaly_type, AnomalyType.POD_OOM)
        self.assertEqual(ctx.evidence["pod"], "trainer-abc")

    def test_vram_oom_risk_is_not_pod_oom(self):
        ctx = self._ctx("GPUVRAMOOMRisk")
        self.assertNotEqual(ctx.anomaly_type, AnomalyType.POD_OOM)
        self.assertEqual(ctx.anomaly_type, AnomalyType.ALERT_GPU_VRAM_OOM_RISK)

    def test_alertname_alone_does_not_classify_as_pod_oom(self):
        ctx = self._ctx("PodOOMKilled")
        self.assertEqual(ctx.anomaly_type, AnomalyType.ALERT_FIRING)


class TestRcaAlertNodeLabel(unittest.TestCase):

    def _ctx_from_labels(self, extra_labels: dict):
        payload = {
            "alerts": [{
                "status": "firing",
                "labels": {
                    "alertname": "GPUCriticalXIDError",
                    "severity": "critical",
                    **extra_labels,
                },
                "annotations": {"summary": "XID 79"},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "0001-01-01T00:00:00Z",
                "fingerprint": "nodelabelfp01",
            }]
        }
        return analyze_alert_event(parse_alertmanager_payload(payload)[0])

    def test_real_dcgm_label_set_resolves_to_k8s_node_name(self):
        ctx = self._ctx_from_labels({
            "node": "gpu-worker-01",
            "instance": "172.31.23.129:9400",
            "Hostname": "ip-172-31-23-129",
            "job": "dcgm-exporter",
            "gpu": "0",
        })
        self.assertEqual(ctx.node_id, "gpu-worker-01")

    def test_falls_back_to_instance_when_node_label_missing(self):
        ctx = self._ctx_from_labels({"instance": "172.31.23.129:9400"})
        self.assertEqual(ctx.node_id, "172.31.23.129:9400")

    def test_empty_node_label_falls_through(self):
        ctx = self._ctx_from_labels({"node": "", "instance": "172.31.23.129:9400"})
        self.assertEqual(ctx.node_id, "172.31.23.129:9400")

    def test_unknown_when_no_node_labels(self):
        ctx = self._ctx_from_labels({})
        self.assertEqual(ctx.node_id, "unknown")


class TestRcaAlertStatusPropagation(unittest.TestCase):

    def _ctx(self, status: str):
        payload = {
            "alerts": [{
                "status": status,
                "labels": {
                    "alertname": "GPUCriticalXIDError",
                    "severity": "critical",
                    "node": "gpu-worker-01",
                },
                "annotations": {"summary": "XID 79"},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "2026-09-01T05:00:00.000Z",
                "fingerprint": "statusfp0001",
            }]
        }
        return analyze_alert_event(parse_alertmanager_payload(payload)[0])

    def test_firing_alert_carries_firing_status(self):
        self.assertEqual(self._ctx("firing").status, "firing")

    def test_resolved_alert_carries_resolved_status(self):
        self.assertEqual(self._ctx("resolved").status, "resolved")

    def test_pod_oom_path_also_carries_status(self):
        payload = {
            "alerts": [{
                "status": "resolved",
                "labels": {
                    "alertname": "PodOOMKilled",
                    "severity": "critical",
                    "node": "gpu-worker-01",
                    "reason": "OOMKilled",
                },
                "annotations": {},
                "startsAt": "2026-09-01T04:00:00.000Z",
                "endsAt": "2026-09-01T05:00:00.000Z",
                "fingerprint": "oomstatusfp01",
            }]
        }
        ctx = analyze_alert_event(parse_alertmanager_payload(payload)[0])
        self.assertEqual(ctx.anomaly_type, AnomalyType.POD_OOM)
        self.assertEqual(ctx.status, "resolved")


class TestRcaAlertEpisodeId(unittest.TestCase):

    def _ctx(self, status="firing", starts_at="2026-09-01T04:00:00.000Z",
             fingerprint="episodefp0001", extra_labels=None):
        labels = {"alertname": "GPUCriticalXIDError", "severity": "critical", "node": "gpu-worker-01"}
        labels.update(extra_labels or {})
        payload = {"alerts": [{
            "status": status, "labels": labels, "annotations": {},
            "startsAt": starts_at, "endsAt": "2026-09-01T05:00:00.000Z", "fingerprint": fingerprint,
        }]}
        return analyze_alert_event(parse_alertmanager_payload(payload)[0])

    def test_firing_and_resolved_share_episode_id(self):
        self.assertEqual(self._ctx("firing").episode_id, self._ctx("resolved").episode_id)

    def test_refire_with_new_starts_at_is_a_new_episode(self):
        first = self._ctx(starts_at="2026-09-01T04:00:00.000Z").episode_id
        again = self._ctx(starts_at="2026-09-01T06:00:00.000Z").episode_id
        self.assertNotEqual(first, again)

    def test_same_instant_in_different_precision_is_same_episode(self):
        self.assertEqual(
            self._ctx(starts_at="2026-09-01T04:00:00Z").episode_id,
            self._ctx(starts_at="2026-09-01T04:00:00.000Z").episode_id,
        )

    def test_format_matches_rule_path(self):
        episode_id = self._ctx().episode_id
        self.assertRegex(episode_id, r"^[0-9a-f]{12}$")

    def test_pod_oom_path_also_carries_episode_id(self):
        firing = self._ctx("firing", extra_labels={"alertname": "PodOOMKilled", "reason": "OOMKilled"})
        resolved = self._ctx("resolved", extra_labels={"alertname": "PodOOMKilled", "reason": "OOMKilled"})
        self.assertEqual(firing.anomaly_type, AnomalyType.POD_OOM)
        self.assertIsNotNone(firing.episode_id)
        self.assertEqual(firing.episode_id, resolved.episode_id)


if __name__ == "__main__":
    unittest.main(verbosity=2)
