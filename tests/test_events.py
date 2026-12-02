#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest
from unittest.mock import patch

from src import config
from src.models import AnomalyContext, AnomalyType, Severity
from src.pipe.normalizer import parse_alertmanager_payload
from src.pipe.storage import save_anomaly_context
from src.rca import events
from src.rca.analyzer import analyze_alert_event


def _ctx(alertname: str, severity: str = "warning", annotations: dict | None = None, **labels):
    payload = {"alerts": [{
        "status": "firing",
        "labels": {"alertname": alertname, "severity": severity, "node": "gpu-worker-01", **labels},
        "annotations": annotations or {"summary": alertname + " fired"},
        "startsAt": "2026-10-05T04:00:00.000Z",
        "endsAt": "0001-01-01T00:00:00Z",
        "fingerprint": "evfp00000001",
    }]}
    return analyze_alert_event(parse_alertmanager_payload(payload)[0])


class TestClassificationOrder(unittest.TestCase):

    def test_production_gpu_alert_stays_on_alert_map(self):
        ctx = _ctx("GPUVRAMOOMRisk", "critical")
        self.assertEqual((ctx.anomaly_type, ctx.taxonomy), (AnomalyType.ALERT_GPU_VRAM_OOM_RISK, "ANOM-RES-02"))
        self.assertNotIn("manual_items", ctx.evidence)

    def test_alert_map_wins_over_reason_dictionary(self):
        ctx = _ctx("GPUWarningXIDError", reason="BackOff")
        self.assertEqual(ctx.anomaly_type, AnomalyType.ALERT_GPU_XID_WARNING)

    def test_dictionary_pattern_classifies_and_keeps_alertname_as_rule_id(self):
        ctx = _ctx("KubePodCrashLooping", "critical", namespace="ml", pod="train-0")
        self.assertEqual(ctx.anomaly_type, AnomalyType.POD_CRASHLOOP)
        self.assertEqual(ctx.rule_id, "KubePodCrashLooping")
        self.assertEqual(ctx.severity, Severity.WARNING)
        self.assertEqual(ctx.taxonomy, "ANOM-JOB-01")
        self.assertEqual(ctx.evidence["manual_items"], ["#43"])
        self.assertEqual((ctx.evidence["pod"], ctx.evidence["namespace"]), ("train-0", "ml"))
        self.assertIn("반복 재시작", ctx.description)

    def test_dictionary_without_severity_follows_label(self):
        self.assertEqual(_ctx("HostHighCpuLoad", "critical").severity, Severity.CRITICAL)
        self.assertEqual(_ctx("HostHighCpuLoad", "warning").severity, Severity.WARNING)

    def test_definition_doc_alertnames_classify_to_item_and_doc_severity(self):
        cases = [
            ("HostMemoryUnderMemoryPressure", AnomalyType.HOST_OOM, "#10", Severity.WARNING),
            ("HostOutOfMemory", AnomalyType.HOST_OOM, "#14", Severity.WARNING),
            ("HostOutOfDiskSpace", AnomalyType.HOST_DISK_FULL, "#18", Severity.CRITICAL),
            ("HostOutOfInodes", AnomalyType.HOST_DISK_FULL, "#19", Severity.CRITICAL),
            ("HostHighCPULoad", AnomalyType.HOST_CPU_HIGH, "#11", Severity.WARNING),
            ("KubernetesNodeNotReady", AnomalyType.NODE_NOT_READY, "#27", Severity.CRITICAL),
            ("KubeletInstanceUnreachable", AnomalyType.KUBELET_DOWN, "#30", Severity.CRITICAL),
            ("KubeNodeEviction", AnomalyType.POD_EVICTED, "#37", Severity.INFO),
            ("KubernetesPodCrashLooping", AnomalyType.POD_CRASHLOOP, "#43", Severity.WARNING),
            ("KubernetesStatefulSetReplicasMismatch", AnomalyType.REPLICAS_MISMATCH, "#46", Severity.WARNING),
            ("KubernetesCronJobFailing", AnomalyType.JOB_FAILED, "#52", Severity.CRITICAL),
            ("KubernetesVolumeFullInFourDays", AnomalyType.VOLUME_FULL, "#60", Severity.CRITICAL),
            ("KubernetesAPIClientErrors", AnomalyType.K8S_API_ERRORS, "#74", Severity.CRITICAL),
            ("KubernetesAPIServerLatency", AnomalyType.K8S_API_LATENCY, "#76", Severity.WARNING),
        ]
        for name, atype, item, sev in cases:
            with self.subTest(name=name):
                ctx = _ctx(name, "info")
                self.assertEqual((ctx.anomaly_type, ctx.evidence["manual_items"], ctx.severity, ctx.rule_id),
                                 (atype, [item], sev, name))
                self.assertTrue(ctx.taxonomy)
        self.assertEqual(len(events.DOC_ALERTNAMES), 49)
        self.assertEqual(len({c.manual_items for c in events.DOC_ALERTNAMES.values()}), 49)

    def test_definition_doc_names_without_type_stay_unclassified(self):
        for name in ("KubernetesNodeNetworkUnavailable", "KubernetesContainerOomKiller", "KubeCPUOvercommit",
                     "kubernetesnodenotready"):
            with self.subTest(name=name):
                self.assertEqual(_ctx(name).anomaly_type, AnomalyType.ALERT_FIRING)


    def test_reason_label_classifies(self):
        self.assertEqual(_ctx("SomeCustomAlert", reason="FailedScheduling").anomaly_type, AnomalyType.JOB_NOT_STARTING)

    def test_failed_create_is_quota_only_with_message(self):
        quota = _ctx("SomeCustomAlert", reason="FailedCreate",
                     annotations={"message": "pods is forbidden: exceeded quota: gpu-quota"})
        self.assertEqual(quota.anomaly_type, AnomalyType.QUOTA_EXCEEDED)
        self.assertEqual(_ctx("SomeCustomAlert", reason="FailedCreate").anomaly_type, AnomalyType.ALERT_FIRING)

    def test_unknown_alert_falls_back_to_alert_firing(self):
        ctx = _ctx("TotallyNewAlert")
        self.assertEqual((ctx.anomaly_type, ctx.taxonomy, ctx.rule_id),
                         (AnomalyType.ALERT_FIRING, "", "TotallyNewAlert"))


class TestPodOomStaysOnReason(unittest.TestCase):

    def test_oom_alertnames_without_reason_are_not_pod_oom(self):
        for name in ("KubePodOOMKilled", "ContainerOOMKilled", "pod_oom_killed", "OOM"):
            self.assertEqual(_ctx(name).anomaly_type, AnomalyType.ALERT_FIRING, name)

    def test_reason_oomkilled_is_pod_oom_with_contract_fields(self):
        ctx = _ctx("KubePodCrashLooping", reason="OOMKilled", pod="train-0")
        self.assertEqual((ctx.anomaly_type, ctx.rule_id), (AnomalyType.POD_OOM, "RULE-POD-OOM"))
        self.assertEqual((ctx.taxonomy, ctx.source_path), ("ANOM-RES-02", "event"))

    def test_dictionary_has_no_oom_entry(self):
        self.assertNotIn("oomkilled", events.REASON_MAP)
        classes = list(events.REASON_MAP.values()) + [c for _, c in events.ALERTNAME_PATTERNS]
        self.assertNotIn(AnomalyType.POD_OOM, {c.anomaly_type for c in classes})


class TestSyntheticAlerts(unittest.TestCase):

    def test_synthetic_alerts_get_dedicated_types(self):
        vram = _ctx("SyntheticGPUVRAMOOMRisk", "critical", pipeline="synthetic", category="synthetic_gpu")
        copy = _ctx("SyntheticGPUMemoryCopyHigh", pipeline="synthetic")
        self.assertEqual(vram.anomaly_type, AnomalyType.ALERT_SYNTHETIC_GPU_VRAM_OOM_RISK)
        self.assertEqual(copy.anomaly_type, AnomalyType.ALERT_SYNTHETIC_GPU_MEMCOPY_HIGH)
        self.assertEqual((vram.node_id, vram.taxonomy), ("gpu-worker-01", ""))
        self.assertNotEqual(vram.anomaly_type, AnomalyType.ALERT_GPU_VRAM_OOM_RISK)


class TestContractFields(unittest.TestCase):

    def test_alert_path_fields(self):
        ctx = _ctx("GPUPCIeReplayIncrease")
        self.assertEqual((ctx.taxonomy, ctx.model_version, ctx.source_path, ctx.operator_label),
                         ("ANOM-RES-08", config.RCA_MODEL_VERSION, "event", None))
        self.assertEqual(ctx.status, "firing")
        self.assertTrue(ctx.episode_id)

    def test_every_dictionary_class_has_taxonomy(self):
        for cls in list(events.REASON_MAP.values()) + [c for _, c in events.ALERTNAME_PATTERNS]:
            self.assertTrue(cls.taxonomy.startswith("ANOM-"), cls)

    def test_from_dict_round_trip_and_defaults(self):
        ctx = _ctx("KubeNodeNotReady")
        ctx.operator_label = "true_positive"
        back = AnomalyContext.from_dict(ctx.to_dict())
        self.assertEqual(back, ctx)
        old = ctx.to_dict()
        for key in ("taxonomy", "model_version", "source_path", "operator_label"):
            del old[key]
        legacy = AnomalyContext.from_dict(old)
        self.assertEqual((legacy.taxonomy, legacy.model_version, legacy.source_path, legacy.operator_label),
                         ("", "rule-v1", "metric", None))
        self.assertEqual((legacy.status, legacy.episode_id), (ctx.status, ctx.episode_id))

    def test_observability_checkers_carry_taxonomy(self):
        from src.rca import blackout, integrity
        blackout.reset()
        try:
            blackout.observe("obs-node", "0", now=1000.0)
            [gap] = blackout.check(now=1000.0 + config.RULE_GPU_BLACKOUT_SECONDS + 1)
        finally:
            blackout.reset()
        pipe = integrity._context("counter_reset", "resolved", "ep0000000001", "pipeline", 1000.0, {})
        self.assertEqual((gap.taxonomy, gap.source_path), ("ANOM-OBS-01", "metric"))
        self.assertEqual((pipe.taxonomy, pipe.source_path), ("ANOM-OBS-02", "metric"))

    def test_storage_row_labels_carry_fields(self):
        with patch("src.pipe.storage.bulk_insert_with_retry") as insert:
            save_anomaly_context(_ctx("KubeletDown", "critical"))
        [row] = insert.call_args[0][1]
        labels = row["labels"]
        self.assertEqual((labels["taxonomy"], labels["source_path"], labels["model_version"]),
                         ("ANOM-OBS-01", "event", config.RCA_MODEL_VERSION))
        self.assertEqual(labels["anomaly_type"], "RULE-KUBELET-DOWN")
        self.assertIn("episode_id", labels)

    def test_storage_row_labels_carry_manual_items(self):
        ctx = _ctx("KubeletDown", "critical")
        bare = _ctx("GPUVRAMOOMRisk", "critical")
        with patch("src.pipe.storage.bulk_insert_with_retry") as insert:
            save_anomaly_context(ctx)
            save_anomaly_context(bare)
        rows = [c[0][1][0] for c in insert.call_args_list]
        self.assertEqual(ctx.evidence["manual_items"], ["#29", "#30"])
        self.assertEqual([r["labels"]["manual_items"] for r in rows], ["#29,#30", ""])


if __name__ == "__main__":
    unittest.main(verbosity=2)
