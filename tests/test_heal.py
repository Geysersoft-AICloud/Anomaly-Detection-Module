#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from unittest.mock import patch

from src.models import AnomalyContext, AnomalyType, HealActionType, HealStatus, Severity
from src.heal.executor import decide_action, execute


def _make_ctx(severity: Severity, anomaly_type: AnomalyType = AnomalyType.GPU_TEMP_HIGH) -> AnomalyContext:
    return AnomalyContext(
        anomaly_id="TEST-001",
        detected_at="2026-09-01 04:00:00.000",
        anomaly_type=anomaly_type,
        severity=severity,
        node_id="gpu-node-01",
        gpu_id="0",
        confidence=1.0,
        rule_id="RULE-TEST",
        description="Test anomaly",
        evidence={"gpu_temperature": [90.0]},
    )


class TestDecideAction(unittest.TestCase):

    def test_critical_severity_maps_to_notify(self):
        ctx = _make_ctx(Severity.CRITICAL)
        action = decide_action(ctx)
        self.assertEqual(action.action_type, HealActionType.ALERT_NOTIFY)

    def test_warning_severity_maps_to_notify(self):
        ctx = _make_ctx(Severity.WARNING)
        action = decide_action(ctx)
        self.assertEqual(action.action_type, HealActionType.ALERT_NOTIFY)

    def test_info_severity_non_oom_maps_to_no_action(self):
        ctx = _make_ctx(Severity.INFO, AnomalyType.GPU_STALL)
        action = decide_action(ctx)
        self.assertEqual(action.action_type, HealActionType.NO_ACTION)


class TestExecuteNotify(unittest.TestCase):

    def test_execute_notify_success(self):
        ctx = _make_ctx(Severity.CRITICAL)
        action = decide_action(ctx)
        self.assertEqual(action.action_type, HealActionType.ALERT_NOTIFY)

        result = execute(action)
        self.assertEqual(result.status, HealStatus.SUCCESS)
        self.assertIn("manual approval required", result.result["message"])
        self.assertIsNotNone(result.executed_at)

    def test_execute_no_action(self):
        from src.models import HealAction, HealActionType
        ctx = _make_ctx(Severity.INFO)
        action = HealAction(
            action_id="TEST-NOOP",
            action_type=HealActionType.NO_ACTION,
            anomaly_context=ctx,
        )
        result = execute(action)
        self.assertEqual(result.status, HealStatus.SUCCESS)


class TestExecutePodRestartGuards(unittest.TestCase):

    def _restart_action(self, target_pod=None, evidence=None):
        from src.models import HealAction, HealActionType
        ctx = _make_ctx(Severity.CRITICAL, AnomalyType.POD_OOM)
        ctx.evidence = evidence or {}
        return HealAction(
            action_id="TEST-PR",
            action_type=HealActionType.POD_RESTART,
            anomaly_context=ctx,
            namespace="default",
            target_pod=target_pod,
            target_node="gpu-worker-01",
        )

    @patch("src.heal.executor._delete_pod")
    def test_no_target_pod_fails_without_touching_cluster(self, mock_delete):
        result = execute(self._restart_action(target_pod=None))
        self.assertEqual(result.status, HealStatus.FAILED)
        self.assertIn("target_pod is required", result.result["error"])
        mock_delete.assert_not_called()

    @patch("src.heal.executor._delete_pod")
    @patch("src.heal.executor._get_pod")
    def test_pod_without_owner_is_refused(self, mock_get, mock_delete):
        mock_get.return_value = {"metadata": {"uid": "uid-bare", "ownerReferences": []}}
        result = execute(self._restart_action(target_pod="bare-pod"))
        self.assertEqual(result.status, HealStatus.FAILED)
        self.assertIn("no controller owner", result.result["error"])
        mock_delete.assert_not_called()

    @patch("src.heal.executor._delete_pod")
    @patch("src.heal.executor._get_pod")
    def test_owned_pod_deleted_with_uid(self, mock_get, mock_delete):
        mock_get.return_value = {
            "metadata": {
                "uid": "uid-old",
                "ownerReferences": [{"kind": "ReplicaSet", "name": "rs-x", "controller": True}],
            }
        }
        result = execute(self._restart_action(target_pod="trainer-abc"))
        self.assertEqual(result.status, HealStatus.SUCCESS)
        self.assertEqual(result.result["deleted_pod_uid"], "uid-old")
        mock_delete.assert_called_once_with("trainer-abc", "default", uid="uid-old")


class TestPipelineResolvedGuard(unittest.TestCase):

    def _run(self, status: str):
        from src.heal import pipeline
        ctx = _make_ctx(Severity.CRITICAL)
        ctx.status = status
        with patch.object(pipeline, "save_anomaly_context") as save,              patch.object(pipeline, "forward_to_management") as forward,              patch.object(pipeline, "decide_action") as decide,              patch("src.config.HEAL_ENABLED", True):
            pipeline.handle_anomaly(ctx)
        return save, forward, decide

    def test_resolved_is_recorded_and_forwarded_but_not_acted_on(self):
        save, forward, decide = self._run("resolved")
        save.assert_called_once()
        forward.assert_called_once()
        decide.assert_not_called()

    def test_firing_still_runs_heal(self):
        save, forward, decide = self._run("firing")
        save.assert_called_once()
        forward.assert_called_once()
        decide.assert_called_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
