#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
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

    def test_stall_info_maps_to_pod_restart(self):
        ctx = _make_ctx(Severity.INFO, AnomalyType.GPU_STALL)
        action = decide_action(ctx)
        self.assertEqual(action.action_type, HealActionType.POD_RESTART)


class TestExecuteNotify(unittest.TestCase):

    def test_execute_notify_success(self):
        # ALERT_NOTIFY는 K8s 호출 없이 SUCCESS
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


if __name__ == "__main__":
    unittest.main(verbosity=2)
