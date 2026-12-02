#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import os
import threading
import time
import unittest
from unittest.mock import patch, MagicMock

from src import config
from src.heal import pipeline
from src.models import AnomalyContext, AnomalyType, HealAction, HealActionType, HealStatus, Severity


def _ctx(i=0):
    return AnomalyContext(
        anomaly_id=f"A-{i}", detected_at="2026-09-01 04:00:00.000", anomaly_type=AnomalyType.GPU_TEMP_HIGH,
        severity=Severity.CRITICAL, node_id="gpu-worker-01", gpu_id="0", confidence=1.0,
        rule_id="RULE-GPU-TEMP-HIGH", description="hot", evidence={},
    )


class TestHandleAnomaly(unittest.TestCase):

    def setUp(self):
        pipeline._reset_for_tests()

    @patch("src.heal.pipeline.verify")
    @patch("src.heal.pipeline.execute")
    @patch("src.heal.pipeline.decide_action")
    @patch("src.heal.pipeline.forward_to_management")
    @patch("src.heal.pipeline.save_anomaly_context", side_effect=RuntimeError("ch down"))
    def test_steps_are_independent(self, mock_save, mock_forward, mock_decide, mock_execute, mock_verify):
        action = HealAction(action_id="H", action_type=HealActionType.ALERT_NOTIFY, anomaly_context=_ctx())
        action.status = HealStatus.SUCCESS
        mock_decide.return_value = action
        mock_execute.return_value = action
        mock_verify.return_value = action
        with patch.object(config, "HEAL_ENABLED", True):
            pipeline.handle_anomaly(_ctx())
        mock_save.assert_called_once()
        mock_forward.assert_called_once()
        mock_decide.assert_called_once()
        mock_execute.assert_called_once_with(action)
        mock_verify.assert_called_once_with(action)

    @patch("src.heal.pipeline.decide_action")
    @patch("src.heal.pipeline.forward_to_management")
    @patch("src.heal.pipeline.save_anomaly_context")
    def test_heal_disabled_short_circuits(self, mock_save, mock_forward, mock_decide):
        with patch.object(config, "HEAL_ENABLED", False):
            pipeline.handle_anomaly(_ctx())
        mock_save.assert_called_once()
        mock_forward.assert_called_once()
        mock_decide.assert_not_called()


class TestQueueAndShutdown(unittest.TestCase):

    def setUp(self):
        pipeline._reset_for_tests()
        if os.path.exists(config.FAILED_ANOMALY_QUEUE_PATH):
            os.remove(config.FAILED_ANOMALY_QUEUE_PATH)

    def tearDown(self):
        pipeline._reset_for_tests()

    def test_worker_processes_submitted_items(self):
        handled = []
        with patch("src.heal.pipeline.handle_anomaly", side_effect=lambda ctx: handled.append(ctx.anomaly_id)):
            pipeline.submit_anomaly(_ctx(1))
            pipeline.submit_anomaly(_ctx(2))
            deadline = time.time() + 5
            while len(handled) < 2 and time.time() < deadline:
                time.sleep(0.05)
        self.assertEqual(sorted(handled), ["A-1", "A-2"])

    def test_shutdown_dumps_unprocessed_items(self):
        for i in range(3):
            pipeline._queue.put_nowait(_ctx(i))
        dumped = pipeline.shutdown(grace_seconds=0.2)
        self.assertEqual(dumped, 3)
        with open(config.FAILED_ANOMALY_QUEUE_PATH, encoding="utf-8") as fp:
            records = [json.loads(l) for l in fp if l.strip()]
        self.assertEqual([r["event"]["anomaly_id"] for r in records], ["A-0", "A-1", "A-2"])
        self.assertTrue(all(r["reason"] == "shutdown" for r in records))
        restored = AnomalyContext.from_dict(records[0]["event"])
        self.assertEqual(restored.anomaly_type, AnomalyType.GPU_TEMP_HIGH)

    def test_submit_after_shutdown_dumps_directly(self):
        pipeline.shutdown(grace_seconds=0)
        pipeline.submit_anomaly(_ctx(9))
        with open(config.FAILED_ANOMALY_QUEUE_PATH, encoding="utf-8") as fp:
            records = [json.loads(l) for l in fp if l.strip()]
        self.assertEqual(records[-1]["event"]["anomaly_id"], "A-9")

    def test_shutdown_waits_for_in_flight_item(self):
        started = threading.Event()
        release = threading.Event()
        done = []

        def slow(ctx):
            started.set()
            release.wait(5)
            done.append(ctx.anomaly_id)

        with patch("src.heal.pipeline.handle_anomaly", side_effect=slow):
            pipeline.submit_anomaly(_ctx(7))
            self.assertTrue(started.wait(5))
            t = threading.Thread(target=lambda: release.set() if time.sleep(0.3) is None else None)
            t.start()
            dumped = pipeline.shutdown(grace_seconds=5)
            t.join()
        self.assertEqual(dumped, 0)
        self.assertEqual(done, ["A-7"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
