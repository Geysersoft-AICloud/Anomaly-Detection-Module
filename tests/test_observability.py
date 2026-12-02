#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest
from unittest.mock import patch

from src import config
from src.models import AnomalyType, GpuMetricRecord, to_clickhouse_ts
from src.pipe import receiver
from src.rca import blackout, integrity

T0 = 1_791_190_000.0


def _rec(node="gpu-worker-01", gpu="0", metric="gpu_utilization", value=50.0, ts=T0):
    return GpuMetricRecord(event_time=to_clickhouse_ts(ts), node_id=node, gpu_id=gpu,
                           metric_name=metric, value=value)


class TestBlackout(unittest.TestCase):

    def setUp(self):
        blackout.reset()

    def test_fires_once_then_resolves_with_same_episode(self):
        blackout.observe("gpu-worker-01", "0", now=T0)
        self.assertEqual(blackout.check(now=T0 + config.RULE_GPU_BLACKOUT_SECONDS - 1), [])
        fired = blackout.check(now=T0 + config.RULE_GPU_BLACKOUT_SECONDS + 1)
        self.assertEqual(len(fired), 1)
        ctx = fired[0]
        self.assertEqual((ctx.anomaly_type, ctx.status, ctx.node_id, ctx.gpu_id),
                         (AnomalyType.GPU_METRIC_BLACKOUT, "firing", "gpu-worker-01", "0"))
        self.assertEqual(blackout.check(now=T0 + 10_000), [])
        resolved = blackout.observe("gpu-worker-01", "0", now=T0 + 10_001)
        self.assertEqual((resolved.status, resolved.episode_id), ("resolved", ctx.episode_id))
        self.assertEqual(blackout.snapshot(now=T0 + 10_001)["in_blackout"], [])

    def test_normal_samples_produce_nothing(self):
        for i in range(10):
            self.assertIsNone(blackout.observe("gpu-worker-01", "0", now=T0 + i * 15))
        self.assertEqual(blackout.check(now=T0 + 150), [])

    def test_new_episode_after_recovery(self):
        blackout.observe("n", "0", now=T0)
        first = blackout.check(now=T0 + 200)[0]
        blackout.observe("n", "0", now=T0 + 201)
        second = blackout.check(now=T0 + 500)[0]
        self.assertNotEqual(first.episode_id, second.episode_id)


class TestIntegrity(unittest.TestCase):

    def setUp(self):
        integrity.reset()

    def test_signals_per_sample(self):
        self.assertEqual(integrity.observe(_rec(metric="gpu_pcie_replay_counter", value=5), now=T0), [])
        self.assertEqual(integrity.observe(_rec(metric="gpu_pcie_replay_counter", value=2, ts=T0 + 15),
                                           now=T0 + 15), ["counter_reset"])
        self.assertEqual(integrity.observe(_rec(ts=T0 - 600), now=T0 + 15), [])
        self.assertEqual(integrity.observe(_rec(ts=T0 - 1200), now=T0 + 16), ["timestamp_regression"])
        future = config.PIPE_INTEGRITY_FUTURE_SECONDS + 10
        self.assertIn("future_timestamp", integrity.observe(_rec(gpu="1", ts=T0 + future), now=T0))

    def test_single_entity_does_not_fire_but_multiple_do_then_resolve(self):
        integrity.observe(_rec(metric="gpu_pcie_replay_counter", value=5), now=T0)
        integrity.observe(_rec(metric="gpu_pcie_replay_counter", value=1, ts=T0 + 15), now=T0 + 15)
        self.assertEqual(integrity.check(now=T0 + 16), [])
        integrity.observe(_rec(node="gpu-worker-02", metric="gpu_pcie_replay_counter", value=5), now=T0)
        integrity.observe(_rec(node="gpu-worker-02", metric="gpu_pcie_replay_counter", value=1, ts=T0 + 15),
                          now=T0 + 17)
        fired = integrity.check(now=T0 + 18)
        self.assertEqual(len(fired), 1)
        ctx = fired[0]
        self.assertEqual((ctx.anomaly_type, ctx.status, ctx.node_id), (AnomalyType.PIPE_INTEGRITY, "firing", "pipeline"))
        self.assertEqual(ctx.evidence["kind"], "counter_reset")
        self.assertEqual(integrity.check(now=T0 + 19), [])
        resolved = integrity.check(now=T0 + 18 + config.PIPE_INTEGRITY_WINDOW_SECONDS + 1)
        self.assertEqual([(c.status, c.episode_id, c.node_id) for c in resolved],
                         [("resolved", ctx.episode_id, "pipeline")])


class TestReceiverChecks(unittest.TestCase):

    def setUp(self):
        blackout.reset(); integrity.reset()
        with receiver._buffer_lock:
            receiver._buffer.clear()

    def tearDown(self):
        blackout.reset(); integrity.reset()
        with receiver._buffer_lock:
            receiver._buffer.clear()

    def test_checker_and_recovery_submit(self):
        with patch("src.pipe.receiver.submit_anomaly") as submit, \
             patch("src.rca.blackout.time.time") as clock:
            clock.return_value = T0
            receiver.ingest_records([_rec(ts=T0)])
            clock.return_value = T0 + 10_000
            self.assertEqual(receiver.run_checks(), 1)
            receiver.ingest_records([_rec(ts=T0 + 10_000)])
        statuses = [c.args[0].status for c in submit.call_args_list
                    if c.args[0].anomaly_type == AnomalyType.GPU_METRIC_BLACKOUT]
        self.assertEqual(statuses, ["firing", "resolved"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
