#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import unittest
from unittest.mock import patch

from src.models import AnomalyType, GpuMetricRecord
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


class TestRcaEpisodeDedup(unittest.TestCase):

    def setUp(self):
        self.node = "test-episode-node"
        self.gpu = "3"
        reset_state()

    @_no_duration
    def test_sustained_anomaly_fires_once(self):
        first = ingest_metric(_make_metric("gpu_temperature", 90.0, self.node, self.gpu, ts=1756720000.0))
        second = ingest_metric(_make_metric("gpu_temperature", 91.0, self.node, self.gpu, ts=1756720001.0))
        temp_first = [a for a in first if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        temp_second = [a for a in second if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]
        self.assertEqual(len(temp_first), 1)
        self.assertEqual(len(temp_second), 0)

    @_no_duration
    def test_still_fires_after_cooldown_window_would_have_expired(self):
        collected = _feed([
            _make_metric("gpu_temperature", 90.0, self.node, self.gpu, ts=1756720000.0),
            _make_metric("gpu_temperature", 91.0, self.node, self.gpu, ts=1756720400.0),
        ])
        self.assertEqual(len([a for a in collected if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]), 1)

    @_no_duration
    def test_different_gpu_not_suppressed(self):
        first = ingest_metric(_make_metric("gpu_temperature", 90.0, self.node, "0", ts=1756720010.0))
        other = ingest_metric(_make_metric("gpu_temperature", 92.0, self.node, "1", ts=1756720011.0))
        self.assertEqual(len([a for a in first if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]), 1)
        self.assertEqual(len([a for a in other if a.anomaly_type == AnomalyType.GPU_TEMP_HIGH]), 1)


class TestRcaLifecycle(unittest.TestCase):

    T0 = 1756730000.0

    def setUp(self):
        self.node = "test-lifecycle-node"
        self.gpu = "0"
        reset_state()

    def _temp(self, value: float, offset: float):
        return _make_metric("gpu_temperature", value, self.node, self.gpu, ts=self.T0 + offset)

    def _temps(self, value: float, start: float, end: float, step: float = 30.0):
        offset = start
        while offset <= end:
            yield self._temp(value, offset)
            offset += step

    @patch("src.config.RCA_RULE_FOR_SECONDS", 60.0)
    def test_spike_shorter_than_for_does_not_fire(self):
        collected = _feed([self._temp(90.0, 0), self._temp(91.0, 30), self._temp(70.0, 40)])
        self.assertEqual(collected, [])

    @patch("src.config.RCA_RULE_FOR_SECONDS", 60.0)
    def test_fires_only_after_for_elapsed(self):
        before = _feed([self._temp(90.0, 0), self._temp(90.0, 59)])
        self.assertEqual(before, [])

        after = ingest_metric(self._temp(90.0, 61))
        self.assertEqual(len(after), 1)
        self.assertEqual(after[0].status, "firing")
        self.assertEqual(after[0].anomaly_type, AnomalyType.GPU_TEMP_HIGH)

    @patch("src.config.RCA_RULE_FOR_SECONDS", 60.0)
    def test_interruption_restarts_the_for_window(self):
        collected = _feed([
            self._temp(90.0, 0), self._temp(70.0, 30), self._temp(90.0, 40), self._temp(90.0, 70),
        ])
        self.assertEqual(collected, [])
        self.assertEqual(len(ingest_metric(self._temp(90.0, 101))), 1)

    @patch("src.config.RCA_SAMPLE_STALE_SECONDS", 60.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 60.0)
    def test_sample_gap_restarts_the_for_window(self):
        collected = _feed([self._temp(90.0, 0), self._temp(90.0, 600)])
        self.assertEqual(collected, [])

    @patch("src.config.RCA_RULE_RESOLVE_FOR_SECONDS", 300.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
    def test_resolves_after_clear_condition_sustained(self):
        fired = ingest_metric(self._temp(90.0, 0))
        self.assertEqual(len(fired), 1)

        self.assertEqual(_feed(self._temps(70.0, 10, 300)), [])

        resolved = ingest_metric(self._temp(70.0, 311))
        self.assertEqual(len(resolved), 1)
        self.assertEqual(resolved[0].status, "resolved")
        self.assertEqual(resolved[0].anomaly_type, AnomalyType.GPU_TEMP_HIGH)
        self.assertIn("[해제]", resolved[0].description)

    @patch("src.config.RCA_RULE_RESOLVE_FOR_SECONDS", 300.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
    def test_firing_and_resolved_share_episode_id(self):
        fired = ingest_metric(self._temp(90.0, 0))
        resolved = _feed(self._temps(70.0, 10, 330))

        self.assertEqual(len(resolved), 1)
        self.assertTrue(fired[0].episode_id)
        self.assertEqual(fired[0].episode_id, resolved[0].episode_id)

    @patch("src.config.RCA_RULE_RESOLVE_FOR_SECONDS", 300.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
    def test_hysteresis_band_does_not_resolve(self):
        ingest_metric(self._temp(90.0, 0))
        self.assertEqual(_feed(self._temps(82.0, 10, 400)), [])

    @patch("src.config.RCA_RULE_RESOLVE_FOR_SECONDS", 300.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
    def test_reheating_cancels_pending_resolve(self):
        ingest_metric(self._temp(90.0, 0))
        self.assertEqual(_feed(self._temps(70.0, 10, 100)), [])
        self.assertEqual(_feed([self._temp(90.0, 110)]), [])
        self.assertEqual(_feed(self._temps(70.0, 120, 400)), [])
        self.assertEqual(len(ingest_metric(self._temp(70.0, 421))), 1)

    @patch("src.config.RCA_RULE_RESOLVE_FOR_SECONDS", 300.0)
    @patch("src.config.RCA_RULE_FOR_SECONDS", 0.0)
    def test_resolved_fires_once(self):
        ingest_metric(self._temp(90.0, 0))
        resolved = _feed(self._temps(70.0, 10, 330))
        self.assertEqual(len(resolved), 1)
        self.assertEqual(_feed(self._temps(70.0, 360, 700)), [])

    def test_unparsable_event_time_is_skipped(self):
        from src.rca import lifecycle
        self.assertIsNone(lifecycle.parse_event_time("not-a-timestamp"))
        self.assertIsNone(lifecycle.parse_event_time(None))


    @_no_duration
    def test_metric_rule_firing_context_carries_firing_status(self):
        fired = ingest_metric(self._temp(90.0, 0))
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].status, "firing")
        self.assertTrue(fired[0].episode_id)


if __name__ == "__main__":
    unittest.main(verbosity=2)
