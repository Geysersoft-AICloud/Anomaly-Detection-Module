#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import multiprocessing
import os
import tempfile
import unittest
from unittest.mock import patch

from src import config
from src.models import AnomalyContext
from src.pipe import dlq_guard, storage


def _read(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fp:
        return [l for l in fp if l.strip()]


def _bump(path, n):
    for _ in range(n):
        dlq_guard._add_dropped(path, 1)


class TestDlqGuard(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="dlq-guard-test-")
        self.metrics = os.path.join(self.dir, "failed-metrics.jsonl")
        self.alerts = os.path.join(self.dir, "failed-alerts.jsonl")

    def _dropped(self, path):
        p = dlq_guard.dropped_path(path)
        return int(open(p).read()) if os.path.exists(p) else 0

    def test_free_ratio_of_real_filesystem(self):
        ratio = dlq_guard.free_ratio(os.path.join(self.dir, "not-yet", "failed-metrics.jsonl"))
        self.assertGreater(ratio, 0.0)
        self.assertLessEqual(ratio, 1.0)

    def test_enough_space_writes(self):
        with patch.object(dlq_guard, "free_ratio", return_value=0.30), \
             patch.object(config, "FAILED_METRICS_PATH", self.metrics):
            storage.save_failed_metrics([{"a": 1}, {"a": 2}], "down")
        self.assertEqual(len(_read(self.metrics)), 2)
        self.assertEqual(self._dropped(self.metrics), 0)

    def test_low_space_drops_and_counts(self):
        with patch.object(dlq_guard, "free_ratio", return_value=0.04), \
             patch.object(config, "FAILED_METRICS_PATH", self.metrics), \
             patch.object(config, "FAILED_ALERTS_PATH", self.alerts):
            storage.save_failed_metrics([{"a": 1}, {"a": 2}], "down")
            storage.save_failed_metrics([{"a": 3}], "down")
            storage.save_failed_alerts([{"r": 1}, {"r": 2}], {"p": 1}, "down")
        self.assertEqual(_read(self.metrics), [])
        self.assertEqual(_read(self.alerts), [])
        self.assertEqual(self._dropped(self.metrics), 3)
        self.assertEqual(self._dropped(self.alerts), 1)
        self.assertEqual(os.path.basename(dlq_guard.dropped_path(self.metrics)), "failed-metrics.dropped")

    def test_existing_dlq_untouched_when_dropping(self):
        with open(self.metrics, "w") as fp:
            fp.write(json.dumps({"row": {"a": 0}}) + "\n")
        with patch.object(dlq_guard, "free_ratio", return_value=0.01), \
             patch.object(config, "FAILED_METRICS_PATH", self.metrics):
            storage.save_failed_metrics([{"a": 1}], "down")
        self.assertEqual(len(_read(self.metrics)), 1)

    def test_statvfs_failure_still_writes(self):
        with patch.object(dlq_guard, "free_ratio", side_effect=OSError("stale handle")), \
             patch.object(config, "FAILED_METRICS_PATH", self.metrics):
            storage.save_failed_metrics([{"a": 1}], "down")
        self.assertEqual(len(_read(self.metrics)), 1)

    def test_threshold_is_configurable(self):
        with patch.object(dlq_guard, "free_ratio", return_value=0.08), \
             patch.object(config, "DLQ_MIN_FREE_RATIO", 0.10), \
             patch.object(config, "FAILED_METRICS_PATH", self.metrics):
            storage.save_failed_metrics([{"a": 1}], "down")
        self.assertEqual(self._dropped(self.metrics), 1)

    def test_counter_is_safe_across_processes(self):
        procs = [multiprocessing.Process(target=_bump, args=(self.metrics, 200)) for _ in range(4)]
        for p in procs:
            p.start()
        for p in procs:
            p.join()
        self.assertEqual(self._dropped(self.metrics), 800)

    def test_anomaly_queue_and_management_writers_are_guarded(self):
        from src.heal import pipeline
        from src.integration import management_client
        queue_path = os.path.join(self.dir, "failed-anomaly-queue.jsonl")
        alloc_path = os.path.join(self.dir, "failed-management-events.jsonl")
        with open(os.path.join(os.path.dirname(__file__), "fixtures", "anomaly_temp_high.json"), encoding="utf-8") as fp:
            ctx = AnomalyContext.from_dict(json.load(fp))
        with patch.object(dlq_guard, "free_ratio", return_value=0.0), \
             patch.object(config, "FAILED_ANOMALY_QUEUE_PATH", queue_path), \
             patch.object(config, "FAILED_MANAGEMENT_EVENTS_PATH", alloc_path):
            pipeline._dump([ctx, ctx], "shutdown")
            management_client._save_failed_event({"anomaly_id": "x"}, "down")
        self.assertEqual((_read(queue_path), _read(alloc_path)), ([], []))
        self.assertEqual((self._dropped(queue_path), self._dropped(alloc_path)), (2, 1))


if __name__ == "__main__":
    unittest.main(verbosity=2)
