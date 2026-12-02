#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import threading
import unittest
import urllib.error
import urllib.request
from http.server import ThreadingHTTPServer
from unittest.mock import patch

from src import config
from src.pipe import receiver
from src.rca import blackout, integrity


def _metric(**kw):
    base = {"timestamp": 1791190290.924, "node_id": "gpu-worker-01", "gpu_id": "0",
            "metric_name": "gpu_sm_clock", "value": 1590}
    base.update(kw)
    return base


class TestReceiverHttp(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), receiver.MetricHandler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        blackout.reset(); integrity.reset()
        with receiver._buffer_lock:
            receiver._buffer.clear()
        self._submit = patch("src.pipe.receiver.submit_anomaly")
        self._submit.start()

    def tearDown(self):
        self._submit.stop()
        with receiver._buffer_lock:
            receiver._buffer.clear()

    def _call(self, method, path, body=None, headers=None, raw=None):
        data = raw if raw is not None else (json.dumps(body).encode() if body is not None else None)
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json", **(headers or {})})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                text = resp.read().decode()
                return resp.status, (json.loads(text) if text.startswith("{") else text)
        except urllib.error.HTTPError as exc:
            text = exc.read().decode()
            return exc.code, (json.loads(text) if text.startswith("{") else text)

    def test_array_partial_accept(self):
        code, body = self._call("POST", "/metrics", [_metric(), _metric(metric_name="bogus"), _metric(value="NaN")])
        self.assertEqual(code, 200)
        self.assertEqual((body["accepted"], body["rejected"]), (1, 2))
        self.assertEqual([e["index"] for e in body["errors"]], [1, 2])
        with receiver._buffer_lock:
            self.assertEqual(len(receiver._buffer), 1)

    def test_array_all_invalid_or_empty_is_400(self):
        self.assertEqual(self._call("POST", "/metrics", [_metric(metric_name="bogus")])[0], 400)
        self.assertEqual(self._call("POST", "/metrics", [])[0], 400)

    def test_single_object_still_accepted(self):
        code, body = self._call("POST", "/metrics", _metric())
        self.assertEqual((code, body.strip()), (200, "ok"))

    def test_new_dcgm_fields_are_allowed(self):
        names = ["gpu_sm_clock", "gpu_mem_clock", "gpu_memory_temperature", "gpu_mem_copy_utilization",
                 "gpu_pcie_replay_counter", "gpu_xid_errors", "gpu_remapped_rows_uncorrectable"]
        code, body = self._call("POST", "/metrics", [_metric(metric_name=n) for n in names])
        self.assertEqual((code, body["accepted"]), (200, len(names)))

    def test_token_required_when_set(self):
        with patch.object(config, "INGEST_TOKEN", "s3cret"):
            self.assertEqual(self._call("POST", "/metrics", [_metric()])[0], 401)
            self.assertEqual(self._call("POST", "/metrics", [_metric()], headers={"X-AAE-Token": "s3cret"})[0], 200)
            self.assertEqual(self._call("GET", "/healthz")[0], 200)

    def test_invalid_content_length_is_400(self):
        req = urllib.request.Request(self.base + "/metrics", method="POST",
                                     headers={"Content-Type": "application/json", "Content-Length": "abc"})
        with self.assertRaises(urllib.error.HTTPError) as ctx:
            urllib.request.urlopen(req, timeout=5)
        self.assertEqual(ctx.exception.code, 400)

    def test_stats(self):
        self._call("POST", "/metrics", [_metric(), _metric(metric_name="bogus")])
        code, stats = self._call("GET", "/stats")
        self.assertEqual(code, 200)
        self.assertGreaterEqual(stats["counters"]["metrics_accepted"], 1)
        self.assertGreaterEqual(stats["counters"]["metrics_rejected"], 1)
        self.assertEqual(stats["blackout"]["tracked_entities"], 1)
        self.assertIn("gpu_sm_clock", stats["allowed_metrics"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
