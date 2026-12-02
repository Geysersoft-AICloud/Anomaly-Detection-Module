#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import io
import json
import unittest
import urllib.error
from unittest.mock import patch
from urllib.parse import parse_qs, urlparse

from src import config
from src.pipe import forwarder

_LABELS = ('UUID="GPU-1",cluster_id="gpu-cluster",gpu="0",hostname="ip-172-31-23-129",'
           'instance="172.31.23.129:9400",job="dcgm-exporter",node="gpu-worker-01"')
_POD = ',container="workload",namespace="gpu-demo",pod="wl-abc"'


def _federate(ts_ms=1791190290924, pod=False, extra=""):
    labels = _LABELS + (_POD if pod else "")
    lines = [
        "# TYPE DCGM_FI_DEV_GPU_UTIL untyped",
        f"DCGM_FI_DEV_GPU_UTIL{{{labels}}} 42 {ts_ms}",
        f"DCGM_FI_DEV_FB_USED{{{labels}}} 4096 {ts_ms}",
        f"DCGM_FI_DEV_FB_FREE{{{labels}}} 12288 {ts_ms}",
        f"DCGM_FI_DEV_GPU_TEMP{{{labels}}} 65 {ts_ms}",
        f"DCGM_FI_DEV_POWER_USAGE{{{labels}}} 7.05e+01 {ts_ms}",
        f"DCGM_FI_DEV_SM_CLOCK{{{labels}}} 1590 {ts_ms}",
        f"DCGM_FI_DEV_PCIE_REPLAY_COUNTER{{{labels}}} 0 {ts_ms}",
    ]
    return "\n".join(lines) + "\n" + extra


class _Resp(io.BytesIO):
    status = 200

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


class TestFederateParsing(unittest.TestCase):

    def setUp(self):
        forwarder.reset_state()

    def _by_metric(self, records):
        return {r["metric_name"]: r for r in records}

    def test_sample_time_and_node_label(self):
        recs = self._by_metric(forwarder.extract_metrics(_federate()))
        self.assertAlmostEqual(recs["gpu_utilization"]["timestamp"], 1791190290.924)
        self.assertEqual(recs["gpu_utilization"]["node_id"], "gpu-worker-01")
        self.assertAlmostEqual(recs["gpu_power_usage"]["value"], 70.5)
        self.assertAlmostEqual(recs["gpu_memory_used_pct"]["value"], 25.0)
        self.assertIn("gpu_sm_clock", recs)
        self.assertNotIn("DCGM_FI_DEV_FB_FREE", recs)

    def test_target_pod_carried_from_federate(self):
        recs = forwarder.extract_metrics(_federate(pod=True))
        self.assertTrue(all((r["pod"], r["namespace"]) == ("wl-abc", "gpu-demo") for r in recs))

    def test_nan_skipped(self):
        text = _federate(extra=f'DCGM_FI_DEV_MEM_CLOCK{{{_LABELS}}} NaN 1791190290924\n')
        self.assertNotIn("gpu_mem_clock", self._by_metric(forwarder.extract_metrics(text)))

    def test_not_exposed_logged_only_on_change(self):
        with self.assertLogs("src.pipe.forwarder", level="WARNING") as logs:
            forwarder.extract_metrics(_federate())
        self.assertTrue(any("DCGM_FI_DEV_XID_ERRORS" in line for line in logs.output))
        with self.assertNoLogs("src.pipe.forwarder", level="WARNING"):
            forwarder.extract_metrics(_federate(ts_ms=1791190305924))

    def test_federate_url_selects_job_node_and_names(self):
        with patch.object(config, "FORWARDER_FORCE_NODE_ID", "gpu-worker-02"):
            url = forwarder.federate_url()
        self.assertTrue(url.startswith(config.PROMETHEUS_FEDERATE_URL + "?"))
        selector = parse_qs(urlparse(url).query)["match[]"][0]
        self.assertIn('job="dcgm-exporter"', selector)
        self.assertIn('node="gpu-worker-02"', selector)
        self.assertIn("DCGM_FI_DEV_FB_FREE", selector)
        self.assertNotIn("9400", url)


class TestForwardOnce(unittest.TestCase):

    def setUp(self):
        forwarder.reset_state()

    @patch("src.pipe.forwarder.send_batch", return_value=(7, 0))
    @patch("src.pipe.forwarder.fetch_federate_text")
    def test_same_sample_is_not_resent(self, fetch, send):
        fetch.return_value = _federate()
        self.assertEqual(forwarder.forward_once(), (7, 0))
        self.assertEqual(forwarder.forward_once(), (0, 0))
        self.assertEqual(send.call_count, 1)
        fetch.return_value = _federate(ts_ms=1791190305924)
        forwarder.forward_once()
        self.assertEqual(send.call_count, 2)

    @patch("src.pipe.forwarder.fetch_federate_text", return_value=_federate())
    def test_connection_failure_is_retried_next_cycle(self, _fetch):
        with patch("src.pipe.forwarder.send_batch", side_effect=urllib.error.URLError("refused")):
            self.assertEqual(forwarder.forward_once(), (0, 7))
        with patch("src.pipe.forwarder.send_batch", return_value=(7, 0)) as send:
            self.assertEqual(forwarder.forward_once(), (7, 0))
        self.assertEqual(len(send.call_args[0][0]), 7)

    @patch("src.pipe.forwarder.fetch_federate_text", return_value=_federate())
    def test_batches_split_by_size(self, _fetch):
        with patch.object(config, "FORWARD_BATCH_SIZE", 3), \
                patch("src.pipe.forwarder.send_batch", side_effect=lambda c: (len(c), 0)) as send:
            forwarder.forward_once()
        self.assertEqual([len(c[0][0]) for c in send.call_args_list], [3, 3, 1])


class TestSendBatch(unittest.TestCase):

    @patch("src.pipe.forwarder.urllib.request.urlopen")
    def test_parses_counts_and_sends_token(self, mock_urlopen):
        mock_urlopen.return_value = _Resp(b'{"accepted": 2, "rejected": 1, "errors": [{"index": 2}]}')
        with patch.object(config, "INGEST_TOKEN", "tok"):
            self.assertEqual(forwarder.send_batch([{"a": 1}] * 3, url="http://x/metrics"), (2, 1))
        req = mock_urlopen.call_args[0][0]
        self.assertEqual(req.get_header("X-aae-token"), "tok")
        self.assertEqual(len(json.loads(req.data.decode())), 3)

    @patch("src.pipe.forwarder.urllib.request.urlopen")
    def test_all_rejected_on_400(self, mock_urlopen):
        mock_urlopen.side_effect = urllib.error.HTTPError("http://x", 400, "bad", {}, io.BytesIO(b"no"))
        self.assertEqual(forwarder.send_batch([{"a": 1}] * 2, url="http://x/metrics"), (0, 2))


if __name__ == "__main__":
    unittest.main(verbosity=2)
