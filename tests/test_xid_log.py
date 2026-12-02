import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest
from unittest.mock import patch

from src import config
from src.models import AnomalyType, GpuMetricRecord
from src.pipe import receiver, xid_log
from src.rca import analyzer, blackout

T0 = 1_790_000_000.0
XID79 = "NVRM: Xid (PCI:0000:00:1e): 79, pid=1234, name=python3, GPU has fallen off the bus."
LOAD = "NVRM: loading NVIDIA UNIX Open Kernel Module for x86_64  580.178.04  Release Build"


def _row(ts, message, node="verify-node-01", event_id=None, received=None):
    return {"received": xid_log._ch_time(received if received is not None else ts),
            "logged": xid_log._ch_time(ts), "event_id": event_id or f"e{ts}", "node": node, "message": message}


class _Feed:

    def __init__(self, *polls):
        self.polls, self.since = list(polls), []

    def __call__(self, since):
        self.since.append(since)
        return self.polls.pop(0) if self.polls else []


def _poll(feed, now):
    with patch.object(xid_log, "fetch_lines", side_effect=feed):
        return xid_log.poll_once(now)


def _samples(records):
    return [(r.node_id, r.gpu_id, r.value) for r in records]


class TestParse(unittest.TestCase):

    def test_lines(self):
        self.assertEqual(xid_log.parse_line(XID79), ("xid", "0000:00:1e", 79))
        self.assertEqual(xid_log.parse_line("[  812.3] NVRM: Xid (PCI:0000:3B:00.0): 48, pid='<unknown>', Ch 00000010"),
                         ("xid", "0000:3b:00.0", 48))
        self.assertEqual(xid_log.parse_line(LOAD), ("reset", "", 0))
        self.assertIsNone(xid_log.parse_line("NVRM: GPU at PCI:0000:00:1e: GPU-1234"))


class TestPoll(unittest.TestCase):

    def setUp(self):
        xid_log.reset_state(T0)

    def test_xid_line_then_held_value_every_poll(self):
        feed = _Feed([_row(T0 + 5, XID79)], [], [])
        first = _poll(feed, T0 + 15)
        self.assertEqual(_samples(first), [("verify-node-01", "PCI:0000:00:1e", 79.0)])
        self.assertEqual(first[0].metric_name, "gpu_xid_errors")
        self.assertEqual(first[0].event_time, xid_log._ch_time(T0 + 5))
        again = _poll(feed, T0 + 30)
        self.assertEqual(_samples(again), [("verify-node-01", "PCI:0000:00:1e", 79.0)])
        self.assertEqual(again[0].event_time, xid_log._ch_time(T0 + 30))
        self.assertEqual(feed.since[0], xid_log._ch_time(T0))

    def test_no_xid_seen_means_no_series(self):
        self.assertEqual(_poll(_Feed([_row(T0 + 1, LOAD)]), T0 + 15), [])

    def test_driver_reload_sends_zero_for_twice_the_resolve_window_then_stops(self):
        feed = _Feed([_row(T0 + 5, XID79)], [_row(T0 + 20, LOAD)])
        _poll(feed, T0 + 15)
        self.assertEqual(_samples(_poll(feed, T0 + 30)), [("verify-node-01", "PCI:0000:00:1e", 0.0)])
        window = 2 * config.RCA_RULE_RESOLVE_FOR_SECONDS
        self.assertEqual(_samples(_poll(feed, T0 + 20 + window - 1)), [("verify-node-01", "PCI:0000:00:1e", 0.0)])
        self.assertEqual(_poll(feed, T0 + 20 + window + 1), [])

    def test_reset_only_touches_that_node(self):
        feed = _Feed([_row(T0 + 1, XID79, node="a"), _row(T0 + 2, XID79, node="b")], [_row(T0 + 20, LOAD, node="a")])
        _poll(feed, T0 + 15)
        self.assertEqual(sorted(_samples(_poll(feed, T0 + 30))),
                         [("a", "PCI:0000:00:1e", 0.0), ("b", "PCI:0000:00:1e", 79.0)])

    def test_rows_at_the_watermark_are_not_read_twice(self):
        r1 = _row(T0 + 5, XID79, event_id="x1")
        feed = _Feed([r1], [r1, _row(T0 + 6, XID79.replace(": 79,", ": 13,"), event_id="x2", received=T0 + 5)])
        _poll(feed, T0 + 15)
        self.assertEqual([s[2] for s in _samples(_poll(feed, T0 + 30))], [13.0])

    def test_fetch_failure_keeps_held_value(self):
        _poll(_Feed([_row(T0 + 5, XID79)]), T0 + 15)
        with patch.object(xid_log, "fetch_lines", side_effect=RuntimeError("ClickHouse down")):
            self.assertEqual([s[2] for s in _samples(xid_log.poll_once(T0 + 30))], [79.0])

    def test_query_reads_kernel_source_from_watermark(self):
        class _Resp:
            def __init__(self, body): self.body = body
            def read(self): return self.body
            def __enter__(self): return self
            def __exit__(self, *a): return False
        line = b'{"received":"2026-10-08 05:45:40.963","logged":"2026-10-08 05:45:40.900","event_id":"e","node":"n","message":"m"}\n'
        with patch.object(xid_log, "urlopen", return_value=_Resp(line)) as urlopen:
            rows = xid_log.fetch_lines("2026-10-08 05:00:00.000")
        url = urlopen.call_args.args[0].full_url
        self.assertIn("param_src=nvidia-kernel", url)
        self.assertIn("param_since=2026-10-08+05%3A00%3A00.000", url)
        self.assertIn("observability.gpu_logs", __import__("urllib.parse").parse.unquote_plus(url))
        self.assertEqual(rows[0]["node"], "n")


class TestRulesEndToEnd(unittest.TestCase):

    def setUp(self):
        xid_log.reset_state(T0)
        analyzer.reset_state()

    def _run(self, polls, step=15.0, n=None):
        feed = _Feed(*polls)
        out, now = [], T0
        for _ in range(n or len(polls)):
            now += step
            for r in _poll(feed, now):
                out += analyzer.ingest_metric(r)
        return out

    @staticmethod
    def _of(ctxs, t, status):
        return [c for c in ctxs if c.anomaly_type == t and c.status == status]

    def test_fatal_fires_once_holds_and_resolves_after_driver_reload(self):
        polls = [[_row(T0 + 10, XID79)]] + [[] for _ in range(20)] + [[_row(T0 + 330, LOAD)]] + [[] for _ in range(30)]
        ctxs = self._run(polls)
        [fired] = self._of(ctxs, AnomalyType.GPU_XID_FATAL, "firing")
        self.assertEqual((fired.node_id, fired.evidence["xid_code"], fired.evidence["xid_grade"]), ("verify-node-01", 79, "fatal"))
        self.assertEqual(len(self._of(ctxs, AnomalyType.GPU_XID_FATAL, "resolved")), 1)
        self.assertEqual(self._of(ctxs, AnomalyType.GPU_XID_WARNING, "firing"), [])

    def test_fatal_without_reload_stays_firing(self):
        ctxs = self._run([[_row(T0 + 10, XID79)]] + [[] for _ in range(60)])
        self.assertEqual((len(self._of(ctxs, AnomalyType.GPU_XID_FATAL, "firing")),
                          len(self._of(ctxs, AnomalyType.GPU_XID_FATAL, "resolved"))), (1, 0))

    def test_warning_resolves_when_no_new_xid(self):
        ctxs = self._run([[_row(T0 + 10, XID79.replace(": 79,", ": 43,"))]] + [[] for _ in range(30)])
        self.assertEqual((len(self._of(ctxs, AnomalyType.GPU_XID_WARNING, "firing")),
                          len(self._of(ctxs, AnomalyType.GPU_XID_WARNING, "resolved"))), (1, 1))


class TestReceiverHook(unittest.TestCase):

    def test_xid_samples_skip_blackout_and_integrity_but_reach_rules(self):
        xid_log.reset_state(T0)
        [record] = _poll(_Feed([_row(T0 + 5, XID79, node="gpu-worker-01")]), T0 + 15)
        with patch.object(blackout, "observe") as observe, patch.object(receiver.integrity, "observe") as integ, \
             patch.object(receiver, "ingest_metric", return_value=[]) as ingest, patch.object(receiver, "_flush_event"):
            receiver.ingest_records([record], observe=False)
            observe.assert_not_called()
            integ.assert_not_called()
            ingest.assert_called_once_with(record)
            receiver.ingest_records([record])
            observe.assert_called_once()
        with receiver._buffer_lock:
            receiver._buffer.clear()

    def test_virtual_node_samples_skip_blackout_and_integrity_but_reach_rules(self):
        virtual = GpuMetricRecord(event_time="2026-10-09 09:10:00.000", node_id="verify-node-13", gpu_id="0",
                                  metric_name="gpu_power_usage", value=-1.0)
        real = GpuMetricRecord(event_time="2026-10-09 09:10:00.000", node_id="gpu-worker-01", gpu_id="0",
                               metric_name="gpu_power_usage", value=70.0)
        with patch.object(blackout, "observe", return_value=None) as observe, \
             patch.object(receiver.integrity, "observe") as integ, \
             patch.object(receiver, "ingest_metric", return_value=[]) as ingest, patch.object(receiver, "_flush_event"):
            receiver.ingest_records([virtual, real])
        observe.assert_called_once_with("gpu-worker-01", "0")
        integ.assert_called_once_with(real)
        self.assertEqual([c.args[0] for c in ingest.call_args_list], [virtual, real])
        with receiver._buffer_lock:
            receiver._buffer.clear()

    def test_receiver_starts_xid_thread_with_observe_off(self):
        with patch.object(receiver.threading, "Thread") as thread:
            receiver._start_xid_log()
            with patch.object(config, "XID_LOG_ENABLED", False):
                receiver._start_xid_log()
        thread.assert_called_once()
        kwargs = thread.call_args.kwargs
        self.assertIs(kwargs["target"], xid_log.run_loop)
        ingest = kwargs["args"][0]
        xid_log.reset_state(T0)
        [record] = _poll(_Feed([_row(T0 + 5, XID79)]), T0 + 15)
        with patch.object(blackout, "observe") as observe, patch.object(receiver, "ingest_metric", return_value=[]), \
             patch.object(receiver, "_flush_event"):
            ingest([record])
        observe.assert_not_called()
        with receiver._buffer_lock:
            receiver._buffer.clear()


if __name__ == "__main__":
    unittest.main(verbosity=2)
