#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import importlib.util
import json
import os
import tempfile
import time
import unittest
from unittest.mock import patch
from urllib.error import HTTPError, URLError

from src import config
from src.pipe import replay, storage
from src.pipe.storage import ClickHouseError


def _load_run_replay():
    path = os.path.join(os.path.dirname(__file__), "..", "scripts", "run_replay.py")
    spec = importlib.util.spec_from_file_location("run_replay", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _write(path, lines):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", encoding="utf-8") as fp:
        for line in lines:
            fp.write((json.dumps(line) if not isinstance(line, str) else line) + "\n")


def _read(path):
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fp:
        return [l.rstrip("\n") for l in fp if l.strip()]


def _metric_record(node="n", value=1.0, attempts=None):
    rec = {"failed_at": "t", "reason": "r",
           "row": {"event_time": "2026-09-16 00:00:00.000", "node_id": node, "gpu_id": "0",
                   "metric_name": "gpu_utilization", "value": value}}
    if attempts is not None:
        rec["attempts"] = attempts
    return rec


class TestReplayMetrics(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="replay-test-")
        self.failed = os.path.join(self.dir, "failed-metrics.jsonl")
        self.archive = os.path.join(self.dir, "failed-metrics.archive.jsonl")
        self.invalid = os.path.join(self.dir, "failed-metrics.invalid.jsonl")
        self.poison = os.path.join(self.dir, "failed-metrics.poison.jsonl")

    def test_no_file(self):
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "no_failed_file")

    @patch("src.pipe.replay.bulk_insert")
    def test_success_archives_and_removes_processing(self, mock_insert):
        _write(self.failed, [_metric_record("a"), _metric_record("b")])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "ok")
        self.assertEqual((s.read_rows, s.replayed_rows, s.archived_rows, s.failed_rows), (2, 2, 2, 0))
        self.assertEqual(len(_read(self.archive)), 2)
        self.assertFalse(os.path.exists(self.failed))
        self.assertFalse(os.path.exists(self.failed + ".processing"))
        rows = mock_insert.call_args[0][1]
        self.assertEqual([r["node_id"] for r in rows], ["a", "b"])

    @patch("src.pipe.replay.bulk_insert")
    def test_invalid_lines_quarantined_once_not_rewrapped(self, mock_insert):
        _write(self.failed, [_metric_record("a"), "{not json", json.dumps({"failed_at": "t", "row": "nope"})])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "ok")
        self.assertEqual(s.invalid_rows, 2)
        self.assertEqual(_read(self.invalid), ["{not json", json.dumps({"failed_at": "t", "row": "nope"})])
        self.assertFalse(os.path.exists(self.failed))
        s2 = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s2.status, "no_failed_file")
        self.assertEqual(len(_read(self.invalid)), 2)

    @patch("src.pipe.replay.bulk_insert")
    def test_batch_failure_falls_back_to_rows_and_isolates_bad_one(self, mock_insert):
        def insert(table, rows):
            if any(r["node_id"] == "bad" for r in rows):
                raise RuntimeError("Cannot parse")
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record("a"), _metric_record("bad"), _metric_record("c")])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "partial_failure")
        self.assertEqual((s.replayed_rows, s.archived_rows, s.failed_rows), (2, 2, 1))
        retry = [json.loads(l) for l in _read(self.failed)]
        self.assertEqual(len(retry), 1)
        self.assertEqual(retry[0]["row"]["node_id"], "bad")
        self.assertEqual(retry[0]["attempts"], 1)
        self.assertIn("Cannot parse", retry[0]["reason"])

    @patch("src.pipe.replay.bulk_insert", side_effect=RuntimeError("down"))
    def test_poison_after_max_attempts(self, mock_insert):
        with patch.object(config, "REPLAY_MAX_ATTEMPTS", 2):
            _write(self.failed, [_metric_record("a", attempts=2), _metric_record("b", attempts=0)])
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.poisoned_rows, 1)
        self.assertEqual(s.failed_rows, 1)
        self.assertEqual(json.loads(_read(self.poison)[0])["row"]["node_id"], "a")
        self.assertEqual(json.loads(_read(self.failed)[0])["row"]["node_id"], "b")

    @patch("src.pipe.replay.bulk_insert", side_effect=URLError(ConnectionRefusedError(111, "Connection refused")))
    def test_unavailable_is_deferred_without_attempts(self, mock_insert):
        with patch.object(config, "REPLAY_MAX_ATTEMPTS", 2):
            _write(self.failed, [_metric_record("a", attempts=2), _metric_record("b")])
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "deferred")
        self.assertEqual((s.deferred_rows, s.failed_rows, s.poisoned_rows), (2, 0, 0))
        self.assertEqual(mock_insert.call_count, 1)
        retry = [json.loads(l) for l in _read(self.failed)]
        self.assertEqual([(r["row"]["node_id"], r.get("attempts")) for r in retry], [("a", 2), ("b", None)])
        self.assertIn("deferred", retry[0]["reason"])
        self.assertEqual(_read(self.poison), [])
        self.assertFalse(os.path.exists(self.failed + ".processing"))

    def test_wrapped_connection_error_is_deferred(self):
        def insert(table, rows):
            try:
                raise URLError("timed out")
            except URLError as exc:
                raise RuntimeError("management connection error: timed out") from exc
        _write(self.failed, [_metric_record("a")])
        with patch("src.pipe.replay.bulk_insert", side_effect=insert):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.deferred_rows, s.failed_rows), ("deferred", 1, 0))

    def test_http_rejection_still_counts_attempts(self):
        def insert(table, rows):
            try:
                raise HTTPError("http://ch", 400, "Bad Request", {}, None)
            except HTTPError as exc:
                raise RuntimeError("ClickHouse HTTP 400: Cannot parse") from exc
        _write(self.failed, [_metric_record("a")])
        with patch("src.pipe.replay.bulk_insert", side_effect=insert):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.failed_rows, s.deferred_rows), ("partial_failure", 1, 0))
        self.assertEqual(json.loads(_read(self.failed)[0])["attempts"], 1)

    def test_clickhouse_row_error_counts_attempts_even_on_500(self):
        _write(self.failed, [_metric_record("a")])
        err = ClickHouseError("ClickHouse HTTP 500: Code: 32", 500, 32)
        with patch("src.pipe.replay.bulk_insert", side_effect=err):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.failed_rows, s.deferred_rows), ("partial_failure", 1, 0))
        self.assertEqual(json.loads(_read(self.failed)[0])["attempts"], 1)

    def test_clickhouse_error_without_code_counts_as_row(self):
        _write(self.failed, [_metric_record("a")])
        with patch("src.pipe.replay.bulk_insert", side_effect=ClickHouseError("ClickHouse HTTP 502: bad gateway", 502, None)):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.failed_rows, s.deferred_rows), (1, 0))

    @patch("src.pipe.replay.bulk_insert",
           side_effect=ClickHouseError("ClickHouse HTTP 500: Code: 241. MEMORY_LIMIT_EXCEEDED", 500, 241))
    def test_systemic_error_defers_and_stops_after_streak(self, mock_insert):
        with patch.object(config, "REPLAY_MAX_ATTEMPTS", 2):
            _write(self.failed, [_metric_record(n, attempts=2) for n in "abcde"])
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "deferred")
        self.assertEqual((s.deferred_rows, s.failed_rows, s.poisoned_rows), (5, 0, 0))
        self.assertEqual(mock_insert.call_count, 1 + config.REPLAY_SYSTEMIC_STOP_AFTER)
        retry = [json.loads(l) for l in _read(self.failed)]
        self.assertEqual([(r["row"]["node_id"], r["attempts"]) for r in retry], [(n, 2) for n in "abcde"])
        self.assertEqual(_read(self.poison), [])

    @patch("src.pipe.replay.bulk_insert")
    def test_single_systemic_row_does_not_block_others(self, mock_insert):
        def insert(table, rows):
            if any(r["node_id"] == "odd" for r in rows):
                raise ClickHouseError("ClickHouse HTTP 500: Code: 1000", 500, 1000)
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record(n) for n in ("a", "odd", "c")])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.replayed_rows, s.deferred_rows, s.failed_rows), ("deferred", 2, 1, 0))
        self.assertEqual([json.loads(l)["row"]["node_id"] for l in _read(self.failed)], ["odd"])

    @patch("src.pipe.replay.bulk_insert")
    def test_systemic_streak_resets_on_success(self, mock_insert):
        def insert(table, rows):
            if len(rows) > 1 or rows[0]["node_id"].startswith("s"):
                raise ClickHouseError("ClickHouse HTTP 500: Code: 241", 500, 241)
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record(n) for n in ("s1", "s2", "ok", "s3", "s4", "ok2")])
        with patch.object(config, "REPLAY_SYSTEMIC_STOP_AFTER", 3):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.replayed_rows, s.deferred_rows), (2, 4))

    @patch("src.pipe.replay.bulk_insert")
    def test_unavailable_midway_keeps_earlier_batches(self, mock_insert):
        calls = {"n": 0}

        def insert(table, rows):
            calls["n"] += 1
            if calls["n"] > 1:
                raise ConnectionRefusedError(111, "Connection refused")
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record(n) for n in "abcde"])
        with patch.object(config, "REPLAY_BATCH_SIZE", 2):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.replayed_rows, s.deferred_rows), ("deferred", 2, 3))
        self.assertEqual(calls["n"], 2)
        self.assertEqual([json.loads(l)["row"]["node_id"] for l in _read(self.archive)], ["a", "b"])
        self.assertEqual([json.loads(l)["row"]["node_id"] for l in _read(self.failed)], ["c", "d", "e"])

    @patch("src.pipe.replay.bulk_insert")
    def test_unavailable_during_row_fallback_defers_rest(self, mock_insert):
        state = {"down": False}

        def insert(table, rows):
            if state["down"]:
                raise TimeoutError("timed out")
            if any(r["node_id"] == "bad" for r in rows):
                if len(rows) == 1:
                    state["down"] = True
                raise RuntimeError("Cannot parse")
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record(n) for n in ("a", "bad", "c", "d")])
        with patch.object(config, "REPLAY_BATCH_SIZE", 3):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "partial_failure")
        self.assertEqual((s.replayed_rows, s.failed_rows, s.deferred_rows), (1, 1, 2))
        retry = {json.loads(l)["row"]["node_id"]: json.loads(l).get("attempts") for l in _read(self.failed)}
        self.assertEqual(retry, {"bad": 1, "c": None, "d": None})

    def test_live_lock_blocks(self):
        _write(self.failed, [_metric_record("a")])
        _write(self.failed + ".processing", [_metric_record("z")])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "processing_file_exists")
        self.assertTrue(os.path.exists(self.failed))

    @patch("src.pipe.replay.bulk_insert")
    def test_stale_lock_is_reclaimed(self, mock_insert):
        _write(self.failed + ".processing", [_metric_record("z")])
        old = time.time() - config.REPLAY_STALE_LOCK_SECONDS - 60
        os.utime(self.failed + ".processing", (old, old))
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "ok")
        self.assertEqual(s.replayed_rows, 1)
        self.assertFalse(os.path.exists(self.failed + ".processing"))

    @patch("src.pipe.replay.bulk_insert")
    def test_write_failure_after_archive_does_not_duplicate_archived_rows(self, mock_insert):
        def insert(table, rows):
            if any(r["node_id"] == "bad" for r in rows):
                raise RuntimeError("bad row")
        mock_insert.side_effect = insert
        _write(self.failed, [_metric_record("a"), _metric_record("bad")])
        real_append = replay._append_jsonl
        calls = {"n": 0}

        def flaky_append(path, records):
            calls["n"] += 1
            if path == self.failed and calls["n"] == 2:
                raise OSError("disk full")
            real_append(path, records)

        with patch("src.pipe.replay._append_jsonl", side_effect=flaky_append):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "aborted")
        self.assertEqual(len(_read(self.archive)), 1)
        retry = [json.loads(l) for l in _read(self.failed)]
        self.assertEqual([r["row"]["node_id"] for r in retry], ["bad"])
        self.assertFalse(os.path.exists(self.failed + ".processing"))

    @patch("src.pipe.replay._read_records", side_effect=RuntimeError("disk error"))
    def test_abort_restores_processing_file(self, mock_read):
        _write(self.failed, [_metric_record("a")])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "aborted")
        self.assertTrue(os.path.exists(self.failed))
        self.assertFalse(os.path.exists(self.failed + ".processing"))


class TestReplayChunks(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="replay-chunk-test-")
        self.failed = os.path.join(self.dir, "failed-metrics.jsonl")
        self.archive = os.path.join(self.dir, "failed-metrics.archive.jsonl")
        self.processing = self.failed + ".processing"
        self.chunk = patch.object(config, "REPLAY_CHUNK_LINES", 2)
        self.chunk.start()
        self.addCleanup(self.chunk.stop)

    def _nodes(self, path):
        return [json.loads(l)["row"]["node_id"] for l in _read(path)]

    def _no_lock_left(self):
        self.assertFalse(os.path.exists(self.processing))
        self.assertFalse(os.path.exists(self.processing + ".offset"))

    @patch("src.pipe.replay.bulk_insert")
    def test_all_chunks_processed(self, mock_insert):
        _write(self.failed, [_metric_record(n) for n in "abcde"])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.read_rows, s.replayed_rows, s.archived_rows), ("ok", 5, 5, 5))
        self.assertEqual(mock_insert.call_count, 3)
        self.assertEqual(self._nodes(self.archive), list("abcde"))
        self.assertFalse(os.path.exists(self.failed))
        self._no_lock_left()

    @patch("src.pipe.replay.bulk_insert")
    def test_abort_midway_restores_only_unrecorded_chunks(self, mock_insert):
        real_read = replay._read_records
        calls = {"n": 0}

        def read(fp, key, max_lines):
            calls["n"] += 1
            if calls["n"] == 2:
                raise RuntimeError("disk error")
            return real_read(fp, key, max_lines)
        _write(self.failed, [_metric_record(n) for n in "abcde"])
        with patch("src.pipe.replay._read_records", side_effect=read):
            s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(s.status, "aborted")
        self.assertEqual(self._nodes(self.archive), ["a", "b"])
        self.assertEqual(self._nodes(self.failed), ["c", "d", "e"])
        self._no_lock_left()

    @patch("src.pipe.replay.bulk_insert")
    def test_stale_lock_reclaim_honors_offset(self, mock_insert):
        _write(self.processing, [_metric_record(n) for n in "abcd"])
        with open(self.processing, "rb") as fp:
            fp.readline(); fp.readline()
            offset = fp.tell()
        with open(self.processing + ".offset", "w") as fp:
            fp.write(str(offset))
        old = time.time() - config.REPLAY_STALE_LOCK_SECONDS - 60
        os.utime(self.processing, (old, old))
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.replayed_rows), ("ok", 2))
        self.assertEqual([r["node_id"] for c in mock_insert.call_args_list for r in c[0][1]], ["c", "d"])
        self._no_lock_left()

    @patch("src.pipe.replay.bulk_insert", side_effect=ConnectionRefusedError(111, "Connection refused"))
    def test_stop_leaves_unread_lines_untouched(self, mock_insert):
        _write(self.failed, [_metric_record(n, attempts=3) for n in "abcde"])
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.read_rows, s.deferred_rows, s.failed_rows), ("deferred", 5, 5, 0))
        self.assertEqual(mock_insert.call_count, 1)
        retry = [json.loads(l) for l in _read(self.failed)]
        self.assertEqual([r["row"]["node_id"] for r in retry], list("abcde"))
        self.assertTrue(all(r["attempts"] == 3 for r in retry))
        self.assertEqual([r["reason"].startswith("replay deferred") for r in retry], [True, True, False, False, False])
        self._no_lock_left()

    @patch("src.pipe.replay.bulk_insert")
    def test_heartbeat_keeps_lock_fresh(self, mock_insert):
        _write(self.failed, [_metric_record(n) for n in "abcde"])
        old = time.time() - 7200
        os.utime(self.failed, (old, old))
        ages = []
        mock_insert.side_effect = lambda table, rows: ages.append(time.time() - os.path.getmtime(self.processing))
        replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual(len(ages), 3)
        self.assertTrue(all(a < config.REPLAY_STALE_LOCK_SECONDS for a in ages), ages)

    @patch("src.pipe.replay.bulk_insert")
    def test_empty_file_leaves_nothing(self, mock_insert):
        open(self.failed, "w").close()
        s = replay.replay_failed_metrics(self.failed, self.archive, "t")
        self.assertEqual((s.status, s.read_rows), ("ok", 0))
        self.assertFalse(os.path.exists(self.failed))
        self._no_lock_left()
        mock_insert.assert_not_called()


class TestReplayOtherQueues(unittest.TestCase):

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="replay-test-")

    @patch("src.pipe.replay.bulk_insert")
    def test_alerts_replay_flattens_rows(self, mock_insert):
        failed = os.path.join(self.dir, "failed-alerts.jsonl")
        _write(failed, [{"failed_at": "t", "reason": "r", "rows": [{"alertname": "A"}, {"alertname": "B"}], "payload": {}}])
        s = replay.replay_failed_alerts(failed, os.path.join(self.dir, "a.jsonl"), "observability.anomaly_events")
        self.assertEqual(s.status, "ok")
        self.assertEqual([r["alertname"] for r in mock_insert.call_args[0][1]], ["A", "B"])

    def test_management_events_replay_posts_each(self):
        failed = os.path.join(self.dir, "failed-management-events.jsonl")
        _write(failed, [{"failed_at": "t", "reason": "r", "event": {"anomaly_id": "x"}},
                        {"failed_at": "t", "reason": "r", "event": {"anomaly_id": "y"}}])
        posted = []
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", True), \
             patch("src.integration.management_client._post_event", side_effect=lambda e: posted.append(e["anomaly_id"])):
            s = replay.replay_failed_management_events(failed, os.path.join(self.dir, "a.jsonl"))
        self.assertEqual(s.status, "ok")
        self.assertEqual(posted, ["x", "y"])

    def test_management_events_replay_disabled(self):
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", False):
            s = replay.replay_failed_management_events(os.path.join(self.dir, "none.jsonl"), os.path.join(self.dir, "a.jsonl"))
        self.assertEqual(s.status, "disabled")

    def test_management_events_partial_failure_keeps_failed(self):
        failed = os.path.join(self.dir, "failed-management-events.jsonl")
        _write(failed, [{"failed_at": "t", "reason": "r", "event": {"anomaly_id": "x"}},
                        {"failed_at": "t", "reason": "r", "event": {"anomaly_id": "boom"}}])

        def post(event):
            if event["anomaly_id"] == "boom":
                raise RuntimeError("management HTTP 503")
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", True), \
             patch("src.integration.management_client._post_event", side_effect=post):
            s = replay.replay_failed_management_events(failed, os.path.join(self.dir, "a.jsonl"))
        self.assertEqual(s.status, "partial_failure")
        self.assertEqual(json.loads(_read(failed)[0])["event"]["anomaly_id"], "boom")

    def test_anomaly_queue_replay_reprocesses(self):
        failed = os.path.join(self.dir, "failed-anomaly-queue.jsonl")
        with open(os.path.join(os.path.dirname(__file__), "fixtures", "anomaly_temp_high.json"), encoding="utf-8") as fp:
            event = json.load(fp)
        _write(failed, [{"failed_at": "t", "reason": "shutdown", "event": event}])
        handled = []
        with patch("src.heal.pipeline.handle_anomaly", side_effect=lambda ctx: handled.append(ctx.anomaly_id)):
            s = replay.replay_failed_anomaly_queue(failed, os.path.join(self.dir, "a.jsonl"))
        self.assertEqual(s.status, "ok")
        self.assertEqual(handled, ["RULE-GPU-TEMP-HIGH-a1b2c3d4"])

    def test_anomaly_queue_replay_keeps_status_and_episode(self):
        failed = os.path.join(self.dir, "failed-anomaly-queue-resolved.jsonl")
        with open(os.path.join(os.path.dirname(__file__), "fixtures", "anomaly_temp_high.json"), encoding="utf-8") as fp:
            event = json.load(fp)
        event["status"] = "resolved"
        _write(failed, [{"failed_at": "t", "reason": "shutdown", "event": event}])
        handled = []
        with patch("src.heal.pipeline.handle_anomaly", side_effect=handled.append):
            replay.replay_failed_anomaly_queue(failed, os.path.join(self.dir, "a2.jsonl"))
        self.assertEqual([(c.status, c.episode_id) for c in handled], [("resolved", "f9e15aaea09c")])

    @patch("src.pipe.replay.bulk_insert")
    def test_replay_all_uses_config_paths(self, mock_insert):
        paths = {name: os.path.join(self.dir, os.path.basename(getattr(config, name))) for name in (
            "FAILED_METRICS_PATH", "FAILED_METRICS_ARCHIVE_PATH", "FAILED_ALERTS_PATH", "FAILED_ALERTS_ARCHIVE_PATH",
            "FAILED_MANAGEMENT_EVENTS_PATH", "FAILED_MANAGEMENT_EVENTS_ARCHIVE_PATH",
            "FAILED_ANOMALY_QUEUE_PATH", "FAILED_ANOMALY_QUEUE_ARCHIVE_PATH")}
        with patch.multiple(config, MANAGEMENT_FORWARD_ENABLED=False, **paths):
            results = replay.replay_all()
        self.assertEqual(set(results), {"metrics", "alerts", "management_events", "anomaly_queue"})
        self.assertEqual(results["management_events"].status, "disabled")
        self.assertEqual(results["metrics"].status, "no_failed_file")


class TestClickHouseErrorCode(unittest.TestCase):

    def _http_error(self, status, code_header):
        import email.message
        import io
        headers = email.message.Message()
        if code_header is not None:
            headers["X-ClickHouse-Exception-Code"] = code_header
        return HTTPError("http://ch", status, "err", headers, io.BytesIO(b"Code: 241. DB::Exception: Memory limit"))

    def test_exception_code_header_is_parsed(self):
        with patch("src.pipe.storage.urlopen", side_effect=self._http_error(500, "241")):
            with self.assertRaises(ClickHouseError) as ctx:
                storage.bulk_insert("t", [{"a": 1}])
        self.assertEqual((ctx.exception.http_status, ctx.exception.code), (500, 241))
        self.assertTrue(str(ctx.exception).startswith("ClickHouse HTTP 500: Code: 241"))
        self.assertIsInstance(ctx.exception, RuntimeError)
        self.assertEqual(replay._classify(ctx.exception), "systemic")

    def test_missing_header_gives_none(self):
        with patch("src.pipe.storage.urlopen", side_effect=self._http_error(502, None)):
            with self.assertRaises(ClickHouseError) as ctx:
                storage.bulk_insert("t", [{"a": 1}])
        self.assertIsNone(ctx.exception.code)
        self.assertEqual(replay._classify(ctx.exception), "row")


class TestRunReplayExitCode(unittest.TestCase):

    def test_exit_codes(self):
        mod = _load_run_replay()
        S = replay.ReplaySummary
        self.assertEqual(mod.exit_code({"a": S(status="ok"), "b": S(status="no_failed_file"), "c": S(status="disabled")}), 0)
        self.assertEqual(mod.exit_code({"a": S(status="ok"), "b": S(status="partial_failure")}), 2)
        self.assertEqual(mod.exit_code({"a": S(status="deferred"), "b": S(status="no_failed_file")}), 2)
        self.assertEqual(mod.exit_code({"a": S(status="partial_failure"), "b": S(status="aborted")}), 1)
        self.assertEqual(mod.exit_code({"a": S(status="processing_file_exists")}), 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
