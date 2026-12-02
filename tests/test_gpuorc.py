#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import os
import tempfile
import unittest
from unittest.mock import patch

from src import config
from src.models import GpuMetricRecord
from src.pipe import csv_tail, gpuorc_adapter, pseudonym


def _envelope(**over):
    env = {
        "schema_version": "gpuorc.observation.v1",
        "record_type": "ResourceSnapshot",
        "cluster_id": "cluster-a", "workload_id": "wl-7f3a", "run_id": "r1",
        "valid_from": "2026-09-16T00:00:00Z", "valid_to": "2026-09-16T00:01:00Z",
        "source": "dcgm", "observed_at": "2026-09-16T00:00:30Z", "source_sample_at": "2026-09-16T00:00:29Z",
        "evidence_level": "measured",
        "resource": {"gpu_id": "GPU-aaaa", "gpu_instance_id": "", "scope": "physical", "node_id": "gpu-worker-01"},
        "metrics": [
            {"native_name": "DCGM_FI_DEV_FB_USED", "standard_name": "gpu.memory.used", "metric_type": "gauge",
             "entity_scope": "gpu", "value": 3840 * 1024 * 1024, "unit": "byte"},
            {"native_name": "DCGM_FI_DEV_FB_FREE", "standard_name": "gpu.memory.free", "value": 11520 * 1024 * 1024, "unit": "byte"},
            {"native_name": "DCGM_FI_DEV_GPU_TEMP", "standard_name": "gpu.temperature", "value": 41, "unit": "celsius"},
            {"native_name": "DCGM_FI_DEV_XID_ERRORS", "standard_name": "gpu.xid", "value": None, "missing_reason": "not_exposed"},
            {"native_name": "DCGM_FI_PROF_GR_ENGINE_ACTIVE", "standard_name": "gpu.prof.gr_engine_active", "value": 0.5},
            {"native_name": "DCGM_FI_DEV_SM_CLOCK", "value": 585, "unit": "MHz"},
        ],
        "data_quality": {"scrape_count": 10, "fresh_epoch_count": 9, "cached_sample_count": 1,
                         "identity_status": "stable", "missing_reason": None, "reset_detected": False, "freshness_seconds": 12},
    }
    env.update(over)
    return env


class TestEnvelopeAdapter(unittest.TestCase):

    def setUp(self):
        pseudonym.reset()

    def test_parse_maps_metrics_and_derives_pct(self):
        parsed = gpuorc_adapter.parse_envelope(_envelope())
        by_name = {m["metric_name"]: m for m in parsed["metrics"]}
        self.assertEqual(set(by_name), {"gpu_memory_used", "gpu_temperature", "gpu_sm_clock", "gpu_memory_used_pct"})
        self.assertEqual(by_name["gpu_memory_used"]["value"], 3840.0)
        self.assertEqual(by_name["gpu_memory_used_pct"]["value"], 25.0)
        self.assertEqual(by_name["gpu_sm_clock"]["value"], 585.0)
        self.assertEqual(parsed["node_id"], "gpu-worker-01")
        self.assertEqual(parsed["gpu_id"], "GPU-aaaa")
        from datetime import datetime, timezone
        expected = datetime(2026, 9, 16, 0, 0, 29, tzinfo=timezone.utc).timestamp()
        self.assertAlmostEqual(parsed["timestamp"], expected)
        for m in parsed["metrics"]:
            GpuMetricRecord.from_raw(m)

    def test_null_value_is_missing_not_zero(self):
        parsed = gpuorc_adapter.parse_envelope(_envelope())
        self.assertEqual(len(parsed["missing"]), 1)
        missing = parsed["missing"][0]
        self.assertEqual(missing["metric_name"], "gpu_xid_errors")
        self.assertEqual(missing["missing_reason"], "not_exposed")
        self.assertTrue(missing["policy_absence"])
        self.assertNotIn("gpu_xid_errors", {m["metric_name"] for m in parsed["metrics"]})

    def test_quality_signals(self):
        env = _envelope(source_sample_at="2026-09-16T00:00:31Z",
                        data_quality={"reset_detected": True, "cached_sample_count": 9, "fresh_epoch_count": 1})
        parsed = gpuorc_adapter.parse_envelope(env)
        self.assertEqual(set(parsed["quality_signals"]),
                         {"envelope_reset_detected", "envelope_sample_after_observed", "envelope_cached_dominates"})
        clean = gpuorc_adapter.parse_envelope(_envelope())
        self.assertEqual(clean["quality_signals"], [])

    def test_node_fallbacks(self):
        env = _envelope(resource={"gpu_id": "0", "scope": "mig", "gpu_instance_id": "3"})
        parsed = gpuorc_adapter.parse_envelope(env)
        self.assertEqual(parsed["node_id"], "cluster-a")
        self.assertEqual(parsed["gpu_id"], "3")
        self.assertEqual(parsed["entity"]["scope"], "mig")

    def test_validation_errors(self):
        for bad in (
            [], {"schema_version": "other"},
            _envelope(metrics="x"), _envelope(resource="x"),
            _envelope(observed_at=None, source_sample_at=None),
            _envelope(metrics=[{"standard_name": "gpu.temperature", "value": "hot"}]),
            _envelope(metrics=[{"standard_name": "gpu.temperature", "value": float("nan")}]),
        ):
            with self.assertRaises(ValueError):
                gpuorc_adapter.parse_envelope(bad)

    def test_pseudonym_resolution_in_entity(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as fp:
            json.dump([{"pseudonym": "wl-7f3a", "entity_type": "workload", "entity_id": "ml/train-job",
                        "valid_from": "2026-09-01T00:00:00Z", "valid_to": None}], fp)
            path = fp.name
        try:
            with patch.object(config, "PSEUDONYM_MAP_PATH", path):
                parsed = gpuorc_adapter.parse_envelope(_envelope())
            self.assertEqual(parsed["entity"]["workload_entity_id"], "ml/train-job")
            self.assertEqual(parsed["entity"]["workload_entity_type"], "workload")
        finally:
            os.remove(path)

    def test_timestamps_are_utc_regardless_of_local_timezone(self):
        import time
        from datetime import datetime, timezone
        from src.models import from_clickhouse_ts
        old = os.environ.get("TZ")
        os.environ["TZ"] = "Asia/Seoul"
        time.tzset()
        try:
            expected = datetime(2026, 9, 16, 0, 0, 29, tzinfo=timezone.utc).timestamp()
            self.assertEqual(from_clickhouse_ts("2026-09-16 00:00:29.000"), expected)
            self.assertAlmostEqual(gpuorc_adapter.parse_envelope(_envelope())["timestamp"], expected)
        finally:
            if old is None:
                os.environ.pop("TZ", None)
            else:
                os.environ["TZ"] = old
            time.tzset()


class TestPseudonym(unittest.TestCase):

    def setUp(self):
        pseudonym.reset()

    def test_resolve_with_validity_and_reload(self):
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False, encoding="utf-8") as fp:
            json.dump({"mappings": [
                {"pseudonym": "p1", "entity_type": "pod", "entity_id": "ml/a", "valid_from": 100, "valid_to": 200},
                {"pseudonym": "p1", "entity_type": "pod", "entity_id": "ml/b", "valid_from": 200, "valid_to": None},
            ]}, fp)
            path = fp.name
        try:
            with patch.object(config, "PSEUDONYM_MAP_PATH", path):
                self.assertEqual(pseudonym.resolve("p1", at=150), ("pod", "ml/a"))
                self.assertEqual(pseudonym.resolve("p1", at=250), ("pod", "ml/b"))
                self.assertIsNone(pseudonym.resolve("p1", at=50))
                self.assertIsNone(pseudonym.resolve("unknown", at=150))
                self.assertIsNone(pseudonym.resolve("", at=150))
                snap = pseudonym.snapshot()
                self.assertEqual(snap["entries"], 2)
                self.assertEqual(snap["resolved_total"], 2)
                self.assertEqual(snap["unmapped_total"], 2)
                with open(path, "w", encoding="utf-8") as fp2:
                    json.dump([{"pseudonym": "p2", "entity_id": "ml/c"}], fp2)
                os.utime(path, (os.path.getmtime(path) + 5, os.path.getmtime(path) + 5))
                self.assertEqual(pseudonym.resolve("p2", at=1), ("workload", "ml/c"))
                self.assertIsNone(pseudonym.resolve("p1", at=150))
        finally:
            os.remove(path)

    def test_missing_file_is_not_fatal(self):
        with patch.object(config, "PSEUDONYM_MAP_PATH", os.path.join(tempfile.gettempdir(), "no-map.json")):
            self.assertIsNone(pseudonym.resolve("x"))
            self.assertEqual(pseudonym.reload_if_changed(), 0)


class TestCsvTail(unittest.TestCase):

    def test_row_to_metrics_flags_pstate_and_timestamp(self):
        header = csv_tail.parse_header("ts,gpu,temp_c,power_w,sw_thermal,hw_thermal,power_brake,pstate,util")
        row = ["1756800000", "1", "71", "68.5", "1", "0", "true", "P2", "93"]
        metrics = csv_tail.row_to_metrics(header, row, "gpu-worker-01")
        by = {m["metric_name"]: m for m in metrics}
        self.assertEqual(set(by), {"gpu_sw_thermal", "gpu_hw_thermal", "gpu_power_brake", "gpu_pstate"})
        self.assertEqual(by["gpu_sw_thermal"]["value"], 1.0)
        self.assertEqual(by["gpu_hw_thermal"]["value"], 0.0)
        self.assertEqual(by["gpu_power_brake"]["value"], 1.0)
        self.assertEqual(by["gpu_pstate"]["value"], 2.0)
        self.assertEqual(by["gpu_pstate"]["gpu_id"], "1")
        self.assertEqual(by["gpu_pstate"]["timestamp"], 1756800000.0)
        for m in metrics:
            GpuMetricRecord.from_raw(m)
        iso = csv_tail.row_to_metrics(header, ["2026-09-16T00:00:00Z", "0", "", "", "0", "", "", "", ""], "n")
        self.assertEqual({m["metric_name"] for m in iso}, {"gpu_sw_thermal"})
        from datetime import datetime, timezone
        self.assertEqual(iso[0]["timestamp"], datetime(2026, 9, 16, tzinfo=timezone.utc).timestamp())
        ms = csv_tail.row_to_metrics(header, ["1756800000123", "0", "", "", "1", "1", "1", "P0", ""], "n")
        self.assertAlmostEqual(ms[0]["timestamp"], 1756800000.123, places=3)

    def test_tail_reads_new_rows_and_handles_truncate(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "gpu.csv")
            with open(path, "w", encoding="utf-8", newline="") as fp:
                fp.write("ts,gpu,sw_thermal,hw_thermal,power_brake,pstate\n")
                fp.write("1,0,0,0,0,P0\n")
            tailer = csv_tail.CsvTailer(path, from_start=False, poll_seconds=0.01)
            self.assertEqual(tailer.read_new_rows(), [])
            with open(path, "a", encoding="utf-8", newline="") as fp:
                fp.write("2,0,1,0,0,P2\n3,1,0,1,")
            rows = tailer.read_new_rows()
            self.assertEqual(rows, [["2", "0", "1", "0", "0", "P2"]])
            with open(path, "a", encoding="utf-8", newline="") as fp:
                fp.write("0,P0\n")
            self.assertEqual(tailer.read_new_rows(), [["3", "1", "0", "1", "0", "P0"]])
            with open(path, "w", encoding="utf-8", newline="") as fp:
                fp.write("ts,gpu,sw_thermal,hw_thermal,power_brake,pstate\n9,0,1,1,1,P8\n")
            self.assertEqual(tailer.read_new_rows(), [["9", "0", "1", "1", "1", "P8"]])
            tailer.close()

    def test_run_once_uses_sink(self):
        sent: list[list[dict]] = []

        def sink(chunk):
            sent.append(chunk)
            return len(chunk), 0

        with tempfile.TemporaryDirectory() as tmp:
            path = os.path.join(tmp, "gpu.csv")
            with open(path, "w", encoding="utf-8", newline="") as fp:
                fp.write("ts,gpu,sw_thermal,hw_thermal,power_brake,pstate\n1,0,1,0,0,P0\n2,1,0,0,1,P3\n")
            with patch.object(config, "FORWARD_BATCH_SIZE", 3):
                ok, failed = csv_tail.run(path, "gpu-worker-02", once=True, sink=sink)
        self.assertEqual((ok, failed), (8, 0))
        self.assertEqual([len(c) for c in sent], [3, 3, 2])
        self.assertTrue(all(m["node_id"] == "gpu-worker-02" for c in sent for m in c))

    def test_run_requires_path(self):
        with patch.object(config, "B9_CSV_PATH", ""):
            with self.assertRaises(ValueError):
                csv_tail.run(None, "n", once=True)


class TestReceiverGpuorc(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        import threading
        from http.server import ThreadingHTTPServer
        from src.pipe import receiver
        cls.receiver = receiver
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), receiver.MetricHandler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def setUp(self):
        from src.rca import blackout, integrity
        self.integrity = integrity
        blackout.reset(); integrity.reset(); pseudonym.reset()
        with self.receiver._buffer_lock:
            self.receiver._buffer.clear()
        self._submit = patch("src.pipe.receiver.submit_anomaly")
        self._submit.start()

    def tearDown(self):
        self._submit.stop()
        with self.receiver._buffer_lock:
            self.receiver._buffer.clear()

    def _post(self, body):
        import urllib.error
        import urllib.request
        req = urllib.request.Request(self.base + "/gpuorc", data=json.dumps(body).encode(), method="POST",
                                     headers={"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=5) as resp:
                return resp.status, resp.read().decode()
        except urllib.error.HTTPError as exc:
            return exc.code, exc.read().decode()

    def test_disabled_by_default_is_404_and_ingests_nothing(self):
        self.assertFalse(config.GPUORC_ENABLED)
        status, _ = self._post(_envelope())
        self.assertEqual(status, 404)
        with self.receiver._buffer_lock:
            self.assertEqual(self.receiver._buffer, [])

    def test_enabled_ingests_metrics_and_reports_quality(self):
        env = _envelope(data_quality={"reset_detected": True})
        with patch.object(config, "GPUORC_ENABLED", True):
            status, text = self._post(env)
        self.assertEqual(status, 200)
        body = json.loads(text)
        self.assertEqual((body["accepted"], body["missing"], body["quality_signals"]),
                         (4, 1, ["envelope_reset_detected"]))
        with self.receiver._buffer_lock:
            names = {row["metric_name"] for row in self.receiver._buffer}
        self.assertEqual(names, {"gpu_memory_used", "gpu_temperature", "gpu_sm_clock", "gpu_memory_used_pct"})
        self.assertEqual(self.integrity.snapshot()["counters"].get("envelope_reset_detected"), 1)
        stats = self.receiver.build_stats()
        self.assertEqual((stats["counters"]["gpuorc_envelopes"], stats["counters"]["gpuorc_missing_values"],
                          stats["counters"]["gpuorc_policy_absent"]), (1, 1, 1))

    def test_enabled_rejects_bad_envelope(self):
        with patch.object(config, "GPUORC_ENABLED", True):
            status, _ = self._post({"schema_version": "other"})
        self.assertEqual(status, 400)

    def test_envelope_signals_across_gpus_fire_integrity(self):
        self.integrity.report("envelope_cached_dominates", "gpu-worker-01", "0", now=1000.0)
        self.assertEqual(self.integrity.check(now=1001.0), [])
        self.integrity.report("envelope_cached_dominates", "gpu-worker-02", "0", now=1002.0)
        [ctx] = self.integrity.check(now=1003.0)
        self.assertEqual((ctx.evidence["kind"], ctx.status), ("envelope_cached_dominates", "firing"))
        with self.assertRaises(ValueError):
            self.integrity.report("no_such_kind", "n", "0")


if __name__ == "__main__":
    unittest.main(verbosity=2)
