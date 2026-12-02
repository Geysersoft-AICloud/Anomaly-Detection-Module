import json
import os
import shutil
import tempfile
import unittest
from unittest.mock import patch

import _isolate

from src import config
from src.pipe import replay, storage, webhook


def _row(fp="abc", status="firing", starts="2026-10-22 06:00:00.000", source=None):
    labels = {"alertname": "X"}
    if source:
        labels["source"] = source
    return {"fingerprint": fp, "status": status, "starts_at": starts, "labels": labels}


class TestAnomalyDedup(unittest.TestCase):

    def setUp(self):
        storage._anomaly_keys_seen.clear()
        patcher = patch.object(config, "ANOMALY_DEDUP_ENABLED", True)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_resend_is_stored_once(self):
        with patch.object(storage, "_stored_anomaly_keys", return_value=set()), \
             patch.object(webhook, "bulk_insert_with_retry") as insert:
            self.assertTrue(webhook._store_rows([_row()], {}))
            self.assertTrue(webhook._store_rows([_row()], {}))
        self.assertEqual(insert.call_count, 1)

    def test_status_and_source_are_part_of_the_key(self):
        rows = [_row(), _row(status="resolved"), _row(source="aae-rca"), _row(starts="2026-10-22 07:00:00.000")]
        with patch.object(storage, "_stored_anomaly_keys", return_value=set()):
            self.assertEqual(len(storage.new_anomaly_rows("t", rows)), 4)

    def test_duplicates_inside_one_payload_are_dropped(self):
        with patch.object(storage, "_stored_anomaly_keys", return_value=set()):
            self.assertEqual(len(storage.new_anomaly_rows("t", [_row(), _row()])), 1)

    def test_rows_already_in_clickhouse_are_skipped_after_restart(self):
        stored = {("", "abc", "firing", "2026-10-22 06:00:00.000")}
        with patch.object(storage, "_stored_anomaly_keys", return_value=stored) as lookup:
            kept = storage.new_anomaly_rows("t", [_row(), _row(fp="def")])
            self.assertEqual([r["fingerprint"] for r in kept], ["def"])
            self.assertEqual(storage.new_anomaly_rows("t", [_row()]), [])
        self.assertEqual(lookup.call_count, 1)

    def test_lookup_failure_keeps_rows(self):
        with patch.object(storage, "_stored_anomaly_keys", side_effect=RuntimeError("ch down")):
            self.assertEqual(len(storage.new_anomaly_rows("t", [_row()])), 1)

    def test_failed_insert_is_not_remembered(self):
        with patch.object(storage, "_stored_anomaly_keys", return_value=set()), \
             patch.object(webhook, "bulk_insert_with_retry", side_effect=RuntimeError("ch down")), \
             patch.object(webhook, "save_failed_alerts"):
            self.assertFalse(webhook._store_rows([_row()], {}))
        with patch.object(storage, "_stored_anomaly_keys", return_value=set()), \
             patch.object(webhook, "bulk_insert_with_retry") as insert:
            self.assertTrue(webhook._store_rows([_row()], {}))
        insert.assert_called_once()

    def test_disabled_passes_everything(self):
        with patch.object(config, "ANOMALY_DEDUP_ENABLED", False), \
             patch.object(storage, "_stored_anomaly_keys") as lookup:
            self.assertEqual(len(storage.new_anomaly_rows("t", [_row(), _row()])), 2)
        lookup.assert_not_called()

    def test_stored_keys_query_and_parse(self):
        tsv = b"\tabc\tfiring\t2026-10-22 06:00:00.000\naae-rca\tALERT-abc\tresolved\t2026-10-22 06:05:00.000\n"
        with patch.object(storage, "_ch_request", return_value=tsv) as request:
            keys = storage._stored_anomaly_keys(
                "observability.anomaly_events",
                [("", "abc", "firing", "x"), ("aae-rca", "ALERT-abc", "resolved", "y"), ("", "it's", "firing", "z")],
            )
        self.assertEqual(keys, {
            ("", "abc", "firing", "2026-10-22 06:00:00.000"),
            ("aae-rca", "ALERT-abc", "resolved", "2026-10-22 06:05:00.000"),
        })
        self.assertIn("fingerprint IN ('ALERT-abc','abc','it\\'s')", request.call_args[0][0])

    def test_replay_skips_rows_already_stored(self):
        tmp = tempfile.mkdtemp()
        self.addCleanup(shutil.rmtree, tmp, True)
        failed = os.path.join(tmp, "failed-alerts.jsonl")
        with open(failed, "w", encoding="utf-8") as fp:
            fp.write(json.dumps({"failed_at": "x", "reason": "down", "rows": [_row(), _row(fp="def")], "payload": {}}) + "\n")
        stored = {("", "abc", "firing", "2026-10-22 06:00:00.000")}
        with patch.object(storage, "_stored_anomaly_keys", return_value=stored), \
             patch.object(replay, "bulk_insert") as insert:
            summary = replay.replay_failed_alerts(failed, os.path.join(tmp, "a.jsonl"), "observability.anomaly_events")
        self.assertEqual(summary.failed_rows, 0)
        self.assertEqual([r["fingerprint"] for r in insert.call_args[0][1]], ["def"])


if __name__ == "__main__":
    unittest.main()
