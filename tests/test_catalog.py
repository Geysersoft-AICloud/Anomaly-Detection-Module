#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import json
import tempfile
import threading
import unittest
import urllib.request
from http.server import ThreadingHTTPServer

from src.models import AnomalyType
from src.pipe import receiver
from src.rca import catalog, events, rules
from src.rca.alert_map import ALERTNAME_TO_TYPE

_RA_RULES = {"RULE-RES-GPU-SCALEOUT", "RULE-RES-GPU-SCALEIN", "RULE-RES-GPU-REBALANCE", "RULE-RES-NODE-NOTREADY"}
_RA_STATE_RULES = {
    "RULE-K8S-API-ABSENT", "RULE-K8S-API-CLIENT-ERRORS", "RULE-K8S-CRONJOB-FAILING", "RULE-K8S-DAEMONSET-MISSCHEDULED",
    "RULE-K8S-GENERATION-MISMATCH", "RULE-K8S-HPA-METRICS-UNAVAILABLE", "RULE-K8S-HPA-SCALE-INABILITY",
    "RULE-K8S-JOB-FAILED", "RULE-K8S-JOB-NOT-STARTING", "RULE-K8S-KUBELET-DOWN", "RULE-K8S-NODE-DISK-PRESSURE",
    "RULE-K8S-NODE-MEMORY-PRESSURE", "RULE-K8S-NODE-NETWORK-UNAVAILABLE", "RULE-K8S-NODE-NOTREADY",
    "RULE-K8S-NODE-POD-CAPACITY", "RULE-K8S-NODE-READY-FLAPPING", "RULE-K8S-OVERCOMMIT", "RULE-K8S-POD-CRASHLOOP",
    "RULE-K8S-POD-EVICTED", "RULE-K8S-POD-NOT-HEALTHY", "RULE-K8S-POD-OOM", "RULE-K8S-PV-ERROR", "RULE-K8S-PVC-PENDING",
    "RULE-K8S-QUOTA-ALMOST-FULL", "RULE-K8S-QUOTA-EXCEEDED", "RULE-K8S-QUOTA-FULL", "RULE-K8S-QUOTA-OVERCOMMIT",
    "RULE-K8S-REPLICAS-MISMATCH", "RULE-K8S-ROLLOUT-STUCK", "RULE-K8S-STATEFULSET-DOWN",
    "RULE-K8S-POD-START-SLOW", "RULE-K8S-CRONJOB-TOO-LONG"}
_NOT_SPEC = {AnomalyType.ALERT_SYNTHETIC_GPU_VRAM_OOM_RISK.value, AnomalyType.ALERT_SYNTHETIC_GPU_MEMCOPY_HIGH.value,
             AnomalyType.ALERT_FIRING.value, AnomalyType.UNKNOWN.value}


class TestCatalog(unittest.TestCase):

    def test_catalog_file_parses_and_counts(self):
        data = catalog.load_catalog(force=True)
        self.assertNotIn("error", data)
        self.assertEqual(data["counts"], {"manual": 76, "taxonomy": 12, "candidate": 10})
        self.assertEqual(len(data["items"]), 98)
        ids = [i["id"] for i in data["items"]]
        self.assertEqual(len(ids), len(set(ids)))
        for item in data["items"]:
            self.assertIn(item["implementation"]["status"], catalog.STATUSES, item["id"])
        self.assertEqual(len(data["persistence_defaults"]), 7)
        self.assertEqual(len(data["negotiation_checklist"]), 10)
        summary = catalog.coverage_summary(data)
        self.assertEqual((summary["total"], summary["all"]["total"]), (76, 98))

    def test_json_matches_implementation_table(self):
        data = catalog.load_catalog(force=True)
        self.assertEqual(set(catalog.IMPLEMENTATION), {i["id"] for i in data["items"]})
        for item in data["items"]:
            self.assertEqual(item["implementation"], catalog.IMPLEMENTATION[item["id"]], item["id"])

    def test_every_detection_type_is_in_catalog(self):
        in_catalog = catalog.rule_ids()
        expected = {t.value for t in AnomalyType} - _NOT_SPEC
        self.assertEqual(sorted(expected - in_catalog), [])
        for rule in rules.RULE_REGISTRY:
            self.assertIn(rule.rule_id, in_catalog)
        for cls in list(events.REASON_MAP.values()) + [c for _, c in events.ALERTNAME_PATTERNS]:
            self.assertIn(cls.anomaly_type.value, in_catalog)
        for t in ALERTNAME_TO_TYPE.values():
            if t.value not in _NOT_SPEC:
                self.assertIn(t.value, in_catalog)

    def test_catalog_points_only_to_rules_that_exist_here(self):
        known = {t.value for t in AnomalyType} | _RA_RULES | _RA_STATE_RULES
        for rule_id in catalog.rule_ids():
            self.assertIn(rule_id, known, rule_id)
        for gone in ("RULE-GPU-RECOVERY", "RULE-KUBELET-PLEG", "RULE-KUBELET-CERT"):
            self.assertNotIn(gone, catalog.rule_ids())

    def test_implemented_means_a_working_source(self):
        working = ({r.rule_id for r in rules.RULE_REGISTRY} - {"RULE-GPU-ROW-REMAP"}
                   | {"ALERT-GPU-PCIE-REPLAY", "ALERT-GPU-POWER-SENSOR", "ALERT-GPU-VRAM-OOM-RISK", "ALERT-GPU-LOW-UTIL",
                      "ALERT-GPU-MEMCOPY-HIGH", "RULE-GPU-METRIC-BLACKOUT", "RULE-PIPE-INTEGRITY"} | _RA_RULES | _RA_STATE_RULES)
        for item_id, imp in catalog.IMPLEMENTATION.items():
            if imp["status"] == "implemented":
                self.assertTrue(set(imp["rule_ids"]) & working, item_id)

    def test_changed_items_explain_why(self):
        imp = catalog.IMPLEMENTATION
        for item, status in (("#1", "implemented"), ("#28", "implemented"), ("#42", "implemented"),
                             ("#2", "implemented"), ("#8", "partial"), ("#21", "partial"),
                             ("#39", "partial"), ("#56", "partial")):
            self.assertEqual(imp[item]["status"], status, item)
            self.assertIn("[AAE]", imp[item]["note"], item)
        self.assertIn("log", imp["#1"]["source_paths"])
        self.assertIn("log", imp["#2"]["source_paths"])
        self.assertEqual(imp["#2"]["rule_ids"], ["RULE-GPU-DRIVER-RECOVERY"])
        self.assertIn("RM-C3", imp["#42"]["components"])
        self.assertIn("RULE-K8S-POD-OOM", imp["#42"]["rule_ids"])

    def test_definition_doc_76_is_the_basis(self):
        data = catalog.load_catalog(force=True)
        manual = [i for i in data["items"] if i["group"] == "manual"]
        ai = [i for i in manual if i["type"] == "AI"]
        self.assertEqual(len(ai), 17)
        self.assertFalse([i["id"] for i in ai if i["implementation"]["status"] == "implemented"])
        for i in manual:
            if i["type"] != "AI" and set(i["implementation"]["rule_ids"]) & _RA_STATE_RULES:
                self.assertEqual(i["implementation"]["status"], "implemented", i["id"])
        summary = catalog.coverage_summary(data)
        self.assertEqual(summary["by_status"], summary["by_group"]["manual"])
        self.assertEqual(summary["by_status"], {"implemented": 46, "partial": 30, "planned": 0, "data": 0, "blocked": 0})
        self.assertEqual(sum(summary["all"]["by_status"].values()), 98)
        self.assertIn("76", summary["basis"])

    def test_items_for_rule_and_missing_file(self):
        self.assertTrue(any(i["id"] == "#3" for i in catalog.items_for_rule("RULE-GPU-VRAM-OOM-RISK")))
        missing = catalog.load_catalog(path=os.path.join(tempfile.gettempdir(), "no-such-catalog.json"))
        self.assertEqual(missing["items"], [])
        self.assertIn("error", missing)


class TestCatalogHttp(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), receiver.MetricHandler)
        threading.Thread(target=cls.server.serve_forever, daemon=True).start()
        cls.base = f"http://127.0.0.1:{cls.server.server_address[1]}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()

    def _get(self, path):
        with urllib.request.urlopen(self.base + path, timeout=5) as resp:
            return json.loads(resp.read())

    def test_catalog_and_summary(self):
        full = self._get("/catalog")
        self.assertEqual(len(full["items"]), 98)
        self.assertEqual(full["summary"]["total"], 76)
        summary = self._get("/catalog/summary")
        self.assertEqual(summary["by_status"], full["summary"]["by_status"])
        self.assertEqual(summary["by_status"]["implemented"],
                         sum(1 for i in full["items"] if i["group"] == "manual" and i["implementation"]["status"] == "implemented"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
