#!/usr/bin/env python3
import os
import re
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import _isolate

from src.rca.events import ALERTNAME_PATTERNS, DOC_ALERTNAMES

_PROMTOOL = os.environ.get("PROMTOOL", "/opt/prometheus/promtool")
_RULES = os.path.join(os.path.dirname(__file__), "..", "deploy", "prometheus")
_HOST = os.path.join(_RULES, "aae-doc-rules-host.yml")
_RELAXED = os.path.join(_RULES, "aae-doc-rules-host-ai-relaxed.yml")
_DOC = os.path.join(_RULES, "doc-conditions", "aae-doc-rules-host-ai.yml")
_D11 = os.path.join(_RULES, "aae-doc-rules-d11.yml")
_TESTS = os.path.join(os.path.dirname(__file__), "promql")
_NOT_CP = 'node!="k3s-control"'


def _alerts(path: str) -> dict[str, str]:
    text = open(path, encoding="utf-8").read()
    return {m.group(1): re.search(r'aae_item: "(#\d+)"', text[m.end():]).group(1)
            for m in re.finditer(r"- alert: (\w+)", text)}


def _selectors(path: str) -> list[str]:
    out = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            if not line.lstrip().startswith("#"):
                out += [m.group(0) for m in re.finditer(r"\bnode_[A-Za-z0-9_]+(\{[^{}]*\})?", line)]
    return out


def _classified_items(name: str) -> tuple:
    if name in DOC_ALERTNAMES:
        return DOC_ALERTNAMES[name].manual_items
    return next((cls.manual_items for pattern, cls in ALERTNAME_PATTERNS if pattern.search(name)), ())


class TestPromqlHost(unittest.TestCase):

    def test_every_alert_classifies_to_its_own_item(self):
        for path in (_HOST, _RELAXED, _DOC):
            for name, item in _alerts(path).items():
                with self.subTest(file=os.path.basename(path), name=name):
                    self.assertEqual(_classified_items(name), (item,))

    def test_host_items_10_to_26_covered_once_in_deployed_set(self):
        for ai in (_RELAXED, _DOC):
            deployed = [name for path in (_D11, _HOST, ai) for name in _alerts(path)]
            self.assertEqual(len(deployed), len(set(deployed)))
        items = sorted(int(i[1:]) for path in (_HOST, _RELAXED) for i in _alerts(path).values())
        self.assertEqual(items, list(range(10, 27)))

    def test_relaxed_judges_only_injected_and_doc_only_real_series(self):
        for path, want in ((_RELAXED, 'job="aae-inject"'), (_DOC, 'job!="aae-inject"')):
            with self.subTest(file=os.path.basename(path)):
                selectors = _selectors(path)
                self.assertGreater(len(selectors), 40)
                self.assertEqual([s for s in selectors if want not in s], [])
        self.assertEqual([s for s in _selectors(_HOST) if "job" in s], [])

    def test_control_plane_node_excluded_from_host_rules(self):
        for path in (_HOST, _RELAXED, _DOC):
            with self.subTest(file=os.path.basename(path)):
                selectors = _selectors(path)
                self.assertGreater(len(selectors), 15)
                self.assertEqual([s for s in selectors if _NOT_CP not in s], [])

    def test_relaxed_and_doc_conditions_cover_same_alerts(self):
        self.assertEqual(_alerts(_RELAXED), _alerts(_DOC))
        relaxed = open(_RELAXED, encoding="utf-8").read()
        self.assertEqual(relaxed.count("aae_condition: relaxed"), 8)
        self.assertEqual(open(_DOC, encoding="utf-8").read().count("aae_condition: doc"), 8)

    @unittest.skipUnless(os.access(_PROMTOOL, os.X_OK), f"promtool 없음: {_PROMTOOL}")
    def test_rules_fire_and_stay_quiet_as_expected(self):
        for rules, test in ((_HOST, "aae_doc_rules_host_test.yml"), (_RELAXED, "aae_doc_rules_host_ai_relaxed_test.yml"),
                            (_DOC, "aae_doc_rules_host_ai_doc_test.yml")):
            with self.subTest(test=test):
                check = subprocess.run([_PROMTOOL, "check", "rules", rules], capture_output=True, text=True, timeout=60)
                self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
                result = subprocess.run([_PROMTOOL, "test", "rules", test], cwd=_TESTS, capture_output=True, text=True, timeout=300)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
