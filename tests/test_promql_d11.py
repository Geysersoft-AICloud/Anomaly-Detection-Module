#!/usr/bin/env python3
import os
import re
import subprocess
import sys
import unittest

sys.path.insert(0, os.path.dirname(__file__))
import _isolate

from src.rca.events import DOC_ALERTNAMES

_PROMTOOL = os.environ.get("PROMTOOL", "/opt/prometheus/promtool")
_ROOT = os.path.join(os.path.dirname(__file__), "..")
_RULE_FILE = os.path.join(_ROOT, "deploy", "prometheus", "aae-doc-rules-d11.yml")
_TEST_FILE = os.path.join(os.path.dirname(__file__), "promql", "aae_doc_rules_d11_test.yml")


class TestPromqlD11(unittest.TestCase):

    def test_alert_names_are_classified(self):
        rules = open(_RULE_FILE, encoding="utf-8").read()
        alerts = re.findall(r"- alert: (\w+)", rules)
        items = {m.group(1): re.search(r'aae_item: "(#\d+)"', rules[m.end():]).group(1)
                 for m in re.finditer(r"- alert: (\w+)", rules)}
        self.assertEqual(len(alerts), 4)
        for name in alerts:
            self.assertIn(name, DOC_ALERTNAMES, name)
            self.assertEqual(DOC_ALERTNAMES[name].manual_items, (items[name],), name)

    @unittest.skipUnless(os.access(_PROMTOOL, os.X_OK), f"promtool 없음: {_PROMTOOL}")
    def test_rules_fire_and_stay_quiet_as_expected(self):
        check = subprocess.run([_PROMTOOL, "check", "rules", _RULE_FILE], capture_output=True, text=True, timeout=60)
        self.assertEqual(check.returncode, 0, check.stdout + check.stderr)
        result = subprocess.run([_PROMTOOL, "test", "rules", os.path.basename(_TEST_FILE)], cwd=os.path.dirname(_TEST_FILE),
                                capture_output=True, text=True, timeout=240)
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
