#!/usr/bin/env python3
import os
import subprocess
import unittest

_PROMTOOL = os.environ.get("PROMTOOL", "/opt/prometheus/promtool")
_RULE_FILE = "/etc/prometheus/rules/gpu_dcgm_alerts.yml"
_TEST_FILE = os.path.join(os.path.dirname(__file__), "promql", "gpu_dcgm_alerts_test.yml")


class TestPromqlRules(unittest.TestCase):

    @unittest.skipUnless(os.access(_PROMTOOL, os.X_OK), f"promtool 없음: {_PROMTOOL}")
    @unittest.skipUnless(os.path.exists(_RULE_FILE), f"규칙 파일 없음: {_RULE_FILE}")
    def test_rules_fire_and_resolve_as_expected(self):
        result = subprocess.run(
            [_PROMTOOL, "test", "rules", _TEST_FILE],
            capture_output=True, text=True, timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
