import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest

from src.models import AnomalyType
from src.pipe import xid_log
from src.rca import analyzer
import test_xid_log as base
from test_xid_log import LOAD, T0, _Feed, _poll, _row

X154 = "NVRM: Xid (PCI:0000:00:1e): 154, GPU recovery action changed from 0x0 (None) to 0x{n} ({label})"
LABEL = {0: "None", 1: "GPU Reset Required", 2: "Node Reboot Required", 3: "Drain P2P"}


def _line(n):
    return X154.format(n=n, label=LABEL[n])


class TestRecoveryParse(unittest.TestCase):

    def test_new_state_from_xid154(self):
        self.assertEqual([xid_log.recovery_action(_line(n)) for n in (0, 1, 2, 3)], [0, 1, 2, 3])
        self.assertEqual(xid_log.recovery_action("NVRM: Xid (PCI:0000:00:1e): 154, GPU recovery action changed from 0x1 to 0x0"), 0)
        self.assertEqual(xid_log.recovery_action("NVRM: Xid (PCI:0000:00:1e): 154, GPU recovery action changed from 0x0 (None) to 0x1A (X)"), 26)
        self.assertIsNone(xid_log.recovery_action("NVRM: Xid (PCI:0000:00:1e): 79, pid=1, GPU has fallen off the bus."))

    def test_xid154_sends_both_series(self):
        xid_log.reset_state(T0)
        recs = _poll(_Feed([_row(T0 + 10, _line(1))]), T0 + 15)
        self.assertEqual(sorted((r.metric_name, r.value) for r in recs), [("gpu_recovery_action", 1.0), ("gpu_xid_errors", 154.0)])


class TestRecoveryRule(unittest.TestCase):
    setUp, _run, _of = base.TestRulesEndToEnd.setUp, base.TestRulesEndToEnd._run, staticmethod(base.TestRulesEndToEnd._of)

    def test_fires_immediately_and_resolves_after_driver_reload(self):
        polls = [[_row(T0 + 10, _line(2))]] + [[] for _ in range(20)] + [[_row(T0 + 330, LOAD)]] + [[] for _ in range(30)]
        ctxs = self._run(polls)
        [fired] = self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "firing")
        self.assertEqual((fired.node_id, fired.evidence["recovery_action"], fired.evidence["recovery_action_label"],
                          fired.evidence["manual_items"], fired.severity.value), ("verify-node-01", 2, "Node Reboot Required", ["#2"], "critical"))
        self.assertEqual(len(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "resolved")), 1)
        self.assertEqual(self._of(ctxs, AnomalyType.GPU_XID_FATAL, "firing") + self._of(ctxs, AnomalyType.GPU_XID_WARNING, "firing"), [])

    def test_state_back_to_zero_resolves(self):
        polls = [[_row(T0 + 10, _line(1))]] + [[] for _ in range(5)] + [[_row(T0 + 100, _line(0))]] + [[] for _ in range(30)]
        ctxs = self._run(polls)
        self.assertEqual((len(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "firing")),
                          len(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "resolved"))), (1, 1))

    def test_without_recovery_stays_firing(self):
        ctxs = self._run([[_row(T0 + 10, _line(1))]] + [[] for _ in range(60)])
        self.assertEqual((len(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "firing")),
                          len(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "resolved"))), (1, 0))

    def test_other_states_do_not_fire(self):
        ctxs = self._run([[_row(T0 + 10, _line(3))]] + [[] for _ in range(5)])
        self.assertEqual(self._of(ctxs, AnomalyType.GPU_DRIVER_RECOVERY, "firing"), [])


if __name__ == "__main__":
    unittest.main()
