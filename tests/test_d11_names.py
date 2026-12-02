import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest

from src.models import AnomalyType
from src.rca.events import DOC_ALERTNAMES
from test_events import _ctx

EXPECTED = {
    "HostCPUIsUnderutilized": (AnomalyType.HOST_UNDERUTILIZED, "#16", "info", "ANOM-RES-01"),
    "HostMemoryIsUnderutilized": (AnomalyType.HOST_UNDERUTILIZED, "#17", "info", "ANOM-RES-02"),
    "HostDiskIOSaturation": (AnomalyType.HOST_DISK_IO, "#21", "warning", "ANOM-DATA-02"),
    "HostUnusualDiskIO": (AnomalyType.HOST_DISK_IO, "#24", "warning", "ANOM-DATA-02"),
    "KubeletClientCertificateRenewalErrors": (AnomalyType.KUBELET_CERT_RENEWAL, "#35", "warning", "ANOM-OBS-01"),
    "KubeletServerCertificateRenewalErrors": (AnomalyType.KUBELET_CERT_RENEWAL, "#36", "warning", "ANOM-OBS-01"),
    "KubeletPlegDurationHigh": (AnomalyType.KUBELET_PLEG_SLOW, "#38", "warning", "ANOM-JOB-02"),
    "CPUThrottlingHigh": (AnomalyType.CPU_THROTTLING, "#70", "info", "ANOM-RES-01"),
}


class TestD11Names(unittest.TestCase):

    def test_dictionary_entries(self):
        for name, (t, item, sev, tax) in EXPECTED.items():
            c = DOC_ALERTNAMES[name]
            self.assertEqual((c.anomaly_type, c.manual_items, c.severity.value, c.taxonomy), (t, (item,), sev, tax), name)

    def test_alert_path_carries_item_and_type(self):
        for name, (t, item, sev, tax) in EXPECTED.items():
            ctx = _ctx(name, "critical")
            self.assertEqual((ctx.anomaly_type, ctx.evidence["manual_items"], ctx.severity.value, ctx.taxonomy),
                             (t, [item], sev, tax), name)

    def test_matches_definition_doc(self):
        path = "/home/ubuntu/.aae-work/anomaly76.json"
        if not os.path.exists(path):
            self.skipTest("정의문서 추출본 없음")
        import json
        doc = {e["alert"]: e for e in json.load(open(path, encoding="utf-8"))}
        for name, (_t, item, sev, _tax) in EXPECTED.items():
            self.assertEqual((f'#{doc[name]["n"]}', doc[name]["sev"].lower()), (item, sev), name)


if __name__ == "__main__":
    unittest.main()
