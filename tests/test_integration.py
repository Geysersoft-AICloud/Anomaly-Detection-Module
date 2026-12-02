#!/usr/bin/env python3
import sys, os
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import io
import json
import os
import unittest
import urllib.error
from unittest.mock import patch

from src import config
from src.integration import management_client, notifier
from src.models import AnomalyContext, AnomalyType, Severity


def _ctx():
    return AnomalyContext(
        anomaly_id="RULE-GPU-TEMP-HIGH-deadbeef", detected_at="2026-09-01 04:00:00.000",
        anomaly_type=AnomalyType.GPU_TEMP_HIGH, severity=Severity.CRITICAL, node_id="gpu-worker-01",
        gpu_id="0", confidence=1.0, rule_id="RULE-GPU-TEMP-HIGH", description="hot",
        evidence={"gpu_temperature": [90.0]},
    )


class _FakeResponse(io.BytesIO):
    def __init__(self, body: bytes = b'{"accepted": true}', status: int = 202):
        super().__init__(body)
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


class TestManagementClient(unittest.TestCase):

    def test_disabled_returns_true_without_network(self):
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", False), \
             patch("src.integration.management_client.urllib.request.urlopen") as mock_urlopen:
            self.assertTrue(management_client.forward_to_management(_ctx()))
            mock_urlopen.assert_not_called()

    @patch("src.integration.management_client.urllib.request.urlopen")
    def test_forward_sends_contract_payload_with_token(self, mock_urlopen):
        mock_urlopen.return_value = _FakeResponse()
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", True), \
             patch.object(config, "MANAGEMENT_API_TOKEN", "shared-secret"):
            self.assertTrue(management_client.forward_to_management(_ctx()))
        req = mock_urlopen.call_args[0][0]
        self.assertEqual(req.full_url, config.MANAGEMENT_EVENT_URL)
        self.assertEqual(req.get_header("Authorization"), "Bearer shared-secret")
        payload = json.loads(req.data.decode())
        self.assertEqual(payload["anomaly_type"], "RULE-GPU-TEMP-HIGH")
        self.assertEqual(payload["severity"], "critical")
        self.assertEqual(set(payload), {"anomaly_id", "detected_at", "anomaly_type", "severity", "node_id",
                                        "gpu_id", "confidence", "rule_id", "description", "evidence",
                                        "status", "episode_id",
                                        "taxonomy", "model_version", "source_path", "operator_label"})
        self.assertEqual(payload["status"], "firing")

    @patch("src.integration.management_client.urllib.request.urlopen",
           side_effect=urllib.error.URLError("connection refused"))
    def test_failure_writes_backup_and_returns_false(self, mock_urlopen):
        path = config.FAILED_MANAGEMENT_EVENTS_PATH
        if os.path.exists(path):
            os.remove(path)
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", True):
            self.assertFalse(management_client.forward_to_management(_ctx()))
        with open(path, encoding="utf-8") as fp:
            rec = json.loads(fp.readline())
        self.assertEqual(set(rec), {"failed_at", "reason", "event"})
        self.assertIn("connection refused", rec["reason"])
        self.assertEqual(rec["event"]["anomaly_id"], "RULE-GPU-TEMP-HIGH-deadbeef")

    @patch("src.integration.management_client.urllib.request.urlopen")
    def test_http_error_detail_in_reason(self, mock_urlopen):
        mock_urlopen.side_effect = urllib.error.HTTPError(
            "http://x", 401, "Unauthorized", {}, io.BytesIO(b'{"error":"unauthorized"}'))
        with patch.object(config, "MANAGEMENT_FORWARD_ENABLED", True):
            with self.assertRaises(RuntimeError) as ctx:
                management_client._post_event({"anomaly_id": "x"})
        self.assertIn("401", str(ctx.exception))


class TestNotifier(unittest.TestCase):

    def test_disabled_when_no_channel(self):
        with patch.object(config, "NOTIFY_WEBHOOK_URL", ""), patch.object(config, "NOTIFY_SMTP_HOST", ""):
            self.assertFalse(notifier.is_configured())
            self.assertTrue(notifier.notify("subject", "text", "warning", {"a": 1}))

    @patch("src.integration.notifier.urlopen")
    def test_webhook_payload(self, mock_urlopen):
        mock_urlopen.return_value = _FakeResponse(b"ok", 200)
        with patch.object(config, "NOTIFY_WEBHOOK_URL", "https://hooks.example/abc"):
            ok = notifier.notify("[AAE] RULE-GPU-TEMP-HIGH gpu-worker-01/0", "hot", "critical", {"anomaly_id": "x"})
        self.assertTrue(ok)
        body = json.loads(mock_urlopen.call_args[0][0].data.decode())
        self.assertTrue(body["text"].startswith("[CRITICAL] [AAE] RULE-GPU-TEMP-HIGH"))
        self.assertEqual(body["aae"]["fields"]["anomaly_id"], "x")

    @patch("src.integration.notifier.urlopen", side_effect=OSError("network down"))
    def test_webhook_failure_returns_false(self, mock_urlopen):
        with patch.object(config, "NOTIFY_WEBHOOK_URL", "https://hooks.example/abc"):
            self.assertFalse(notifier.notify("s", "t", "critical"))

    @patch("src.integration.notifier.smtplib.SMTP")
    def test_smtp_send(self, mock_smtp):
        instance = mock_smtp.return_value.__enter__.return_value
        with patch.multiple(config, NOTIFY_WEBHOOK_URL="", NOTIFY_SMTP_HOST="smtp.example",
                            NOTIFY_SMTP_TO="ops@example.com", NOTIFY_SMTP_USER="", NOTIFY_SMTP_FROM="aae@example.com"):
            self.assertTrue(notifier.notify("subj", "body", "warning"))
        instance.login.assert_not_called()
        self.assertEqual(instance.send_message.call_args[1]["to_addrs"], ["ops@example.com"])


class TestExecuteNotify(unittest.TestCase):

    def _run(self):
        from src.heal.executor import execute
        from src.models import HealAction, HealActionType
        return execute(HealAction(action_id="HEAL-t", action_type=HealActionType.ALERT_NOTIFY,
                                  anomaly_context=_ctx(), target_node="gpu-worker-01"))

    def test_no_channel_is_logged_only(self):
        action = self._run()
        self.assertEqual(action.status.value, "success")
        self.assertFalse(action.result["notified"])
        self.assertIn("logged only", action.result["message"])

    def test_channel_configured_and_sent(self):
        with patch.object(config, "NOTIFY_WEBHOOK_URL", "http://hook.example/x"), \
             patch("src.integration.notifier.notify", return_value=True) as send:
            action = self._run()
        self.assertTrue(action.result["notified"])
        self.assertEqual(action.status.value, "success")
        self.assertEqual(send.call_args.kwargs["fields"]["node"], "gpu-worker-01")

    def test_channel_configured_but_delivery_failed(self):
        with patch.object(config, "NOTIFY_WEBHOOK_URL", "http://hook.example/x"), \
             patch("src.integration.notifier.notify", return_value=False):
            action = self._run()
        self.assertEqual(action.status.value, "failed")
        self.assertFalse(action.result["notified"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
