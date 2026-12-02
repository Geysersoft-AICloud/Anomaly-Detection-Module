import json
import logging
import ssl
import urllib.request
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request

from src import config
from src.integration import notifier
from src.models import (
    AnomalyContext, AnomalyType, HealAction, HealActionType, HealStatus,
    Severity, utc_now_str,
)

logger = logging.getLogger(__name__)


def decide_action(ctx: AnomalyContext) -> HealAction:
    action_id = f"HEAL-{uuid.uuid4().hex[:8]}"

    if ctx.anomaly_type == AnomalyType.POD_OOM and config.HEAL_AUTO_POD_RESTART:
        target_pod = str(ctx.evidence.get("pod") or "") or None
        namespace = str(ctx.evidence.get("namespace") or "default")
        return HealAction(
            action_id=action_id,
            action_type=HealActionType.POD_RESTART,
            anomaly_context=ctx,
            namespace=namespace,
            target_pod=target_pod,
            target_node=ctx.node_id,
        )

    if ctx.severity in {Severity.WARNING, Severity.CRITICAL}:
        logger.info(
            "heal_action_notify anomaly=%s severity=%s → ALERT_NOTIFY (manual approval required)",
            ctx.anomaly_id, ctx.severity.value,
        )
        return HealAction(
            action_id=action_id,
            action_type=HealActionType.ALERT_NOTIFY,
            anomaly_context=ctx,
            target_node=ctx.node_id,
        )

    return HealAction(
        action_id=action_id,
        action_type=HealActionType.NO_ACTION,
        anomaly_context=ctx,
    )


def _ssl_ctx():
    ctx = ssl.create_default_context()
    if not config.K8S_VERIFY_SSL:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


def _k8s_request(method: str, path: str, body: dict | None = None) -> dict:
    url = config.K8S_API_URL.rstrip("/") + path
    data = json.dumps(body).encode() if body else None
    req = Request(
        url,
        data=data,
        method=method,
        headers={
            "Authorization": f"Bearer {config.K8S_TOKEN}",
            "Content-Type": "application/json",
            "Accept": "application/json",
        },
    )
    try:
        with urllib.request.urlopen(req, context=_ssl_ctx(), timeout=10) as resp:
            return json.loads(resp.read().decode())
    except HTTPError as exc:
        detail = exc.read().decode(errors="replace").strip()
        raise RuntimeError(f"K8s API {exc.code}: {detail}") from exc
    except URLError as exc:
        raise RuntimeError(f"K8s API connection error: {exc.reason}") from exc


def _get_pod(pod_name: str, namespace: str = "default") -> dict | None:
    try:
        return _k8s_request("GET", f"/api/v1/namespaces/{namespace}/pods/{pod_name}")
    except RuntimeError as exc:
        if "404" in str(exc):
            return None
        raise


def _delete_pod(pod_name: str, namespace: str = "default", uid: str | None = None):
    body = None
    if uid:
        body = {"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": {"uid": uid}}
    _k8s_request("DELETE", f"/api/v1/namespaces/{namespace}/pods/{pod_name}", body)
    logger.info("k8s_pod_deleted pod=%s namespace=%s uid=%s", pod_name, namespace, uid or "-")


def _execute_notify(action: HealAction) -> HealAction:
    ctx = action.anomaly_context
    fields = {
        "anomaly_id": ctx.anomaly_id,
        "rule_id": ctx.rule_id,
        "node": ctx.node_id,
        "gpu": ctx.gpu_id or "",
        "severity": ctx.severity.value,
    }
    for key, value in list(ctx.evidence.items())[:6]:
        if key in {"labels"}:
            continue
        fields[f"evidence.{key}"] = value

    if not notifier.is_configured():
        action.status = HealStatus.SUCCESS
        action.result = {
            "message": "admin notification logged only (no channel configured; manual approval required)",
            "notified": False,
            "channels_configured": False,
            "anomaly_id": ctx.anomaly_id,
            "severity": ctx.severity.value,
            "description": ctx.description,
        }
        logger.warning("heal_alert_notify_log_only anomaly=%s desc=%s", ctx.anomaly_id, ctx.description)
        return action

    sent = notifier.notify(
        f"[AAE] {ctx.anomaly_type.value} {ctx.node_id}/{ctx.gpu_id or '-'}",
        ctx.description,
        level=ctx.severity.value,
        fields=fields,
    )
    if sent:
        action.status = HealStatus.SUCCESS
        action.result = {
            "message": "admin notification sent (manual approval required)",
            "notified": True,
            "channels_configured": True,
            "anomaly_id": ctx.anomaly_id,
            "severity": ctx.severity.value,
            "description": ctx.description,
        }
        logger.warning("heal_alert_notify_sent anomaly=%s", ctx.anomaly_id)
    else:
        action.status = HealStatus.FAILED
        action.result = {
            "error": "notification channel configured but delivery failed",
            "notified": False,
            "channels_configured": True,
            "anomaly_id": ctx.anomaly_id,
        }
        logger.error("heal_alert_notify_failed anomaly=%s", ctx.anomaly_id)
    return action


def execute(action: HealAction) -> HealAction:
    action.status = HealStatus.EXECUTING
    action.executed_at = utc_now_str()

    if action.action_type == HealActionType.NO_ACTION:
        action.status = HealStatus.SUCCESS
        action.result = {"message": "no action required"}
        logger.info("heal_no_action anomaly=%s", action.anomaly_context.anomaly_id)
        return action

    if action.action_type == HealActionType.ALERT_NOTIFY:
        try:
            return _execute_notify(action)
        except Exception as exc:
            action.status = HealStatus.FAILED
            action.result = {"error": str(exc), "notified": False}
            logger.error("heal_alert_notify_error err=%s", exc)
            return action

    if action.action_type == HealActionType.POD_RESTART:
        try:
            pod_name = action.target_pod
            if not pod_name:
                action.status = HealStatus.FAILED
                action.result = {"error": "target_pod is required (임의 Pod 선택은 제거됨)"}
                logger.warning("heal_pod_restart_no_target node=%s", action.target_node)
                return action

            pod = _get_pod(pod_name, action.namespace)
            if pod is None:
                action.status = HealStatus.FAILED
                action.result = {"error": f"pod not found: {action.namespace}/{pod_name}"}
                logger.warning("heal_pod_not_found pod=%s ns=%s", pod_name, action.namespace)
                return action

            meta = pod.get("metadata", {})
            if not (meta.get("ownerReferences") or []):
                action.status = HealStatus.FAILED
                action.result = {"error": f"pod has no controller owner: {action.namespace}/{pod_name}"}
                logger.warning("heal_pod_no_owner pod=%s ns=%s", pod_name, action.namespace)
                return action

            _delete_pod(pod_name, action.namespace, uid=meta.get("uid"))
            action.status = HealStatus.SUCCESS
            action.result = {
                "restarted_pod": pod_name,
                "namespace": action.namespace,
                "deleted_pod_uid": meta.get("uid", ""),
            }
            logger.info("heal_pod_restarted pod=%s", pod_name)
        except Exception as exc:
            action.status = HealStatus.FAILED
            action.result = {"error": str(exc)}
            logger.error("heal_pod_restart_failed err=%s", exc)

    return action
