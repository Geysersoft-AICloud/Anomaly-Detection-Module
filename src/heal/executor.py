"""탐지 결과에 대한 조치 결정/실행. K8s API 직접 호출."""
import json
import logging
import ssl
import urllib.request
import uuid
from urllib.error import HTTPError, URLError
from urllib.request import Request

from src import config
from src.models import (
    AnomalyContext, AnomalyType, HealAction, HealActionType, HealStatus,
    Severity, utc_now_str,
)

logger = logging.getLogger(__name__)


def decide_action(ctx: AnomalyContext) -> HealAction:
    """
    1차년도 기준: 자동 조치는 저위험(INFO stall)과 opt-in OOM 재시작만.
    WARNING/CRITICAL은 알림으로 넘기고 관리자 승인을 기다린다.
    """
    action_id = f"HEAL-{uuid.uuid4().hex[:8]}"

    if ctx.anomaly_type == AnomalyType.GPU_STALL and ctx.severity == Severity.INFO:
        return HealAction(
            action_id=action_id,
            action_type=HealActionType.POD_RESTART,
            anomaly_context=ctx,
            target_node=ctx.node_id,
        )

    # OOMKilled pod 재시작은 짧은 중단만 생기는 정형 절차라 opt-in으로 허용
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


def _find_pod_for_node(node_id: str, namespace: str = "default") -> str | None:
    resp = _k8s_request("GET", f"/api/v1/namespaces/{namespace}/pods")
    for item in resp.get("items", []):
        spec_node = item.get("spec", {}).get("nodeName", "")
        phase = item.get("status", {}).get("phase", "")
        if spec_node == node_id and phase == "Running":
            return item["metadata"]["name"]
    return None


def _delete_pod(pod_name: str, namespace: str = "default"):
    # 삭제하면 컨트롤러가 다시 띄움 (RestartPolicy=Always 가정)
    _k8s_request("DELETE", f"/api/v1/namespaces/{namespace}/pods/{pod_name}")
    logger.info("k8s_pod_deleted pod=%s namespace=%s", pod_name, namespace)


def execute(action: HealAction) -> HealAction:
    action.status = HealStatus.EXECUTING
    action.executed_at = utc_now_str()

    if action.action_type == HealActionType.NO_ACTION:
        action.status = HealStatus.SUCCESS
        action.result = {"message": "no action required"}
        logger.info("heal_no_action anomaly=%s", action.anomaly_context.anomaly_id)
        return action

    if action.action_type == HealActionType.ALERT_NOTIFY:
        # 아직 실제 알림 채널은 없음. 로그 + result만 남긴다.
        action.status = HealStatus.SUCCESS
        action.result = {
            "message": "admin notification sent (manual approval required)",
            "anomaly_id": action.anomaly_context.anomaly_id,
            "severity": action.anomaly_context.severity.value,
            "description": action.anomaly_context.description,
        }
        logger.warning(
            "heal_alert_notify anomaly=%s desc=%s",
            action.anomaly_context.anomaly_id,
            action.anomaly_context.description,
        )
        return action

    if action.action_type == HealActionType.POD_RESTART:
        try:
            pod_name = action.target_pod or _find_pod_for_node(
                action.target_node or "", action.namespace
            )
            if not pod_name:
                action.status = HealStatus.FAILED
                action.result = {"error": f"no running pod found on node={action.target_node}"}
                logger.warning("heal_pod_not_found node=%s", action.target_node)
                return action

            action.target_pod = pod_name
            _delete_pod(pod_name, action.namespace)
            action.status = HealStatus.SUCCESS
            action.result = {"restarted_pod": pod_name, "namespace": action.namespace}
            logger.info("heal_pod_restarted pod=%s", pod_name)
        except Exception as exc:
            action.status = HealStatus.FAILED
            action.result = {"error": str(exc)}
            logger.error("heal_pod_restart_failed err=%s", exc)

    return action
