"""
규칙 기반 이상 탐지. 노드/GPU별 최근 메트릭 윈도우에 RULE_REGISTRY를 돌려 AnomalyContext를 만든다.
웹훅 alert는 규칙 평가 없이 바로 변환 (OOMKilled만 RULE-POD-OOM으로 분류).
"""
import logging
import time
import uuid
from collections import defaultdict, deque
from threading import Lock

from src import config
from src.models import AnomalyContext, AnomalyEventRecord, AnomalyType, GpuMetricRecord, Severity
from src.rca.rules import RULE_REGISTRY

logger = logging.getLogger(__name__)

# state[node_id][gpu_id][metric_name] = deque(maxlen=_WINDOW_SIZE)
_WINDOW_SIZE = 10

_state: dict[str, dict[str, dict[str, deque]]] = defaultdict(
    lambda: defaultdict(lambda: defaultdict(lambda: deque(maxlen=_WINDOW_SIZE)))
)
_state_lock = Lock()

# (node_id, gpu_id, rule_id) → 마지막 발화 monotonic 시각
_last_fired: dict[tuple, float] = {}
_fired_lock = Lock()


def _cooldown_active(node_id, gpu_id, rule_id) -> bool:
    """쿨다운 중이면 True. 아니면 발화 시각 갱신하고 False."""
    key = (node_id, gpu_id, rule_id)
    now = time.monotonic()
    with _fired_lock:
        last = _last_fired.get(key)
        if last is not None and (now - last) < config.RCA_COOLDOWN_SECONDS:
            return True
        _last_fired[key] = now
    return False


def reset_state():
    # 테스트용. 윈도우와 쿨다운 둘 다 초기화.
    with _state_lock:
        _state.clear()
    with _fired_lock:
        _last_fired.clear()


def ingest_metric(record: GpuMetricRecord) -> list[AnomalyContext]:
    with _state_lock:
        _state[record.node_id][record.gpu_id][record.metric_name].append(record.value)
        gpu_state = {
            metric: list(values)
            for metric, values in _state[record.node_id][record.gpu_id].items()
        }

    anomalies: list[AnomalyContext] = []
    for rule in RULE_REGISTRY:
        try:
            if not rule.check(gpu_state):
                continue
            # 이상이 지속되면 매 샘플마다 재발화해서 이벤트/전달/조치가 폭주함.
            # 그래서 (node, gpu, rule) 단위로 300s 쿨다운을 넣었다.
            if _cooldown_active(record.node_id, record.gpu_id, rule.rule_id):
                logger.debug(
                    "anomaly_suppressed_cooldown rule=%s node=%s gpu=%s",
                    rule.rule_id, record.node_id, record.gpu_id,
                )
                continue
            ctx = AnomalyContext(
                anomaly_id=f"{rule.rule_id}-{uuid.uuid4().hex[:8]}",
                detected_at=record.event_time,
                anomaly_type=rule.anomaly_type,
                severity=rule.severity,
                node_id=record.node_id,
                gpu_id=record.gpu_id,
                confidence=1.0,
                rule_id=rule.rule_id,
                description=rule.description,
                evidence={
                    metric: list(values)[-3:]
                    for metric, values in gpu_state.items()
                    if values
                },
            )
            anomalies.append(ctx)
            logger.warning(
                "anomaly_detected rule=%s node=%s gpu=%s severity=%s",
                rule.rule_id, record.node_id, record.gpu_id, rule.severity.value,
            )
        except Exception as exc:
            logger.error("rule_check_error rule=%s err=%s", rule.rule_id, exc)

    return anomalies


def _is_pod_oom(record: AnomalyEventRecord) -> bool:
    alertname = record.alertname.lower()
    reason = str(record.labels.get("reason", "")).lower()
    return (
        "oom" in alertname
        or reason == "oomkilled"
        or "oomkilled" in reason
    )


def analyze_alert_event(record: AnomalyEventRecord) -> AnomalyContext:
    severity_map = {
        "critical": Severity.CRITICAL,
        "warning": Severity.WARNING,
        "info": Severity.INFO,
    }
    severity = severity_map.get(record.severity.lower(), Severity.WARNING)

    node_id = record.labels.get("instance", record.labels.get("node", "unknown"))
    target_pod = record.labels.get("pod", record.labels.get("pod_name"))
    namespace = record.labels.get("namespace", "default")

    if _is_pod_oom(record):
        return AnomalyContext(
            anomaly_id=f"POD-OOM-{record.fingerprint[:8]}",
            detected_at=record.event_time,
            anomaly_type=AnomalyType.POD_OOM,
            severity=Severity.CRITICAL,
            node_id=node_id,
            gpu_id=record.labels.get("gpu", None),
            confidence=1.0,
            rule_id="RULE-POD-OOM",
            description=(
                f"[{record.alertname}] Pod OOMKilled 이벤트가 감지되었습니다. "
                "컨테이너 메모리 한도 부족 또는 메모리 누수가 원인으로 특정됩니다."
            ),
            evidence={
                "alertname": record.alertname,
                "status": record.status,
                "pod": target_pod or "",
                "namespace": namespace,
                "labels": record.labels,
            },
        )

    return AnomalyContext(
        anomaly_id=f"ALERT-{record.fingerprint[:8]}",
        detected_at=record.event_time,
        anomaly_type=AnomalyType.ALERT_FIRING,
        severity=severity,
        node_id=node_id,
        gpu_id=record.labels.get("gpu", None),
        confidence=1.0,
        rule_id="RULE-ALERT-FIRING",
        description=f"[{record.alertname}] {record.annotations.get('summary', record.alertname)}",
        evidence={
            "alertname": record.alertname,
            "status": record.status,
            "pod": target_pod or "",
            "namespace": namespace,
            "labels": record.labels,
        },
    )
