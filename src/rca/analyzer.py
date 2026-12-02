import hashlib
import logging
import uuid
from collections import defaultdict, deque
from threading import Lock

from src import config
from src.models import AnomalyContext, AnomalyEventRecord, AnomalyType, GpuMetricRecord, Severity
from src.rca import events as event_classes
from src.rca import lifecycle
from src.rca.alert_map import is_mapped, resolve_anomaly_type, resolve_taxonomy
from src.rca.rules import RULE_REGISTRY

logger = logging.getLogger(__name__)

_WINDOW_SIZE = 10

_state: dict[str, dict[str, dict[str, deque]]] = defaultdict(
    lambda: defaultdict(lambda: defaultdict(lambda: deque(maxlen=_WINDOW_SIZE)))
)
_state_lock = Lock()


def reset_state():
    with _state_lock:
        _state.clear()
    lifecycle.reset_state()


def ingest_metric(record: GpuMetricRecord) -> list[AnomalyContext]:
    with _state_lock:
        _state[record.node_id][record.gpu_id][record.metric_name].append(record.value)
        gpu_state = {
            metric: list(values)
            for metric, values in _state[record.node_id][record.gpu_id].items()
        }

    now = lifecycle.parse_event_time(record.event_time)
    if now is None:
        logger.warning(
            "rca_unparsable_event_time node=%s gpu=%s value=%r",
            record.node_id, record.gpu_id, record.event_time,
        )
        return []

    anomalies: list[AnomalyContext] = []
    for rule in RULE_REGISTRY:
        try:
            transition, episode_id = lifecycle.evaluate(
                record.node_id, record.gpu_id, rule, gpu_state, now,
            )
            if transition is None:
                continue
            anomalies.append(_build_context(record, rule, gpu_state, transition, episode_id))
            logger.warning(
                "anomaly_%s rule=%s node=%s gpu=%s severity=%s episode=%s",
                transition, rule.rule_id, record.node_id, record.gpu_id,
                rule.severity.value, episode_id,
            )
        except Exception as exc:
            logger.error("rule_check_error rule=%s err=%s", rule.rule_id, exc)

    return anomalies


def _build_context(record, rule, gpu_state: dict, status: str, episode_id: str | None) -> AnomalyContext:
    prefix = "RESOLVED" if status == lifecycle.RESOLVED else rule.rule_id
    description = (
        f"[해제] {rule.description}" if status == lifecycle.RESOLVED else rule.description
    )
    evidence = {
        metric: list(values)[-3:]
        for metric, values in gpu_state.items()
        if values
    }
    if record.pod:
        evidence["pod"] = record.pod
        evidence["namespace"] = record.namespace or "default"
    evidence["manual_items"] = list(rule.manual_items)
    evidence["signals"] = list(rule.signals)
    if rule.extra_evidence is not None:
        try:
            evidence.update(rule.extra_evidence(gpu_state))
        except Exception as exc:
            logger.warning("rule_evidence_error rule=%s err=%s", rule.rule_id, exc)
    return AnomalyContext(
        anomaly_id=f"{prefix}-{uuid.uuid4().hex[:8]}",
        detected_at=record.event_time,
        anomaly_type=rule.anomaly_type,
        severity=rule.severity,
        node_id=record.node_id,
        gpu_id=record.gpu_id,
        confidence=1.0,
        rule_id=rule.rule_id,
        description=description,
        evidence=evidence,
        status=status,
        episode_id=episode_id,
        taxonomy=rule.taxonomy,
        model_version=config.RCA_MODEL_VERSION,
        source_path="metric",
    )


def _is_pod_oom(record: AnomalyEventRecord) -> bool:
    return str(record.labels.get("reason", "")).lower() == "oomkilled"


def _alert_episode_id(record: AnomalyEventRecord) -> str:
    raw = f"{record.fingerprint}|{record.starts_at}".encode("utf-8")
    return hashlib.sha1(raw).hexdigest()[:12]


def analyze_alert_event(record: AnomalyEventRecord) -> AnomalyContext:
    severity_map = {
        "critical": Severity.CRITICAL,
        "warning": Severity.WARNING,
        "info": Severity.INFO,
    }
    severity = severity_map.get(record.severity.lower(), Severity.WARNING)

    node_id = record.labels.get("node") or record.labels.get("instance") or "unknown"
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
            status=record.status,
            episode_id=_alert_episode_id(record),
            taxonomy="ANOM-RES-02",
            model_version=config.RCA_MODEL_VERSION,
            source_path="event",
        )

    cls = None if is_mapped(record.alertname) else event_classes.classify(record)
    if cls is not None:
        anomaly_type, taxonomy, summary = cls.anomaly_type, cls.taxonomy, cls.description
        severity = cls.severity or severity
    else:
        anomaly_type = resolve_anomaly_type(record.alertname)
        taxonomy = resolve_taxonomy(record.alertname)
        summary = record.annotations.get("summary", record.alertname)
    evidence = {
        "alertname": record.alertname,
        "status": record.status,
        "pod": target_pod or "",
        "namespace": namespace,
        "labels": record.labels,
    }
    if cls is not None:
        evidence["manual_items"] = list(cls.manual_items)

    return AnomalyContext(
        anomaly_id=f"ALERT-{record.fingerprint[:8]}",
        detected_at=record.event_time,
        anomaly_type=anomaly_type,
        severity=severity,
        node_id=node_id,
        gpu_id=record.labels.get("gpu", None),
        confidence=1.0,
        rule_id=record.alertname,
        description=f"[{record.alertname}] {summary}",
        evidence=evidence,
        status=record.status,
        episode_id=_alert_episode_id(record),
        taxonomy=taxonomy,
        model_version=config.RCA_MODEL_VERSION,
        source_path="event",
    )
