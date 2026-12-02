import logging
import time
import uuid
from collections import defaultdict
from threading import Lock

from src import config
from src.models import AnomalyContext, AnomalyType, GpuMetricRecord, Severity, to_clickhouse_ts
from src.rca.lifecycle import parse_event_time

logger = logging.getLogger(__name__)

KINDS = ("timestamp_regression", "future_timestamp", "counter_reset",
         "envelope_reset_detected", "envelope_sample_after_observed", "envelope_cached_dominates")

_last_sample: dict[tuple[str, str, str], tuple[float, float, float]] = {}
_recent: dict[str, dict[tuple[str, str], float]] = defaultdict(dict)
_firing: dict[str, tuple[str, str]] = {}
_counters: dict[str, int] = defaultdict(int)
_lock = Lock()
_fired_total = 0
_PRUNE_EVERY = 500
_observed = 0


def observe(record: GpuMetricRecord, now: float | None = None) -> list[str]:
    global _observed
    now = time.time() if now is None else now
    event_epoch = parse_event_time(record.event_time)
    if event_epoch is None:
        return []
    key = (record.node_id, record.gpu_id, record.metric_name)
    kinds: list[str] = []
    with _lock:
        prev = _last_sample.get(key)
        if event_epoch > now + config.PIPE_INTEGRITY_FUTURE_SECONDS:
            kinds.append("future_timestamp")
        if prev is not None:
            if event_epoch < prev[0] - config.PIPE_INTEGRITY_REGRESSION_SECONDS:
                kinds.append("timestamp_regression")
            if record.metric_name in config.MONOTONIC_METRICS and record.value < prev[1]:
                kinds.append("counter_reset")
        latest_epoch = max(prev[0], event_epoch) if prev else event_epoch
        _last_sample[key] = (latest_epoch, record.value, now)
        for kind in kinds:
            _recent[kind][(record.node_id, record.gpu_id)] = now
            _counters[kind] += 1
        _observed += 1
        if _observed % _PRUNE_EVERY == 0:
            _prune(now)
    if kinds:
        logger.debug("integrity_signal kinds=%s node=%s gpu=%s metric=%s",
                     kinds, record.node_id, record.gpu_id, record.metric_name)
    return kinds


def report(kind: str, node_id: str, gpu_id: str, now: float | None = None):
    if kind not in KINDS:
        raise ValueError(f"unknown integrity kind: {kind}")
    now = time.time() if now is None else now
    with _lock:
        _recent[kind][(node_id, gpu_id)] = now
        _counters[kind] += 1


def _prune(now: float):
    ttl = config.PIPE_INTEGRITY_STATE_TTL_SECONDS
    for key in [k for k, v in _last_sample.items() if now - v[2] >= ttl]:
        _last_sample.pop(key, None)
    window = config.PIPE_INTEGRITY_WINDOW_SECONDS
    for entities in _recent.values():
        for ent in [e for e, t in entities.items() if now - t > window]:
            entities.pop(ent, None)


def _context(kind: str, status: str, episode_id: str, node_id: str, now: float, evidence: dict) -> AnomalyContext:
    resolved = status == "resolved"
    prefix = "RESOLVED" if resolved else AnomalyType.PIPE_INTEGRITY.value
    description = (
        f"[해제] 수집 파이프라인 무결성 신호 '{kind}'가 {config.PIPE_INTEGRITY_WINDOW_SECONDS:g}초 동안 없습니다."
        if resolved else
        f"수집 파이프라인 무결성 신호 '{kind}'가 {evidence['entity_count']}개 GPU에서 "
        f"{config.PIPE_INTEGRITY_WINDOW_SECONDS:g}초 안에 동시에 관측되었습니다. "
        "장비 이상이 아니라 포워더·시각 동기·exporter 재시작 등 파이프라인 아티팩트로 분류합니다."
    )
    return AnomalyContext(
        anomaly_id=f"{prefix}-{uuid.uuid4().hex[:8]}",
        detected_at=to_clickhouse_ts(now),
        anomaly_type=AnomalyType.PIPE_INTEGRITY,
        severity=Severity.WARNING,
        node_id=node_id,
        gpu_id=None,
        confidence=1.0,
        rule_id=AnomalyType.PIPE_INTEGRITY.value,
        description=description,
        evidence={"kind": kind, **evidence},
        status=status,
        episode_id=episode_id,
        taxonomy="ANOM-OBS-02",
        model_version=config.RCA_MODEL_VERSION,
        source_path="metric",
    )


def check(now: float | None = None) -> list[AnomalyContext]:
    global _fired_total
    now = time.time() if now is None else now
    out: list[AnomalyContext] = []
    with _lock:
        _prune(now)
        for kind in KINDS:
            entities = sorted(_recent.get(kind, {}))
            if kind in _firing:
                if not entities:
                    episode_id, node_id = _firing.pop(kind)
                    out.append(_context(kind, "resolved", episode_id, node_id, now, {}))
                    logger.warning("pipeline_integrity_resolved kind=%s episode=%s", kind, episode_id)
                continue
            if len(entities) < config.PIPE_INTEGRITY_MIN_ENTITIES:
                continue
            nodes = sorted({n for n, _ in entities})
            node_id = nodes[0] if len(nodes) == 1 else "pipeline"
            episode_id = uuid.uuid4().hex[:12]
            _firing[kind] = (episode_id, node_id)
            _fired_total += 1
            out.append(_context(kind, "firing", episode_id, node_id, now, {
                "entities": [f"{n}/{g}" for n, g in entities],
                "entity_count": len(entities),
                "window_s": config.PIPE_INTEGRITY_WINDOW_SECONDS,
                "nodes": nodes,
            }))
            logger.warning("pipeline_integrity_detected kind=%s entities=%d episode=%s",
                           kind, len(entities), episode_id)
    return out


def snapshot() -> dict:
    with _lock:
        return {
            "counters": dict(_counters),
            "recent_entities": {k: len(v) for k, v in _recent.items() if v},
            "firing": sorted(_firing),
            "tracked_series": len(_last_sample),
            "fired_total": _fired_total,
            "min_entities": config.PIPE_INTEGRITY_MIN_ENTITIES,
        }


def reset():
    global _fired_total, _observed
    with _lock:
        _last_sample.clear()
        _recent.clear()
        _firing.clear()
        _counters.clear()
        _fired_total = 0
        _observed = 0
