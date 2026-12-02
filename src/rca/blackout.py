import logging
import time
import uuid
from threading import Lock

from src import config
from src.models import AnomalyContext, AnomalyType, Severity, to_clickhouse_ts

logger = logging.getLogger(__name__)

_last_seen: dict[tuple[str, str], float] = {}
_firing: dict[tuple[str, str], str] = {}
_lock = Lock()
_fired_total = 0
_resolved_total = 0


def _context(key: tuple[str, str], status: str, episode_id: str, now: float, evidence: dict) -> AnomalyContext:
    node_id, gpu_id = key
    resolved = status == "resolved"
    prefix = "RESOLVED" if resolved else AnomalyType.GPU_METRIC_BLACKOUT.value
    description = (
        f"[해제] GPU {node_id}/{gpu_id}의 메트릭이 다시 들어옵니다."
        if resolved else
        f"GPU {node_id}/{gpu_id}의 메트릭이 {evidence['last_seen_age_s']:.0f}초 동안 들어오지 않습니다. "
        "포워더·Remote Write·exporter·노드 중 하나가 멈췄거나 네트워크가 끊겼습니다."
    )
    return AnomalyContext(
        anomaly_id=f"{prefix}-{uuid.uuid4().hex[:8]}",
        detected_at=to_clickhouse_ts(now),
        anomaly_type=AnomalyType.GPU_METRIC_BLACKOUT,
        severity=Severity.CRITICAL,
        node_id=node_id,
        gpu_id=gpu_id,
        confidence=1.0,
        rule_id=AnomalyType.GPU_METRIC_BLACKOUT.value,
        description=description,
        evidence=evidence,
        status=status,
        episode_id=episode_id,
        taxonomy="ANOM-OBS-01",
        model_version=config.RCA_MODEL_VERSION,
        source_path="metric",
    )


def observe(node_id: str, gpu_id: str, now: float | None = None) -> AnomalyContext | None:
    global _resolved_total
    now = time.time() if now is None else now
    key = (node_id, gpu_id)
    with _lock:
        previous = _last_seen.get(key)
        _last_seen[key] = now
        episode_id = _firing.pop(key, None)
        if episode_id is None:
            return None
        _resolved_total += 1
    gap = now - previous if previous is not None else 0.0
    logger.warning("blackout_resolved node=%s gpu=%s gap=%.0fs episode=%s", node_id, gpu_id, gap, episode_id)
    return _context(key, "resolved", episode_id, now, {"gap_s": round(gap, 1)})


def check(now: float | None = None) -> list[AnomalyContext]:
    global _fired_total
    now = time.time() if now is None else now
    threshold = config.RULE_GPU_BLACKOUT_SECONDS
    out: list[AnomalyContext] = []
    with _lock:
        for key, seen in _last_seen.items():
            age = now - seen
            if age < threshold or key in _firing:
                continue
            episode_id = uuid.uuid4().hex[:12]
            _firing[key] = episode_id
            _fired_total += 1
            out.append(_context(key, "firing", episode_id, now, {
                "last_seen_age_s": round(age, 1),
                "threshold_s": threshold,
                "last_seen_at": to_clickhouse_ts(seen),
            }))
            logger.warning("blackout_detected node=%s gpu=%s age=%.0fs episode=%s", key[0], key[1], age, episode_id)
    return out


def snapshot(now: float | None = None) -> dict:
    now = time.time() if now is None else now
    with _lock:
        return {
            "tracked_entities": len(_last_seen),
            "in_blackout": sorted(f"{n}/{g}" for n, g in _firing),
            "oldest_age_s": round(max((now - t for t in _last_seen.values()), default=0.0), 1),
            "fired_total": _fired_total,
            "resolved_total": _resolved_total,
            "threshold_s": config.RULE_GPU_BLACKOUT_SECONDS,
        }


def reset():
    global _fired_total, _resolved_total
    with _lock:
        _last_seen.clear()
        _firing.clear()
        _fired_total = 0
        _resolved_total = 0
