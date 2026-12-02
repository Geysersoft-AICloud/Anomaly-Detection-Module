import logging
import math

from src import config
from src.pipe import pseudonym
from src.pipe.normalizer import parse_iso_to_ch
from src.models import from_clickhouse_ts

logger = logging.getLogger(__name__)

SCHEMA_VERSION = "gpuorc.observation.v1"
MISSING_REASONS = ("disabled_by_policy", "not_exposed", "insufficient_samples")
_FB_FREE_SENTINEL = "__fb_free__"


def _ts_epoch(value) -> float | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return from_clickhouse_ts(parse_iso_to_ch(str(value)))
    except ValueError:
        return None


def _node_id(envelope: dict) -> str:
    resource = envelope.get("resource") or {}
    for key in config.GPUORC_NODE_FIELDS:
        value = resource.get(key) or envelope.get(key)
        if value:
            return str(value)
    return str(envelope.get("cluster_id") or "unknown")


def _metric_name(metric: dict) -> str | None:
    std = metric.get("standard_name")
    if std and std in config.GPUORC_STANDARD_NAME_MAP:
        return config.GPUORC_STANDARD_NAME_MAP[std]
    native = metric.get("native_name")
    if native and native in config.DCGM_METRIC_MAP:
        return config.DCGM_METRIC_MAP[native]
    if native == config.DCGM_FB_FREE_METRIC:
        return _FB_FREE_SENTINEL
    return None


def _to_mib(value: float, unit: str) -> float:
    unit = (unit or "").lower()
    if unit in ("byte", "bytes", "b"):
        return value / (1024 * 1024)
    if unit in ("kib", "kb"):
        return value / 1024
    if unit in ("gib", "gb"):
        return value * 1024
    return value


def parse_envelope(payload) -> dict:
    if not isinstance(payload, dict):
        raise ValueError("envelope must be a JSON object")
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"schema_version must be {SCHEMA_VERSION}")
    metrics = payload.get("metrics")
    if metrics is None:
        metrics = []
    if not isinstance(metrics, list):
        raise ValueError("metrics must be an array")

    resource = payload.get("resource") or {}
    if not isinstance(resource, dict):
        raise ValueError("resource must be an object")
    node_id = _node_id(payload)
    gpu_id = str(resource.get("gpu_instance_id") or resource.get("gpu_id") or "0")
    observed_epoch = _ts_epoch(payload.get("observed_at"))
    sample_epoch = _ts_epoch(payload.get("source_sample_at"))
    timestamp = sample_epoch or observed_epoch
    if timestamp is None:
        raise ValueError("source_sample_at or observed_at (ISO 8601 with timezone) is required")

    quality = payload.get("data_quality") or {}
    if not isinstance(quality, dict):
        raise ValueError("data_quality must be an object")
    signals: list[str] = []
    if quality.get("reset_detected") is True:
        signals.append("envelope_reset_detected")
    if sample_epoch is not None and observed_epoch is not None and sample_epoch > observed_epoch:
        signals.append("envelope_sample_after_observed")
    cached = quality.get("cached_sample_count")
    fresh = quality.get("fresh_epoch_count")
    if isinstance(cached, (int, float)) and isinstance(fresh, (int, float)) and cached > max(1, fresh) * 2:
        signals.append("envelope_cached_dominates")

    entity = {
        "cluster_id": str(payload.get("cluster_id") or ""),
        "workload_id": str(payload.get("workload_id") or ""),
        "run_id": str(payload.get("run_id") or ""),
        "scope": str(resource.get("scope") or ""),
        "evidence_level": str(payload.get("evidence_level") or ""),
    }
    resolved = pseudonym.resolve(entity["workload_id"], at=timestamp) if entity["workload_id"] else None
    if resolved:
        entity["workload_entity_type"], entity["workload_entity_id"] = resolved

    out_metrics: list[dict] = []
    missing: list[dict] = []
    fb_used = fb_free = None
    for idx, metric in enumerate(metrics):
        if not isinstance(metric, dict):
            raise ValueError(f"metrics[{idx}] must be an object")
        name = _metric_name(metric)
        if name is None:
            continue
        value = metric.get("value")
        if value is None:
            reason = str(metric.get("missing_reason") or quality.get("missing_reason") or "unknown")
            missing.append({
                "metric_name": name if name != _FB_FREE_SENTINEL else "gpu_memory_free",
                "native_name": str(metric.get("native_name") or ""),
                "missing_reason": reason,
                "policy_absence": reason in MISSING_REASONS,
            })
            continue
        try:
            value = float(value)
        except (TypeError, ValueError):
            raise ValueError(f"metrics[{idx}].value is not numeric")
        if not math.isfinite(value):
            raise ValueError(f"metrics[{idx}].value must be finite")
        unit = str(metric.get("unit") or "")
        if name in ("gpu_memory_used", _FB_FREE_SENTINEL):
            value = _to_mib(value, unit)
        if name == _FB_FREE_SENTINEL:
            fb_free = value
            continue
        if name == "gpu_memory_used":
            fb_used = value
        out_metrics.append({
            "timestamp": timestamp,
            "node_id": node_id,
            "gpu_id": gpu_id,
            "metric_name": name,
            "value": value,
        })
    if fb_used is not None and fb_free is not None and fb_used + fb_free > 0:
        out_metrics.append({
            "timestamp": timestamp,
            "node_id": node_id,
            "gpu_id": gpu_id,
            "metric_name": config.DERIVED_MEMORY_PCT_METRIC,
            "value": round(fb_used / (fb_used + fb_free) * 100, 2),
        })

    return {
        "metrics": out_metrics,
        "missing": missing,
        "quality_signals": signals,
        "entity": entity,
        "record_type": str(payload.get("record_type") or ""),
        "node_id": node_id,
        "gpu_id": gpu_id,
        "timestamp": timestamp,
    }
