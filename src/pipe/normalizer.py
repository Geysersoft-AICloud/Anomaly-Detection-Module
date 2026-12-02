import json
import re
from datetime import datetime, timezone

from src.models import AnomalyEventRecord

_FRACTION_RE = re.compile(r"\.(\d{1,9})(?=(?:Z|[+-]\d{2}:?\d{2})?$)")


def _normalize_iso(value: str) -> str:
    value = value.strip().replace("Z", "+00:00")
    return _FRACTION_RE.sub(lambda m: "." + m.group(1)[:6].ljust(6, "0"), value)


def _parse_iso(value: str) -> datetime:
    return datetime.fromisoformat(_normalize_iso(value))


def _ch_dt(value: str) -> str:
    parsed = _parse_iso(value).astimezone(timezone.utc)
    return parsed.strftime("%Y-%m-%d %H:%M:%S.") + f"{parsed.microsecond // 1000:03d}"


def _require_timestamp(value, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty timestamp string")
    try:
        parsed = _parse_iso(value)
    except ValueError as exc:
        raise ValueError(f"{field} must be an ISO 8601 timestamp") from exc
    if parsed.tzinfo is None:
        raise ValueError(f"{field} must include timezone")
    return _ch_dt(value)


def parse_iso_to_ch(value: str) -> str:
    return _require_timestamp(value, "timestamp")


def parse_alertmanager_payload(payload) -> list[AnomalyEventRecord]:
    if not isinstance(payload, dict):
        raise ValueError("payload must be a JSON object")
    alerts = payload.get("alerts")
    if not isinstance(alerts, list) or not alerts:
        raise ValueError("alerts must be a non-empty array")

    received_at = _utc_now()
    raw = json.dumps(payload, separators=(",", ":"), ensure_ascii=False)
    records: list[AnomalyEventRecord] = []

    for idx, alert in enumerate(alerts):
        if not isinstance(alert, dict):
            raise ValueError(f"alerts[{idx}] must be an object")

        status = alert.get("status")
        labels = alert.get("labels")
        annotations = alert.get("annotations", {})
        fingerprint = alert.get("fingerprint")
        starts_at = _require_timestamp(alert.get("startsAt"), f"alerts[{idx}].startsAt")

        if status not in {"firing", "resolved"}:
            raise ValueError(f"alerts[{idx}].status must be firing or resolved")

        ends_at: str | None = None
        if status == "resolved":
            ends_at_raw = alert.get("endsAt")
            if ends_at_raw and not str(ends_at_raw).startswith("0001-01-01"):
                ends_at = _require_timestamp(ends_at_raw, f"alerts[{idx}].endsAt")

        if not isinstance(labels, dict) or not isinstance(labels.get("alertname"), str):
            raise ValueError(f"alerts[{idx}].labels.alertname is required")
        if not isinstance(annotations, dict):
            raise ValueError(f"alerts[{idx}].annotations must be an object")
        if not isinstance(fingerprint, str) or not fingerprint:
            raise ValueError(f"alerts[{idx}].fingerprint is required")
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in labels.items()):
            raise ValueError(f"alerts[{idx}].labels must contain string values")
        if not all(isinstance(k, str) and isinstance(v, str) for k, v in annotations.items()):
            raise ValueError(f"alerts[{idx}].annotations must contain string values")

        event_time = ends_at if status == "resolved" and ends_at else starts_at

        records.append(AnomalyEventRecord(
            event_time=event_time,
            received_at=received_at,
            status=status,
            alertname=labels["alertname"],
            severity=labels.get("severity", "unknown"),
            fingerprint=fingerprint,
            starts_at=starts_at,
            ends_at=ends_at,
            labels=labels,
            annotations=annotations,
            raw_payload=raw,
        ))

    return records


def _utc_now() -> str:
    now = datetime.now(timezone.utc)
    return now.strftime("%Y-%m-%d %H:%M:%S.") + f"{now.microsecond // 1000:03d}"
