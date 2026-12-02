import json
import logging
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request

from src import config
from src.models import AnomalyContext
from src.pipe import dlq_guard

logger = logging.getLogger(__name__)


def _post_event(payload: dict) -> None:
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    headers = {"Content-Type": "application/json"}
    if config.MANAGEMENT_API_TOKEN:
        headers["Authorization"] = f"Bearer {config.MANAGEMENT_API_TOKEN}"
    req = Request(config.MANAGEMENT_EVENT_URL, data=body, method="POST", headers=headers)

    try:
        with urllib.request.urlopen(req, timeout=config.MANAGEMENT_FORWARD_TIMEOUT_SECONDS) as resp:
            resp.read()
            logger.debug("management_post_ok status=%d", resp.status)
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        raise RuntimeError(f"management HTTP {exc.code}: {detail}") from exc
    except URLError as exc:
        raise RuntimeError(f"management connection error: {exc.reason}") from exc


def forward_to_management(ctx: AnomalyContext) -> bool:
    if not config.MANAGEMENT_FORWARD_ENABLED:
        logger.debug("management_forward_disabled anomaly=%s", ctx.anomaly_id)
        return True

    payload = ctx.to_dict()
    try:
        _post_event(payload)
    except Exception as exc:
        logger.error("management_forward_failed anomaly=%s reason=%s", ctx.anomaly_id, exc)
        _save_failed_event(payload, str(exc))
        return False

    logger.info("management_forward_ok anomaly=%s rule=%s", ctx.anomaly_id, ctx.rule_id)
    return True


def _save_failed_event(payload: dict, reason: str):
    if not dlq_guard.allow(config.FAILED_MANAGEMENT_EVENTS_PATH, 1):
        return
    try:
        path = Path(config.FAILED_MANAGEMENT_EVENTS_PATH)
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
            "event": payload,
        }
        with path.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    except Exception as exc:
        logger.error("management_failed_event_save_error: %s", exc)
