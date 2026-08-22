"""자원 할당 모듈 연계. AnomalyContext를 Gateway API(POST /events/anomaly)로 전달."""
import json
import logging
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import Request

from src import config
from src.models import AnomalyContext

logger = logging.getLogger(__name__)


def forward_to_allocation(ctx: AnomalyContext) -> bool:
    """
    실패해도 예외를 올리지 않음. 로컬 jsonl에 백업하고 False 반환.
    ALLOCATION_FORWARD_ENABLED=false면 skip하고 True.
    """
    if not config.ALLOCATION_FORWARD_ENABLED:
        logger.debug("allocation_forward_disabled anomaly=%s", ctx.anomaly_id)
        return True

    payload = ctx.to_dict()
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    req = Request(
        config.ALLOCATION_EVENT_URL,
        data=body,
        method="POST",
        headers={"Content-Type": "application/json"},
    )

    try:
        with urllib.request.urlopen(req, timeout=config.ALLOCATION_FORWARD_TIMEOUT_SECONDS) as resp:
            resp.read()
            logger.info(
                "allocation_forward_ok anomaly=%s rule=%s status=%d",
                ctx.anomaly_id, ctx.rule_id, resp.status,
            )
            return True
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace").strip()
        reason = f"allocation HTTP {exc.code}: {detail}"
    except URLError as exc:
        reason = f"allocation connection error: {exc.reason}"
    except Exception as exc:
        reason = str(exc)

    logger.error("allocation_forward_failed anomaly=%s reason=%s", ctx.anomaly_id, reason)
    _save_failed_event(payload, reason)
    return False


def _save_failed_event(payload: dict, reason: str):
    try:
        path = Path(config.FAILED_ALLOCATION_EVENTS_PATH)
        path.parent.mkdir(parents=True, exist_ok=True)
        record = {
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "reason": reason,
            "event": payload,
        }
        with path.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
    except Exception as exc:
        logger.error("allocation_failed_event_save_error: %s", exc)
