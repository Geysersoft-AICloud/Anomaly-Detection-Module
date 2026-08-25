"""
탐지 결과 후속 처리 워커.
AnomalyContext 1건당: anomaly_events 기록 → 할당 모듈 전달 → (HEAL_ENABLED면) 조치/검증.
HTTP 핸들러를 막지 않도록 큐 + 백그라운드 스레드로 돈다.
"""
import logging
import queue
import threading

from src import config
from src.heal.executor import decide_action, execute
from src.heal.validator import verify
from src.integration.allocation_client import forward_to_allocation
from src.models import AnomalyContext
from src.pipe.storage import save_anomaly_context

logger = logging.getLogger(__name__)

_queue: "queue.Queue[AnomalyContext]" = queue.Queue(maxsize=1000)
_worker_started = threading.Event()
_stopping = threading.Event()


def submit_anomaly(ctx: AnomalyContext):
    """큐가 꽉 차면 버리지 않고 동기로 처리."""
    ensure_worker_started()
    try:
        _queue.put_nowait(ctx)
    except queue.Full:
        logger.warning("heal_queue_full anomaly=%s → 동기 처리 폴백", ctx.anomaly_id)
        handle_anomaly(ctx)


def handle_anomaly(ctx: AnomalyContext):
    # 기록/전달 실패는 서로 독립. 하나 실패해도 다음 단계는 진행.
    try:
        save_anomaly_context(ctx)
    except Exception as exc:
        logger.error("pipeline_save_error anomaly=%s err=%s", ctx.anomaly_id, exc)

    try:
        forward_to_allocation(ctx)
    except Exception as exc:
        logger.error("pipeline_forward_error anomaly=%s err=%s", ctx.anomaly_id, exc)

    if not config.HEAL_ENABLED:
        logger.info("heal_disabled anomaly=%s (탐지/기록만 수행)", ctx.anomaly_id)
        return

    try:
        action = decide_action(ctx)
        action = execute(action)
        action = verify(action)
        logger.info(
            "pipeline_done anomaly=%s action=%s status=%s verified=%s",
            ctx.anomaly_id,
            action.action_type.value,
            action.status.value,
            action.result.get("verified", "n/a"),
        )
    except Exception as exc:
        logger.error("pipeline_heal_error anomaly=%s err=%s", ctx.anomaly_id, exc)


def _worker_loop():
    logger.info("heal_pipeline_worker_started")
    while not _stopping.is_set():
        try:
            ctx = _queue.get(timeout=1.0)
        except queue.Empty:
            continue
        try:
            handle_anomaly(ctx)
        except Exception as exc:
            logger.error("pipeline_worker_error err=%s", exc)
        finally:
            _queue.task_done()


def ensure_worker_started():
    if _worker_started.is_set():
        return
    _worker_started.set()
    threading.Thread(target=_worker_loop, daemon=True, name="heal-pipeline").start()


def stop_worker():
    _stopping.set()
