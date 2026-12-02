import json
import logging
import queue
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from src import config
from src.heal.executor import decide_action, execute
from src.heal.validator import verify
from src.integration.management_client import forward_to_management
from src.models import AnomalyContext
from src.pipe import dlq_guard
from src.pipe.storage import save_anomaly_context

logger = logging.getLogger(__name__)

_queue: "queue.Queue[AnomalyContext]" = queue.Queue(maxsize=1000)
_worker_started = threading.Event()
_stopping = threading.Event()
_worker_thread: threading.Thread | None = None


def submit_anomaly(ctx: AnomalyContext):
    if _stopping.is_set():
        _dump([ctx], reason="shutdown")
        return
    ensure_worker_started()
    try:
        _queue.put_nowait(ctx)
    except queue.Full:
        logger.warning("heal_queue_full anomaly=%s → 동기 처리 폴백", ctx.anomaly_id)
        handle_anomaly(ctx)


def handle_anomaly(ctx: AnomalyContext):
    try:
        save_anomaly_context(ctx)
    except Exception as exc:
        logger.error("pipeline_save_error anomaly=%s err=%s", ctx.anomaly_id, exc)

    try:
        forward_to_management(ctx)
    except Exception as exc:
        logger.error("pipeline_forward_error anomaly=%s err=%s", ctx.anomaly_id, exc)

    if ctx.status != "firing":
        logger.info(
            "heal_skipped_not_firing anomaly=%s status=%s (기록/전달만 수행)",
            ctx.anomaly_id, ctx.status,
        )
        return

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
    logger.info("heal_pipeline_worker_stopped")


def ensure_worker_started():
    global _worker_thread
    if _worker_started.is_set():
        return
    _worker_started.set()
    _worker_thread = threading.Thread(target=_worker_loop, daemon=True, name="heal-pipeline")
    _worker_thread.start()


def stop_worker():
    _stopping.set()


def _dump(items: list[AnomalyContext], reason: str):
    if not items:
        return
    if not dlq_guard.allow(config.FAILED_ANOMALY_QUEUE_PATH, len(items)):
        return
    try:
        path = Path(config.FAILED_ANOMALY_QUEUE_PATH)
        path.parent.mkdir(parents=True, exist_ok=True)
        failed_at = datetime.now(timezone.utc).isoformat()
        with path.open("a", encoding="utf-8") as fp:
            for ctx in items:
                record = {"failed_at": failed_at, "reason": reason, "event": ctx.to_dict()}
                fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
        logger.warning("heal_queue_dumped count=%d path=%s", len(items), path)
    except Exception as exc:
        logger.error("heal_queue_dump_failed count=%d err=%s", len(items), exc)


def shutdown(grace_seconds: float | None = None) -> int:
    grace = config.HEAL_SHUTDOWN_GRACE_SECONDS if grace_seconds is None else grace_seconds
    deadline = time.time() + max(0.0, grace)
    while _queue.unfinished_tasks > 0 and time.time() < deadline:
        time.sleep(0.2)
    _stopping.set()
    if _worker_thread is not None and _worker_thread.is_alive():
        _worker_thread.join(timeout=2.0)

    remaining: list[AnomalyContext] = []
    while True:
        try:
            remaining.append(_queue.get_nowait())
            _queue.task_done()
        except queue.Empty:
            break
    _dump(remaining, reason="shutdown")
    logger.info("heal_pipeline_shutdown dumped=%d", len(remaining))
    return len(remaining)


def _reset_for_tests():
    global _worker_thread
    _stopping.set()
    if _worker_thread is not None and _worker_thread.is_alive():
        _worker_thread.join(timeout=2.0)
    while True:
        try:
            _queue.get_nowait()
            _queue.task_done()
        except queue.Empty:
            break
    _stopping.clear()
    _worker_started.clear()
    _worker_thread = None
