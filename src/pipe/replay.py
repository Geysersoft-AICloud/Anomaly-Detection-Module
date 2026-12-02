import json
import logging
import os
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Callable
from urllib.error import HTTPError, URLError

from src import config
from src.pipe.storage import ClickHouseError, bulk_insert, new_anomaly_rows, remember_anomaly_rows

logger = logging.getLogger(__name__)

_ROW_ERROR_CODES = frozenset({6, 26, 27, 32, 38, 41, 53, 70, 72, 117, 131, 321, 349, 407, 691})


@dataclass
class ReplaySummary:
    read_rows: int = 0
    replayed_rows: int = 0
    failed_rows: int = 0
    invalid_rows: int = 0
    poisoned_rows: int = 0
    archived_rows: int = 0
    deferred_rows: int = 0
    status: str = "ok"
    details: dict = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "read_rows": self.read_rows,
            "replayed_rows": self.replayed_rows,
            "failed_rows": self.failed_rows,
            "invalid_rows": self.invalid_rows,
            "poisoned_rows": self.poisoned_rows,
            "archived_rows": self.archived_rows,
            "deferred_rows": self.deferred_rows,
            "status": self.status,
        }


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _is_unavailable(exc: BaseException | None) -> bool:
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, HTTPError):
            return False
        if isinstance(exc, (URLError, ConnectionError, TimeoutError)):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def _classify(exc: BaseException) -> str:
    if _is_unavailable(exc):
        return "unavailable"
    seen = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, ClickHouseError):
            if cur.code is None or cur.code in _ROW_ERROR_CODES:
                return "row"
            return "systemic"
        cur = cur.__cause__ or cur.__context__
    return "row"


def _append_lines(path: str, lines: list[str]):
    if not lines:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a", encoding="utf-8") as fp:
        for line in lines:
            fp.write(line.rstrip("\n") + "\n")


def _append_jsonl(path: str, records: list[dict]):
    _append_lines(path, [json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in records])


def _sibling(path: str, suffix: str) -> str:
    base = path[:-6] if path.endswith(".jsonl") else path
    return f"{base}.{suffix}.jsonl"


def _read_records(fp, key: str, max_lines: int) -> tuple[list[dict], list[str]]:
    records: list[dict] = []
    invalid: list[str] = []
    for _ in range(max_lines):
        raw = fp.readline()
        if not raw:
            break
        try:
            stripped = raw.decode("utf-8").strip()
            if not stripped:
                continue
            record = json.loads(stripped)
            if not isinstance(record, dict) or not isinstance(record.get(key), (dict, list)):
                raise ValueError(f"{key} is missing or not an object")
            records.append(record)
        except Exception:
            invalid.append(raw.decode("utf-8", errors="replace").strip())
    return records, invalid


def _offset_path(processing_path: str) -> str:
    return processing_path + ".offset"


def _read_offset(processing_path: str) -> int:
    try:
        with open(_offset_path(processing_path), "r", encoding="utf-8") as fp:
            return int(fp.read().strip() or 0)
    except (OSError, ValueError):
        return 0


def _commit_offset(processing_path: str, offset: int):
    path = _offset_path(processing_path)
    with open(path + ".tmp", "w", encoding="utf-8") as fp:
        fp.write(str(offset))
    os.replace(path + ".tmp", path)


def _heartbeat(processing_path: str):
    try:
        os.utime(processing_path)
    except OSError:
        pass


def _reclaim_stale_lock(failed_path: str, processing_path: str) -> bool:
    try:
        age = time.time() - os.path.getmtime(processing_path)
    except OSError:
        return True
    if age < config.REPLAY_STALE_LOCK_SECONDS:
        return False
    logger.warning("replay_stale_lock_reclaimed path=%s age=%.0fs", processing_path, age)
    _restore_processing(failed_path, processing_path)
    return True


def _restore_processing(failed_path: str, processing_path: str) -> int:
    if not os.path.exists(processing_path):
        if os.path.exists(_offset_path(processing_path)):
            os.remove(_offset_path(processing_path))
        return 0
    offset = _read_offset(processing_path)
    moved = 0
    if offset == 0 and not os.path.exists(failed_path):
        with open(processing_path, "rb") as src:
            moved = sum(1 for line in src if line.strip())
        if moved:
            os.replace(processing_path, failed_path)
        else:
            os.remove(processing_path)
    else:
        dst = None
        try:
            with open(processing_path, "rb") as src:
                src.seek(offset)
                for line in src:
                    if line.strip():
                        if dst is None:
                            dst = open(failed_path, "ab")
                        dst.write(line.rstrip(b"\r\n") + b"\n")
                        moved += 1
        finally:
            if dst is not None:
                dst.close()
        os.remove(processing_path)
    if os.path.exists(_offset_path(processing_path)):
        os.remove(_offset_path(processing_path))
    return moved


def _replay_file(
    failed_path: str,
    archive_path: str,
    key: str,
    handler: Callable[[list[dict]], None],
    batch_size: int,
) -> ReplaySummary:
    summary = ReplaySummary()

    if not os.path.exists(failed_path):
        processing_path = failed_path + ".processing"
        if os.path.exists(processing_path) and _reclaim_stale_lock(failed_path, processing_path):
            pass
        else:
            if os.path.exists(processing_path):
                summary.status = "processing_file_exists"
                logger.warning("replay_locked processing_path=%s", processing_path)
                return summary
            summary.status = "no_failed_file"
            logger.info("replay_summary %s path=%s", summary.to_dict(), failed_path)
            return summary

    processing_path = failed_path + ".processing"
    if os.path.exists(processing_path):
        if not _reclaim_stale_lock(failed_path, processing_path):
            summary.status = "processing_file_exists"
            logger.warning("replay_locked processing_path=%s", processing_path)
            return summary

    if os.path.exists(_offset_path(processing_path)):
        os.remove(_offset_path(processing_path))
    os.replace(failed_path, processing_path)

    failed_at = _now_iso()
    archive_records: list[dict] = []
    retry_records: list[dict] = []
    poison_records: list[dict] = []

    def _fail(record: dict, exc: Exception):
        attempts = int(record.get("attempts", 0) or 0) + 1
        record = dict(record)
        record["attempts"] = attempts
        record["failed_at"] = failed_at
        record["reason"] = f"replay failed: {exc}"[:500]
        if attempts > config.REPLAY_MAX_ATTEMPTS:
            poison_records.append(record)
            summary.poisoned_rows += 1
        else:
            retry_records.append(record)
            summary.failed_rows += 1

    def _defer(rest: list[dict], exc: Exception):
        for record in rest:
            record = dict(record)
            record["failed_at"] = failed_at
            record["reason"] = f"replay deferred: {exc}"[:500]
            retry_records.append(record)
        summary.deferred_rows += len(rest)
        logger.warning("replay_deferred rows=%d reason=%s", len(rest), exc)

    def _process(records: list[dict], streak: int) -> tuple[int, bool]:
        for start in range(0, len(records), batch_size):
            batch = records[start:start + batch_size]
            _heartbeat(processing_path)
            try:
                handler(batch)
                archive_records.extend(batch)
                summary.replayed_rows += len(batch)
                streak = 0
                logger.info("replay_batch_ok rows=%d", len(batch))
                continue
            except Exception as exc:
                if _classify(exc) == "unavailable":
                    _defer(records[start:], exc)
                    return streak, True
                logger.error("replay_batch_failed rows=%d reason=%s → 행 단위 재시도", len(batch), exc)
            for i, record in enumerate(batch):
                try:
                    handler([record])
                    archive_records.append(record)
                    summary.replayed_rows += 1
                    streak = 0
                except Exception as exc:
                    kind = _classify(exc)
                    if kind == "row":
                        streak = 0
                        _fail(record, exc)
                        continue
                    if kind == "systemic":
                        streak += 1
                        if streak < config.REPLAY_SYSTEMIC_STOP_AFTER:
                            _defer([record], exc)
                            continue
                    _defer(batch[i:] + records[start + batch_size:], exc)
                    return streak, True
        return streak, False

    def _write_chunk(end_offset: int):
        pending = {"archive": archive_records, "poison": poison_records, "retry": retry_records}
        try:
            _append_jsonl(archive_path, archive_records)
            pending.pop("archive")
            if poison_records:
                _append_jsonl(_sibling(failed_path, "poison"), poison_records)
                logger.error("replay_poisoned count=%d path=%s", len(poison_records), _sibling(failed_path, "poison"))
            pending.pop("poison")
            _append_jsonl(failed_path, retry_records)
            pending.pop("retry")
        except Exception as exc:
            logger.error("replay_write_failed reason=%s pending_groups=%s", exc, sorted(pending))
            _append_jsonl(failed_path, [r for group in pending.values() for r in group])
            _commit_offset(processing_path, end_offset)
            raise
        finally:
            summary.archived_rows += len(archive_records)
            archive_records.clear()
            retry_records.clear()
            poison_records.clear()
        _commit_offset(processing_path, end_offset)
        _heartbeat(processing_path)

    try:
        streak = 0
        with open(processing_path, "rb") as fp:
            while True:
                start_offset = fp.tell()
                records, invalid_lines = _read_records(fp, key, config.REPLAY_CHUNK_LINES)
                end_offset = fp.tell()
                if end_offset == start_offset:
                    break
                summary.read_rows += len(records) + len(invalid_lines)
                summary.invalid_rows += len(invalid_lines)
                if invalid_lines:
                    _append_lines(_sibling(failed_path, "invalid"), invalid_lines)
                    logger.error("replay_invalid_lines count=%d path=%s", len(invalid_lines), _sibling(failed_path, "invalid"))
                streak, stopped = _process(records, streak)
                _write_chunk(end_offset)
                if stopped:
                    break
        untouched = _restore_processing(failed_path, processing_path)
        if untouched:
            summary.read_rows += untouched
            summary.deferred_rows += untouched
            logger.warning("replay_deferred_unread rows=%d", untouched)
    except Exception as exc:
        summary.status = "aborted"
        logger.error("replay_aborted reason=%s processing_path=%s", exc, processing_path)
        try:
            _restore_processing(failed_path, processing_path)
        except Exception as restore_exc:
            logger.error("replay_restore_failed err=%s processing_path=%s", restore_exc, processing_path)
        return summary

    if summary.failed_rows:
        summary.status = "partial_failure"
    elif summary.deferred_rows:
        summary.status = "deferred"
    else:
        summary.status = "ok"
    logger.info("replay_summary %s archive=%s failed=%s", summary.to_dict(), archive_path, failed_path)
    return summary


def replay_failed_metrics(
    failed_path: str | None = None,
    archive_path: str | None = None,
    table: str | None = None,
) -> ReplaySummary:
    table = table or config.CLICKHOUSE_GPU_TABLE

    def handler(records: list[dict]):
        bulk_insert(table, [r["row"] for r in records])

    return _replay_file(
        failed_path or config.FAILED_METRICS_PATH,
        archive_path or config.FAILED_METRICS_ARCHIVE_PATH,
        "row", handler, config.REPLAY_BATCH_SIZE,
    )


def replay_failed_alerts(
    failed_path: str | None = None,
    archive_path: str | None = None,
    table: str | None = None,
) -> ReplaySummary:
    table = table or config.CLICKHOUSE_ANOMALY_TABLE

    def handler(records: list[dict]):
        rows = [row for r in records for row in r["rows"] if isinstance(row, dict)]
        rows = new_anomaly_rows(table, rows)
        if rows:
            bulk_insert(table, rows)
            remember_anomaly_rows(rows)

    return _replay_file(
        failed_path or config.FAILED_ALERTS_PATH,
        archive_path or config.FAILED_ALERTS_ARCHIVE_PATH,
        "rows", handler, max(1, config.REPLAY_BATCH_SIZE // 10),
    )


def replay_failed_management_events(
    failed_path: str | None = None,
    archive_path: str | None = None,
) -> ReplaySummary:
    if not config.MANAGEMENT_FORWARD_ENABLED:
        summary = ReplaySummary(status="disabled")
        logger.info("replay_management_events_disabled")
        return summary
    from src.integration.management_client import _post_event

    def handler(records: list[dict]):
        for r in records:
            _post_event(r["event"])

    return _replay_file(
        failed_path or config.FAILED_MANAGEMENT_EVENTS_PATH,
        archive_path or config.FAILED_MANAGEMENT_EVENTS_ARCHIVE_PATH,
        "event", handler, 1,
    )


def replay_failed_anomaly_queue(
    failed_path: str | None = None,
    archive_path: str | None = None,
) -> ReplaySummary:
    from src.heal.pipeline import handle_anomaly
    from src.models import AnomalyContext

    def handler(records: list[dict]):
        for r in records:
            handle_anomaly(AnomalyContext.from_dict(r["event"]))

    return _replay_file(
        failed_path or config.FAILED_ANOMALY_QUEUE_PATH,
        archive_path or config.FAILED_ANOMALY_QUEUE_ARCHIVE_PATH,
        "event", handler, 1,
    )


def replay_all() -> dict[str, ReplaySummary]:
    return {
        "metrics": replay_failed_metrics(),
        "alerts": replay_failed_alerts(),
        "management_events": replay_failed_management_events(),
        "anomaly_queue": replay_failed_anomaly_queue(),
    }
