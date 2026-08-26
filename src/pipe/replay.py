"""DLQ 재처리. failed-metrics.jsonl을 배치로 다시 INSERT, 성공분은 archive로."""
import json
import logging
import os
from dataclasses import dataclass
from datetime import datetime, timezone

from src import config
from src.pipe.storage import bulk_insert

logger = logging.getLogger(__name__)


@dataclass
class ReplaySummary:
    read_rows: int = 0
    replayed_rows: int = 0
    failed_rows: int = 0
    archived_rows: int = 0
    status: str = "ok"

    def to_dict(self) -> dict:
        return {
            "read_rows": self.read_rows,
            "replayed_rows": self.replayed_rows,
            "failed_rows": self.failed_rows,
            "archived_rows": self.archived_rows,
            "status": self.status,
        }


def _append_jsonl(path: str, records: list[dict]):
    if not records:
        return
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "a", encoding="utf-8") as fp:
        for record in records:
            fp.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")


def _read_failed_records(path: str) -> tuple[list[dict], list[dict]]:
    """(정상 레코드, 파싱 실패 레코드). 레코드 포맷은 {"failed_at", "reason", "row"}."""
    records: list[dict] = []
    invalid: list[dict] = []

    with open(path, "r", encoding="utf-8") as fp:
        for line_number, line in enumerate(fp, start=1):
            line = line.strip()
            if not line:
                continue
            try:
                record = json.loads(line)
                if not isinstance(record.get("row"), dict):
                    raise ValueError("row is not an object")
                records.append(record)
            except Exception as exc:
                invalid.append({
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                    "reason": f"replay parse failed line={line_number}: {exc}",
                    "raw": line,
                })

    return records, invalid


def replay_failed_metrics(
    failed_path: str | None = None,
    archive_path: str | None = None,
    table: str | None = None,
) -> ReplaySummary:
    """
    처리 중에는 파일을 .processing으로 rename해서 타이머 중복 실행을 막는다.
    재실패 배치는 failed_path에 다시 쌓인다 (다음 주기에 재시도).
    """
    failed_path = failed_path or config.FAILED_METRICS_PATH
    archive_path = archive_path or config.FAILED_METRICS_ARCHIVE_PATH
    table = table or config.CLICKHOUSE_GPU_TABLE
    summary = ReplaySummary()

    if not os.path.exists(failed_path):
        summary.status = "no_failed_file"
        logger.info("replay_summary %s path=%s", summary.to_dict(), failed_path)
        return summary

    processing_path = failed_path + ".processing"
    if os.path.exists(processing_path):
        summary.status = "processing_file_exists"
        logger.warning("replay_locked processing_path=%s", processing_path)
        return summary

    os.rename(failed_path, processing_path)

    archive_records: list[dict] = []
    retry_records: list[dict] = []

    try:
        records, invalid_records = _read_failed_records(processing_path)
        summary.read_rows = len(records) + len(invalid_records)
        retry_records.extend(invalid_records)
        summary.failed_rows += len(invalid_records)

        for start in range(0, len(records), config.REPLAY_BATCH_SIZE):
            batch = records[start:start + config.REPLAY_BATCH_SIZE]
            rows = [record["row"] for record in batch]
            try:
                bulk_insert(table, rows)
                summary.replayed_rows += len(batch)
                summary.archived_rows += len(batch)
                archive_records.extend(batch)
                logger.info("replay_batch_ok rows=%d", len(batch))
            except Exception as exc:
                failed_at = datetime.now(timezone.utc).isoformat()
                summary.failed_rows += len(batch)
                logger.error("replay_batch_failed rows=%d reason=%s", len(batch), exc)
                for record in batch:
                    retry_records.append({
                        "failed_at": failed_at,
                        "reason": f"replay failed: {exc}",
                        "row": record["row"],
                    })

        _append_jsonl(archive_path, archive_records)
        _append_jsonl(failed_path, retry_records)
        os.remove(processing_path)

        summary.status = "ok" if summary.failed_rows == 0 else "partial_failure"
        logger.info(
            "replay_summary %s archive=%s failed=%s",
            summary.to_dict(), archive_path, failed_path,
        )
        return summary

    except Exception as exc:
        # .processing 파일은 남겨둔다. 수동 확인 후 rename해서 복구.
        summary.status = "aborted"
        logger.error("replay_aborted reason=%s processing_path=%s", exc, processing_path)
        return summary
