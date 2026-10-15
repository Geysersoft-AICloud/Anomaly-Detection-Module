
"""DLQ 재처리: 실패한 메트릭을 배치 INSERT하고 성공분은 archive로 이동."""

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


def _utc_now() -> str:
    """현재 UTC 시간을 ISO 8601 문자열로 반환한다."""
    return datetime.now(timezone.utc).isoformat()


def _append_jsonl(path: str, records: list[dict]) -> None:
    """레코드를 JSONL 파일에 추가한다."""
    if not records:
        return

    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)

    with open(path, "a", encoding="utf-8") as fp:
        for record in records:
            fp.write(
                json.dumps(
                    record,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ) + "\n"
            )


def _create_failed_record(
    reason: str,
    *,
    row: dict | None = None,
    raw: str | None = None,
    failed_at: str | None = None,
) -> dict:
    """실패 레코드를 생성한다."""
    record = {
        "failed_at": failed_at or _utc_now(),
        "reason": reason,
    }

    if row is not None:
        record["row"] = row

    if raw is not None:
        record["raw"] = raw

    return record


def _read_failed_records(path: str) -> tuple[list[dict], list[dict]]:
    """JSONL 파일에서 정상 레코드와 파싱 실패 레코드를 분리한다."""
    records = []
    invalid_records = []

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
                invalid_records.append(
                    _create_failed_record(
                        reason=f"replay parse failed line={line_number}: {exc}",
                        raw=line,
                    )
                )

    return records, invalid_records


def _replay_batch(
    table: str,
    batch: list[dict],
    summary: ReplaySummary,
    archive_records: list[dict],
    retry_records: list[dict],
) -> None:
    """배치를 INSERT하고 결과에 따라 성공/실패 레코드를 분류한다."""
    rows = [record["row"] for record in batch]

    try:
        bulk_insert(table, rows)

        summary.replayed_rows += len(batch)
        summary.archived_rows += len(batch)
        archive_records.extend(batch)

        logger.info("replay_batch_ok rows=%d", len(batch))

    except Exception as exc:
        failed_at = _utc_now()
        summary.failed_rows += len(batch)

        logger.error(
            "replay_batch_failed rows=%d reason=%s",
            len(batch),
            exc,
        )

        retry_records.extend(
            _create_failed_record(
                reason=f"replay failed: {exc}",
                row=record["row"],
                failed_at=failed_at,
            )
            for record in batch
        )


def replay_failed_metrics(
    failed_path: str | None = None,
    archive_path: str | None = None,
    table: str | None = None,
) -> ReplaySummary:
    """
    DLQ 메트릭을 배치 재처리한다.

    처리 중에는 파일을 .processing으로 변경하며,
    실패한 레코드는 다음 주기 재시도를 위해 failed_path에 기록한다.
    """
    failed_path = failed_path or config.FAILED_METRICS_PATH
    archive_path = archive_path or config.FAILED_METRICS_ARCHIVE_PATH
    table = table or config.CLICKHOUSE_GPU_TABLE

    summary = ReplaySummary()

    if not os.path.exists(failed_path):
        summary.status = "no_failed_file"
        logger.info(
            "replay_summary %s path=%s",
            summary.to_dict(),
            failed_path,
        )
        return summary

    processing_path = f"{failed_path}.processing"

    if os.path.exists(processing_path):
        summary.status = "processing_file_exists"
        logger.warning(
            "replay_locked processing_path=%s",
            processing_path,
        )
        return summary

    os.rename(failed_path, processing_path)

    archive_records = []
    retry_records = []

    try:
        records, invalid_records = _read_failed_records(processing_path)

        summary.read_rows = len(records) + len(invalid_records)
        summary.failed_rows += len(invalid_records)
        retry_records.extend(invalid_records)

        batch_size = config.REPLAY_BATCH_SIZE

        for start in range(0, len(records), batch_size):
            batch = records[start:start + batch_size]

            _replay_batch(
                table=table,
                batch=batch,
                summary=summary,
                archive_records=archive_records,
                retry_records=retry_records,
            )

        _append_jsonl(archive_path, archive_records)
        _append_jsonl(failed_path, retry_records)
        os.remove(processing_path)

        summary.status = (
            "ok" if summary.failed_rows == 0 else "partial_failure"
        )

        logger.info(
            "replay_summary %s archive=%s failed=%s",
            summary.to_dict(),
            archive_path,
            failed_path,
        )

    except Exception as exc:
        # 비정상 종료 시 .processing 파일을 유지한다.
        summary.status = "aborted"
        logger.error(
            "replay_aborted reason=%s processing_path=%s",
            exc,
            processing_path,
        )

    return summary
