import json
import logging
import os
import threading
import time
from datetime import datetime, timezone

from src import config

logger = logging.getLogger(__name__)

_lock = threading.Lock()
_entries: list[dict] = []
_loaded_mtime: float | None = None
_loaded_path: str | None = None
_unmapped: dict[str, int] = {}
_resolved_total = 0


def _parse_ts(value) -> float | None:
    if value in (None, ""):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.timestamp()


def _load(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as fp:
        data = json.load(fp)
    rows = data.get("mappings", data) if isinstance(data, dict) else data
    if not isinstance(rows, list):
        raise ValueError("pseudonym map must be a JSON array (or {\"mappings\": [...]})")
    entries: list[dict] = []
    for row in rows:
        if not isinstance(row, dict) or not row.get("pseudonym") or not row.get("entity_id"):
            continue
        entries.append({
            "pseudonym": str(row["pseudonym"]),
            "entity_type": str(row.get("entity_type") or "workload"),
            "entity_id": str(row["entity_id"]),
            "valid_from": _parse_ts(row.get("valid_from")),
            "valid_to": _parse_ts(row.get("valid_to")),
        })
    return entries


def reload_if_changed(path: str | None = None) -> int:
    global _entries, _loaded_mtime, _loaded_path
    target = path or config.PSEUDONYM_MAP_PATH
    with _lock:
        try:
            mtime = os.path.getmtime(target)
        except OSError:
            if _loaded_path == target and _entries:
                logger.warning("pseudonym_map_missing path=%s (keeping %d loaded entries)", target, len(_entries))
            return len(_entries) if _loaded_path == target else 0
        if _loaded_path == target and _loaded_mtime == mtime:
            return len(_entries)
        try:
            _entries = _load(target)
            _loaded_mtime, _loaded_path = mtime, target
            logger.info("pseudonym_map_loaded path=%s entries=%d", target, len(_entries))
        except (OSError, ValueError) as exc:
            logger.error("pseudonym_map_load_failed path=%s err=%s", target, exc)
        return len(_entries)


def resolve(pseudonym: str | None, at: float | None = None) -> tuple[str, str] | None:
    global _resolved_total
    if not pseudonym:
        return None
    reload_if_changed()
    at = time.time() if at is None else at
    with _lock:
        for entry in _entries:
            if entry["pseudonym"] != pseudonym:
                continue
            if entry["valid_from"] is not None and at < entry["valid_from"]:
                continue
            if entry["valid_to"] is not None and at > entry["valid_to"]:
                continue
            _resolved_total += 1
            return entry["entity_type"], entry["entity_id"]
        _unmapped[pseudonym] = _unmapped.get(pseudonym, 0) + 1
        if len(_unmapped) > 1000:
            for key in sorted(_unmapped, key=_unmapped.get)[:500]:
                _unmapped.pop(key, None)
    return None


def snapshot() -> dict:
    with _lock:
        return {
            "entries": len(_entries),
            "path": _loaded_path or config.PSEUDONYM_MAP_PATH,
            "resolved_total": _resolved_total,
            "unmapped_distinct": len(_unmapped),
            "unmapped_total": sum(_unmapped.values()),
        }


def reset():
    global _entries, _loaded_mtime, _loaded_path, _resolved_total
    with _lock:
        _entries = []
        _loaded_mtime = None
        _loaded_path = None
        _unmapped.clear()
        _resolved_total = 0
