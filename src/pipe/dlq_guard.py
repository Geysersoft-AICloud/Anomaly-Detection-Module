import fcntl
import logging
import os

from src import config

logger = logging.getLogger(__name__)


def free_ratio(path: str) -> float:
    directory = os.path.dirname(os.path.abspath(path)) or "."
    while not os.path.isdir(directory):
        parent = os.path.dirname(directory)
        if parent == directory:
            break
        directory = parent
    st = os.statvfs(directory)
    if not st.f_blocks:
        return 1.0
    return st.f_bavail / st.f_blocks


def dropped_path(path: str) -> str:
    base = path[:-6] if path.endswith(".jsonl") else path
    return base + ".dropped"


def _add_dropped(path: str, lines: int):
    with open(dropped_path(path), "a+", encoding="utf-8") as fp:
        fcntl.flock(fp, fcntl.LOCK_EX)
        fp.seek(0)
        text = fp.read().strip()
        current = int(text) if text.isdigit() else 0
        fp.seek(0)
        fp.truncate()
        fp.write(str(current + lines))
        fp.flush()


def allow(path: str, lines: int) -> bool:
    try:
        ratio = free_ratio(path)
    except OSError as exc:
        logger.warning("dlq_guard_statvfs_failed path=%s err=%s", path, exc)
        return True
    if ratio >= config.DLQ_MIN_FREE_RATIO:
        return True
    logger.error("dlq_dropped lines=%d path=%s free_ratio=%.4f min=%.4f",
                 lines, path, ratio, config.DLQ_MIN_FREE_RATIO)
    try:
        _add_dropped(path, lines)
    except Exception as exc:
        logger.error("dlq_dropped_count_failed path=%s err=%s", path, exc)
    return False
