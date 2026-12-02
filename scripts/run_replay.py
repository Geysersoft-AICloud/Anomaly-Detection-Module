#!/usr/bin/env python3
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.pipe.replay import replay_all

logging.basicConfig(level=getattr(logging, config.LOG_LEVEL), format=config.LOG_FORMAT)
logger = logging.getLogger("replay")

_OK = {"ok", "no_failed_file", "disabled"}


def exit_code(summaries) -> int:
    statuses = {s.status for s in summaries.values()}
    if statuses & {"aborted", "processing_file_exists"}:
        return 1
    if statuses & {"partial_failure", "deferred"}:
        return 2
    return 0 if statuses <= _OK else 1


if __name__ == "__main__":
    summaries = replay_all()
    for name, summary in summaries.items():
        logger.info("replay_result target=%s %s", name, summary.to_dict())
    sys.exit(exit_code(summaries))
