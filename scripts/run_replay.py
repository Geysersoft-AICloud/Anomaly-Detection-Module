#!/usr/bin/env python3
"""
DLQ 재처리 배치. aae-replay.timer가 5분마다 호출.
exit 0 = 전량 성공 또는 파일 없음, 1 = 락/중단, 2 = 일부 실패
"""
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.pipe.replay import replay_failed_metrics

logging.basicConfig(level=getattr(logging, config.LOG_LEVEL), format=config.LOG_FORMAT)

if __name__ == "__main__":
    summary = replay_failed_metrics()
    if summary.status in ("ok", "no_failed_file"):
        sys.exit(0)
    if summary.status == "partial_failure":
        sys.exit(2)
    sys.exit(1)
