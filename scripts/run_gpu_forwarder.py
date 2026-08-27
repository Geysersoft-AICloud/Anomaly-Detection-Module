#!/usr/bin/env python3
"""DCGM 스크랩 → receiver 전송 데몬. --once 로 1회 실행."""
import logging
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.pipe.forwarder import forward_once, run_loop

logging.basicConfig(level=getattr(logging, config.LOG_LEVEL), format=config.LOG_FORMAT)

if __name__ == "__main__":
    if "--once" in sys.argv:
        ok, failed = forward_once()
        sys.exit(0 if failed == 0 else 1)
    run_loop()
