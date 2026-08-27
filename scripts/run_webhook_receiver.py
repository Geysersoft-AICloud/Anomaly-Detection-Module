#!/usr/bin/env python3
# Alertmanager 웹훅 수신 데몬 (:18081)
import logging
import sys
import os

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.pipe.webhook import run_server

logging.basicConfig(level=getattr(logging, config.LOG_LEVEL), format=config.LOG_FORMAT)

if __name__ == "__main__":
    run_server()
