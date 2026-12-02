#!/usr/bin/env python3
"""
B.9 GPU 안전 monitor CSV → receiver 포워더 (ANOM-RES-05 스로틀 플래그).
  python3 scripts/run_b9_csv_forwarder.py --file /var/lib/gpu-monitor/gpu.csv --node gpu-worker-01
  python3 scripts/run_b9_csv_forwarder.py --file sample.csv --node gpu-worker-01 --once   # 파일 전체 1회 처리
환경변수 B9_CSV_PATH, FORWARDER_FORCE_NODE_ID, DATA_NODE_URL, B9_COLUMN_MAP(csv컬럼=metric,...) 로도 준다.

**비활성(2-g4b A-12).** 유닛을 두지 않았다. 이 포워더는 Worker에서 CSV를 읽어 Data Node 수신기로 바로 POST하는
구조라, 텔레메트리는 Control Plane을 거친다는 원칙(2-g3에서 Data Node ↔ Worker 직접 경로를 없앴다)과 맞지 않는다.
켜기 전에 CSV를 어디서 읽을지(예: Control Plane 경유 수집으로 바꾸기)를 먼저 정해야 한다.
"""
import argparse
import logging
import os
import signal
import sys
import threading

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from src import config
from src.pipe import csv_tail

logging.basicConfig(level=getattr(logging, config.LOG_LEVEL), format=config.LOG_FORMAT)

_stop = threading.Event()


def _handler(signum, frame):
    _stop.set()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--file", default=config.B9_CSV_PATH, help="monitor CSV 경로 (기본 B9_CSV_PATH)")
    parser.add_argument("--node", default=config.FORWARDER_FORCE_NODE_ID, help="k8s 노드명")
    parser.add_argument("--from-start", action="store_true", help="파일 처음부터 읽는다 (기본은 끝부터 tail)")
    parser.add_argument("--once", action="store_true", help="지금 있는 행만 처리하고 종료")
    args = parser.parse_args()
    if not args.file:
        parser.error("--file 또는 B9_CSV_PATH 가 필요합니다")
    if not args.node:
        parser.error("--node 또는 FORWARDER_FORCE_NODE_ID 가 필요합니다")
    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)
    ok, failed = csv_tail.run(args.file, args.node, _stop, from_start=args.from_start, once=args.once)
    if args.once:
        print(f"accepted={ok} rejected={failed}")
        return 0 if failed == 0 else 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
