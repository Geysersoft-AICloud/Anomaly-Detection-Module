#!/usr/bin/env bash
# 이상 탐지 모듈 systemd 유닛 설치 (데이터 노드). sudo bash deploy/install.sh
set -euo pipefail

DEPLOY_DIR="$(cd "$(dirname "$0")" && pwd)"

echo "[1/4] systemd 유닛 설치"
install -m 644 "$DEPLOY_DIR/aae-metric-receiver.service" /etc/systemd/system/
install -m 644 "$DEPLOY_DIR/aae-webhook-receiver.service" /etc/systemd/system/
install -m 644 "$DEPLOY_DIR/aae-replay.service" /etc/systemd/system/
install -m 644 "$DEPLOY_DIR/aae-replay.timer" /etc/systemd/system/

echo "[2/4] daemon-reload"
systemctl daemon-reload

echo "[3/4] enable + start"
systemctl enable --now aae-metric-receiver.service
systemctl enable --now aae-webhook-receiver.service
systemctl enable --now aae-replay.timer

echo "[4/4] 상태"
systemctl --no-pager --lines=0 status aae-metric-receiver aae-webhook-receiver aae-replay.timer || true

echo
echo "헬스체크:"
echo "  curl -s http://127.0.0.1:18080/readyz"
echo "  curl -s http://127.0.0.1:18081/readyz"
echo
echo "레거시 anomaly-webhook-receiver.service가 enable 상태면 재부팅 시 18081 충돌:"
echo "  sudo systemctl disable --now anomaly-webhook-receiver.service"
