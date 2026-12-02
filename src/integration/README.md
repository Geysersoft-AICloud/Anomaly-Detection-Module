# AD/module/src/integration — 외부 연계

| 파일 | 설명 |
|---|---|
| `__init__.py` | 패키지 — RM 전달 함수(`forward_to_management`)를 내보낸다 |
| `management_client.py` | RM 연계 — 탐지한 이상을 RM 승인 게이트웨이(`POST /events/anomaly`, :18082)로 보낸다. 실패하면 `data/failed-management-events.jsonl`에 백업하고, 재처리가 다시 보낸다 |
| `notifier.py` | 관리자 알림 — Slack 호환 웹훅과 SMTP 두 채널(설정하지 않으면 보내지 않는다) |
