# AD/module/src/pipe — 수신·저장

| 파일 | 설명 |
|---|---|
| `__init__.py` | 패키지 — 웹훅 해석·재처리·저장의 주요 함수를 내보낸다 |
| `receiver.py` | 메트릭 수신 서버(:18080) — GPU 메트릭 배열을 받아 검증·저장하고 판정에 넘긴다. `/catalog`(탐지 카탈로그)·`/stats`·`/healthz`도 답한다 |
| `webhook.py` | Alertmanager 웹훅 수신 서버(:18081) — 경보를 이상 이벤트로 바꿔 저장하고 후속 처리에 넘긴다(발화·해제 모두) |
| `forwarder.py` | 포워더 — 데이터 노드 Prometheus `/federate`에서 워커의 DCGM 지표를 읽어 표준 메트릭 이름으로 바꿔 수신기에 보낸다 |
| `normalizer.py` | Alertmanager 웹훅 내용 → 이상 이벤트 레코드(형식 검증, 시각 정리) |
| `storage.py` | ClickHouse HTTP 접근과, 저장 실패분의 로컬 백업(jsonl) |
| `replay.py` | 실패 큐 재처리 — 실패 파일 4종을 다시 처리하고, 성공한 줄은 보관 파일로 옮긴다 |
| `dlq_guard.py` | 실패 큐에 쓰기 전 디스크 여유 확인 — 모자라면 버린 줄 수를 세어 두고 쓰지 않는다 |
| `auth.py` | 수신 공용 인증 — `INGEST_TOKEN`을 정하면 POST에 토큰 헤더를 요구한다 |
| `xid_log.py` | 커널 로그 Xid → `gpu_xid_errors` 샘플 — ClickHouse `gpu_logs`의 NVIDIA 드라이버 줄을 읽어 판정에 넣는다(수신기 안 스레드) |
| `csv_tail.py` | GPU 안전 모니터 CSV 수신(선택 기능, 기본 꺼짐) |
| `gpuorc_adapter.py` | 외부 데이터 envelope(`gpuorc.observation.v1`)을 수신 레코드로 바꾸는 어댑터(선택 기능, 기본 꺼짐) |
| `pseudonym.py` | 가명 라벨 해석 — 외부 데이터의 가명 노드·GPU 이름을 실제 이름으로 바꾼다(선택 기능) |
