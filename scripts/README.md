# AD/module/scripts — 실행 진입점

서비스 유닛이 이 파일들을 실행한다(작업 폴더 `AD/module`).

| 파일 | 설명 |
|---|---|
| `run_metric_receiver.py` | 메트릭 수신기 실행(:18080) |
| `run_webhook_receiver.py` | Alertmanager 웹훅 수신기 실행(:18081) |
| `run_gpu_forwarder.py` | GPU 메트릭 포워더 실행 — 데이터 노드 Prometheus `/federate` → 메트릭 수신기. `--once`면 한 번만 |
| `run_replay.py` | 실패 큐 재처리 한 번 — 실패 파일 4종(메트릭·경보·RM 전달·후속 처리 큐)을 순서대로 처리한다 |
| `run_b9_csv_forwarder.py` | GPU 안전 모니터 CSV를 메트릭 수신기로 보내는 포워더(선택 기능 — 지금 구성은 쓰지 않는다). `--help`로 사용법 |
| `build_catalog.py` | 명세 문서(이상징후 정의 및 데이터 수집 명세)의 표에서 `rules/anomaly-catalog.json`을 만든다. 인자 없이 실행하면 사용법 |
