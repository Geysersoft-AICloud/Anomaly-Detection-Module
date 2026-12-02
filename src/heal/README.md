# AD/module/src/heal — 후속 처리

탐지한 이상마다 기록 → RM 전달 → (선택) 조치 → 확인 순서로 처리한다. 조치는 기본으로 꺼져 있고 RM이 승인 절차를 거쳐 실행한다.

| 파일 | 설명 |
|---|---|
| `__init__.py` | 패키지 — 조치 결정·실행과 후속 처리 큐의 주요 함수를 내보낸다 |
| `pipeline.py` | 후속 처리 큐와 작업 스레드 — 이상 하나마다 `anomaly_events` 기록, RM 전달, 조치 결정을 차례로 부른다. 큐가 차면 버리지 않고 바로 처리한다 |
| `executor.py` | 조치 결정·실행 — 기본은 관리자 알림만. `HEAL_AUTO_POD_RESTART=true`일 때만 Pod 메모리 부족(OOM)을 바로 재시작한다 |
| `validator.py` | 조치 뒤 ClickHouse 실측값으로 정상으로 돌아왔는지 확인 |
