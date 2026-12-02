# AD/module/rules — 탐지 카탈로그

| 파일 | 설명 |
|---|---|
| `anomaly-catalog.json` | 이상징후 정의문서 76개 항목의 기계 판독본 — 항목마다 정의, 신호, 판정 규칙, 구현 상태, 수집 경로. `scripts/build_catalog.py`가 명세 문서에서 만들고, 메트릭 수신기 `GET /catalog`가 구현 상태를 붙여 답한다 |
