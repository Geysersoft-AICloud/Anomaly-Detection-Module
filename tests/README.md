# AD/module/tests — 시험

모듈 폴더에서 `python3 -m unittest discover -s tests -t .`로 돌린다. 모든 시험은 `_isolate.py`를 먼저 불러 운영 주소 대신 닿지 않는 주소와 임시 폴더를 쓴다. `test_promql_*.py`는 `/opt/prometheus/promtool`이 있어야 돈다(없으면 건너뛴다).

| 파일 | 설명 |
|---|---|
| `__init__.py` | 시험 패키지 — 격리 설정을 먼저 불러온다 |
| `_isolate.py` | 시험 격리 — 외부 주소·토큰·데이터 폴더를 시험용으로 바꾼다 |
| `test_pipe.py` | 메트릭 레코드 검증, 웹훅 내용 해석, 포워더 지표 추출, ClickHouse 연결 확인, 웹훅 처리 |
| `test_pipeline.py` | 후속 처리 큐 — 이상 처리 순서와 종료 |
| `test_heal.py` | 조치 결정·실행 — 알림만 하는 기본 동작, Pod 재시작 안전장치, 해제 시 조치하지 않음 |
| `test_integration.py` | RM 전달(계약 필드·토큰·실패 백업), 알림 채널(웹훅·SMTP) |
| `test_replay.py` | 실패 큐 재처리 — 메트릭·경보·RM 전달·후속 처리 큐, 나눠 보내기, 종료 코드 |
| `test_dlq_guard.py` | 디스크 여유가 모자랄 때 실패 큐 쓰기를 막는지 |
| `test_anomaly_dedup.py` | 같은 이상의 중복 저장 억제 |
| `test_ingest_guard.py` | 수신 입력 검증, 경보 시각 해석, 저장 실패 때의 응답 |
| `test_receiver_batch.py` | 수신기의 배열 POST·인증·통계·길이 검증 |
| `test_forwarder_federate.py` | 포워더가 데이터 노드 Prometheus `/federate`를 읽는 경로 |
| `test_target_pod.py` | 조치 대상 Pod 정보가 DCGM 라벨 → 포워더 → 수신 → 판정까지 이어지는지 |
| `test_rca.py` | 판정 규칙의 조건 |
| `test_rules_spec.py` | 정의문서 판정 함수를 들인 규칙의 발화·해제 |
| `test_lifecycle.py` | 지속·해제 판정 |
| `test_alert_map.py` | 경보의 유형·노드·상태 해석 |
| `test_events.py` | 경보 분류 순서와 계약 필드 |
| `test_d11_names.py` | kubelet·cAdvisor·호스트 항목 경보 이름의 분류 |
| `test_driver_recovery.py` | GPU 드라이버 자체 복구 상태(#2) — 커널 로그 Xid 154부터 판정까지 |
| `test_xid_log.py` | 커널 로그 Xid → 샘플 → Xid 규칙(#1·#4) |
| `test_observability.py` | 관측 공백·수집 무결성 판정 |
| `test_catalog.py` | 탐지 카탈로그 내용과 `/catalog` 응답(76개 기준) |
| `test_gpuorc.py` | 선택 기능(외부 envelope 어댑터·가명 해석·CSV 수신) |
| `test_promql_rules.py` | GPU DCGM 경보 7개의 발화·해제(promtool) |
| `test_promql_host.py` | 호스트·네트워크 판정식의 발화·미발화와 분류 사전 일치(promtool) |
| `test_promql_d11.py` | kubelet·cAdvisor 판정식 4개(promtool) |
| `test_e2e_smoke.py` | 실제 서버를 띄워 HTTP로 보내는 통합 시험 — ClickHouse(127.0.0.1:8123)가 있어야 돈다 |
| `fixtures/anomaly_temp_high.json` | 과열 이상 예시 입력 |
| `promql/gpu_dcgm_alerts_test.yml` | GPU DCGM 경보 7개의 promtool 시험 입력·기대값 |
| `promql/aae_doc_rules_host_test.yml` | 호스트 '규칙 기반' 9개 항목 promtool 시험 |
| `promql/aae_doc_rules_host_ai_doc_test.yml` | 'AI 기반' 8개 항목 문서 조건 promtool 시험 |
| `promql/aae_doc_rules_host_ai_relaxed_test.yml` | 'AI 기반' 8개 항목 완화 조건 promtool 시험 |
| `promql/aae_doc_rules_d11_test.yml` | kubelet·cAdvisor 4개 항목 promtool 시험 |
