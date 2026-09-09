# 개발 메모 / 트러블슈팅

실행 방법과 환경변수는 README 참고. 여기는 왜 이렇게 만들었는지와 서버에서 겪은 문제 기록.

## 배경

원래 데이터플레인은 홈 디렉토리에 흩어진 스크립트 4개(`gpu-metric-forwarder.py`, `metric-receiver.py`, `anomaly-webhook-receiver.py`, `replay-failed-gpu-metrics.py`)였고 수집·적재만 했다. 이걸 `src/pipe`로 모듈화하고 RCA, 후속 조치(HEAL), 할당 모듈 연계를 새로 붙인 게 1차년도 결과물.

포워더는 원래 GPU 워커에 올릴 생각이었는데(`aae-gpu-forwarder.service`), 데이터 노드에서 워커로 SSH가 안 되고 DCGM이 hostNetwork로 :9400에 열려 있어서 데이터 노드에서 원격 스크랩하는 쪽으로 바꿨다. `aae-gpu-forwarder@<node>` 템플릿 인스턴스 2개(gpu-worker-01/02)가 현재 운영 형태. 노드당 4메트릭/10초.

## 설계 메모

- 표준 라이브러리만. 서버에 pip 못 깔아도 되게. `urllib`, `http.server`, `dataclass`.
- RCA 쿨다운 300s. 이상이 지속되면 매 샘플마다 규칙이 다시 걸려서 이벤트·전달·조치가 폭주한다. (node, gpu, rule) 조합마다 쿨다운 안에서는 한 번만 발화.
- 후속 처리는 큐 + 워커 스레드. HTTP 핸들러가 K8s/할당 모듈 호출에 막히면 안 되니까. 큐가 꽉 차면(1000) 버리지 않고 동기로 처리.
- RCA 결과도 웹훅 alert와 같은 `anomaly_events` 테이블에 넣는다 (`labels.source=aae-rca`). 할당 모듈이 한 테이블만 보면 되게.
- 1차년도는 WARNING/CRITICAL에 자동 조치 안 함. ALERT_NOTIFY로 넘기고 승인 대기. 자동 Pod 재시작은 INFO stall, 그리고 `HEAL_AUTO_POD_RESTART=true`일 때 POD_OOM만.
- 외부 연동은 전부 비차단. 할당 모듈 전달 실패, ClickHouse insert 실패 모두 로컬 jsonl에 쌓고 계속 진행.
- 2차년도 M1 모델이 들어와도 `rules.py`는 baseline으로 남겨서 병행.

## 트러블슈팅

### test_anomaly_sustained_high_memory 실패 (0 not greater than 0)

쿨다운을 넣고 나서 탐지가 5번째 샘플에서 한 번만 나오는데, 테스트는 마지막 ingest 반환값만 보고 있었다. 루프 전체를 `collect`로 모아서 검사하도록 바꾸고, `reset_state()`가 윈도우와 쿨다운을 같이 초기화하게 했다. 쿨다운 전용 테스트 2개 추가.

### allocation_forward_failed ... Connection refused (:18082)

할당 모듈이 안 떠 있을 때 웹훅 테스트가 전달을 시도하면 나오는 ERROR 로그. 설계상 비차단이라 테스트 실패는 아니고 `data/failed-allocation-events.jsonl`에 쌓인다. 스모크 테스트에서는 `HEAL_ENABLED=false`, `ALLOCATION_FORWARD_ENABLED=false`로 꺼서 격리.

### 웹훅 수신기 기동 실패 [Errno 98] Address already in use (18081)

레거시 `anomaly-webhook-receiver.service`가 같은 포트를 잡고 있었다. curl로 치면 `accepted`가 돌아와서 정상처럼 보였는데 실제로는 레거시가 응답하고 있었던 것(적재만 하고 RCA/연계 없음). `sudo systemctl disable --now anomaly-webhook-receiver` 후 새 유닛으로 대체. 재발 방지로 새 유닛에 `Conflicts=anomaly-webhook-receiver.service` 추가.

### 수정본을 서버에서 돌렸는데 같은 실패가 나옴

Windows(Google Drive) → 서버 수동 동기화가 빠진 것. 파일 지문으로 확인하는 습관을 들이기로 함.

```bash
grep -c "TestRcaCooldown" tests/test_rca.py     # 최신이면 1
grep -c "_DEFAULT_K8S_TOKEN" src/config.py      # 최신이면 2
```

### K8s API 401 Unauthorized

구버전 config의 `K8S_TOKEN` 기본값이 빈 문자열이었다. 한동안 dataplane-admin SA 토큰을 config.py 기본값으로 박아두고 썼는데, 저장소를 밖에 내보내면서 다시 비웠다. 지금은 `/etc/default/aae-detection`의 `K8S_TOKEN`으로만 주입. 토큰 확인은 `curl -k -H "Authorization: Bearer $TOKEN" https://172.31.37.0:6443/livez` → 200.

## 검증 기록 (data-node-01)

- `python3 -m unittest discover -s tests -v` 36개 전체 통과 (메트릭 파싱, Alertmanager 검증, RCA 3규칙 + 쿨다운, HEAL 결정/실행, E2E 스모크)
- 과열 메트릭(86°C) 주입 → RCA critical 탐지 → `anomaly_events` 적재 → 할당 모듈 전달(202) → ALERT_NOTIFY → 검증 통과. 전 구간 로그 확인
- OOMKilled 웹훅 → `RULE-POD-OOM` 분류 → 적재 → 전달 → 할당 모듈에서 POD_RESTART 정책 생성(target_pod 포함)
- replay 배치, 실패 파일 없는 케이스 → `status=no_failed_file`, exit 0
- systemd 전환: `aae-metric-receiver`, `aae-webhook-receiver` active, `aae-replay.timer` 5분 주기, readyz 전부 `ready`
- 포워더 전환 후: `aae-gpu-forwarder@gpu-worker-01/02` 가동, DCGM → receiver → ClickHouse 유입 확인 (node_id=k8s 노드명, failed=0)

아직 안 본 것

- 실제 DLQ 데이터가 있는 상태의 replay (파일 없음 케이스만 확인)
- `HEAL_AUTO_POD_RESTART=true` 경로의 실제 Pod 재시작

## 운영

```bash
systemctl status aae-metric-receiver aae-webhook-receiver aae-replay.timer 'aae-gpu-forwarder@*'
journalctl -u aae-metric-receiver -f
journalctl -u aae-gpu-forwarder@gpu-worker-01 -f

curl -s http://127.0.0.1:18080/readyz   # ClickHouse 연결 포함
curl -s http://127.0.0.1:18081/readyz

# 설정 변경: /etc/default/aae-detection 에 KEY=value 넣고 서비스 재시작
# 포워더는 /etc/default/aae-forwarder-<node>
```

`data/` 아래 failed-*.jsonl은 런타임 상태. 로컬에서 테스트 돌리면 생기니 서버로 동기화하기 전에 지울 것.
