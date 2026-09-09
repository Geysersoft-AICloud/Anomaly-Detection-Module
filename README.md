# anomaly-detection

AAE(AIOps Automation Engine) 1차년도 이상 탐지 모듈.
GPU 워커의 DCGM 메트릭과 Alertmanager 웹훅을 받아 ClickHouse에 적재하고, 규칙 기반으로 이상을 탐지/분류한다. 탐지 결과는 기록하고 자원 할당 모듈(`resource-allocation`)로 넘기며, 저위험 건은 바로 조치한다.

- PIPE: 메트릭 수신(:18080 `/metrics`), 웹훅 수신(:18081 `/alerts`), ClickHouse bulk insert, 실패분 로컬 jsonl 백업과 replay, DCGM 스크랩 포워더
- RCA: GPU 과열 / 메모리 누수 / stall 규칙 평가(슬라이딩 윈도우), 웹훅 alert의 OOMKilled 분류, (node, gpu, rule) 단위 쿨다운
- HEAL: 탐지 결과 후속 처리. `anomaly_events` 기록 → 할당 모듈 전달 → 저위험(INFO stall)만 Pod 재시작, WARNING/CRITICAL은 관리자 알림. 조치 후 ClickHouse 실측값으로 정상화 확인

외부 패키지 없이 Python 3.10+ 표준 라이브러리만 쓴다. 서버에 pip 설치 없이 그대로 올려서 돈다.

## 데이터 흐름

```
[GPU 워커 DCGM :9400] ←scrape── aae-gpu-forwarder@<node> (데이터 노드에서 원격 스크랩)
                                        │ POST
                                        ▼
[metric-receiver :18080] ──버퍼(20건/1s)──▶ ClickHouse observability.gpu_metrics
        │                                   (실패 시 data/failed-metrics.jsonl → run_replay)
        ▼ RCA (윈도우 + 규칙 + 쿨다운)
[AnomalyContext] ──▶ 후속 처리 큐 (비동기)
        ├─ observability.anomaly_events 기록
        ├─ 할당 모듈 POST /events/anomaly (:18082)
        └─ 조치 결정 → 실행 → 검증

[Alertmanager] ──▶ [webhook-receiver :18081] ──▶ anomaly_events 기록
                              └─ firing만 RCA(OOM 분류) → 후속 처리 큐
```

## 디렉토리

```
src/
  config.py            설정. 전부 환경변수 오버라이드
  models/              GpuMetricRecord, AnomalyEventRecord, AnomalyContext, HealAction
  pipe/
    forwarder.py       DCGM 스크랩 → receiver POST
    receiver.py        :18080 메트릭 수신 + RCA 호출
    webhook.py         :18081 웹훅 수신 + RCA 호출
    normalizer.py      Alertmanager payload 검증/변환
    storage.py         ClickHouse insert/retry, jsonl 백업, 최신값 조회
    replay.py          DLQ 재처리
  rca/
    rules.py           RULE-GPU-TEMP-HIGH / MEM-LEAK / STALL
    analyzer.py        윈도우 평가, 쿨다운, RULE-POD-OOM 분류
  heal/
    executor.py        조치 결정/실행 (K8s API)
    validator.py       조치 후 정상화 확인
    pipeline.py        기록 → 전달 → 조치 워커
  integration/
    allocation_client.py   할당 모듈 이벤트 POST
scripts/               run_metric_receiver / run_webhook_receiver / run_gpu_forwarder / run_replay
deploy/                systemd 유닛, install.sh, DCGM/device-plugin 매니페스트
tests/
```

## 실행

```bash
# 데이터 노드
python3 scripts/run_metric_receiver.py     # :18080
python3 scripts/run_webhook_receiver.py    # :18081
python3 scripts/run_replay.py              # DLQ 재처리, 타이머로 5분마다

# 포워더 (데이터 노드에서 워커 DCGM 원격 스크랩)
GPU_METRICS_URL=http://<워커IP>:9400/metrics \
DATA_NODE_URL=http://127.0.0.1:18080/metrics \
FORWARDER_FORCE_NODE_ID=gpu-worker-01 \
python3 scripts/run_gpu_forwarder.py        # --once 로 1회 실행
```

systemd는 `sudo bash deploy/install.sh` (receiver 2개 + replay 타이머). HEAL이 K8s를 부르므로 먼저 `/etc/default/aae-detection`에 `K8S_TOKEN=<dataplane-admin 토큰>` 한 줄을 넣어둘 것 (토큰은 저장소에 없다). 포워더는 `aae-gpu-forwarder@.service` 템플릿을 워커 노드명으로 인스턴스화해서 쓴다. 설정은 `/etc/default/aae-forwarder-<node>`.

```bash
sudo systemctl enable --now aae-gpu-forwarder@gpu-worker-01 aae-gpu-forwarder@gpu-worker-02
```

`FORWARDER_FORCE_NODE_ID`가 필요한 이유: DCGM의 Hostname 라벨이 EC2 호스트네임(`ip-x-x-x-x`)이어서 k8s 노드명과 다르다. 이걸 안 박으면 gpu_metrics의 node_id가 할당 모듈이 보는 노드명과 어긋난다.

## 환경변수

| 변수 | 기본값 | 설명 |
|---|---|---|
| `CLICKHOUSE_HTTP_URL` | `http://127.0.0.1:8123/` | |
| `METRIC_RECEIVER_PORT` / `WEBHOOK_RECEIVER_PORT` | `18080` / `18081` | |
| `BATCH_SIZE` / `FLUSH_INTERVAL_SECONDS` | `20` / `1.0` | 배치 insert |
| `RULE_GPU_TEMP_HIGH_CELSIUS` | `85.0` | |
| `RULE_GPU_MEM_LEAK_THRESHOLD_PCT` / `RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES` | `90.0` / `5` | |
| `RULE_GPU_STALL_UTIL_LOW` | `5.0` | |
| `RCA_COOLDOWN_SECONDS` | `300` | 동일 (node, gpu, rule) 재발화 억제 |
| `HEAL_ENABLED` | `true` | false면 기록/전달까지만 |
| `HEAL_AUTO_POD_RESTART` | `false` | true면 POD_OOM 자동 재시작 |
| `K8S_API_URL` / `K8S_TOKEN` | `https://172.31.37.0:6443` / (없음) | HEAL용 K8s API. `K8S_TOKEN`은 필수 |
| `ALLOCATION_FORWARD_ENABLED` / `ALLOCATION_EVENT_URL` | `true` / `http://127.0.0.1:18082/events/anomaly` | 할당 모듈 연계 |
| `GPU_METRICS_URL` / `DATA_NODE_URL` | `http://172.31.23.129:9400/metrics` / `http://172.31.45.33:18080/metrics` | 포워더 |
| `FORWARDER_FORCE_NODE_ID` | 빈 값 | 비어있지 않으면 node_id 강제 |

## 할당 모듈 이벤트 계약

`POST ALLOCATION_EVENT_URL` (기본 `http://127.0.0.1:18082/events/anomaly`), body는 `AnomalyContext.to_dict()`:

```json
{
  "anomaly_id": "RULE-GPU-TEMP-HIGH-a1b2c3d4",
  "detected_at": "2026-09-01 04:00:00.000",
  "anomaly_type": "RULE-GPU-TEMP-HIGH",
  "severity": "critical",
  "node_id": "gpu-worker-01",
  "gpu_id": "0",
  "confidence": 1.0,
  "rule_id": "RULE-GPU-TEMP-HIGH",
  "description": "GPU 온도가 임계치를 초과했습니다...",
  "evidence": {"gpu_temperature": [86.0, 88.5, 91.2]}
}
```

전달 실패는 `data/failed-allocation-events.jsonl`에 백업하고 파이프라인은 계속 간다. 할당 모듈이 꺼져 있어도 탐지/기록은 멈추지 않는다.

## 테스트

```bash
python3 -m unittest discover -s tests -v
```

`test_e2e_smoke.py`와 `test_pipe.py`의 ping 테스트는 ClickHouse(127.0.0.1:8123)가 떠 있어야 통과한다.

## 주의

`data/`는 런타임에 생기는 상태 파일(failed-*.jsonl). 로컬에서 테스트 돌리면 생기는데, 서버로 동기화할 때 같이 올라가면 안 되니 동기화 대상에서 빼거나 지우고 올릴 것.
