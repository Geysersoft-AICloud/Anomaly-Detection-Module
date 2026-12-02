# anomaly-detection

AAE(AIOps Automation Engine) 1차년도 이상 탐지 모듈.
GPU 워커의 DCGM 메트릭과 Alertmanager 웹훅을 받아 ClickHouse에 적재하고, 규칙 기반으로 이상을 탐지/분류한다. 탐지 결과는 기록하고 자원 관리 모듈(`resource-management`)로 넘기며, opt-in으로 켠 경우 POD_OOM만 바로 조치한다.

- PIPE: 메트릭 수신(:18080 `/metrics`), 웹훅 수신(:18081 `/alerts`), ClickHouse bulk insert, 실패분 로컬 jsonl 백업과 replay(디스크 가드 포함), 데이터 노드 Prometheus `/federate`를 읽는 포워더, 커널 로그 Xid 스레드(`gpu_logs` → Xid 샘플)
- RCA: GPU 메트릭 규칙 11개 평가(슬라이딩 윈도우 — 과열·VRAM·누수·멈춤·스로틀·PCIe·전력 센서·Xid 치명/경고·드라이버 복구·row remap), Alertmanager alert 분류(운영 7종 · 정의문서 alert 이름 49개 · kube-prometheus·node-exporter 패턴 · OOMKilled), (node, gpu, rule) 단위 발화/해제 판정, 관측 블랙아웃·파이프라인 무결성. 데이터 노드 파이프라인 점검 alert(`category=pipeline_health`)는 저장만 한다
- HEAL: 탐지 결과 후속 처리. `anomaly_events` 기록 → 자원 관리 모듈 전달 → `HEAL_AUTO_POD_RESTART=true`일 때만 POD_OOM을 즉시 재시작, 나머지(WARNING/CRITICAL 전부, GPU_STALL 포함)는 관리자 알림만 남기고 실제 Pod 재시작/Node cordon은 자원 관리 모듈의 승인 절차를 거쳐서 실행된다. 조치 후 ClickHouse 실측값으로 정상화 확인

외부 패키지 없이 Python 3.10+ 표준 라이브러리만 쓴다. 서버에 pip 설치 없이 그대로 올려서 돈다.

## 데이터 흐름

```
[GPU 워커 DCGM :9400] → Control Plane Prometheus → Remote Write → 데이터 노드 Prometheus(127.0.0.1:9090)
                                        │ /federate (job=dcgm-exporter, 노드별)
                                        ▼
                         aae-gpu-forwarder@<node> (10초) ── POST
                                        ▼
[metric-receiver :18080] ──버퍼(20건/1s)──▶ ClickHouse observability.gpu_metrics
        │                                   (실패 시 data/failed-metrics.jsonl → run_replay)
        │  ◀── 커널 로그 Xid 스레드: ClickHouse gpu_logs의 "NVRM: Xid" 줄(15초) → Xid 샘플(#1·#2·#4)
        ▼ RCA (윈도우 + 규칙 + 지속/해제 판정)
[AnomalyContext] ──▶ 후속 처리 큐 (비동기)
        ├─ observability.anomaly_events 기록
        ├─ 자원 관리 모듈 POST /events/anomaly (:18082)
        └─ 조치 결정 → 실행 → 검증  (status=firing인 것만 · 자동 조치는 기본 꺼짐 — 조치는 자원 관리 모듈 몫)

[데이터 노드 Prometheus 규칙(운영 GPU 7 · 정의문서 호스트 17 · kubelet·cAdvisor 4 · 파이프라인 점검)]
  → [Alertmanager] ──▶ [webhook-receiver :18081] ──▶ anomaly_events 기록
                              ├─ firing/resolved 모두 분류(alert 이름 → 이상 유형·정의문서 항목) → 후속 처리 큐
                              └─ category=pipeline_health는 저장만(사건·자원 관리 모듈 전달 없음)
```

## 디렉토리

```
src/
  config.py            설정. 전부 환경변수 오버라이드
  models/              GpuMetricRecord, AnomalyEventRecord, AnomalyContext, HealAction
  pipe/
    forwarder.py       데이터 노드 Prometheus /federate(노드별) → receiver POST
    receiver.py        :18080 메트릭 수신 + RCA 호출, /stats, /catalog, /gpuorc(기본 비활성)
    xid_log.py         커널 로그 Xid → Xid 샘플(gpu_logs의 nvidia-kernel 줄, 수신기 안 스레드 — #1·#2·#4)
    auth.py            수신기 공용 인증(INGEST_TOKEN이 있으면 POST에 X-AAE-Token 또는 Bearer)
    dlq_guard.py       실패분(DLQ)을 쓰기 전 디스크 여유 확인 — 여유 5% 미만이면 새 실패분을 쓰지 않고 버린 줄 수만 센다
    gpuorc_adapter.py  이노그리드 envelope → 수신기 입력 (비활성, GPUORC_ENABLED)
    pseudonym.py       이노그리드 pseudonym → 내부 entity (매핑 파일 없으면 동작 안 함)
    csv_tail.py        B.9 GPU 안전 monitor CSV → 수신기 (유닛 없음, 아래 "외부 데이터 입력")
    webhook.py         :18081 웹훅 수신 + RCA 호출 (category=pipeline_health는 anomaly_events 저장만)
    normalizer.py      Alertmanager payload 검증/변환
    storage.py         ClickHouse insert/retry, jsonl 백업, 최신값 조회. 같은 alert 재전송(출처·fingerprint·상태·시작 시각이 같음)은 한 번만 적재
    replay.py          DLQ 재처리(ClickHouse 연결 실패는 시도 횟수로 세지 않고 미룬다 · 1만 줄씩)
  rca/
    rules.py           메트릭 규칙 11개 (발화 조건 + 해제 조건 + 규칙별 지속시간)
    xid.py             Xid 코드 등급표 (치명/경고)
    lifecycle.py       지속/해제 판정. (node, gpu, rule)별 에피소드 상태기계
    alert_map.py       PromQL alertname → 이상 유형 매핑 (운영 rule 7개 + 합성 2개), taxonomy
    events.py          alert 분류 사전 — 정의문서 alert 이름 49개(항목 번호를 붙인다) + kube-prometheus·node-exporter (reason 16 + alertname 패턴 28)
    analyzer.py        윈도우 평가, alert 분류 순서(Pod OOM → alert_map → 사전 → ALERT-FIRING)
    blackout.py        관측 블랙아웃 (ANOM-OBS-01)
    integrity.py       파이프라인 무결성 (ANOM-OBS-02), envelope 품질 신호 포함
    catalog.py         이상징후 카탈로그 구현 상태 표 (명세 98항목)
  heal/
    executor.py        조치 결정/실행 (K8s API)
    validator.py       조치 후 정상화 확인
    pipeline.py        기록 → 전달 → 조치 워커
  integration/
    management_client.py   자원 관리 모듈 이벤트 POST
    notifier.py            관리자 알림(웹훅·SMTP). 채널이 없으면 로그만
scripts/               run_metric_receiver / run_webhook_receiver / run_gpu_forwarder / run_replay
                       / build_catalog (카탈로그 JSON 생성) / run_b9_csv_forwarder (비활성)
rules/anomaly-catalog.json   이상징후 카탈로그 (scripts/build_catalog.py가 명세에서 생성)
deploy/                DCGM/device-plugin 매니페스트 (유닛·설치: 묶음의 AD/systemd · 맨 위 install.sh),
                       prometheus/(데이터 노드 Prometheus에 두는 정의문서 규칙 — 호스트·kubelet·cAdvisor, 시험은 tests/promql/)
tests/
```

## 실행

```bash
# 데이터 노드
python3 scripts/run_metric_receiver.py     # :18080
python3 scripts/run_webhook_receiver.py    # :18081
python3 scripts/run_replay.py              # DLQ 재처리, 타이머로 5분마다

# 포워더 (데이터 노드 Prometheus /federate → 수신기)
DATA_NODE_URL=http://127.0.0.1:18080/metrics \
FORWARDER_FORCE_NODE_ID=gpu-worker-01 \
python3 scripts/run_gpu_forwarder.py        # --once 로 1회 실행
```

systemd 유닛은 묶음의 `AD/systemd/`에 있고 맨 위 `install.sh`가 설치한다(receiver 2개 + 포워더 + replay 타이머). HEAL이 K8s를 부르므로 먼저 `/etc/default/aae-adr`에 `K8S_TOKEN=<dataplane-admin 토큰>` 한 줄을 넣어둘 것 (토큰은 저장소에 없다). 포워더는 `aae-gpu-forwarder@.service` 템플릿을 워커 노드명으로 인스턴스화해서 쓴다. 설정은 `/etc/default/aae-forwarder-<node>`.

```bash
sudo systemctl enable --now aae-gpu-forwarder@gpu-worker-0{1,2,3,4}   # 워커마다 하나
```

수집 경로 (2-g3부터): Worker exporter(:9400) → Control Plane Prometheus → mTLS Remote Write → Data Node Prometheus(`127.0.0.1:9090`) → 포워더가 `/federate`로 읽음 → 수신기(:18080). 포워더는 Worker에 직접 붙지 않는다.

- `FORWARDER_FORCE_NODE_ID`는 federate에서 읽을 노드(`node` 라벨)다. 유닛 인스턴스마다 하나씩 띄운다. 노드명은 Control Plane이 붙인 `node` 라벨을 쓴다(DCGM의 `hostname`은 EC2 호스트네임이라 쓰지 않는다).
- 레코드 시각은 **샘플 시각**이다. 수집 주기(15초)가 포워더 주기(10초)보다 길어서 같은 샘플을 다시 읽으므로, 이미 보낸 시각의 샘플은 보내지 않는다. 포워더 재시작 직후에는 마지막 샘플을 한 번 더 보낼 수 있다.
- 한 주기 분량을 배열로 POST한다(`FORWARD_BATCH_SIZE`). exporter가 내보내지 않는 필드(T4는 Xid·row remap)는 `forward_not_exposed` 로그로 남는다.
- 수신기는 `GET /stats`(수신 카운터, 블랙아웃·무결성 상태)를 준다. 메트릭이 120초 동안 안 들어오면 `RULE-GPU-METRIC-BLACKOUT`을 발화하고, 다시 들어오면 해제한다.
- 수신기는 `GET /catalog`·`/catalog/summary`(명세 98항목과 구현 상태)를 준다. 구현 상태는 **이 저장소 코드 기준**이다(팀원 표와 다르다, `src/rca/catalog.py` 상단).

## 탐지 규칙

메트릭 규칙(`rca/rules.py`)은 모두 발화·해제 짝이다. 연속 샘플은 수집 주기 15초 기준, 발화에는 `RCA_RULE_FOR_SECONDS`(60초)가 더 붙는다. 규칙에 따로 정한 for는 표의 "for" 열이다(전이형 Xid·row remap은 0초).

판정 기준의 근거는 이상징후 정의문서(`Docs/이상징후_정의문서_20261006.md`)다. "정의문서" 열이 근거 항목이고, 코드에도 규칙·임계치마다 같은 번호를 주석으로 적었다(2-f-1).

| 규칙 | 정의문서 | 등급 | 발화 | for | 해제 |
|---|---|---|---|---|---|
| TEMP-HIGH | #6 (온도는 보조 지표) | warning | 온도 > 85°C (문서값 아님) | 60초 | ≤ 80°C |
| VRAM-OOM-RISK | #3 | critical | 사용률 ≥ 95% | **10초** | < 90% |
| MEM-LEAK | 없음(AAE 확장, 가까운 항목 #3) | warning | > 90% 5샘플 + 1%p 이상 증가 | 60초 | ≤ 85% |
| STALL | 없음(AAE 확장, 가까운 항목 #8·#55) | warning | 메모리 > 90%, 사용률 < 5% 6샘플 | 60초 | 사용률 ≥ 10% 또는 메모리 ≤ 85% |
| THROTTLE | #6 (대체식 — 위반 카운터 T4 미노출) | warning | 온도 ≥ 83°C + SM 클럭 80% 이하 3샘플, 또는 B.9 플래그 6샘플 | 60초 | 온도 ≤ 78°C이고 플래그 모두 0 |
| PCIE-REPLAY | #5 | warning | 1분(5샘플) 사이 증가 **> 20** | 60초 | 5샘플 사이 증가 0 |
| POWER-SENSOR | #7 | warning | 전력 **-1** 3샘플(문서값), 사용 중 전력 < 1W 또는 > 1500W 3샘플(보조) | **300초** | 전력 1~1500W |
| XID-FATAL | #1 | critical | 새 Xid 48·74·79·94·95·119·120·140 | 0초 | 값 0(GPU 리셋) |
| XID-WARNING | #4 | warning | 새 Xid 31·32·38·39·42·43·54·56·57·58·60·61·62·63·64·67·73·78·93·121·137 (두 목록 밖 코드는 발화 없음) | 0초 | 새 코드 없이 300초 |
| DRIVER-RECOVERY | #2 | critical | 드라이버 복구 작업 상태 1(GPU 리셋 필요)·2(노드 재부팅 필요) — 커널 로그 Xid 154 | 0초 | 상태 0 |
| ROW-REMAP | 없음(문서에 row remap 지표 없음) | critical | remap failure 0→1 또는 uncorrectable rows 증가 | 0초 | 플래그 0이고 증가 없음 |

T4 exporter는 Xid·복구 상태·row remap을 내보내지 않는다. 그래서 Xid와 복구 상태는 커널 로그(`gpu_logs`의 `NVRM: Xid` 줄)를 읽는 스레드(`pipe/xid_log.py`)가 샘플로 바꿔 같은 규칙에 넣는다(XID-FATAL·XID-WARNING·DRIVER-RECOVERY). row remap은 지금 발화하지 않는다. 상세는 `Docs/AAE_2-g4_탐지구조통합_변경내역.md`.

호스트·네트워크(#10~#26)와 kubelet·cAdvisor(#35·#36·#38·#70) 판정식은 이 모듈이 아니라 데이터 노드 Prometheus 규칙(`deploy/prometheus/`)이 판정하고, 그 alert를 웹훅이 이름으로 분류한다.

## 외부 데이터 입력 (비활성)

- **envelope `POST /gpuorc`**: 이노그리드 `gpuorc.observation.v1`. `GPUORC_ENABLED=true`일 때만 열린다(기본 404). 값이 null인 메트릭은 0이 아니라 누락으로 세고, 품질 플래그는 무결성 판정으로 넘긴다.
- **pseudonym**: `PSEUDONYM_MAP_PATH`(기본 `data/pseudonym-map.json`)가 있을 때만 동작한다.
- **B.9 CSV 포워더**(`scripts/run_b9_csv_forwarder.py`): 유닛이 없다. Worker에서 Data Node로 바로 POST하는 구조라 텔레메트리는 Control Plane을 거친다는 원칙과 맞지 않는다. 켜기 전에 수집 경로를 정한다.

## 환경변수

| 변수 | 기본값 | 설명 |
|---|---|---|
| `CLICKHOUSE_HTTP_URL` | `http://127.0.0.1:8123/` | |
| `METRIC_RECEIVER_PORT` / `WEBHOOK_RECEIVER_PORT` | `18080` / `18081` | |
| `BATCH_SIZE` / `FLUSH_INTERVAL_SECONDS` | `20` / `1.0` | 배치 insert |
| `RULE_GPU_TEMP_HIGH_CELSIUS` | `85.0` | |
| `RULE_GPU_MEM_LEAK_THRESHOLD_PCT` / `RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES` | `90.0` / `5` | `gpu_memory_used_pct` 기준 (`gpu_memory_used`는 MiB 원값이라 임계 비교에 쓰지 않는다) |
| `RULE_GPU_STALL_UTIL_LOW` | `5.0` | |
| `RULE_GPU_TEMP_CLEAR_CELSIUS` / `RULE_GPU_MEM_CLEAR_PCT` / `RULE_GPU_STALL_UTIL_CLEAR` | `80.0` / `85.0` / `10.0` | 해제 임계치. 발화 임계치와 일부러 벌려 둔다(히스테리시스) |
| `RCA_RULE_FOR_SECONDS` / `RCA_RULE_RESOLVE_FOR_SECONDS` | `60.0` / `300.0` | 발화·해제 지속시간. PromQL 규칙의 `for`에 해당 |
| `RCA_SAMPLE_STALE_SECONDS` | `60.0` | 샘플 간격이 이보다 벌어지면 지속 창을 다시 센다 |
| `HEAL_ENABLED` | `true` | false면 기록/전달까지만 |
| `HEAL_AUTO_POD_RESTART` | `false` | true면 POD_OOM 자동 재시작. **켜기 전에 아래 "클러스터 쓰기 권한" 절을 읽을 것** |
| `K8S_API_URL` / `K8S_TOKEN` | `https://172.31.37.0:6443` / (없음) | HEAL용 K8s API. `K8S_TOKEN`은 필수 |
| `MANAGEMENT_FORWARD_ENABLED` / `MANAGEMENT_EVENT_URL` | `true` / `http://127.0.0.1:18082/events/anomaly` | 자원 관리 모듈 연계 |
| `PROMETHEUS_FEDERATE_URL` / `FEDERATE_JOB` | `http://127.0.0.1:9090/federate` / `dcgm-exporter` | 포워더 수집원 |
| `DATA_NODE_URL` | `http://172.31.45.33:18080/metrics` | 포워더 전송 대상 (운영 env는 `127.0.0.1`) |
| `FORWARDER_FORCE_NODE_ID` | 빈 값 | federate에서 읽을 노드. 비면 job의 모든 노드 |
| `FORWARD_BATCH_SIZE` | `50` | 한 번에 POST하는 메트릭 수 |
| `INGEST_TOKEN` | 빈 값 | 설정하면 수신기 POST에 `X-AAE-Token`/Bearer 필요(포워더도 같은 값을 보낸다) |
| `RULE_GPU_BLACKOUT_SECONDS` / `RULE_GPU_BLACKOUT_CHECK_SECONDS` | `120` / `30` | 관측 블랙아웃 |
| `PIPE_INTEGRITY_WINDOW_SECONDS` / `PIPE_INTEGRITY_MIN_ENTITIES` | `60` / `2` | 파이프라인 무결성(시각 역행·미래 시각·카운터 역행이 여러 GPU에 동시에) |
| `RULE_GPU_*` (VRAM·THROTTLE·PCIE·POWER·XID·ROW_REMAP·STALL 연속 샘플·MEM-LEAK 증가량) | 위 "탐지 규칙" 표 | 전부 `src/config.py`에 기본값과 설명이 있다 |
| `RCA_MODEL_VERSION` | `rule-v1` | 이벤트의 `model_version` |
| `GPUORC_ENABLED` | `false` | envelope `POST /gpuorc` 수신 |
| `PSEUDONYM_MAP_PATH` / `B9_CSV_PATH` | `data/pseudonym-map.json` / 빈 값 | 외부 데이터 입력(비활성) |
| `RULE_CATALOG_PATH` | `rules/anomaly-catalog.json` | 카탈로그 |
| `XID_LOG_ENABLED` / `XID_LOG_SOURCE` / `XID_LOG_POLL_SECONDS` | `true` / `nvidia-kernel` / `15` | 커널 로그 Xid 스레드(`CLICKHOUSE_LOG_TABLE` = `observability.gpu_logs`에서 읽음) |
| `RULE_GPU_RECOVERY_ACTION_ABNORMAL` | `1,2` | 드라이버 복구 규칙이 이상으로 보는 복구 작업 상태 |
| `ANOMALY_DEDUP_ENABLED` | `true` | 같은 alert 재전송을 `anomaly_events`에 한 번만 적재 |
| `DLQ_MIN_FREE_RATIO` | `0.05` | 실패분을 쓰는 디스크의 최소 여유 비율 |
| `REPLAY_MAX_ATTEMPTS` / `REPLAY_SYSTEMIC_STOP_AFTER` / `REPLAY_CHUNK_LINES` | `10` / `3` / `10000` | 재처리 — 행 오류 재시도 상한 · 행 오류가 아닌 실패가 이어지면 멈추는 횟수 · 한 번에 처리하는 줄 수 |
| `NOTIFY_WEBHOOK_URL` / `NOTIFY_SMTP_*` | 빈 값 | 관리자 알림 채널. 비면 로그만 |

## 클러스터 쓰기 권한 (현재 상태)

이 모듈이 클러스터에 **쓰기**를 하는 경로는 하나뿐이다.

```
decide_action()  ──POD_OOM 이고 HEAL_AUTO_POD_RESTART=true 일 때만──▶ POD_RESTART
execute()        ──▶ _get_pod() ──▶ _delete_pod() ──▶ DELETE /api/v1/.../pods/<name>
```

`ALERT_NOTIFY`는 알림 채널(`NOTIFY_WEBHOOK_URL` 또는 `NOTIFY_SMTP_HOST`+`NOTIFY_SMTP_TO`)이 있으면 실제로 보내고,
없으면 로그만 남기고 결과에 `notified=false`(logged only)로 적는다. `NO_ACTION`은 로그만. 검증(`heal/validator.py`)은
ClickHouse만 읽으므로 K8s와 무관하다.

**지금 이 경로는 두 겹으로 막혀 있다.**

| 조건 | 상태 |
|---|---|
| `HEAL_AUTO_POD_RESTART` | 기본 `false`. 운영에서 켠 적 없고 실제 재시작은 검증된 적 없음 |
| `anomaly_type == POD_OOM` | `reason=OOMKilled` 라벨로만 판정하는데, 이 라벨을 붙이는 PromQL 규칙이 배포돼 있지 않음(kube-state-metrics 미설치) |

즉 플래그를 켜도 POD_OOM 자체가 발화하지 않는다.

**언제 실제 위험이 되는가** — kube-state-metrics를 설치해 OOMKilled 규칙을 추가하는 순간이다.
그때 플래그가 켜져 있으면 같은 이상에 이 모듈과 자원 관리 모듈이 각자 조치한다. 설계상 판단과
실행은 자원 관리 모듈의 몫이므로, **kube-state-metrics를 붙이는 작업에는 이 경로 점검이 선행돼야 한다.**

이 코드를 아예 제거할지는 팀 결정 대기 중이다(`Docs/AAE_고도화_요청_및_분석.md` §8, Phase 1-d).
제거하면 `/etc/default/aae-adr`의 `K8S_TOKEN`(dataplane-admin SA 토큰) 주입도 불필요해진다.

## 자원 관리 모듈 이벤트 계약

`POST MANAGEMENT_EVENT_URL` (기본 `http://127.0.0.1:18082/events/anomaly`), body는 `AnomalyContext.to_dict()`:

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
  "evidence": {"gpu_temperature": [86.0, 88.5, 91.2]},
  "status": "firing",
  "episode_id": "f9e15aaea09c",
  "taxonomy": "ANOM-RES-05",
  "model_version": "rule-v1",
  "source_path": "metric",
  "operator_label": null
}
```

`taxonomy`·`model_version`·`source_path`·`operator_label`은 명세 7.1 계약 필드다(2-g4). 자원 관리 모듈은 모르는 필드를 무시하므로
추가만 했다. `source_path`는 메트릭 규칙·관측 체커가 `metric`, Alertmanager alert가 `event`다. `operator_label`은 자원 관리 모듈이
승인·반려 때 `anomaly_labels`에 채운다. `anomaly_events`의 aae-rca 행 labels에도 taxonomy·source_path·model_version이 실린다.

`status`는 `firing` 또는 `resolved`다. webhook 경로는 Alertmanager alert의 상태를 그대로 싣고,
규칙 경로(`rca/rules.py`)는 `rca/lifecycle.py`의 에피소드 판정 결과를 싣는다.

`episode_id`는 같은 이상의 발화와 해제를 묶는 값이다(12자 16진수). 규칙 경로는 에피소드를 시작할 때
만든 값을, webhook 경로는 `fingerprint`와 `startsAt`에서 계산한 값을 싣는다. webhook의 발화·반복 전송·해제는
같은 값을 갖고, 해제 후 다시 발화하면 다른 값이 된다. `fingerprint`는 라벨 조합만으로 계산돼 재발화한 사건끼리
같은 값을 가지므로 단독으로는 사건을 구분하지 못한다.

`evidence`의 `pod`·`namespace`는 조치 대상 Pod다. webhook 경로는 alert 라벨에서, 규칙 경로는 DCGM exporter가
GPU를 할당받은 Pod에 붙이는 라벨(포워더가 전달)에서 온다. 할당된 Pod가 없으면 규칙 경로 evidence에는 이 키가 없다.

**해제(resolved) alert도 자원 관리 모듈로 보낸다.** 예전에는 webhook이 firing만 넘기고 resolved는
기록만 해서, 이상이 해소돼도 자원 관리 모듈은 그 사실을 알 수 없었다. 조치할지 말지는 받는 쪽이
`status`를 보고 정한다 — 자원 관리 모듈은 `firing`이 아닌 이벤트로 정책을 만들지 않는다.
`status`가 없는 페이로드는 받는 쪽에서 `firing`으로 본다(구버전 호환).

해제 알림은 이 모듈의 local HEAL도 타지 않는다. 기록과 전달만 하고 조치 단계는 건너뛴다.
`HEAL_AUTO_POD_RESTART=true`인 환경에서 이미 해소된 OOM 알림으로 Pod를 재시작하는 것을 막기 위함이다.

전달 실패는 `data/failed-management-events.jsonl`에 백업하고 파이프라인은 계속 간다. 자원 관리 모듈이 꺼져 있어도 탐지/기록은 멈추지 않는다.
백업된 이벤트는 replay(5분 주기)가 다시 보낸다. 늦게 도착한 firing이 이미 해제된 이상이면 자원 관리 모듈이 무시한다.

## 실패 재처리(DLQ)와 종료

`scripts/run_replay.py`(`aae-replay.timer`, 5분)가 실패 파일 4종을 차례로 처리하고 성공분은 `*.archive.jsonl`로 옮긴다.

| 파일 | 생기는 때 | 재처리 |
|---|---|---|
| `failed-metrics.jsonl` | 메트릭 적재 실패 | `gpu_metrics` INSERT |
| `failed-alerts.jsonl` | 웹훅 alert 적재 실패(이때도 202를 준다 — 503이면 Alertmanager 재전송으로 중복 적재) | `anomaly_events` INSERT |
| `failed-management-events.jsonl` | 자원 관리 모듈 전달 실패 | Gateway `POST /events/anomaly` |
| `failed-anomaly-queue.jsonl` | 종료 시 후속 처리 큐에 남은 건 | 후속 처리(기록 → 전달 → 조치) 재실행 |

파싱 불가 줄은 `*.invalid.jsonl`에 원문으로 1회만 격리하고, `REPLAY_MAX_ATTEMPTS`(10)를 넘겨 재실패한 레코드는
`*.poison.jsonl`로 뺀다. ClickHouse 연결 실패는 시도 횟수로 세지 않고 다음 주기로 미루며, ClickHouse 오류 코드로 행 자체의 오류(파싱·타입)만
센다. 그 밖의 오류가 `REPLAY_SYSTEMIC_STOP_AFTER`(3)번 이어지면 그 주기를 멈춘다. 큰 파일은 `REPLAY_CHUNK_LINES`(1만)줄씩 처리하고 위치를 남긴다.
실패분을 쓰는 디스크의 여유가 `DLQ_MIN_FREE_RATIO`(5%) 미만이면 새 실패분을 쓰지 않고 버린 줄 수만 센다(`pipe/dlq_guard.py`). 처리 중 중단되면 `.processing`을 되돌리고, `REPLAY_STALE_LOCK_SECONDS`(1800)보다 오래된 락은
다음 주기가 회수한다. 종료 코드: 0 정상·파일 없음, 2 일부 실패(다음 주기 재시도), 1 락 잔류·중단.

수신기 2개는 SIGTERM을 받으면 후속 처리 큐가 빌 때까지 `HEAL_SHUTDOWN_GRACE_SECONDS`(30)를 기다리고, 남은 건을
`failed-anomaly-queue.jsonl`로 덤프한다(`heal_pipeline_shutdown dumped=N`). 덤프에는 `status`·`episode_id`가 그대로 남는다.

## 테스트

```bash
python3 -m unittest discover -s tests -v
```

`test_e2e_smoke.py`와 `test_pipe.py`의 ping 테스트는 ClickHouse(127.0.0.1:8123)가 떠 있어야 통과한다.
`test_promql_*`은 promtool이 없으면 건너뛴다. ClickHouse 없이 돌릴 때는 아래처럼 골라 돌린다(2-g 때 만든 목록 — 그 뒤 더한 시험은 아래 표 끝쪽).

```bash
python3 -m unittest tests.test_rca tests.test_lifecycle tests.test_alert_map tests.test_heal tests.test_promql_rules tests.test_target_pod \
  tests.test_replay tests.test_pipeline tests.test_integration tests.test_ingest_guard \
  tests.test_pipe.TestGpuMetricRecord tests.test_pipe.TestForwarderExtractMetrics \
  tests.test_pipe.TestAlertmanagerPayload tests.test_pipe.TestWebhookDispatch \
  tests.test_forwarder_federate tests.test_observability tests.test_receiver_batch \
  tests.test_rules_spec tests.test_events tests.test_gpuorc tests.test_catalog
```

| 파일 | 대상 |
|---|---|
| `test_rca.py` | `rca/rules.py` — 규칙 조건 자체 |
| `test_lifecycle.py` | `rca/lifecycle.py` — 지속(`for`)/해제 판정, 에피소드 중복 억제 |
| `test_alert_map.py` | `rca/alert_map.py` + `analyze_alert_event` — webhook alert 해석 |
| `test_pipe.py` | 포워더·정규화·웹훅 dispatch |
| `test_heal.py` | 조치 결정/실행, 파이프라인 가드 |
| `test_replay.py` | 실패 재처리 4종 — invalid 1회 격리·poison·행 단위 재시도·락 회수·중단 복구, 덤프 재처리 시 `status`·`episode_id` 보존 |
| `test_pipeline.py` | 후속 처리 단계 독립성, 종료 시 큐 대기·덤프 |
| `test_integration.py` | 자원 관리 모듈 전달(계약·토큰·실패 백업), 알림 채널(웹훅·SMTP), `ALERT_NOTIFY` 결과 |
| `test_ingest_guard.py` | 메트릭 입력 검증(NaN·빈 ID), Alertmanager 시각(RFC3339Nano·firing endsAt), 웹훅 적재 실패 시 202 |
| `test_target_pod.py` | 규칙 경로의 조치 대상 Pod 전달 — 포워더 → 수신 레코드(적재 행에는 제외) → 이벤트 evidence |
| `test_rules_spec.py` | 메트릭 규칙 10개의 발화·해제·히스테리시스, 전이형 규칙 즉시 발화, 계약 필드 |
| `test_events.py` | alert 분류 순서, OOM 이름 추측 금지, 합성 alert, 계약 4필드·저장 labels |
| `test_gpuorc.py` | envelope 어댑터·pseudonym·B.9 CSV(팀원 테스트), 수신기 `/gpuorc` 비활성·활성 |
| `test_catalog.py` | 카탈로그 98항목, 표와 JSON 일치, 탐지 유형 ↔ 카탈로그 양방향, `/catalog` |
| `test_promql_rules.py` | 운영 PromQL 규칙 7개의 발화·미발화·해제와 라벨 전달(`tests/promql/gpu_dcgm_alerts_test.yml`을 `promtool test rules`로 실행). 배포된 `/etc/prometheus/rules/gpu_dcgm_alerts.yml`을 직접 읽으며, promtool이나 규칙 파일이 없으면 건너뛴다 |
| `test_forwarder_federate.py` | 포워더가 데이터 노드 Prometheus `/federate`를 읽는 경로 |
| `test_receiver_batch.py` | 수신기 배열 POST, 인증(`INGEST_TOKEN`), `/stats`, Content-Length 검증 |
| `test_observability.py` | 관측 블랙아웃(OBS-01)·파이프라인 무결성(OBS-02) |
| `test_xid_log.py` | 커널 로그 Xid → Xid 샘플 → Xid 규칙(#1·#4) |
| `test_driver_recovery.py` | 커널 로그 Xid 154 → 복구 작업 상태 → DRIVER-RECOVERY(#2) |
| `test_d11_names.py` | 정의문서 이름 alert 8개(#16·#17·#21·#24·#35·#36·#38·#70) — 분류 사전과 alert 경로 |
| `test_promql_host.py` · `test_promql_d11.py` | 데이터 노드 Prometheus 정의문서 규칙(호스트 #10~#26 · kubelet·cAdvisor 4개) — promtool check·test rules |
| `test_anomaly_dedup.py` | `anomaly_events` 같은 alert 재전송 중복 적재 억제 |
| `test_dlq_guard.py` | 실패분 디스크 여유 가드 |

## 주의

`data/`는 런타임에 생기는 상태 파일(failed-*.jsonl). 서버로 동기화할 때 같이 올라가면 안 되니 동기화 대상에서 빼거나 지우고 올릴 것.
`_isolate.py`를 import하는 테스트(2-g1 이후 추가분)는 실패 파일 경로를 임시 디렉토리로 돌려 `data/`를 만들지 않는다.

## 이 폴더의 파일

| 파일·폴더 | 설명 |
|---|---|
| `README.md` | 이 문서 — 모듈의 역할, 데이터 흐름, 탐지 규칙, 환경 변수, 실패 재처리, 시험 |
| `DEVELOPMENT.md` | 개발 메모 — 설계 판단과 문제 해결 기록 |
| `pyproject.toml` | 파이썬 패키지 정보(이름·버전, 시험 설정) |
| `requirements.txt` | 실행 의존성 없음(표준 라이브러리만). 시험에 pytest를 쓸 수 있다 |
| `.gitignore` | 저장소에 넣지 않을 파일(실행 상태 `data/` 등) |
| `src/` | 모듈 코드 — 수신·판정·후속 처리·RM 연계(폴더 README) |
| `scripts/` | 실행 진입점(폴더 README) |
| `rules/` | 이상징후 탐지 카탈로그(폴더 README) |
| `deploy/` | 클러스터 매니페스트 원본과 Prometheus 규칙 원본(폴더 README) |
| `tests/` | 단위·통합 시험(폴더 README) |

실행 상태(실패 큐 백업 등)는 `data/`에 생긴다(설치 때 만들어진다).
