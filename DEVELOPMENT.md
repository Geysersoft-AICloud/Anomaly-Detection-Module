# 개발 메모 / 트러블슈팅

실행 방법과 환경변수는 README 참고. 여기는 왜 이렇게 만들었는지와 서버에서 겪은 문제 기록.

## 배경

원래 데이터플레인은 홈 디렉토리에 흩어진 스크립트 4개(`gpu-metric-forwarder.py`, `metric-receiver.py`, `anomaly-webhook-receiver.py`, `replay-failed-gpu-metrics.py`)였고 수집·적재만 했다. 이걸 `src/pipe`로 모듈화하고 RCA, 후속 조치(HEAL), 자원 관리 모듈 연계를 새로 붙인 게 1차년도 결과물.

포워더는 원래 GPU 워커에 올릴 생각이었는데(`aae-gpu-forwarder.service`), 데이터 노드에서 워커로 SSH가 안 되고 DCGM이 hostNetwork로 :9400에 열려 있어서 데이터 노드에서 원격 스크랩하는 쪽으로 바꿨다. `aae-gpu-forwarder@<node>` 템플릿 인스턴스 2개(gpu-worker-01/02)가 현재 운영 형태. 노드당 5메트릭/10초(DCGM 4종 + 계산해서 만든 `gpu_memory_used_pct`).

## 설계 메모

- 표준 라이브러리만. 서버에 pip 못 깔아도 되게. `urllib`, `http.server`, `dataclass`.
- RCA 쿨다운 300s. 이상이 지속되면 매 샘플마다 규칙이 다시 걸려서 이벤트·전달·조치가 폭주한다. (node, gpu, rule) 조합마다 쿨다운 안에서는 한 번만 발화.
- 후속 처리는 큐 + 워커 스레드. HTTP 핸들러가 K8s/자원 관리 모듈 호출에 막히면 안 되니까. 큐가 꽉 차면(1000) 버리지 않고 동기로 처리.
- RCA 결과도 웹훅 alert와 같은 `anomaly_events` 테이블에 넣는다 (`labels.source=aae-rca`). 자원 관리 모듈이 한 테이블만 보면 되게.
- 1차년도는 WARNING/CRITICAL에 자동 조치 안 함. ALERT_NOTIFY로 넘기고 승인 대기. 자동 Pod 재시작은 `HEAL_AUTO_POD_RESTART=true`일 때 POD_OOM만 (GPU_STALL은 rules.py에서 severity=WARNING이라 여기서 즉시조치되지 않고, 실제 재시작은 자원 관리 모듈 승인 경유로만 일어난다).
- 외부 연동은 전부 비차단. 자원 관리 모듈 전달 실패, ClickHouse insert 실패 모두 로컬 jsonl에 쌓고 계속 진행.
- 2차년도 M1 모델이 들어와도 `rules.py`는 baseline으로 남겨서 병행.

- webhook으로 들어온 alert의 유형은 `rca/alert_map.py`의 명시적 매핑으로만 정한다. 예전에는 7개 운영 alert가 전부 `ALERT_FIRING` 하나로 뭉뚱그려져서, 자원 관리 모듈이 XID 고장인지 PCIe 저하인지 구분할 수 없었다(그래서 전부 MONITOR_ONLY로 떨어졌다). `rule_id`도 고정값 `"RULE-ALERT-FIRING"` 대신 실제 alertname을 싣는다. 이 값이 `anomaly_events.alertname`으로 들어가므로 고정값이면 DB에서도 구분이 안 된다.
- 매핑 키는 `prometheus/rules/gpu_dcgm_alerts.yml`의 alert 이름과 정확히 같아야 한다. rule 이름만 바꾸면 조용히 `ALERT_FIRING`으로 떨어지므로, rule을 손볼 때 같이 봐야 한다.
- webhook alert에도 `episode_id`를 싣는다(Phase 2-b). 1-c에서 규칙 경로에 `episode_id`를 도입할 때는 "webhook은 Alertmanager `fingerprint`가 같은 역할"이라며 비워 뒀는데, `fingerprint`는 라벨 조합의 해시라 같은 대상에서 해제 후 재발화한 사건도 같은 값이다(운영 데이터에서 한 fingerprint에 startsAt 4개). 해제 알림과 반복 전송은 발화 때 `startsAt`을 유지하므로 `sha1(fingerprint|starts_at)` 앞 12자로 사건을 식별한다. 상태가 필요 없어 재시작에도 값이 유지된다. 자원 관리 모듈의 활성 이상 집합이 이 값으로 발화와 해제를 짝짓는다.
- 유형을 나눴다고 조치가 바뀌지는 않는다. 자원 관리 모듈의 유형별 조치 부여는 정책값 확정 후의 별도 단계이고, 지금은 새 유형도 전부 MONITOR_ONLY로 간다(RM `test_dpe.py`가 이걸 고정해 둔다).

## 트러블슈팅

### test_anomaly_sustained_high_memory 실패 (0 not greater than 0)

쿨다운을 넣고 나서 탐지가 5번째 샘플에서 한 번만 나오는데, 테스트는 마지막 ingest 반환값만 보고 있었다. 루프 전체를 `collect`로 모아서 검사하도록 바꾸고, `reset_state()`가 윈도우와 쿨다운을 같이 초기화하게 했다. 쿨다운 전용 테스트 2개 추가.

### management_forward_failed ... Connection refused (:18082)

자원 관리 모듈이 안 떠 있을 때 웹훅 테스트가 전달을 시도하면 나오는 ERROR 로그. 설계상 비차단이라 테스트 실패는 아니고 `data/failed-management-events.jsonl`에 쌓인다. 스모크 테스트에서는 `HEAL_ENABLED=false`, `MANAGEMENT_FORWARD_ENABLED=false`로 꺼서 격리.

### 웹훅 수신기 기동 실패 [Errno 98] Address already in use (18081)

레거시 `anomaly-webhook-receiver.service`가 같은 포트를 잡고 있었다. curl로 치면 `accepted`가 돌아와서 정상처럼 보였는데 실제로는 레거시가 응답하고 있었던 것(적재만 하고 RCA/연계 없음). `sudo systemctl disable --now anomaly-webhook-receiver` 후 새 유닛으로 대체. 재발 방지로 새 유닛에 `Conflicts=anomaly-webhook-receiver.service` 추가.

### 수정본을 서버에서 돌렸는데 같은 실패가 나옴

Windows(Google Drive) → 서버 수동 동기화가 빠진 것. 파일 지문으로 확인하는 습관을 들이기로 함.

```bash
grep -c "TestRcaCooldown" tests/test_rca.py     # 최신이면 1
grep -c "_DEFAULT_K8S_TOKEN" src/config.py      # 최신이면 2
```

### K8s API 401 Unauthorized

구버전 config의 `K8S_TOKEN` 기본값이 빈 문자열이었다. 한동안 dataplane-admin SA 토큰을 config.py 기본값으로 박아두고 썼는데, 저장소를 밖에 내보내면서 다시 비웠다. 지금은 `/etc/default/aae-adr`의 `K8S_TOKEN`으로만 주입. 토큰 확인은 `curl -k -H "Authorization: Bearer $TOKEN" https://172.31.37.0:6443/livez` → 200.

### local HEAL이 대상 Pod를 모를 때 노드의 아무 Pod나 지우고 있었음

`execute()`가 `action.target_pod or _find_pod_for_node(...)`로, 대상이 없으면 노드의 "첫 번째 Running Pod"를 골라 삭제했다. 이상과 무관한 워크로드를 죽일 수 있어서 fallback(`_find_pod_for_node`)을 함수째 제거하고, 대상이 없으면 FAILED로 끝내도록 바꿨다. 같이 넣은 안전장치 두 가지:

- 삭제 전 Pod를 GET해서 `ownerReferences`가 없으면 거부한다. 컨트롤러가 없는 단독 Pod는 지우면 다시 뜨지 않아서, 재시작이 아니라 파괴가 된다.
- 삭제는 `DeleteOptions.preconditions.uid`로 건다. 이름은 재사용될 수 있어서(StatefulSet) 이름만으로 지우면 재생성된 다른 Pod를 지울 수 있다. UID가 안 맞으면 409가 난다.

검증 쪽(`heal/validator.py`)은 손대지 않았다. AD는 Pod 상태가 아니라 ClickHouse 실측 metric으로 정상화를 확인하는 설계라 UID 기반 검증이 해당되지 않는다. Pod 상태 기반 검증은 자원 관리 모듈이 담당한다.

### webhook 경로 정책의 대상 노드가 k8s 노드명이 아니었음 (`instance` 우선)

`analyze_alert_event()`가 `record.labels.get("instance", ...get("node", "unknown"))` 순으로 읽고 있었다. Prometheus가 relabel로 붙이는 `node`("gpu-worker-01")가 k8s 노드명인데, `instance`는 scrape 대상 주소("172.31.23.129:9400")라 **Alertmanager 경로로 만들어지는 모든 정책의 `target_node`가 실행 불가능한 값**이었다. `node` → `instance` → `unknown` 순으로 바꿨다. `Hostname` 라벨은 EC2 호스트네임(`ip-172-31-23-129`)이라 후보에서 제외했다(포워더 쪽에서 `FORWARDER_FORCE_NODE_ID`로 따로 해결하는 문제와 같은 원인).

지금은 PromQL 7개가 전부 MONITOR_ONLY(K8s 미호출)라 증상이 드러나지 않지만, 7개에 실제 조치를 부여하는 순간 전부 실행 실패한다. 빈 문자열 라벨이 와도 다음 후보로 넘어가도록 `.get(기본값)` 대신 `or` 체인을 썼다. 운영 DCGM alert의 실제 라벨 조합(node + instance + Hostname + job + gpu)으로 테스트를 추가했다.

### gpu_memory_used가 사실은 MiB였음 (RCA 메모리 규칙 상시 오탐) → gpu_memory_used_pct 신설

`DCGM_FI_DEV_FB_USED`(MiB 절대량)를 변환 없이 `gpu_memory_used`로 보내면서 `RULE_GPU_MEM_LEAK_THRESHOLD_PCT`(90.0)와 그대로 비교하고 있었다. Tesla T4는 16384MiB라 정상 사용량도 수백~수천 MiB라서 거의 항상 임계치를 넘겨 GPU_MEM_LEAK/GPU_STALL이 상시 오탐 상태였다.

처음에는 `gpu_memory_used`를 그냥 %로 바꿔 보내려 했는데, 그러면 안 되는 이유가 있었다.

- `observability.gpu_metrics`에는 이미 MiB로 쌓인 행이 있다(레거시 47,580행 + AAE 전환 이후분). 단위 구분 컬럼이 없어서 조회만으로는 배포 전후를 구별할 수 없고, 2차년도 M1 학습/분석에 그대로 오염된다.
- 나중에 분리하기도 어렵다. `metric_name`은 테이블 `ORDER BY` 키라 `ALTER UPDATE`로 못 바꾸고, `INSERT SELECT` 후 기존 행 삭제가 필요하다.
- DB 인프라 문서가 `gpu_memory_used ← DCGM_FI_DEV_FB_USED`로 정의하고 있어 계약이 어긋난다.
- 배포 순간 RCA 윈도우에 MiB와 %가 섞인다. STALL은 마지막 1개 값만 보므로 바로 영향을 받는다.

그래서 **`gpu_memory_used`는 MiB 원값 그대로 두고, 사용률은 `gpu_memory_used_pct`라는 새 메트릭으로 따로 보낸다**(`FB_USED/(FB_USED+FB_FREE)*100`, Prometheus `GPUVRAMOOMRisk`와 같은 공식). 이름이 다르므로 RCA 윈도우에서도 단위가 섞이지 않는다. 영향 파일은 `pipe/forwarder.py`(둘 다 전송), `config.py`(`ALLOWED_METRIC_NAMES` 추가), `rca/rules.py`(MEM-LEAK/STALL이 `_pct`를 봄), `heal/validator.py`(탐지와 검증 기준 일치).

구현 시 주의한 것:

- `DCGM_FI_DEV_FB_FREE`는 `DCGM_METRIC_MAP`에 넣지 않았다. 넣으면 허용 목록에 없는 `gpu_memory_free`가 매 주기 전송돼 400이 나고 `--once`가 exit 1로 끝난다. 계산에만 쓴다.
- 짝은 줄 순서가 아니라 `(node_id, gpu 라벨)`로 맞춘다. 한 scrape 안에서 GPU별로 먼저 모은 뒤 변환한다.
- NaN/무한대와 `used+free == 0`은 전송하지 않는다. DCGM은 미지원 항목을 NaN으로 내보내는데, NaN을 저장하면 RCA 비교가 전부 False가 되어 탐지가 조용히 죽고 ClickHouse `avg()`도 nan이 된다(RM 모듈 `get_latest_gpu_utilization`에 이미 `!= "nan"` 방어 코드가 있는 걸 보면 실제로 들어가고 있었다).

**배포 순서: receiver를 먼저, forwarder를 나중에.** 반대로 하면 구버전 receiver가 `gpu_memory_used_pct`를 400으로 거부한다. 순서대로 하면 두 재시작 사이에는 `_pct` 데이터가 없어 MEM-LEAK/STALL이 잠시 발화하지 않을 뿐이라 안전하다(오탐이 아니라 미탐 쪽). RM 모듈은 `gpu_utilization`만 조회하므로 영향 없다.

### GPU_STALL 저위험 자동조치가 죽은 코드였음

`rca/rules.py`의 `RULE-GPU-STALL`은 `severity=Severity.WARNING`으로 등록돼 있는데 `heal/executor.py`의 즉시조치 분기는 `GPU_STALL and severity==INFO`만 검사해서 실제로는 한 번도 타지 않았다(README에 적힌 "저위험 INFO stall 자동 재시작"은 실현된 적이 없다). 반면 자원 관리 모듈의 `event_handler.build_policies()`는 severity를 보지 않고 `anomaly_type`만으로 정책을 만들기 때문에 GPU_STALL은 항상 정상적으로 POD_RESTART(MEDIUM, 승인 필요) 정책이 생성됐다 — 즉 지금까지 GPU stall 복구는 전부 자원 관리 모듈의 승인 경유로만 일어난 것이고 사고는 없었다. 코드가 실제 동작과 다른 것을 문서로만 약속하고 있던 상태라 도달 불가능한 분기를 제거하고 README/docstring을 실제 동작에 맞게 고쳤다. (INFO severity로 즉시 자동복구를 살리는 대안도 검토했으나, 그러면 같은 이벤트가 자원 관리 모듈에도 그대로 전달돼 이중 재시작 위험이 생겨서 보류.)

### `_is_pod_oom`이 "oom" 부분일치라 GPUVRAMOOMRisk를 Pod OOM으로 오분류

`"oom" in alertname.lower()`가 `"GPUVRAMOOMRisk"`(...vram**oom**risk)에도 매칭돼서 GPU 레벨 critical alert가 `RULE-POD-OOM`으로 잘못 분류되고, `target_pod`가 없어서 자원 관리 모듈 실행 시 노드의 아무 Running Pod나 재시작할 뻔했다.

1차로 `"oomkilled"` 전체 문자열로 범위만 좁혔다가, **최종적으로 alertname 매칭을 폐기하고 `reason` 라벨 단독 판정으로 바꿨다.** 이유는 alertname으로 유형을 정하는 일을 `alert_map`의 명시적 매핑이 담당하게 되기 때문이다. 한 alert를 두 군데서 분류하면 서로 어긋난다. `reason`은 컨테이너 종료 사유(kube-state-metrics의 `last_terminated_reason`)에서 오는 의미 있는 신호라 문자열 추측이 아니다.

현재 배포된 PromQL 규칙 중 `reason` 라벨을 붙이는 것이 없어서, POD_OOM이 실제로 발화하려면 kube-state-metrics 기반 규칙 추가가 선행돼야 한다.

### 해제(resolved) alert가 자원 관리 모듈에 도달하지 않았음

`webhook.py`의 dispatch 루프가 `if record.status != "firing": continue`로 resolved를 버려서, 이상이 해소돼도 자원 관리 모듈은 그 사실을 알 수 없었다. 해제 사실을 아는 지점이 이 경로뿐이라 여기서 거르면 하류 전체가 모른다.

`AnomalyContext`에 `status`를 최상위 필드(기본값 `"firing"`)로 추가하고 두 경로 모두 넘기도록 바꿨다. **`evidence["status"]`에 이미 같은 값이 있지만 그걸 쓰지 않은 이유**는, `evidence`가 자유 형식 증거 주머니라 "정책을 만들지 말지"를 가르는 제어 신호를 담기에 부적절하기 때문이다. 기본값이 `firing`이라 규칙 경로(`rca/rules.py`)와 구버전 페이로드는 동작이 그대로다.

**받는 쪽 가드가 같이 가야 한다.** 자원 관리 모듈의 `validate_event()`는 `status`를 보지 않았고 `build_policies()`도 `anomaly_type`만 봤다. 전달만 먼저 켜면 "과열이 해소됐다"는 알림이 도리어 새 NODE_CORDON 정책을 승인 대기로 올린다. 그래서 두 저장소를 같은 단계에서 고쳤다. 배포도 묶어야 한다.

### resolved 알림에 local HEAL이 조치할 뻔했음

위 변경의 부수 위험. `pipeline.handle_anomaly()`가 status를 안 보고 `decide_action → execute → verify`를 그대로 태우고 있었다. 대부분의 유형은 `ALERT_NOTIFY`로 빠져 무해하지만, `HEAL_AUTO_POD_RESTART=true`면 **이미 해소된 OOM 알림으로 Pod를 재시작**한다. 기본값이 `false`라 운영에서는 안 탔지만, 가드는 전달을 켜는 시점에 같이 들어가야 한다.

`handle_anomaly()`에서 `status != "firing"`이면 기록·전달만 하고 반환한다(`heal_skipped_not_firing`).

### local HEAL의 K8s 실행을 남겨두기로 함 (Phase 1-d, 문서화 단계)

분석 문서 §2-3이 "판단 주체가 둘"이라고 지적한 항목이다. 제거할지는 §8의 팀 결정 대기라, 이번에는 **현재 상태를 정확히 기록만** 했다. 코드 로직은 건드리지 않았고 `config.py`와 `heal/executor.py`에 경고 주석만 넣었다(플래그를 켜려는 사람이 실제로 보는 자리).

조사 결과 이 경로는 **두 겹으로 죽어 있다.**

1. `HEAL_AUTO_POD_RESTART` 기본 `false`. 운영에서 켠 적 없고, "아직 안 본 것" 목록에 실제 재시작이 미검증으로 남아 있다.
2. POD_OOM은 `reason=OOMKilled` 라벨 단독으로 판정하는데(0-2), **이 라벨을 붙이는 PromQL 규칙이 배포돼 있지 않다.** kube-state-metrics 미설치.

즉 플래그를 켜도 POD_OOM이 발화하지 않으므로 `_delete_pod`까지 가지 않는다. "이중 판단"은 잠재 위험이지 현재 동작이 아니다.

**언제 실제 위험이 되는가** — kube-state-metrics를 설치해 OOMKilled 규칙을 추가하는 순간이다. 그 시점에 플래그가 켜져 있으면 같은 이상에 AD와 RM이 각자 조치한다. 그래서 executor.py 주석에 "kube-state-metrics를 붙이는 사람은 이 분기를 먼저 확인할 것"을 명시했다. 분석 문서 §3.2가 POD-OOM 실효화 방법으로 kube-state-metrics 설치를 들고 있으므로, 실제로 닿을 수 있는 경로다.

**제거하면 따라오는 것** — 코드보다 운영 쪽 변화가 크다. `/etc/default/aae-adr`의 `K8S_TOKEN`(dataplane-admin SA 토큰) 주입이 불필요해져 데이터 노드에서 자격증명 하나가 사라진다. 되돌릴 필요가 생기는 경우는 "RM 없이 AD 단독으로 자동 복구를 돌린다"는 설계 변경뿐인데 1차년도 설계와 반대 방향이다.

### 규칙이 샘플 1개로 발화하고 해제 개념이 없었음

`RULE-GPU-TEMP-HIGH`와 `RULE-GPU-STALL`이 최신 샘플 1개만 보고 발화했다. **순간 스파이크 하나가 NODE_CORDON(HIGH, 승인 필요) 정책을 승인 대기로 올렸다.** 해제는 아예 개념이 없어서, 한 번 cordon되면 사람이 풀기 전까지 노드 용량이 줄어든 상태로 남았다(uncordon은 검증 실패 rollback 경로에서만 호출된다).

PromQL 규칙에는 `for`(지속시간)와 firing/resolved가 있는데 AAE 규칙에는 둘 다 없어서, 같은 클러스터의 두 탐지 경로가 다른 수명주기로 돌고 있었다.

`rca/lifecycle.py`를 신설해 (node, gpu, rule)마다 에피소드를 들고 상태를 옮긴다. 발화와 해제는 에피소드당 한 번씩만 나온다.

- **시간은 샘플의 `event_time`으로 잰다.** 도착 시각을 쓰면 재처리나 전송 지연에 판정이 흔들린다. `time.monotonic()`을 쓰던 쿨다운과 달리, 테스트에서 sleep 없이 검증할 수 있는 부수 효과도 있다.
- **해제 조건은 발화 조건의 부정이 아니다.** 임계치를 벌려 둔다(온도 85 발화 / 80 해제). 같은 값이면 임계선에서 값이 오르내릴 때마다 발화와 해제가 번갈아 나온다. 둘 다 거짓인 중간 구간에서는 직전 상태가 유지된다.
- **샘플이 끊겼다 돌아온 구간은 지속의 근거가 아니다.** 간격이 `RCA_SAMPLE_STALE_SECONDS`를 넘으면 창을 다시 센다. 포워더가 10분 멈췄다 살아났을 때 앞뒤 샘플 2개만 보고 "10분 지속"으로 판정하는 것을 막는다(배포 절차에 포워더 재시작이 있어 실제로 생기는 상황이다).
- **스트림이 끊기면 해제되지 않는다.** 샘플이 안 오는 것은 회복의 증거가 아니므로 발화 중인 에피소드는 그대로 둔다.
- **에피소드는 인메모리다.** 프로세스가 재시작하면 발화 중이던 에피소드는 해제를 못 내보낸다. 윈도우 상태와 같은 성질이고 영속화는 1차년도 범위 밖이다.

### 300초 쿨다운을 에피소드가 대체함

쿨다운(`RCA_COOLDOWN_SECONDS`)의 목적은 "이상이 지속되면 매 샘플마다 재발화해서 폭주"를 막는 것이었는데, 에피소드가 같은 일을 더 정확히 한다. **쿨다운은 30분짜리 과열을 6번 발화시키지만 에피소드는 1번만 발화한다.** 둘을 같이 두면 해제 직후 재발화가 쿨다운에 막혀 "해제됐는데 다시 나빠지면 조용히 무시되는" 구간이 생기고, 나중에 어느 쪽이 억제했는지 추적하기 어렵다. `_cooldown_active`와 `RCA_COOLDOWN_SECONDS`를 제거했다.

### `RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES`와 `for`가 겹침 (알고 있을 것)

MEM-LEAK만 원래 5샘플 연속 조건을 갖고 있었다. 여기에 `for`가 더해져 **5샘플 + 60초**가 되므로, 포워더 10초 주기에서 발화까지 약 110초가 걸린다(예전에는 약 50초).

일부러 남겼다. 샘플 수 조건을 빼는 것은 규칙의 정의를 바꾸는 일이고, MEM-LEAK을 추세 기반으로 재정의할지는 분석 문서 §8의 팀 결정 대기 항목이다. 확정되면 그때 정리한다.

### `save_anomaly_context`가 status를 "firing"으로 박고 있었음

resolved 전달(1-b)을 켠 뒤에 드러난 결함이다. 이 함수가 `"status": "firing"`을 하드코딩해서, **해제 이벤트의 `aae-rca` 행이 DB에 firing으로 기록**됐다. 원본 alert 행은 resolved로 맞게 들어가므로 같은 alert의 두 행이 어긋났다.

`ctx.status`를 그대로 쓰고, 해제 행에는 `ends_at`을 채우고, `labels.episode_id`를 함께 남기도록 고쳤다. 집계 쿼리에서 발화와 해제를 짝지으려면 이 값이 필요하다.

### webhook dispatch 루프를 함수로 분리

`dispatch_records()`로 뺐다. 루프가 `do_POST` 안에 있으면 소켓 없이 테스트할 수 없어서, resolved 전달 동작이 코드 읽기로만 검증되는 상태였다. 기존 전체 경로 테스트(`test_e2e_smoke`)는 ClickHouse가 있어야 돌아가 로컬에서 못 쓴다.

### 규칙 경로가 조치 대상 Pod를 몰랐음 → 포워더가 DCGM pod 라벨 전달 (2026-09-23)

DCGM exporter는 GPU를 할당받은 Pod가 있으면 `pod`·`namespace`·`container` 라벨을 이미 붙인다. 그런데 포워더 `extract_metrics()`가 `(node, gpu)`로만 묶으며 라벨을 버려서, 메모리 누수·GPU 멈춤 이벤트의 evidence에 대상이 없었고 자원 관리 모듈은 재시작 대신 항상 모니터링으로 내렸다(조용한 실패).

- 포워더: 할당된 Pod가 있는 GPU의 레코드에만 `pod`·`namespace`를 싣는다. 없으면 예전 페이로드와 같다.
- `GpuMetricRecord`: 선택 필드 `pod`·`namespace`(기본 `""`). **`to_ch_dict()`에서는 뺀다** — `gpu_metrics`에 컬럼이 없어 싣으면 적재가 실패한다. 수신기는 예전에도 모르는 필드를 무시했으므로 포워더와 수신기의 배포 순서는 상관없다.
- 규칙 이벤트: 발화·해제를 일으킨 샘플에 Pod가 실려 있으면 evidence에 `pod`·`namespace`를 넣는다.
- 결과: 할당된 Pod가 있는 GPU에서 메모리 누수·GPU 멈춤이 발화하면 자원 관리 모듈이 **Pod 재시작 정책(MEDIUM, 승인 필요)** 을 만든다. 자동 실행되지 않는다.
- 한계: GPU를 요청하지 않고 쓰는 Pod는 DCGM이 라벨을 붙이지 않으므로 여전히 강등된다. 그게 맞다.

### 2-g1 팀원 코드 통합 — 수신·재처리 안정성 (2026-10-04)

팀원 신규 코드(`anomaly-detection`)에서 실패 상황의 결함 수정과 알림 채널을 들여왔다. 항목 ID는 `Docs/AAE_팀원신규코드_반영검토.md`.

- **replay가 파싱 불가 줄을 `{"raw": …}`로 다시 감싸 재시도 파일에 넣고 있었다**(A-1). 다음 주기에 그 줄이 또 파싱 불가라 한 겹씩 이스케이프가 늘었다. 팀원 `pipe/replay.py`로 교체 — 원문을 `*.invalid.jsonl`에 1회 격리, 재실패 상한 초과는 poison, 배치 실패는 행 단위 재시도, 중단 시 `.processing` 복구(예전엔 수동 복구), 오래된 락 회수.
- **재처리 대상 확대**(A-2). 예전엔 메트릭만 재처리해서, 자원 관리 모듈 재시작 중 실패한 전달(`failed-management-events.jsonl`)은 그대로 쌓였다. 이제 웹훅 적재 실패·자원 관리 모듈 전달 실패·종료 시 큐까지 4종.
- **재전송된 firing의 순서 문제.** 자원 관리 모듈이 꺼진 사이 firing 전달이 실패하고 해제는 성공하면, firing이 최대 5분 늦게 재전송된다. 자원 관리 모듈의 활성 이상 집합은 예전에 이를 "순서 뒤바뀜"으로 보고 다시 활성화해 정책을 만들었다. episode는 재발화마다 새로 만들어지므로 해제 뒤 같은 episode의 firing은 늦게 온 것뿐이라, 자원 관리 모듈 쪽에서 무시하도록 바꿨다(`stale_firing`).
- **종료 시 큐 보존**(A-3). 수신기가 SIGTERM을 받으면 후속 처리 큐가 빌 때까지 기다리고 남은 건을 덤프한다. `AnomalyContext.from_dict`는 `status`·`episode_id`를 반드시 되살린다 — 빠지면 해제 이벤트가 firing으로 되살아나 조치를 받는다.
- **웹훅 적재 실패 시 202**(A-4). 503이면 Alertmanager가 재전송해 복구 뒤 중복 적재된다. 재시도는 DLQ 하나로. 해제 전달(1-b)·episode 계산은 그대로다.
- **입력 검증**(A-5) — NaN·무한대 값, 빈 `node_id`·`gpu_id` 거부. 대상 Pod 필드(작업 3)는 유지.
- **Alertmanager 시각**(A-6) — 소수부 9자리 정규화, firing의 `endsAt`(Prometheus는 ValidUntil을 넣는다)은 무시. 서버 Python 3.12와 실제 데이터에서는 증상이 없었고 예방 차원이다.
- **알림 채널**(A-7) — `integration/notifier.py`(웹훅·SMTP). 예전에는 채널이 없는데 결과가 "sent"였다. 채널이 없으면 "logged only"로 정직하게 적는다. 기본은 비활성.
- 들이지 않은 것: 팀원 config의 K8s 토큰 기본값(E-1), RCA 쿨다운(E-3, 에피소드 방식 유지), 계약 4필드(2-g4).

## 검증 기록 (data-node-01)

- `python3 -m unittest discover -s tests -v` 36개 전체 통과 (메트릭 파싱, Alertmanager 검증, RCA 3규칙 + 쿨다운, HEAL 결정/실행, E2E 스모크)
- 과열 메트릭(86°C) 주입 → RCA critical 탐지 → `anomaly_events` 적재 → 자원 관리 모듈 전달(202) → ALERT_NOTIFY → 검증 통과. 전 구간 로그 확인
- OOMKilled 웹훅 → `RULE-POD-OOM` 분류 → 적재 → 전달 → 자원 관리 모듈에서 POD_RESTART 정책 생성(target_pod 포함)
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

# 설정 변경: /etc/default/aae-adr 에 KEY=value 넣고 서비스 재시작
# 포워더는 /etc/default/aae-forwarder-<node>
```

`data/` 아래 failed-*.jsonl은 런타임 상태. 로컬에서 테스트 돌리면 생기니 서버로 동기화하기 전에 지울 것.
