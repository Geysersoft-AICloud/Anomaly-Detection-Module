import json
import logging
import os
import threading

from src import config

logger = logging.getLogger(__name__)

STATUSES = ("implemented", "partial", "planned", "data", "blocked")
BASIS_GROUP = "manual"


def _imp(status: str, rule_ids: list[str] | None = None, components: list[str] | None = None,
         source_paths: list[str] | None = None, note: str = "") -> dict:
    assert status in STATUSES, status
    return {
        "status": status,
        "rule_ids": list(rule_ids or []),
        "components": list(components or []),
        "source_paths": list(source_paths or []),
        "note": note,
    }


IMPLEMENTATION: dict[str, dict] = {
    '#1': _imp('implemented', ['RULE-GPU-XID-FATAL', 'RULE-GPU-ROW-REMAP', 'ALERT-GPU-XID-CRITICAL'], ['C4', 'AM'], ['metric', 'event', 'log'],
            'DCGM XID_ERRORS 필드가 노출되면 metric 경로, 아니면 커널 로그 NVRM Xid(C2 shipper). 등급표 src/rca/xid.py | [AAE] Xid는 커널 로그 경로(Phase 4-2) · row remap은 T4가 내보내지 않음 · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#2': _imp('implemented', ['RULE-GPU-DRIVER-RECOVERY'], ['C4'], ['log', 'metric'],
            '커널 로그 Xid 154(GPU recovery action changed … to 0xN)의 새 상태를 gpu_recovery_action으로 — 1·2면 즉시 발화(for 0s), 0(재적재·상태 0) 300초면 해제. dcgm_gpu_recovery_action은 DCGM이 내보내지 않아 같은 값을 싣는 커널 로그로 판정 | [AAE] D11(10-13) · 블랙아웃(RULE-GPU-METRIC-BLACKOUT)은 보조'),
    '#3': _imp('implemented', ['RULE-GPU-VRAM-OOM-RISK', 'RULE-GPU-MEM-LEAK', 'ALERT-GPU-VRAM-OOM-RISK'], ['C4', 'AM'], ['metric', 'event'],
            'FB_USED/(FB_USED+FB_FREE) 파생 gpu_memory_used_pct. 임박(95% 연속 4)과 누수(90% 위 증가) 분리'),
    '#4': _imp('implemented', ['RULE-GPU-XID-WARNING', 'RULE-GPU-ROW-REMAP', 'RULE-HW-EVENT', 'ALERT-GPU-XID-WARNING'], ['C4', 'C1', 'AM'], ['metric', 'event', 'log'],
            '경고 Xid + remapped rows. EDAC·BMC SEL은 이노그리드 PrometheusRule alert 이름으로 분류 | [AAE] Xid는 커널 로그 경로(Phase 4-2) · row remap은 T4가 내보내지 않음 · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#5': _imp('implemented', ['RULE-GPU-PCIE-REPLAY', 'ALERT-GPU-PCIE-REPLAY'], ['C4', 'AM'], ['metric', 'event'],
            'PCIE_REPLAY_COUNTER 윈도우 증가량'),
    '#6': _imp('implemented', ['RULE-GPU-THROTTLE', 'RULE-GPU-TEMP-HIGH'], ['C4', 'B9'], ['metric'],
            'B.9 CSV 플래그(sw/hw_thermal·power_brake, 완전 정의) 또는 DCGM 온도+SM_CLOCK 하락(보조 수식) | [AAE] 판정 대체(정의문서 대비 보완 이력 A) · B.9 CSV 포워더는 유닛 없음(Control Plane 경유 배치 협의 필요)'),
    '#7': _imp('implemented', ['RULE-GPU-POWER-SENSOR', 'ALERT-GPU-POWER-SENSOR'], ['C4', 'AM'], ['metric', 'event'],
            '사용 중인데 POWER_USAGE 0 또는 불가능한 값 연속 | [AAE] 판정은 정의문서대로 수집값 -1, for 5m(2-f-1)'),
    '#8': _imp('partial', ['RULE-GPU-STALL', 'RULE-RES-GPU-SCALEIN', 'RULE-RES-GPU-REBALANCE', 'ALERT-GPU-LOW-UTIL'], ['C4', 'RM-DPE', 'AM'], ['metric', 'api', 'event'],
            'AI 항목이지만 규칙 baseline으로 운용. 구동 여부는 자원 관리 모듈 Pod 조회로 대체 (kube_pod_status_phase 불필요) | [AAE] 정의문서 판정은 AI 모델(2차년도) — 규칙·alert 대체 경로만'),
    '#9': _imp('partial', ['ALERT-GPU-MEMCOPY-HIGH'], ['PIPE', 'AM'], ['metric', 'event'],
            'MEM_COPY_UTIL 을 gpu_mem_copy_utilization 으로 적재. PROF_* 는 MIG·DCP 제약으로 미노출 | [AAE] 정의문서 판정은 AI 모델(2차년도) — 규칙·alert 대체 경로만'),
    '#10': _imp('partial', ['RULE-HOST-OOM'], ['C1'], ['event'],
            'HostMemoryUnderMemoryPressure: rate(node_vmstat_pgmajfault[5m]) > 1000, for 2m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#11': _imp('partial', ['RULE-HOST-CPU-HIGH'], ['C1'], ['event'],
            'HostHighCPULoad: CPU 사용률(1 − 코어 평균 idle) > 80%, for 5m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#12': _imp('partial', ['RULE-HOST-CPU-HIGH'], ['C1'], ['event'],
            'HostCPUStealNoisyNeighbor: 코어 평균 steal > 10%, for 5m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#13': _imp('partial', ['RULE-HOST-CPU-HIGH'], ['C1'], ['event'],
            'HostCPULoadSaturation: node_load1 / 코어 수 > 2, for 5m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#14': _imp('partial', ['RULE-HOST-OOM'], ['C1'], ['event'],
            'HostOutOfMemory: MemAvailable / MemTotal < 10%, for 2m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#15': _imp('partial', ['RULE-HOST-CPU-HIGH'], ['C1'], ['event'],
            'HostCPUHighIowait: [완화] iowait > 지난 30분 μ+3σ 그리고 IOPS 증가 없음, for 2m(문서 조건 7일 기준선·5m) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#16': _imp('partial', ['RULE-HOST-UNDERUTILIZED'], ['C1'], ['event'],
            'HostCPUIsUnderutilized: [완화] 10분 평균 CPU 사용률 < 20%가 10분(문서 조건 하루 평균·7일, D11) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#17': _imp('partial', ['RULE-HOST-UNDERUTILIZED'], ['C1'], ['event'],
            'HostMemoryIsUnderutilized: [완화] 10분 p99 실사용(Total − Available) < 용량 20%가 10분(문서 조건 하루 p99·7일, D11) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#18': _imp('partial', ['RULE-HOST-DISK-FULL'], ['C1'], ['event'],
            'HostOutOfDiskSpace: 여유 공간 < 10%(쓰기 가능, fuse·tmpfs·cifs·nfs 제외), for 2m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#19': _imp('partial', ['RULE-HOST-DISK-FULL'], ['C1'], ['event'],
            'HostOutOfInodes: 잔여 아이노드 < 10%(쓰기 가능, 전체 > 0), for 2m(문서 판정식 그대로) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#20': _imp('partial', ['RULE-NET-BOND-DEGRADED'], ['C1'], ['event'],
            'HostNetworkBondDegraded: node_bonding_slaves − node_bonding_active > 0, for 1m(문서 판정식 그대로) · EC2(ENI 1개)는 본딩이 없어 실제로는 시계열이 생기지 않음 | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#21': _imp('partial', ['RULE-HOST-DISK-IO'], ['C1'], ['event'],
            'HostDiskIOSaturation: rate(node_disk_io_time_weighted_seconds_total[5m]) > 10, for 3m(문서 판정식 그대로, D11) | [AAE] H-1(10-16) · Prometheus 규칙(deploy/prometheus/aae-doc-rules-host.yml)을 데이터 노드에 둠 · node_exporter 미수집이라 대시보드가 Remote Write로 넣은 주입 값만 판정(수집을 열면 같은 규칙이 실제 값을 판정)'),
    '#22': _imp('partial', ['RULE-HOST-DISK-FULL'], ['C1'], ['event'],
            'HostDiskMayFillIn24Hours: [완화] 지난 10분 직선 추세로 24시간 뒤 여유 공간 ≤ 0(문서 조건 7일 추세) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#23': _imp('partial', ['RULE-HOST-DISK-FULL'], ['C1'], ['event'],
            'HostInodesMayFillIn24Hours: [완화] 지난 10분 기울기 < 0 그리고 24시간 뒤 잔여 ≤ 0, for 5m(문서 조건 1시간·for 1h) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#24': _imp('partial', ['RULE-HOST-DISK-IO'], ['C1'], ['event'],
            'HostUnusualDiskIO: [완화] 평균 입출력 지연 > 지난 30분 μ+3σ, for 2m(문서 조건 7일 기준선·5m, D11) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#25': _imp('partial', ['RULE-NET-ERRORS'], ['C1'], ['event'],
            'HostUnusualNetworkThroughputIn: [완화] 수신 바이트율과 드롭+에러율이 함께 지난 30분 μ+3σ 초과, for 2m(문서 조건 수신 점유율 > 80%·7일·3m — EC2 ENA는 링크 속도를 내지 않음) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#26': _imp('partial', ['RULE-NET-ERRORS'], ['C1'], ['event'],
            'HostUnusualNetworkThroughputOut: [완화] 송신 바이트율과 드롭+에러율이 함께 지난 30분 μ+3σ 초과, for 2m(문서 조건 송신 점유율 > 80%·7일·3m — EC2 ENA는 링크 속도를 내지 않음) | [AAE] H-1(10-16) · 완화 조건 규칙(deploy/prometheus/aae-doc-rules-host-ai-relaxed.yml, 문서 조건은 doc-conditions/로 바꿔 끼움)을 데이터 노드에 둠 · node_exporter 미수집이라 주입 값만 판정 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 H-1)'),
    '#27': _imp('implemented', ['RULE-NODE-NOT-READY', 'RULE-RES-NODE-NOTREADY', 'RULE-K8S-NODE-NOTREADY'], ['C1', 'RM-DPE', 'RM-C3'], ['api', 'event'],
            'K8s API node.conditions[Ready] 60s 폴링 + NodeNotReady Event + 자원 관리 모듈 폴링 규칙 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-NOTREADY'),
    '#28': _imp('implemented', ['RULE-K8S-NODE-NETWORK-UNAVAILABLE'], ['RM-C3'], ['api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-NETWORK-UNAVAILABLE'),
    '#29': _imp('implemented', ['RULE-KUBELET-DOWN', 'RULE-K8S-KUBELET-DOWN'], ['C1', 'RM-C3'], ['event', 'api'],
            'Ready=Unknown 또는 lastHeartbeatTime 경과 + KubeletDown alert | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-KUBELET-DOWN · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#30': _imp('implemented', ['RULE-K8S-KUBELET-DOWN'], ['RM-C3'], ['api'],
            '인스턴스(노드)별로 같은 규칙 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-KUBELET-DOWN · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#31': _imp('implemented', ['RULE-NODE-PRESSURE', 'RULE-K8S-NODE-MEMORY-PRESSURE'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-MEMORY-PRESSURE'),
    '#32': _imp('implemented', ['RULE-NODE-PRESSURE', 'RULE-K8S-NODE-DISK-PRESSURE'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-DISK-PRESSURE'),
    '#33': _imp('implemented', ['RULE-K8S-NODE-READY-FLAPPING'], ['RM-C3'], ['api'],
            'Ready 전이 횟수/창 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-READY-FLAPPING'),
    '#34': _imp('implemented', ['RULE-K8S-NODE-POD-CAPACITY'], ['RM-C3'], ['api'],
            'allocatable.pods 대비 Running Pod 수 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-NODE-POD-CAPACITY'),
    '#35': _imp('partial', ['RULE-KUBELET-CERT-RENEWAL'], ['C1'], ['event'],
            'KubeletClientCertificateRenewalErrors: increase(…client_expiration_renew_errors[5m]) > 0, for 15m(문서 판정식 그대로) | [AAE] D11(10-13) · node_exporter·kubelet·cAdvisor 미수집이라 Prometheus 규칙 파일(deploy/prometheus/aae-doc-rules-d11.yml)만 두고 alert 이름을 분류'),
    '#36': _imp('partial', ['RULE-KUBELET-CERT-RENEWAL'], ['C1'], ['event'],
            'KubeletServerCertificateRenewalErrors: increase(kubelet_server_expiration_renew_errors[5m]) > 0, for 15m(문서 판정식 그대로) | [AAE] D11(10-13) · node_exporter·kubelet·cAdvisor 미수집이라 Prometheus 규칙 파일(deploy/prometheus/aae-doc-rules-d11.yml)만 두고 alert 이름을 분류'),
    '#37': _imp('implemented', ['RULE-POD-EVICTED', 'RULE-K8S-POD-EVICTED'], ['C1', 'RM-C3'], ['event', 'api'],
            'Evicted Event | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-POD-EVICTED · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#38': _imp('partial', ['RULE-KUBELET-PLEG-SLOW'], ['C1'], ['event'],
            'KubeletPlegDurationHigh: PLEG relist p99 ≥ 10초, for 5m | [AAE] D11(10-13) · node_exporter·kubelet·cAdvisor 미수집이라 Prometheus 규칙 파일(deploy/prometheus/aae-doc-rules-d11.yml)만 두고 alert 이름을 분류 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 D11)'),
    '#39': _imp('partial', ['RULE-K8S-POD-START-SLOW'], ['RM-C3'], ['api'],
            '자원 관리 모듈 K8s 상태 수집기: 스케줄된 뒤 시작하지 못한 Pod의 경과 시간 > 클러스터 시작 시간 μ+3σ(표본 10 미만이면 기본값), for 15m | [AAE] D11(10-13) · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 D11)'),
    '#40': _imp('implemented', ['RULE-POD-NOT-HEALTHY', 'RULE-K8S-POD-NOT-HEALTHY'], ['C1', 'RM-C3'], ['event', 'api'],
            'Unhealthy/Failed Event + Pending/Unknown/Failed phase 지속(폴링 3회) | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-POD-NOT-HEALTHY'),
    '#41': _imp('implemented', ['RULE-K8S-STATEFULSET-DOWN'], ['RM-C3'], ['api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-STATEFULSET-DOWN'),
    '#42': _imp('implemented', ['RULE-POD-OOM', 'RULE-K8S-POD-OOM'], ['C1', 'RM-C3'], ['event', 'api'],
            'OOMKilled Event/alert. container_oom_events_total 은 cAdvisor 수신 후 교차검증 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-POD-OOM · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#43': _imp('implemented', ['RULE-POD-CRASHLOOP', 'RULE-K8S-POD-CRASHLOOP'], ['C1', 'RM-C3'], ['event', 'api'],
            'BackOff Event / KubePodCrashLooping alert | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-POD-CRASHLOOP · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#44': _imp('implemented', ['RULE-REPLICAS-MISMATCH', 'RULE-K8S-REPLICAS-MISMATCH'], ['C1', 'RM-C3'], ['event', 'api'],
            'ReplicaSet | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-REPLICAS-MISMATCH'),
    '#45': _imp('implemented', ['RULE-REPLICAS-MISMATCH', 'RULE-K8S-REPLICAS-MISMATCH'], ['C1', 'RM-C3'], ['event', 'api'],
            'Deployment | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-REPLICAS-MISMATCH'),
    '#46': _imp('implemented', ['RULE-REPLICAS-MISMATCH', 'RULE-K8S-REPLICAS-MISMATCH'], ['C1', 'RM-C3'], ['event', 'api'],
            'StatefulSet | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-REPLICAS-MISMATCH'),
    '#47': _imp('implemented', ['RULE-GENERATION-MISMATCH', 'RULE-K8S-GENERATION-MISMATCH'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-GENERATION-MISMATCH'),
    '#48': _imp('implemented', ['RULE-GENERATION-MISMATCH', 'RULE-K8S-GENERATION-MISMATCH'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-GENERATION-MISMATCH'),
    '#49': _imp('implemented', ['RULE-DAEMONSET-MISSCHEDULED', 'RULE-K8S-DAEMONSET-MISSCHEDULED'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-DAEMONSET-MISSCHEDULED'),
    '#50': _imp('implemented', ['RULE-ROLLOUT-STUCK', 'RULE-K8S-ROLLOUT-STUCK'], ['C1', 'RM-C3'], ['event', 'api'],
            'STS currentRevision≠updateRevision 지속 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-ROLLOUT-STUCK'),
    '#51': _imp('implemented', ['RULE-ROLLOUT-STUCK', 'RULE-K8S-ROLLOUT-STUCK'], ['C1', 'RM-C3'], ['event', 'api'],
            'DS numberReady<desired 지속 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-ROLLOUT-STUCK'),
    '#52': _imp('implemented', ['RULE-JOB-FAILED', 'RULE-K8S-CRONJOB-FAILING'], ['C1', 'RM-C3'], ['event', 'api'],
            '최근 자식 Job 실패 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-CRONJOB-FAILING'),
    '#53': _imp('implemented', ['RULE-JOB-FAILED', 'RULE-K8S-JOB-FAILED'], ['C1', 'RM-C3'], ['event', 'api'],
            'Volcano Job metric은 Prometheus 연동 후 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-JOB-FAILED'),
    '#54': _imp('implemented', ['RULE-JOB-NOT-STARTING', 'RULE-K8S-JOB-NOT-STARTING'], ['C1', 'RM-C3'], ['event', 'api'],
            'FailedScheduling Event + active=0 지속 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-JOB-NOT-STARTING'),
    '#55': _imp('partial', ['RULE-JOB-SLOW-COMPLETION'], ['C1'], ['event'],
            'KubeJobNotCompleted alert 경로 (AI 항목) | [AAE] 정의문서 판정은 AI 모델(2차년도) — 규칙·alert 대체 경로만'),
    '#56': _imp('partial', ['RULE-K8S-CRONJOB-TOO-LONG'], ['RM-C3'], ['api'],
            '자원 관리 모듈 K8s 상태 수집기: 실행 중 Job 경과 > 그 CronJob 과거 실행 시간 μ+3σ(표본 10 이상, 엄격한 >), 즉시. 표본은 수집기가 쌓는다(K8s는 Job 3개만 남김) | [AAE] D11(10-13) · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 D11)'),
    '#57': _imp('implemented', ['RULE-PV-ERROR', 'RULE-K8S-PV-ERROR'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-PV-ERROR'),
    '#58': _imp('implemented', ['RULE-PVC-PENDING', 'RULE-K8S-PVC-PENDING'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-PVC-PENDING'),
    '#59': _imp('partial', ['RULE-VOLUME-FULL'], ['C1'], ['event'],
            'KubePersistentVolumeFillingUp alert 경로. kubelet_volume_stats 는 협의 2번, Ceph metric은 active 목록 확인 후 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    '#60': _imp('partial', ['RULE-VOLUME-FULL'], ['C1'], ['event'],
            'predict alert 경로 (AI 항목) | [AAE] 정의문서 판정은 AI 모델(2차년도) — 규칙·alert 대체 경로만'),
    '#61': _imp('implemented', ['RULE-QUOTA-EXCEEDED', 'RULE-K8S-QUOTA-EXCEEDED'], ['C1', 'RM-C3'], ['event', 'api'],
            "FailedCreate 'exceeded quota' Event + KubeQuotaExceeded alert | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-QUOTA-EXCEEDED"),
    '#62': _imp('implemented', ['RULE-HPA-SCALE-INABILITY', 'RULE-K8S-HPA-SCALE-INABILITY'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-HPA-SCALE-INABILITY'),
    '#63': _imp('implemented', ['RULE-K8S-HPA-METRICS-UNAVAILABLE'], ['RM-C3'], ['api'],
            'ScalingActive=False | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-HPA-METRICS-UNAVAILABLE'),
    '#64': _imp('implemented', ['RULE-K8S-QUOTA-OVERCOMMIT'], ['RM-C3'], ['api'],
            'Σ quota.hard[cpu] vs Σ node allocatable | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-QUOTA-OVERCOMMIT'),
    '#65': _imp('implemented', ['RULE-K8S-QUOTA-OVERCOMMIT'], ['RM-C3'], ['api'],
            'memory | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-QUOTA-OVERCOMMIT'),
    '#66': _imp('implemented', ['RULE-K8S-OVERCOMMIT'], ['RM-C3'], ['api'],
            'Σ pod.requests[cpu] vs Σ allocatable (ResourceSnapshot 수신 시 교차검증) | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-OVERCOMMIT'),
    '#67': _imp('implemented', ['RULE-K8S-OVERCOMMIT'], ['RM-C3'], ['api'],
            'memory | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-OVERCOMMIT'),
    '#68': _imp('implemented', ['RULE-QUOTA-FULL', 'RULE-K8S-QUOTA-FULL'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-QUOTA-FULL'),
    '#69': _imp('implemented', ['RULE-QUOTA-FULL', 'RULE-K8S-QUOTA-ALMOST-FULL'], ['C1', 'RM-C3'], ['event', 'api'],
            '[AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-QUOTA-ALMOST-FULL'),
    '#70': _imp('partial', ['RULE-CPU-THROTTLING'], ['C1'], ['event'],
            'CPUThrottlingHigh: CFS 스로틀링 비율(5분) > 25%, for 15m | [AAE] D11(10-13) · node_exporter·kubelet·cAdvisor 미수집이라 Prometheus 규칙 파일(deploy/prometheus/aae-doc-rules-d11.yml)만 두고 alert 이름을 분류 · 정의문서 판정은 AI 모델(2차년도) — 판정식의 규칙 부분만 옮김(정의문서 대비 보완 이력 D11)'),
    '#71': _imp('implemented', ['RULE-K8S-API-ABSENT'], ['C1', 'RM-C3'], ['event', 'api'],
            '자원 관리 모듈 k8s client 연속 실패 + KubeAPIDown alert | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-API-ABSENT · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#72': _imp('implemented', ['RULE-K8S-API-ABSENT'], ['RM-C3'], ['api'],
            '단일 endpoint 클러스터라 #71과 같은 규칙 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-API-ABSENT · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#73': _imp('implemented', ['RULE-K8S-API-ERRORS', 'RULE-K8S-API-CLIENT-ERRORS'], ['C1', 'RM-C3'], ['event', 'api'],
            '클라이언트 측 5xx 비율 + alert. 서버 측 apiserver_request_total 은 협의 3번 | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-API-CLIENT-ERRORS · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#74': _imp('implemented', ['RULE-K8S-API-CLIENT-ERRORS'], ['RM-C3'], ['api'],
            'AAE 자신의 호출 4xx/5xx 비율(404 제외) | [AAE] 자원 관리 모듈 K8s 상태 수집기(Phase 3) RULE-K8S-API-CLIENT-ERRORS · 판정 대체(정의문서 대비 보완 이력 A)'),
    '#75': _imp('partial', ['RULE-K8S-API-ERRORS'], ['C1'], ['event'],
            'KubeAPITerminatedRequests alert / apiserver 429 로그 패턴. metric은 협의 3번 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    '#76': _imp('partial', ['RULE-K8S-API-LATENCY'], ['C1'], ['event'],
            '클라이언트 측 latency p95는 /cluster/state 통계로만. 서버 측 분포는 협의 3번 | [AAE] 정의문서 판정은 AI 모델(2차년도) — 규칙·alert 대체 경로만'),
    'ANOM-RES-01': _imp('partial', ['RULE-HOST-CPU-HIGH'], ['C1'], ['event'],
            'node_exporter·cAdvisor PSI 직접 수신은 Prometheus 연동 후 | [AAE] C3 상태 수집기는 Phase 3(R-11) · alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-RES-02': _imp('partial', ['RULE-GPU-VRAM-OOM-RISK', 'RULE-GPU-MEM-LEAK', 'RULE-POD-OOM', 'RULE-POD-EVICTED', 'RULE-NODE-PRESSURE', 'RULE-HOST-OOM', 'ALERT-GPU-VRAM-OOM-RISK'], ['C4', 'C1', 'AM'], ['metric', 'event'],
            'GPU 단계(임박·누수)와 OOM 발생은 구현. 호스트·컨테이너 PSI 단계는 원천 후'),
    'ANOM-RES-03': _imp('partial', ['RULE-RES-GPU-SCALEOUT', 'ALERT-GPU-MEMCOPY-HIGH'], ['RM-DPE', 'AM'], ['api', 'event'],
            'util 포화는 자원 관리 모듈 SCALE_OUT. Volcano queue metric 후 경합/포화 분리'),
    'ANOM-RES-04': _imp('partial', ['RULE-GPU-STALL', 'RULE-RES-GPU-SCALEIN', 'RULE-RES-GPU-REBALANCE', 'ALERT-GPU-LOW-UTIL'], ['C4', 'RM-DPE', 'AM'], ['metric', 'api', 'event'],
            'Pod↔GPU 조인은 협의 7번(DCGM pod label)'),
    'ANOM-JOB-01': _imp('partial', ['RULE-POD-CRASHLOOP', 'RULE-JOB-FAILED'], ['C1'], ['event'],
            'Volcano retry metric은 Prometheus 연동 후 | [AAE] C3 상태 수집기는 Phase 3(R-11) · alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-QUEUE-01': _imp('partial', ['RULE-JOB-NOT-STARTING'], ['C1'], ['event'],
            '적체·지연 분포는 Volcano metric 후 | [AAE] C3 상태 수집기는 Phase 3(R-11) · alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-SVC-01': _imp('partial', ['RULE-POD-NOT-HEALTHY', 'RULE-REPLICAS-MISMATCH'], ['C1'], ['event'],
            'vLLM·OBI·Loki 다중 채널은 원천 후 | [AAE] C3 상태 수집기는 Phase 3(R-11) · alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-NET-01': _imp('partial', ['RULE-NET-ERRORS', 'RULE-NET-BOND-DEGRADED'], ['C1'], ['event'],
            '단일 신호 금지 원칙은 원천 확보 후 결합 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-DATA-01': _imp('planned', [], [], [],
            'vLLM·Ceph·OBI span 원천'),
    'ANOM-CODE-01': _imp('planned', [], [], [],
            'Loki 라인 비율. 1차년도는 키워드 사전 정의까지'),
    'ANOM-OBS-01': _imp('implemented', ['RULE-GPU-METRIC-BLACKOUT', 'RULE-K8S-API-ABSENT'], ['C4', 'C5'], ['metric', 'envelope'],
            'entity 존재 AND series 부재. envelope missing_reason 은 정책적 부재로 분리 | [AAE] C3 상태 수집기는 Phase 3(R-11) · envelope(C5)는 비활성(GPUORC_ENABLED)'),
    'ANOM-OBS-02': _imp('implemented', ['RULE-PIPE-INTEGRITY'], ['C4', 'C5'], ['metric', 'envelope'],
            '시각 역행·미래 시각·카운터 역행 + envelope DataQuality 플래그, 다수 entity 동시 발생만 발화 | [AAE] envelope(C5)는 비활성(GPUORC_ENABLED)'),
    'ANOM-RES-05': _imp('implemented', ['RULE-GPU-THROTTLE'], ['B9', 'C4'], ['metric'],
            'B.9 CSV 수신기 scripts/run_b9_csv_forwarder.py | [AAE] B.9 CSV 포워더는 유닛 없음(Control Plane 경유 배치 협의 필요)'),
    'ANOM-RES-06': _imp('partial', ['RULE-GPU-ROW-REMAP', 'RULE-GPU-XID-FATAL', 'RULE-GPU-XID-WARNING', 'RULE-HW-EVENT', 'ALERT-GPU-XID-CRITICAL', 'ALERT-GPU-XID-WARNING'], ['C4', 'C1', 'AM'], ['metric', 'event'],
            'DCGM 부분 구현. node_edac·rasdaemon·IPMI는 이노그리드 PrometheusRule alert 이름으로 분류 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음) · 규칙은 있으나 T4 exporter가 Xid·row remap을 내보내지 않음'),
    'ANOM-RES-07': _imp('partial', ['RULE-GPU-POWER-SENSOR', 'ALERT-GPU-POWER-SENSOR'], ['C4', 'AM'], ['metric', 'event'],
            'Kepler·IPMI 전력은 Prometheus 연동 후'),
    'ANOM-RES-08': _imp('partial', ['RULE-GPU-PCIE-REPLAY', 'ALERT-GPU-PCIE-REPLAY'], ['C4', 'AM'], ['metric', 'event'],
            'NVLink(TopologyGraph)·IB는 C5·Prometheus 후'),
    'ANOM-SVC-02': _imp('planned', [], [], [],
            'vLLM metric'),
    'ANOM-QUEUE-02': _imp('planned', [], [], [],
            'Volcano queue share/preemption metric'),
    'ANOM-DATA-02': _imp('partial', ['RULE-PV-ERROR', 'RULE-PVC-PENDING', 'RULE-VOLUME-FULL'], ['C1'], ['event'],
            'Ceph health metric은 active 목록 확인 후 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-OBS-03': _imp('partial', ['RULE-COLLECTOR-DOWN'], ['C1'], ['event'],
            'LocalIPMICollectionFailed 등 alert 이름 분류 | [AAE] alert 분류만(운영 Prometheus에 해당 규칙 없음)'),
    'ANOM-JOB-02': _imp('planned', [], [], [],
            'Pod ready − start_time 분포'),
    'ANOM-OBS-04': _imp('planned', [], [], [],
            'OBI coverage 집계 수신'),
}

_cache_lock = threading.Lock()
_cache: dict = {"path": None, "mtime": None, "data": None}


def load_catalog(path: str | None = None, force: bool = False) -> dict:
    target = path or config.RULE_CATALOG_PATH
    with _cache_lock:
        try:
            mtime = os.path.getmtime(target)
        except OSError:
            return {"schema_version": "aae.anomaly-catalog.v1", "items": [], "error": f"catalog file not found: {target}"}
        if not force and _cache["path"] == target and _cache["mtime"] == mtime and _cache["data"] is not None:
            return _cache["data"]
        try:
            with open(target, encoding="utf-8") as fp:
                data = json.load(fp)
        except (OSError, ValueError) as exc:
            logger.error("catalog_load_failed path=%s err=%s", target, exc)
            return {"schema_version": "aae.anomaly-catalog.v1", "items": [], "error": str(exc)}
        _cache.update(path=target, mtime=mtime, data=data)
        return data


def coverage_summary(catalog: dict | None = None) -> dict:
    catalog = catalog if catalog is not None else load_catalog()
    items = catalog.get("items", [])
    by_status = {s: 0 for s in STATUSES}
    by_group: dict[str, dict[str, int]] = {}
    by_category: dict[str, dict[str, int]] = {}
    for item in items:
        status = (item.get("implementation") or {}).get("status", "planned")
        by_status[status] = by_status.get(status, 0) + 1
        group = item.get("group", "manual")
        by_group.setdefault(group, {s: 0 for s in STATUSES})
        by_group[group][status] = by_group[group].get(status, 0) + 1
        category = item.get("category") or group
        by_category.setdefault(category, {s: 0 for s in STATUSES})
        by_category[category][status] = by_category[category].get(status, 0) + 1
    basis = by_group.get(BASIS_GROUP, {s: 0 for s in STATUSES})
    return {
        "basis": f"정의문서 {sum(basis.values())}개(group {BASIS_GROUP})",
        "total": sum(basis.values()),
        "by_status": basis,
        "all": {"total": len(items), "by_status": by_status},
        "by_group": by_group,
        "by_category": by_category,
        "error": catalog.get("error"),
    }


def items_for_rule(rule_id: str, catalog: dict | None = None) -> list[dict]:
    catalog = catalog if catalog is not None else load_catalog()
    return [
        item for item in catalog.get("items", [])
        if rule_id in (item.get("implementation") or {}).get("rule_ids", [])
    ]


def rule_ids(catalog: dict | None = None) -> set[str]:
    catalog = catalog if catalog is not None else load_catalog()
    out: set[str] = set()
    for item in catalog.get("items", []):
        out.update((item.get("implementation") or {}).get("rule_ids", []))
    return out
