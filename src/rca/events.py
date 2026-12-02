import re
from dataclasses import dataclass

from src.models import AnomalyEventRecord, AnomalyType, Severity


@dataclass(frozen=True)
class EventClass:
    anomaly_type: AnomalyType
    severity: Severity | None
    taxonomy: str
    manual_items: tuple[str, ...]
    description: str


REASON_MAP: dict[str, EventClass] = {
    "backoff": EventClass(AnomalyType.POD_CRASHLOOP, Severity.WARNING, "ANOM-JOB-01", ("#43",),
                          "컨테이너가 반복 재시작(CrashLoopBackOff)되고 있습니다."),
    "crashloopbackoff": EventClass(AnomalyType.POD_CRASHLOOP, Severity.WARNING, "ANOM-JOB-01", ("#43",),
                                   "컨테이너가 반복 재시작(CrashLoopBackOff)되고 있습니다."),
    "unhealthy": EventClass(AnomalyType.POD_NOT_HEALTHY, Severity.WARNING, "ANOM-SVC-01", ("#40",),
                            "Pod 프로브(liveness/readiness)가 실패하고 있습니다."),
    "failed": EventClass(AnomalyType.POD_NOT_HEALTHY, Severity.WARNING, "ANOM-JOB-01", ("#40",),
                         "컨테이너 기동 또는 이미지 pull이 실패했습니다."),
    "evicted": EventClass(AnomalyType.POD_EVICTED, Severity.INFO, "ANOM-RES-02", ("#37",),
                          "노드 압박(MemoryPressure/DiskPressure)으로 Pod가 evict 되었습니다."),
    "failedscheduling": EventClass(AnomalyType.JOB_NOT_STARTING, Severity.WARNING, "ANOM-QUEUE-01", ("#54",),
                                   "Pod를 스케줄할 노드가 없습니다. 자원 부족 또는 스케줄 제약 충돌입니다."),
    "failedmount": EventClass(AnomalyType.PV_ERROR, Severity.CRITICAL, "ANOM-DATA-02", ("#57",),
                              "볼륨 마운트가 실패했습니다."),
    "failedattachvolume": EventClass(AnomalyType.PV_ERROR, Severity.CRITICAL, "ANOM-DATA-02", ("#57",),
                                     "볼륨 attach가 실패했습니다."),
    "volumefailed": EventClass(AnomalyType.PV_ERROR, Severity.CRITICAL, "ANOM-DATA-02", ("#57",),
                               "PersistentVolume 오류가 발생했습니다."),
    "provisioningfailed": EventClass(AnomalyType.PVC_PENDING, Severity.WARNING, "ANOM-DATA-02", ("#58",),
                                     "PersistentVolumeClaim 프로비저닝이 실패해 Pending 상태입니다."),
    "progressdeadlineexceeded": EventClass(AnomalyType.ROLLOUT_STUCK, Severity.WARNING, "ANOM-JOB-01", ("#50", "#51"),
                                           "롤아웃이 progressDeadline 안에 끝나지 않았습니다."),
    "backofflimitexceeded": EventClass(AnomalyType.JOB_FAILED, Severity.WARNING, "ANOM-JOB-01", ("#52", "#53"),
                                       "Job이 backoffLimit을 넘겨 실패했습니다."),
    "nodenotready": EventClass(AnomalyType.NODE_NOT_READY, Severity.CRITICAL, "ANOM-OBS-01", ("#27",),
                               "노드가 NotReady 상태입니다."),
    "nodehasmemorypressure": EventClass(AnomalyType.NODE_PRESSURE, Severity.CRITICAL, "ANOM-RES-02", ("#31",),
                                        "노드가 MemoryPressure 상태입니다."),
    "nodehasdiskpressure": EventClass(AnomalyType.NODE_PRESSURE, Severity.CRITICAL, "ANOM-RES-02", ("#32",),
                                      "노드가 DiskPressure 상태입니다."),
    "nodehaspidpressure": EventClass(AnomalyType.NODE_PRESSURE, Severity.WARNING, "ANOM-RES-01", ("#31",),
                                     "노드가 PIDPressure 상태입니다."),
}

_QUOTA_EXCEEDED = EventClass(AnomalyType.QUOTA_EXCEEDED, Severity.WARNING, "ANOM-RES-01", ("#61",),
                             "ResourceQuota 초과로 리소스 생성이 거부되었습니다.")

ALERTNAME_PATTERNS: list[tuple[re.Pattern, EventClass]] = [
    (re.compile(r"^KubePodCrashLooping"), REASON_MAP["backoff"]),
    (re.compile(r"^(KubePodNotReady|KubeContainerWaiting)"), EventClass(
        AnomalyType.POD_NOT_HEALTHY, None, "ANOM-SVC-01", ("#40",), "Pod가 Ready가 아닌 상태로 지속됩니다.")),
    (re.compile(r"^(KubeNodeNotReady|KubeNodeUnreachable)"), REASON_MAP["nodenotready"]),
    (re.compile(r"^KubeletDown"), EventClass(
        AnomalyType.KUBELET_DOWN, Severity.CRITICAL, "ANOM-OBS-01", ("#29", "#30"), "kubelet이 응답하지 않습니다.")),
    (re.compile(r"^(KubeNodeMemoryPressure|NodeMemoryPressure)"), REASON_MAP["nodehasmemorypressure"]),
    (re.compile(r"^(KubeNodeDiskPressure|NodeDiskPressure)"), REASON_MAP["nodehasdiskpressure"]),
    (re.compile(r"^KubePersistentVolumeErrors"), REASON_MAP["volumefailed"]),
    (re.compile(r"^KubePersistentVolume(FillingUp|InodesFillingUp)"), EventClass(
        AnomalyType.VOLUME_FULL, None, "ANOM-DATA-02", ("#59", "#60"), "PersistentVolume 여유 공간이 부족해지고 있습니다.")),
    (re.compile(r"^KubePersistentVolumeClaimPending"), REASON_MAP["provisioningfailed"]),
    (re.compile(r"^KubeQuotaExceeded"), _QUOTA_EXCEEDED),
    (re.compile(r"^KubeQuota(FullyUsed|AlmostFull)"), EventClass(
        AnomalyType.QUOTA_FULL, Severity.INFO, "ANOM-RES-01", ("#68", "#69"), "ResourceQuota 사용량이 한도에 근접/도달했습니다.")),
    (re.compile(r"^Kube(Deployment|StatefulSet|ReplicaSet)ReplicasMismatch"), EventClass(
        AnomalyType.REPLICAS_MISMATCH, Severity.WARNING, "ANOM-SVC-01", ("#44", "#45", "#46"),
        "워크로드의 준비된 replica 수가 spec과 다릅니다.")),
    (re.compile(r"^Kube(Deployment|StatefulSet)GenerationMismatch"), EventClass(
        AnomalyType.GENERATION_MISMATCH, Severity.CRITICAL, "ANOM-SVC-01", ("#47", "#48"),
        "워크로드 generation과 observedGeneration이 다릅니다. 컨트롤러가 변경을 반영하지 못하고 있습니다.")),
    (re.compile(r"^KubeDaemonSetMisScheduled"), EventClass(
        AnomalyType.DAEMONSET_MISSCHEDULED, Severity.CRITICAL, "ANOM-SVC-01", ("#49",), "DaemonSet Pod가 잘못 스케줄되었습니다.")),
    (re.compile(r"^(KubeDaemonSetRolloutStuck|KubeStatefulSetUpdateNotRolledOut|KubeDaemonSet(NotScheduled|Misscheduled))"),
     REASON_MAP["progressdeadlineexceeded"]),
    (re.compile(r"^KubeJobFailed"), REASON_MAP["backofflimitexceeded"]),
    (re.compile(r"^KubeJobNotCompleted"), EventClass(
        AnomalyType.JOB_SLOW, Severity.WARNING, "ANOM-JOB-01", ("#55",), "Job이 예상 시간 안에 끝나지 않았습니다.")),
    (re.compile(r"^KubeHpaMaxedOut"), EventClass(
        AnomalyType.HPA_SCALE_INABILITY, Severity.WARNING, "ANOM-RES-01", ("#62",), "HPA가 maxReplicas에 도달해 더 확장할 수 없습니다.")),
    (re.compile(r"^KubeAPIDown"), EventClass(
        AnomalyType.K8S_API_ABSENT, Severity.CRITICAL, "ANOM-OBS-01", ("#71", "#72"), "kube-apiserver가 응답하지 않습니다.")),
    (re.compile(r"^KubeAPI(ErrorBudgetBurn|ErrorsHigh|TerminatedRequests)"), EventClass(
        AnomalyType.K8S_API_ERRORS, Severity.CRITICAL, "ANOM-SVC-01", ("#73", "#75"), "kube-apiserver 오류 응답 비율이 높습니다.")),
    (re.compile(r"^KubeAPILatencyHigh"), EventClass(
        AnomalyType.K8S_API_LATENCY, Severity.WARNING, "ANOM-DATA-01", ("#76",), "kube-apiserver 요청 지연이 높습니다.")),
    (re.compile(r"^(NodeFilesystemAlmostOutOf(Space|Files)|NodeFilesystem(Space|Files)FillingUp|HostOutOf(DiskSpace|Inodes)|HostDiskWillFillIn24Hours)"),
     EventClass(AnomalyType.HOST_DISK_FULL, None, "ANOM-RES-02", ("#18", "#19", "#22", "#23"),
                "호스트 파일시스템 여유 공간(또는 inode)이 부족합니다.")),
    (re.compile(r"^(HostOutOfMemory|HostMemoryUnderMemoryPressure|NodeMemoryHighUtilization|NodeMemoryMajorPagesFaults)"),
     EventClass(AnomalyType.HOST_OOM, None, "ANOM-RES-02", ("#10", "#14"), "호스트 메모리가 부족합니다.")),
    (re.compile(r"^(HostHighCpuLoad|HostCpuHighIowait|HostCpuStealNoisyNeighbor|NodeCPUHighUsage|NodeSystemSaturation)"),
     EventClass(AnomalyType.HOST_CPU_HIGH, None, "ANOM-RES-01", ("#11", "#12", "#13", "#15"), "호스트 CPU 부하가 높습니다.")),
    (re.compile(r"^(NodeNetwork(Receive|Transmit)Errs|HostNetwork(Receive|Transmit)Errors|HostNetworkInterfaceSaturated)"),
     EventClass(AnomalyType.NET_ERRORS, None, "ANOM-NET-01", ("#25", "#26"), "호스트 네트워크 인터페이스 오류·드롭이 증가합니다.")),
    (re.compile(r"^(HostNetworkBondDegraded|NodeBondingDegraded)"), EventClass(
        AnomalyType.NET_BOND_DEGRADED, Severity.WARNING, "ANOM-NET-01", ("#20",), "네트워크 bonding 인터페이스의 slave가 빠졌습니다.")),
    (re.compile(r"^(NodeEDAC(Correctable|Uncorrectable)ErrorsIncreasing|NodeHardwareCorruptedMemory|RasdaemonHardwareEventDetected|HostEdac(Correctable|Uncorrectable)ErrorsDetected)"),
     EventClass(AnomalyType.HW_EVENT, None, "ANOM-RES-06", ("#4",), "호스트 메모리·PCIe·MCE 하드웨어 이벤트가 발생했습니다.")),
    (re.compile(r"^(LocalIPMICollectionFailed|HardwareJournalCollectorUnavailable|RasdaemonExportFailed)"),
     EventClass(AnomalyType.COLLECTOR_DOWN, Severity.WARNING, "ANOM-OBS-03", (), "하드웨어 수집기(IPMI/rasdaemon/journal)가 동작하지 않습니다.")),
]


_TAXONOMY = {c.anomaly_type: c.taxonomy for c in list(REASON_MAP.values()) + [c for _, c in ALERTNAME_PATTERNS]}


def _doc(anomaly_type: AnomalyType, severity: Severity, item: str, description: str) -> EventClass:
    return EventClass(anomaly_type, severity, _TAXONOMY[anomaly_type], (item,), description)


_W, _C, _I = Severity.WARNING, Severity.CRITICAL, Severity.INFO
DOC_ALERTNAMES: dict[str, EventClass] = {
    "HostMemoryUnderMemoryPressure": _doc(AnomalyType.HOST_OOM, _W, "#10", "호스트 메모리 압박으로 Major Page Fault가 급증합니다."),
    "HostHighCPULoad": _doc(AnomalyType.HOST_CPU_HIGH, _W, "#11", "호스트 CPU 사용률이 높습니다."),
    "HostCPUStealNoisyNeighbor": _doc(AnomalyType.HOST_CPU_HIGH, _W, "#12", "호스트 CPU steal이 높습니다(이웃 VM 경합)."),
    "HostCPULoadSaturation": _doc(AnomalyType.HOST_CPU_HIGH, _W, "#13", "호스트 CPU 부하가 포화 상태입니다."),
    "HostOutOfMemory": _doc(AnomalyType.HOST_OOM, _W, "#14", "호스트 가용 메모리가 10% 미만입니다(OOM 임박)."),
    "HostCPUHighIowait": _doc(AnomalyType.HOST_CPU_HIGH, _W, "#15", "호스트 CPU I/O 대기가 높습니다."),
    "HostOutOfDiskSpace": _doc(AnomalyType.HOST_DISK_FULL, _C, "#18", "호스트 디스크 여유 공간이 10% 미만입니다."),
    "HostOutOfInodes": _doc(AnomalyType.HOST_DISK_FULL, _C, "#19", "호스트 아이노드가 10% 미만입니다."),
    "HostDiskMayFillIn24Hours": _doc(AnomalyType.HOST_DISK_FULL, _W, "#22", "호스트 디스크가 하루 안에 가득 찰 것으로 예상됩니다."),
    "HostInodesMayFillIn24Hours": _doc(AnomalyType.HOST_DISK_FULL, _W, "#23", "호스트 아이노드가 하루 안에 고갈될 것으로 예상됩니다."),
    "HostUnusualNetworkThroughputIn": _doc(AnomalyType.NET_ERRORS, _W, "#25", "호스트 수신 네트워크 처리량이 비정상입니다."),
    "HostUnusualNetworkThroughputOut": _doc(AnomalyType.NET_ERRORS, _W, "#26", "호스트 송신 네트워크 처리량이 비정상입니다."),
    "KubernetesNodeNotReady": _doc(AnomalyType.NODE_NOT_READY, _C, "#27", "노드가 NotReady 상태입니다."),
    "KubeletInstanceUnreachable": _doc(AnomalyType.KUBELET_DOWN, _C, "#30", "노드의 kubelet에 접근할 수 없습니다."),
    "KubernetesNodeMemoryPressure": _doc(AnomalyType.NODE_PRESSURE, _C, "#31", "노드가 MemoryPressure 상태입니다."),
    "KubernetesNodeDiskPressure": _doc(AnomalyType.NODE_PRESSURE, _C, "#32", "노드가 DiskPressure 상태입니다."),
    "KubeNodeEviction": _doc(AnomalyType.POD_EVICTED, _I, "#37", "노드 자원 부족으로 Pod가 퇴거되었습니다."),
    "KubernetesPodNotHealthy": _doc(AnomalyType.POD_NOT_HEALTHY, _C, "#40", "Pod가 비정상 상태로 오래 지속됩니다."),
    "KubernetesPodCrashLooping": _doc(AnomalyType.POD_CRASHLOOP, _W, "#43", "컨테이너가 반복 크래시·재시작하고 있습니다."),
    "KubernetesReplicaSetReplicasMismatch": _doc(AnomalyType.REPLICAS_MISMATCH, _W, "#44", "ReplicaSet의 준비 복제본 수가 목표와 다릅니다."),
    "KubernetesDeploymentReplicasMismatch": _doc(AnomalyType.REPLICAS_MISMATCH, _W, "#45", "Deployment의 가용 복제본 수가 목표와 다릅니다."),
    "KubernetesStatefulSetReplicasMismatch": _doc(AnomalyType.REPLICAS_MISMATCH, _W, "#46", "StatefulSet의 준비 복제본 수가 전체와 다릅니다."),
    "KubernetesDeploymentGenerationMismatch": _doc(AnomalyType.GENERATION_MISMATCH, _C, "#47", "Deployment generation과 observedGeneration이 다릅니다."),
    "KubernetesStatefulSetGenerationMismatch": _doc(AnomalyType.GENERATION_MISMATCH, _C, "#48", "StatefulSet generation과 observedGeneration이 다릅니다."),
    "KubernetesDaemonSetMisscheduled": _doc(AnomalyType.DAEMONSET_MISSCHEDULED, _C, "#49", "DaemonSet Pod가 잘못된 노드에 배치되었습니다."),
    "KubernetesStatefulSetUpdateNotRolledOut": _doc(AnomalyType.ROLLOUT_STUCK, _W, "#50", "StatefulSet 업데이트 롤아웃이 끝나지 않았습니다."),
    "KubernetesDaemonSetRolloutStuck": _doc(AnomalyType.ROLLOUT_STUCK, _W, "#51", "DaemonSet 롤아웃이 정체되었거나 일부 노드에 배포되지 않았습니다."),
    "KubernetesCronJobFailing": _doc(AnomalyType.JOB_FAILED, _C, "#52", "CronJob의 최근 실행이 성공하지 못했습니다."),
    "KubernetesJobFailed": _doc(AnomalyType.JOB_FAILED, _W, "#53", "Job 실행이 실패했습니다."),
    "KubernetesJobNotStarting": _doc(AnomalyType.JOB_NOT_STARTING, _W, "#54", "Job Pod가 시작되지 않고 있습니다."),
    "KubernetesJobSlowCompletion": _doc(AnomalyType.JOB_SLOW, _C, "#55", "Job이 예상 시간 안에 끝나지 않았습니다."),
    "KubernetesPersistentVolumeError": _doc(AnomalyType.PV_ERROR, _C, "#57", "PersistentVolume이 Failed 또는 Pending 상태입니다."),
    "KubernetesPersistentVolumeClaimPending": _doc(AnomalyType.PVC_PENDING, _W, "#58", "PersistentVolumeClaim이 Pending 상태로 지속됩니다."),
    "KubernetesVolumeOutOfDiskSpace": _doc(AnomalyType.VOLUME_FULL, _W, "#59", "마운트 볼륨의 가용 공간이 10% 미만입니다."),
    "KubernetesVolumeFullInFourDays": _doc(AnomalyType.VOLUME_FULL, _C, "#60", "볼륨 용량이 4일 안에 고갈될 것으로 예측됩니다."),
    "KubernetesHPAScaleInability": _doc(AnomalyType.HPA_SCALE_INABILITY, _W, "#62", "HPA가 maxReplicas에 도달해 더 확장할 수 없습니다."),
    "KubeAPIAbsent": _doc(AnomalyType.K8S_API_ABSENT, _C, "#71", "API 서버 모니터링 시계열이 모두 사라졌습니다."),
    "KubeAPIInstanceUnreachable": _doc(AnomalyType.K8S_API_ABSENT, _C, "#72", "API 서버 인스턴스가 응답하지 않습니다."),
    "KubernetesAPIServerErrors": _doc(AnomalyType.K8S_API_ERRORS, _C, "#73", "API 서버 내부 오류 비율이 높습니다."),
    "KubernetesAPIClientErrors": _doc(AnomalyType.K8S_API_ERRORS, _C, "#74", "Kubernetes REST 클라이언트 오류 비율이 높습니다."),
    "KubernetesAPIServerLatency": _doc(AnomalyType.K8S_API_LATENCY, _W, "#76", "API 서버 응답 지연이 비정상적으로 늘었습니다."),
    "HostCPUIsUnderutilized": EventClass(AnomalyType.HOST_UNDERUTILIZED, _I, "ANOM-RES-01", ("#16",), "호스트 CPU가 장기간 20% 미만으로 쓰이고 있습니다(과잉 프로비저닝)."),
    "HostMemoryIsUnderutilized": EventClass(AnomalyType.HOST_UNDERUTILIZED, _I, "ANOM-RES-02", ("#17",), "호스트 메모리 실사용 피크가 장기간 용량의 20% 미만입니다."),
    "HostDiskIOSaturation": EventClass(AnomalyType.HOST_DISK_IO, _W, "ANOM-DATA-02", ("#21",), "호스트 디스크 가중 입출력 시간이 포화 상태입니다."),
    "HostUnusualDiskIO": EventClass(AnomalyType.HOST_DISK_IO, _W, "ANOM-DATA-02", ("#24",), "호스트 디스크 입출력 지연이 평소 분포를 크게 벗어났습니다."),
    "KubeletClientCertificateRenewalErrors": EventClass(AnomalyType.KUBELET_CERT_RENEWAL, _W, "ANOM-OBS-01", ("#35",), "kubelet 클라이언트 인증서 갱신이 실패하고 있습니다."),
    "KubeletServerCertificateRenewalErrors": EventClass(AnomalyType.KUBELET_CERT_RENEWAL, _W, "ANOM-OBS-01", ("#36",), "kubelet 서버 인증서 갱신이 실패하고 있습니다."),
    "KubeletPlegDurationHigh": EventClass(AnomalyType.KUBELET_PLEG_SLOW, _W, "ANOM-JOB-02", ("#38",), "kubelet PLEG 갱신 p99가 임계치를 넘었습니다."),
    "CPUThrottlingHigh": EventClass(AnomalyType.CPU_THROTTLING, _I, "ANOM-RES-01", ("#70",), "컨테이너 CFS 스로틀링 비율이 25%를 넘었습니다."),
}


def classify(record: AnomalyEventRecord) -> EventClass | None:
    reason = str(record.labels.get("reason", "")).strip().lower()
    if reason:
        if reason == "failedcreate":
            message = (record.annotations.get("message", "") + " " + record.annotations.get("summary", "")).lower()
            if "exceeded quota" in message:
                return _QUOTA_EXCEEDED
        hit = REASON_MAP.get(reason)
        if hit is not None:
            return hit
    if record.alertname in DOC_ALERTNAMES:
        return DOC_ALERTNAMES[record.alertname]
    for pattern, cls in ALERTNAME_PATTERNS:
        if pattern.search(record.alertname):
            return cls
    return None
