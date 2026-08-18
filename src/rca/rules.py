"""1차년도 규칙/임계치 baseline."""
# TODO: 2차년도 M1 모델 붙일 때 이 규칙들은 baseline으로 남기고 병행 운용
from dataclasses import dataclass
from typing import Callable

from src.models import AnomalyType, Severity


@dataclass(frozen=True)
class Rule:
    rule_id: str
    anomaly_type: AnomalyType
    severity: Severity
    description: str
    # state = {metric_name: [오래된 값 ... 최신값]} 를 받아 bool
    check: Callable[[dict], bool]


def _gpu_temp_high(state: dict) -> bool:
    from src import config
    temps = state.get("gpu_temperature", [])
    return bool(temps and temps[-1] > config.RULE_GPU_TEMP_HIGH_CELSIUS)


def _gpu_mem_leak(state: dict) -> bool:
    from src import config
    values = state.get("gpu_memory_used", [])
    n = config.RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES
    threshold = config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
    if len(values) < n:
        return False
    return all(v > threshold for v in values[-n:])


def _gpu_stall(state: dict) -> bool:
    # 메모리는 잡고 있는데 연산이 없음 → 워크로드 멈춤/데드락 의심
    from src import config
    mem = state.get("gpu_memory_used", [])
    util = state.get("gpu_utilization", [])
    if not mem or not util:
        return False
    return (
        mem[-1] > config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
        and util[-1] < config.RULE_GPU_STALL_UTIL_LOW
    )


RULE_REGISTRY: list[Rule] = [
    Rule(
        rule_id="RULE-GPU-TEMP-HIGH",
        anomaly_type=AnomalyType.GPU_TEMP_HIGH,
        severity=Severity.CRITICAL,
        description="GPU 온도가 임계치를 초과했습니다. 쿨링 장애 또는 비정상적인 부하가 의심됩니다.",
        check=_gpu_temp_high,
    ),
    Rule(
        rule_id="RULE-GPU-MEM-LEAK",
        anomaly_type=AnomalyType.GPU_MEM_LEAK,
        severity=Severity.WARNING,
        description="GPU 메모리 사용률이 지속적으로 임계치를 초과합니다. 메모리 누수가 의심됩니다.",
        check=_gpu_mem_leak,
    ),
    Rule(
        rule_id="RULE-GPU-STALL",
        anomaly_type=AnomalyType.GPU_STALL,
        severity=Severity.WARNING,
        description="GPU 메모리 점유 중이나 연산 활동(Utilization)이 비정상적으로 낮습니다. 워크로드 데드락 또는 멈춤이 의심됩니다.",
        check=_gpu_stall,
    ),
]
