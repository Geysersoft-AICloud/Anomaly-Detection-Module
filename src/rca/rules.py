from dataclasses import dataclass
from typing import Callable

from src import config
from src.models import AnomalyType, Severity
from src.rca import xid


@dataclass(frozen=True)
class Rule:
    rule_id: str
    anomaly_type: AnomalyType
    severity: Severity
    description: str
    check: Callable[[dict], bool]
    resolved_check: Callable[[dict], bool]
    taxonomy: str = ""
    manual_items: tuple[str, ...] = ()
    signals: tuple[str, ...] = ()
    extra_evidence: Callable[[dict], dict] | None = None
    for_seconds: float | None = None


def _tail(state: dict, metric: str, n: int) -> list | None:
    values = state.get(metric, [])
    if len(values) < n:
        return None
    return list(values[-n:])


def _gpu_temp_high(state: dict) -> bool:
    temps = state.get("gpu_temperature", [])
    return bool(temps and temps[-1] > config.RULE_GPU_TEMP_HIGH_CELSIUS)


def _gpu_temp_cleared(state: dict) -> bool:
    temps = state.get("gpu_temperature", [])
    return bool(temps and temps[-1] <= config.RULE_GPU_TEMP_CLEAR_CELSIUS)


def _gpu_vram_oom_risk(state: dict) -> bool:
    window = _tail(state, "gpu_memory_used_pct", config.RULE_GPU_VRAM_OOM_RISK_CONSECUTIVE_SAMPLES)
    return window is not None and all(v >= config.RULE_GPU_VRAM_OOM_RISK_PCT for v in window)


def _gpu_vram_oom_risk_cleared(state: dict) -> bool:
    values = state.get("gpu_memory_used_pct", [])
    return bool(values and values[-1] < config.RULE_GPU_VRAM_OOM_RISK_CLEAR_PCT)


def _gpu_mem_leak(state: dict) -> bool:
    window = _tail(state, "gpu_memory_used_pct", config.RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES)
    if window is None:
        return False
    if not all(v > config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT for v in window):
        return False
    return (window[-1] - window[0]) >= config.RULE_GPU_MEM_LEAK_MIN_GROWTH_PCT


def _gpu_mem_cleared(state: dict) -> bool:
    values = state.get("gpu_memory_used_pct", [])
    return bool(values and values[-1] <= config.RULE_GPU_MEM_CLEAR_PCT)


def _gpu_stall(state: dict) -> bool:
    mem = state.get("gpu_memory_used_pct", [])
    util = _tail(state, "gpu_utilization", config.RULE_GPU_STALL_CONSECUTIVE_SAMPLES)
    if not mem or util is None:
        return False
    return (
        mem[-1] > config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
        and all(u < config.RULE_GPU_STALL_UTIL_LOW for u in util)
    )


def _gpu_stall_cleared(state: dict) -> bool:
    mem = state.get("gpu_memory_used_pct", [])
    util = state.get("gpu_utilization", [])
    if not mem or not util:
        return False
    return (
        util[-1] >= config.RULE_GPU_STALL_UTIL_CLEAR
        or mem[-1] <= config.RULE_GPU_MEM_CLEAR_PCT
    )


_THROTTLE_FLAGS = ("gpu_hw_thermal", "gpu_sw_thermal", "gpu_power_brake")


def _throttle_flag_hit(state: dict) -> str | None:
    n = config.RULE_GPU_THROTTLE_FLAG_CONSECUTIVE_SAMPLES
    for metric in _THROTTLE_FLAGS:
        window = _tail(state, metric, n)
        if window is not None and all(v >= 1 for v in window):
            return metric
    return None


def _throttle_derived_hit(state: dict) -> bool:
    n = config.RULE_GPU_THROTTLE_CONSECUTIVE_SAMPLES
    temps = _tail(state, "gpu_temperature", n)
    clocks = state.get("gpu_sm_clock", [])
    if temps is None or len(clocks) < n + 1:
        return False
    baseline = max(clocks[:-n])
    if baseline <= 0:
        return False
    return (
        all(t >= config.RULE_GPU_THROTTLE_TEMP_CELSIUS for t in temps)
        and all(c <= baseline * config.RULE_GPU_THROTTLE_CLOCK_DROP_RATIO for c in clocks[-n:])
    )


def _gpu_throttle(state: dict) -> bool:
    return _throttle_flag_hit(state) is not None or _throttle_derived_hit(state)


def _gpu_throttle_cleared(state: dict) -> bool:
    if any(state.get(m) and state[m][-1] >= 1 for m in _THROTTLE_FLAGS):
        return False
    temps = state.get("gpu_temperature", [])
    return bool(temps and temps[-1] <= config.RULE_GPU_THROTTLE_CLEAR_CELSIUS)


def _throttle_evidence(state: dict) -> dict:
    flag = _throttle_flag_hit(state)
    if flag:
        cause = "power" if flag == "gpu_power_brake" else "thermal"
        return {"throttle_path": "b9_monitor_flag", "throttle_flag": flag, "cause": cause}
    clocks = state.get("gpu_sm_clock", [])
    n = config.RULE_GPU_THROTTLE_CONSECUTIVE_SAMPLES
    return {
        "throttle_path": "dcgm_temp_and_sm_clock",
        "cause": "thermal",
        "sm_clock_baseline_mhz": max(clocks[:-n]) if len(clocks) > n else None,
        "sm_clock_recent_mhz": list(clocks[-n:]),
    }


def _gpu_pcie_replay(state: dict) -> bool:
    window = _tail(state, "gpu_pcie_replay_counter", config.RULE_GPU_PCIE_REPLAY_MIN_SAMPLES)
    if window is None:
        return False
    return (window[-1] - window[0]) > config.RULE_GPU_PCIE_REPLAY_MIN_INCREASE


def _gpu_pcie_replay_cleared(state: dict) -> bool:
    window = _tail(state, "gpu_pcie_replay_counter", config.RULE_GPU_PCIE_REPLAY_MIN_SAMPLES)
    return window is not None and (window[-1] - window[0]) <= 0


def _pcie_evidence(state: dict) -> dict:
    window = _tail(state, "gpu_pcie_replay_counter", config.RULE_GPU_PCIE_REPLAY_MIN_SAMPLES) or []
    return {"pcie_replay_increase": (window[-1] - window[0]) if window else None}


def _gpu_power_sensor(state: dict) -> bool:
    n = config.RULE_GPU_POWER_SENSOR_CONSECUTIVE_SAMPLES
    power = _tail(state, "gpu_power_usage", n)
    if power is None:
        return False
    if all(p == -1 for p in power):
        return True
    if all(p > config.RULE_GPU_POWER_SENSOR_MAX_W for p in power):
        return True
    util = _tail(state, "gpu_utilization", n)
    if util is None:
        return False
    return (
        all(p < config.RULE_GPU_POWER_SENSOR_MIN_W for p in power)
        and all(u >= config.RULE_GPU_POWER_SENSOR_MIN_UTIL for u in util)
    )


def _gpu_power_sensor_cleared(state: dict) -> bool:
    power = state.get("gpu_power_usage", [])
    return bool(
        power
        and config.RULE_GPU_POWER_SENSOR_MIN_W <= power[-1] <= config.RULE_GPU_POWER_SENSOR_MAX_W
    )


def _xid_transition(state: dict) -> int:
    values = state.get("gpu_xid_errors", [])
    if not values:
        return 0
    last = int(values[-1])
    if last <= 0:
        return 0
    if len(values) >= 2 and int(values[-2]) == last:
        return 0
    return last


def _gpu_xid_fatal(state: dict) -> bool:
    code = _xid_transition(state)
    return code > 0 and xid.is_fatal(code)


def _gpu_xid_fatal_cleared(state: dict) -> bool:
    values = state.get("gpu_xid_errors", [])
    return bool(values and values[-1] <= 0)


def _gpu_xid_warning(state: dict) -> bool:
    code = _xid_transition(state)
    return code > 0 and xid.is_warning(code)


def _gpu_xid_warning_cleared(state: dict) -> bool:
    return bool(state.get("gpu_xid_errors")) and _xid_transition(state) == 0


_RECOVERY_LABEL = {0: "None", 1: "GPU Reset Required", 2: "Node Reboot Required", 3: "Drain P2P", 4: "Drain and Reset"}


def _gpu_recovery_abnormal(state: dict) -> bool:
    values = state.get("gpu_recovery_action", [])
    return bool(values and int(values[-1]) in config.RULE_GPU_RECOVERY_ACTION_ABNORMAL)


def _gpu_recovery_cleared(state: dict) -> bool:
    values = state.get("gpu_recovery_action", [])
    return bool(values and values[-1] == 0)


def _recovery_evidence(state: dict) -> dict:
    values = state.get("gpu_recovery_action", [])
    action = int(values[-1]) if values else 0
    return {"recovery_action": action, "recovery_action_label": _RECOVERY_LABEL.get(action, "unknown"), "source": "kernel log Xid 154"}


def _xid_evidence(state: dict) -> dict:
    values = state.get("gpu_xid_errors", [])
    code = int(values[-1]) if values else 0
    return {"xid_code": code, "xid_grade": xid.grade(code), "xid_description": xid.describe(code) if code else ""}


def _row_remap_increase(state: dict) -> float | None:
    unc = state.get("gpu_remapped_rows_uncorrectable", [])
    return (unc[-1] - unc[0]) if len(unc) >= 2 else None


def _gpu_row_remap(state: dict) -> bool:
    fail = state.get("gpu_row_remap_failure", [])
    if fail and fail[-1] > 0 and (len(fail) == 1 or fail[-2] <= 0):
        return True
    increase = _row_remap_increase(state)
    return increase is not None and increase >= config.RULE_GPU_ROW_REMAP_MIN_INCREASE


def _gpu_row_remap_cleared(state: dict) -> bool:
    fail = state.get("gpu_row_remap_failure", [])
    increase = _row_remap_increase(state)
    if not fail and increase is None:
        return False
    if fail and fail[-1] > 0:
        return False
    return increase is None or increase < config.RULE_GPU_ROW_REMAP_MIN_INCREASE


def _row_remap_evidence(state: dict) -> dict:
    fail = state.get("gpu_row_remap_failure", [])
    return {
        "row_remap_failure": fail[-1] if fail else None,
        "uncorrectable_rows_increase": _row_remap_increase(state),
    }


RULE_REGISTRY: list[Rule] = [
    Rule(
        rule_id="RULE-GPU-TEMP-HIGH",
        anomaly_type=AnomalyType.GPU_TEMP_HIGH,
        severity=Severity.WARNING,
        description="GPU 온도가 임계치를 초과했습니다. 쿨링 장애 또는 비정상적인 부하가 의심됩니다.",
        check=_gpu_temp_high,
        resolved_check=_gpu_temp_cleared,
        taxonomy="ANOM-RES-05",
        manual_items=("#6",),
        signals=("gpu_temperature",),
    ),
    Rule(
        rule_id="RULE-GPU-VRAM-OOM-RISK",
        anomaly_type=AnomalyType.GPU_VRAM_OOM_RISK,
        severity=Severity.CRITICAL,
        description="GPU 메모리 사용률(%)이 OOM 임박 임계치 이상으로 지속됩니다. 워크로드 OOM이 임박했습니다.",
        check=_gpu_vram_oom_risk,
        resolved_check=_gpu_vram_oom_risk_cleared,
        taxonomy="ANOM-RES-02",
        manual_items=("#3",),
        signals=("gpu_memory_used_pct",),
        for_seconds=10.0,
    ),
    Rule(
        rule_id="RULE-GPU-MEM-LEAK",
        anomaly_type=AnomalyType.GPU_MEM_LEAK,
        severity=Severity.WARNING,
        description="GPU 메모리 사용률(%)이 임계치를 넘은 상태로 계속 증가합니다. 메모리 누수가 의심됩니다.",
        check=_gpu_mem_leak,
        resolved_check=_gpu_mem_cleared,
        taxonomy="ANOM-RES-02",
        manual_items=("#3",),
        signals=("gpu_memory_used_pct",),
    ),
    Rule(
        rule_id="RULE-GPU-STALL",
        anomaly_type=AnomalyType.GPU_STALL,
        severity=Severity.WARNING,
        description="GPU 메모리 점유 중이나 연산 활동(Utilization)이 연속으로 거의 없습니다. 워크로드 데드락 또는 멈춤이 의심됩니다.",
        check=_gpu_stall,
        resolved_check=_gpu_stall_cleared,
        taxonomy="ANOM-RES-04",
        manual_items=("#8",),
        signals=("gpu_utilization", "gpu_memory_used_pct"),
    ),
    Rule(
        rule_id="RULE-GPU-THROTTLE",
        anomaly_type=AnomalyType.GPU_THROTTLE,
        severity=Severity.WARNING,
        description="GPU가 열 또는 전력 제한으로 스로틀링되고 있습니다. 클럭이 낮아져 성능이 떨어집니다.",
        check=_gpu_throttle,
        resolved_check=_gpu_throttle_cleared,
        taxonomy="ANOM-RES-05",
        manual_items=("#6",),
        signals=("gpu_hw_thermal", "gpu_sw_thermal", "gpu_power_brake", "gpu_temperature", "gpu_sm_clock"),
        extra_evidence=_throttle_evidence,
    ),
    Rule(
        rule_id="RULE-GPU-PCIE-REPLAY",
        anomaly_type=AnomalyType.GPU_PCIE_REPLAY,
        severity=Severity.WARNING,
        description="GPU PCIe 재전송(replay) 카운터가 빠르게 증가합니다. PCIe 링크 품질 저하 또는 슬롯·케이블 문제가 의심됩니다.",
        check=_gpu_pcie_replay,
        resolved_check=_gpu_pcie_replay_cleared,
        taxonomy="ANOM-RES-08",
        manual_items=("#5",),
        signals=("gpu_pcie_replay_counter",),
        extra_evidence=_pcie_evidence,
    ),
    Rule(
        rule_id="RULE-GPU-POWER-SENSOR",
        anomaly_type=AnomalyType.GPU_POWER_SENSOR,
        severity=Severity.WARNING,
        description="GPU가 사용 중인데 전력 측정값이 0 또는 비정상입니다. 전력 센서 고장 또는 드라이버 보고 오류가 의심됩니다.",
        check=_gpu_power_sensor,
        resolved_check=_gpu_power_sensor_cleared,
        taxonomy="ANOM-RES-07",
        manual_items=("#7",),
        signals=("gpu_power_usage", "gpu_utilization"),
        for_seconds=300.0,
    ),
    Rule(
        rule_id="RULE-GPU-XID-FATAL",
        anomaly_type=AnomalyType.GPU_XID_FATAL,
        severity=Severity.CRITICAL,
        description="GPU에서 치명 등급 Xid 하드웨어 오류가 보고되었습니다. GPU 리셋 또는 노드 격리가 필요할 수 있습니다.",
        check=_gpu_xid_fatal,
        resolved_check=_gpu_xid_fatal_cleared,
        taxonomy="ANOM-RES-06",
        manual_items=("#1",),
        signals=("gpu_xid_errors",),
        extra_evidence=_xid_evidence,
        for_seconds=0.0,
    ),
    Rule(
        rule_id="RULE-GPU-XID-WARNING",
        anomaly_type=AnomalyType.GPU_XID_WARNING,
        severity=Severity.WARNING,
        description="GPU에서 경고 등급 Xid 오류가 보고되었습니다. 애플리케이션 결함 또는 초기 하드웨어 이상 징후입니다.",
        check=_gpu_xid_warning,
        resolved_check=_gpu_xid_warning_cleared,
        taxonomy="ANOM-RES-06",
        manual_items=("#4",),
        signals=("gpu_xid_errors",),
        extra_evidence=_xid_evidence,
        for_seconds=0.0,
    ),
    Rule(
        rule_id="RULE-GPU-DRIVER-RECOVERY",
        anomaly_type=AnomalyType.GPU_DRIVER_RECOVERY,
        severity=Severity.CRITICAL,
        description="GPU 드라이버가 복구 작업(GPU 리셋 또는 노드 재부팅)을 요구하는 상태입니다. 리셋 동안 새 워크로드 배치를 막아야 합니다.",
        check=_gpu_recovery_abnormal,
        resolved_check=_gpu_recovery_cleared,
        taxonomy="ANOM-RES-06",
        manual_items=("#2",),
        signals=("gpu_recovery_action",),
        extra_evidence=_recovery_evidence,
        for_seconds=0.0,
    ),
    Rule(
        rule_id="RULE-GPU-ROW-REMAP",
        anomaly_type=AnomalyType.GPU_ROW_REMAP,
        severity=Severity.CRITICAL,
        description="GPU 메모리 row remapping 실패 또는 uncorrectable remapped rows 증가가 관측되었습니다. GPU 메모리 하드웨어 결함입니다.",
        check=_gpu_row_remap,
        resolved_check=_gpu_row_remap_cleared,
        taxonomy="ANOM-RES-06",
        manual_items=("#1", "#4"),
        signals=("gpu_row_remap_failure", "gpu_remapped_rows_uncorrectable"),
        extra_evidence=_row_remap_evidence,
        for_seconds=0.0,
    ),
]
