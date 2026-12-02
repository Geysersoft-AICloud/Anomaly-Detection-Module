from src.models import AnomalyType

ALERTNAME_TO_TYPE: dict[str, AnomalyType] = {
    "GPUCriticalXIDError": AnomalyType.ALERT_GPU_XID_CRITICAL,
    "GPUWarningXIDError": AnomalyType.ALERT_GPU_XID_WARNING,
    "GPUPCIeReplayIncrease": AnomalyType.ALERT_GPU_PCIE_REPLAY,
    "GPUPowerSensorMissingOrInvalid": AnomalyType.ALERT_GPU_POWER_SENSOR,
    "GPULowUtilization": AnomalyType.ALERT_GPU_LOW_UTIL,
    "GPUVRAMOOMRisk": AnomalyType.ALERT_GPU_VRAM_OOM_RISK,
    "GPUMemoryCopyUtilizationHigh": AnomalyType.ALERT_GPU_MEMCOPY_HIGH,
    "SyntheticGPUVRAMOOMRisk": AnomalyType.ALERT_SYNTHETIC_GPU_VRAM_OOM_RISK,
    "SyntheticGPUMemoryCopyHigh": AnomalyType.ALERT_SYNTHETIC_GPU_MEMCOPY_HIGH,
}

ALERTNAME_TO_TAXONOMY: dict[str, str] = {
    "GPUCriticalXIDError": "ANOM-RES-06",
    "GPUWarningXIDError": "ANOM-RES-06",
    "GPUPCIeReplayIncrease": "ANOM-RES-08",
    "GPUPowerSensorMissingOrInvalid": "ANOM-RES-07",
    "GPULowUtilization": "ANOM-RES-04",
    "GPUVRAMOOMRisk": "ANOM-RES-02",
    "GPUMemoryCopyUtilizationHigh": "ANOM-RES-03",
}


def resolve_anomaly_type(alertname: str) -> AnomalyType:
    return ALERTNAME_TO_TYPE.get(alertname, AnomalyType.ALERT_FIRING)


def resolve_taxonomy(alertname: str) -> str:
    return ALERTNAME_TO_TAXONOMY.get(alertname, "")


def is_mapped(alertname: str) -> bool:
    return alertname in ALERTNAME_TO_TYPE
