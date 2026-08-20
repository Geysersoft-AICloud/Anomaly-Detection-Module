"""조치 후 ClickHouse 실측값으로 정상화 여부 확인."""
import logging
import time

from src import config
from src.models import AnomalyContext, AnomalyType, HealAction, HealStatus, utc_now_str
from src.pipe.storage import clickhouse_ping, get_latest_metric_value

logger = logging.getLogger(__name__)


def _is_normalized(ctx: AnomalyContext) -> bool | None:
    """True 정상화 / False 아직 비정상 / None 판정 불가(데이터 없음 또는 기준 없는 유형)."""
    node, gpu = ctx.node_id, ctx.gpu_id

    if ctx.anomaly_type == AnomalyType.GPU_TEMP_HIGH:
        temp = get_latest_metric_value(node, "gpu_temperature", gpu)
        if temp is None:
            return None
        return temp <= config.RULE_GPU_TEMP_HIGH_CELSIUS

    if ctx.anomaly_type == AnomalyType.GPU_MEM_LEAK:
        mem = get_latest_metric_value(node, "gpu_memory_used", gpu)
        if mem is None:
            return None
        return mem <= config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT

    if ctx.anomaly_type == AnomalyType.GPU_STALL:
        util = get_latest_metric_value(node, "gpu_utilization", gpu)
        mem = get_latest_metric_value(node, "gpu_memory_used", gpu)
        if util is None and mem is None:
            return None
        util_ok = util is not None and util >= config.RULE_GPU_STALL_UTIL_LOW
        mem_ok = mem is not None and mem <= config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
        return util_ok or mem_ok

    # POD_OOM, ALERT_FIRING: 메트릭 기준 없음
    return None


def verify(action: HealAction) -> HealAction:
    """
    HEAL_VERIFY_TIMEOUT_SECONDS 동안 HEAL_VERIFY_POLL_SECONDS 간격으로 폴링.
    메트릭 기준이 없는 유형은 ClickHouse 연결 확인으로 대체.
    """
    action.verified_at = utc_now_str()

    if action.status != HealStatus.SUCCESS:
        logger.info("verify_skipped action=%s status=%s", action.action_id, action.status.value)
        return action

    ctx = action.anomaly_context
    deadline = time.time() + config.HEAL_VERIFY_TIMEOUT_SECONDS
    verified = False
    metric_based = False

    while time.time() < deadline:
        normalized = _is_normalized(ctx)
        if normalized is True:
            verified = True
            metric_based = True
            break
        if normalized is None:
            if clickhouse_ping():
                verified = True
                break
        logger.debug("verify_poll_waiting action=%s normalized=%s", action.action_id, normalized)
        time.sleep(config.HEAL_VERIFY_POLL_SECONDS)

    if verified:
        action.result["verified"] = True
        action.result["verify_mode"] = "metric_normalized" if metric_based else "clickhouse_reachable"
        logger.info("verify_passed action=%s mode=%s", action.action_id, action.result["verify_mode"])
    else:
        action.result["verified"] = False
        action.result["verify_warning"] = "anomaly not normalized within timeout"
        logger.warning("verify_timeout action=%s anomaly=%s", action.action_id, ctx.anomaly_id)

    action.verified_at = utc_now_str()
    return action
