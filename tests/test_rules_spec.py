#!/usr/bin/env python3
import os
import sys
sys.path.insert(0, os.path.dirname(__file__))
import _isolate

import unittest
from unittest.mock import patch

from src import config
from src.models import AnomalyType, GpuMetricRecord, Severity, to_clickhouse_ts
from src.rca import rules
from src.rca.analyzer import ingest_metric, reset_state

T0 = 1_756_800_000.0
STEP = 15.0

_instant = patch.multiple(config, RCA_RULE_FOR_SECONDS=0.0, RCA_RULE_RESOLVE_FOR_SECONDS=0.0)


class _Feeder(unittest.TestCase):

    def setUp(self):
        reset_state()
        self.i = 0

    def tearDown(self):
        reset_state()

    def feed(self, **series) -> list:
        out = []
        n = max(len(v) for v in series.values())
        for k in range(n):
            ts = T0 + (self.i + k) * STEP
            for metric, values in series.items():
                if k < len(values):
                    out += ingest_metric(GpuMetricRecord(
                        event_time=to_clickhouse_ts(ts), node_id="spec-node", gpu_id="0",
                        metric_name=metric, value=float(values[k]),
                    ))
        self.i += n
        return out

    @staticmethod
    def of(ctxs, anomaly_type, status=None):
        return [c for c in ctxs if c.anomaly_type == anomaly_type and (status is None or c.status == status)]


@_instant
class TestVramAndMemory(_Feeder):

    def test_vram_risk_fires_after_ten_seconds(self):
        self.assertEqual(self.of(self.feed(gpu_memory_used_pct=[96.0]), AnomalyType.GPU_VRAM_OOM_RISK), [])
        fired = self.of(self.feed(gpu_memory_used_pct=[96.0]), AnomalyType.GPU_VRAM_OOM_RISK, "firing")
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].severity, Severity.CRITICAL)

    def test_vram_risk_hysteresis_then_resolve_with_same_episode(self):
        [fired] = self.of(self.feed(gpu_memory_used_pct=[96.0] * 4), AnomalyType.GPU_VRAM_OOM_RISK)
        self.assertEqual(self.of(self.feed(gpu_memory_used_pct=[92.0] * 3), AnomalyType.GPU_VRAM_OOM_RISK), [])
        [resolved] = self.of(self.feed(gpu_memory_used_pct=[85.0] * 2), AnomalyType.GPU_VRAM_OOM_RISK, "resolved")
        self.assertEqual(resolved.episode_id, fired.episode_id)

    def test_flat_high_memory_is_risk_but_not_leak(self):
        ctxs = self.feed(gpu_memory_used_pct=[96.0] * 6)
        self.assertEqual(len(self.of(ctxs, AnomalyType.GPU_VRAM_OOM_RISK)), 1)
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_MEM_LEAK), [])

    def test_leak_needs_growth_above_threshold(self):
        self.assertEqual(self.of(self.feed(gpu_memory_used_pct=[91.0, 91.2, 91.4, 91.6, 91.8]), AnomalyType.GPU_MEM_LEAK), [])
        reset_state()
        fired = self.of(self.feed(gpu_memory_used_pct=[91.0, 91.5, 92.0, 92.5, 93.0]), AnomalyType.GPU_MEM_LEAK)
        self.assertEqual(len(fired), 1)

    def test_stall_needs_six_low_util_samples(self):
        ctxs = self.feed(gpu_memory_used_pct=[95.0] * 5, gpu_utilization=[0.0] * 5)
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_STALL), [])
        ctxs = self.feed(gpu_memory_used_pct=[95.0], gpu_utilization=[0.0])
        self.assertEqual(len(self.of(ctxs, AnomalyType.GPU_STALL, "firing")), 1)

    def test_stall_brief_util_drop_does_not_fire(self):
        ctxs = self.feed(gpu_memory_used_pct=[95.0] * 8, gpu_utilization=[0, 0, 0, 40, 0, 0, 0, 0])
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_STALL), [])


@_instant
class TestThrottle(_Feeder):

    def _throttled(self):
        self.feed(gpu_temperature=[70.0] * 4, gpu_sm_clock=[1590.0] * 4)
        return self.feed(gpu_temperature=[85.0] * 3, gpu_sm_clock=[1100.0] * 3)

    def test_heat_and_clock_drop_fires_with_evidence(self):
        [ctx] = self.of(self._throttled(), AnomalyType.GPU_THROTTLE, "firing")
        self.assertEqual(ctx.evidence["throttle_path"], "dcgm_temp_and_sm_clock")
        self.assertEqual(ctx.evidence["sm_clock_baseline_mhz"], 1590.0)

    def test_clock_drop_without_heat_is_not_throttle(self):
        self.feed(gpu_temperature=[60.0] * 4, gpu_sm_clock=[1590.0] * 4)
        ctxs = self.feed(gpu_temperature=[60.0] * 3, gpu_sm_clock=[300.0] * 3)
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_THROTTLE), [])

    def test_resolves_only_when_cooled_below_clear(self):
        self._throttled()
        self.assertEqual(self.of(self.feed(gpu_temperature=[85.0] * 8, gpu_sm_clock=[1100.0] * 8), AnomalyType.GPU_THROTTLE), [])
        self.assertEqual(self.of(self.feed(gpu_temperature=[80.0], gpu_sm_clock=[1100.0]), AnomalyType.GPU_THROTTLE), [])
        self.assertEqual(len(self.of(self.feed(gpu_temperature=[77.0], gpu_sm_clock=[1590.0]), AnomalyType.GPU_THROTTLE, "resolved")), 1)

    def test_b9_flag_path_holds_until_flag_clears(self):
        ctxs = self.feed(gpu_hw_thermal=[1.0] * 6, gpu_temperature=[70.0] * 6)
        [ctx] = self.of(ctxs, AnomalyType.GPU_THROTTLE, "firing")
        self.assertEqual((ctx.evidence["throttle_flag"], ctx.evidence["cause"]), ("gpu_hw_thermal", "thermal"))
        self.assertEqual(self.of(self.feed(gpu_hw_thermal=[1.0], gpu_temperature=[70.0]), AnomalyType.GPU_THROTTLE), [])
        self.assertEqual(len(self.of(self.feed(gpu_hw_thermal=[0.0], gpu_temperature=[70.0]), AnomalyType.GPU_THROTTLE, "resolved")), 1)


@_instant
class TestPcieAndPower(_Feeder):

    def test_pcie_increase_fires_and_flat_counter_resolves(self):
        [ctx] = self.of(self.feed(gpu_pcie_replay_counter=[0.0, 5.0, 12.0, 18.0, 25.0]), AnomalyType.GPU_PCIE_REPLAY)
        self.assertEqual(ctx.evidence["pcie_replay_increase"], 25.0)
        self.assertEqual(self.of(self.feed(gpu_pcie_replay_counter=[27.0]), AnomalyType.GPU_PCIE_REPLAY), [])
        self.assertEqual(self.of(self.feed(gpu_pcie_replay_counter=[29.0, 31.0, 33.0, 35.0]), AnomalyType.GPU_PCIE_REPLAY), [])
        resolved = self.of(self.feed(gpu_pcie_replay_counter=[35.0] * 6), AnomalyType.GPU_PCIE_REPLAY, "resolved")
        self.assertEqual(len(resolved), 1)

    def test_pcie_slow_growth_does_not_fire(self):
        self.assertEqual(self.of(self.feed(gpu_pcie_replay_counter=[0.0, 3.0, 6.0, 9.0]), AnomalyType.GPU_PCIE_REPLAY), [])

    def test_pcie_increase_of_exactly_twenty_does_not_fire(self):
        self.assertEqual(self.of(self.feed(gpu_pcie_replay_counter=[0.0, 5.0, 10.0, 15.0, 20.0]), AnomalyType.GPU_PCIE_REPLAY), [])

    def test_zero_power_while_busy_fires_and_idle_does_not_resolve(self):
        self.assertEqual(self.of(self.feed(gpu_power_usage=[0.0] * 22, gpu_utilization=[50.0] * 22), AnomalyType.GPU_POWER_SENSOR), [])
        fired = self.of(self.feed(gpu_power_usage=[0.0], gpu_utilization=[50.0]), AnomalyType.GPU_POWER_SENSOR)
        self.assertEqual(len(fired), 1)
        self.assertEqual(self.of(self.feed(gpu_power_usage=[0.0] * 2, gpu_utilization=[0.0] * 2), AnomalyType.GPU_POWER_SENSOR), [])
        resolved = self.of(self.feed(gpu_power_usage=[70.0], gpu_utilization=[50.0]), AnomalyType.GPU_POWER_SENSOR, "resolved")
        self.assertEqual(len(resolved), 1)

    def test_zero_power_while_idle_is_fine(self):
        self.assertEqual(self.of(self.feed(gpu_power_usage=[0.0] * 4, gpu_utilization=[0.0] * 4), AnomalyType.GPU_POWER_SENSOR), [])

    def test_impossible_power_value_fires(self):
        self.assertEqual(len(self.of(self.feed(gpu_power_usage=[2000.0] * 23), AnomalyType.GPU_POWER_SENSOR)), 1)

    def test_sensor_error_value_fires_after_five_minutes(self):
        self.assertEqual(self.of(self.feed(gpu_power_usage=[-1.0] * 22), AnomalyType.GPU_POWER_SENSOR), [])
        [ctx] = self.of(self.feed(gpu_power_usage=[-1.0]), AnomalyType.GPU_POWER_SENSOR, "firing")
        self.assertEqual(ctx.severity, Severity.WARNING)

    def test_production_idle_t4_fires_nothing(self):
        ctxs = self.feed(
            gpu_utilization=[0.0] * 10, gpu_memory_used_pct=[0.0] * 10, gpu_temperature=[28.0] * 10,
            gpu_power_usage=[14.1] * 10, gpu_sm_clock=[300.0] * 10, gpu_pcie_replay_counter=[0.0] * 10,
        )
        self.assertEqual(ctxs, [])


class TestTransitionRules(_Feeder):

    def test_fatal_xid_fires_immediately_and_holds_until_reset(self):
        ctxs = self.feed(gpu_xid_errors=[0.0, 0.0, 79.0])
        [fired] = self.of(ctxs, AnomalyType.GPU_XID_FATAL, "firing")
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_XID_WARNING), [])
        self.assertEqual((fired.severity, fired.evidence["xid_code"], fired.evidence["xid_grade"]),
                         (Severity.CRITICAL, 79, "fatal"))
        self.assertEqual(self.of(self.feed(gpu_xid_errors=[79.0] * 30), AnomalyType.GPU_XID_FATAL), [])
        self.assertEqual(self.of(self.feed(gpu_xid_errors=[48.0]), AnomalyType.GPU_XID_FATAL), [])
        resolved = self.of(self.feed(gpu_xid_errors=[0.0] * 22), AnomalyType.GPU_XID_FATAL, "resolved")
        self.assertEqual([c.episode_id for c in resolved], [fired.episode_id])

    def test_warning_xid_resolves_after_quiet_period(self):
        ctxs = self.feed(gpu_xid_errors=[0.0, 43.0])
        [fired] = self.of(ctxs, AnomalyType.GPU_XID_WARNING, "firing")
        self.assertEqual(self.of(ctxs, AnomalyType.GPU_XID_FATAL), [])
        self.assertEqual(self.of(self.feed(gpu_xid_errors=[43.0] * 10), AnomalyType.GPU_XID_WARNING), [])
        resolved = self.of(self.feed(gpu_xid_errors=[43.0] * 12), AnomalyType.GPU_XID_WARNING, "resolved")
        self.assertEqual([c.episode_id for c in resolved], [fired.episode_id])
        self.assertEqual(self.of(self.feed(gpu_xid_errors=[43.0] * 5), AnomalyType.GPU_XID_WARNING), [])

    def test_xid_grades_follow_definition_document(self):
        for code, fatal, warning, grade in ((140, 1, 0, "fatal"), (31, 0, 1, "warning"), (13, 0, 0, "unlisted")):
            reset_state()
            ctxs = self.feed(gpu_xid_errors=[0.0, float(code)])
            self.assertEqual(len(self.of(ctxs, AnomalyType.GPU_XID_FATAL)), fatal, code)
            self.assertEqual(len(self.of(ctxs, AnomalyType.GPU_XID_WARNING)), warning, code)
            self.assertEqual(rules.xid.grade(code), grade, code)

    def test_row_remap_failure_holds_while_flag_set(self):
        [fired] = self.of(self.feed(gpu_row_remap_failure=[0.0, 1.0]), AnomalyType.GPU_ROW_REMAP, "firing")
        self.assertEqual(fired.severity, Severity.CRITICAL)
        self.assertEqual(self.of(self.feed(gpu_row_remap_failure=[1.0] * 30), AnomalyType.GPU_ROW_REMAP), [])
        resolved = self.of(self.feed(gpu_row_remap_failure=[0.0] * 22), AnomalyType.GPU_ROW_REMAP, "resolved")
        self.assertEqual(len(resolved), 1)

    def test_uncorrectable_rows_increase_fires(self):
        ctxs = self.feed(gpu_remapped_rows_uncorrectable=[0.0, 0.0, 2.0])
        [ctx] = self.of(ctxs, AnomalyType.GPU_ROW_REMAP)
        self.assertEqual(ctx.evidence["uncorrectable_rows_increase"], 2.0)

    def test_state_rules_still_wait_for_default_for(self):
        self.assertEqual(self.of(self.feed(gpu_temperature=[90.0] * 4), AnomalyType.GPU_TEMP_HIGH), [])
        self.assertEqual(len(self.of(self.feed(gpu_temperature=[90.0]), AnomalyType.GPU_TEMP_HIGH)), 1)


@_instant
class TestRuleContextFields(_Feeder):

    def test_every_rule_has_taxonomy_and_manual_item(self):
        for rule in rules.RULE_REGISTRY:
            self.assertTrue(rule.taxonomy.startswith("ANOM-"), rule.rule_id)
            self.assertTrue(rule.manual_items, rule.rule_id)
            self.assertEqual(rule.anomaly_type.value, rule.rule_id)

    def test_firing_and_resolved_carry_contract_fields(self):
        fired = self.feed(gpu_temperature=[90.0])
        resolved = self.feed(gpu_temperature=[70.0] * 2)
        for ctx in fired + resolved:
            self.assertEqual((ctx.taxonomy, ctx.source_path, ctx.model_version, ctx.operator_label),
                             ("ANOM-RES-05", "metric", config.RCA_MODEL_VERSION, None))
            self.assertEqual(ctx.evidence["manual_items"], ["#6"])
            self.assertEqual(ctx.evidence["signals"], ["gpu_temperature"])
        self.assertEqual([c.status for c in fired + resolved], ["firing", "resolved"])

    def test_evidence_error_does_not_block_detection(self):
        rule = next(r for r in rules.RULE_REGISTRY if r.rule_id == "RULE-GPU-PCIE-REPLAY")
        broken = rules.Rule(**{**rule.__dict__, "extra_evidence": lambda state: 1 / 0})
        with patch("src.rca.analyzer.RULE_REGISTRY", [broken]):
            ctxs = self.feed(gpu_pcie_replay_counter=[0.0, 5.0, 12.0, 18.0, 25.0])
        self.assertEqual(len(ctxs), 1)
        self.assertNotIn("pcie_replay_increase", ctxs[0].evidence)


if __name__ == "__main__":
    unittest.main(verbosity=2)
