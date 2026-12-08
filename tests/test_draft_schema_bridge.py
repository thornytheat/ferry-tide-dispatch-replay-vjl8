"""Unit tests for draft_schema_bridge v1/v2/v3 migration, DAG check, and config_hash cache."""

from __future__ import annotations

import math
import unittest

from ferry_berth_feats.draft_schema_bridge import (
    FEET_TO_METERS,
    DerivedGraphCycleError,
    DraftSchemaBridgeService,
    SchemaBridgeConfig,
)


class TestDraftSchemaBridge(unittest.TestCase):
    def test_multi_generation_v1_v2_v3_equivalence(self) -> None:
        bridge = DraftSchemaBridgeService(SchemaBridgeConfig(contract_version=3, config_hash="cfg-a"))
        draft_m = 4.8768
        draft_ft = draft_m / FEET_TO_METERS

        v1 = bridge.bridge_record(
            {
                "vehicle_id": "EQUIV-1",
                "schema_gen": "v1",
                "draft_ft": draft_ft,
                "gross_weight_kg": 36000.0,
                "axle_count": 3,
                "apron_delta_cm": 98.0,
            },
            tide_height_m=1.7,
        )
        v2 = bridge.bridge_record(
            {
                "vehicle_id": "EQUIV-2",
                "schema_gen": "v2",
                "draft_m": draft_m,
                "axle_load_kg": 12000.0,
                "ramp_grade_pct": 7.0,
            },
            tide_height_m=1.7,
        )
        v3 = bridge.bridge_record(
            {
                "vehicle_id": "EQUIV-3",
                "schema_gen": "v3",
                "vessel_draft_m": draft_m,
                "axle_load_ton": 12.0,
                "ramp_slope_deg": math.degrees(math.atan(0.07)),
            },
            tide_height_m=1.7,
        )
        self.assertAlmostEqual(v1.vessel_draft_m, v2.vessel_draft_m, places=5)
        self.assertAlmostEqual(v2.vessel_draft_m, v3.vessel_draft_m, places=5)
        self.assertAlmostEqual(v1.axle_load_ton, 12.0, places=5)
        self.assertAlmostEqual(v2.axle_load_ton, 12.0, places=5)
        self.assertAlmostEqual(v1.ramp_slope_deg, v2.ramp_slope_deg, places=3)

    def test_derived_graph_cycle_rejected_with_path(self) -> None:
        cyclic_graph = {
            "ukc_margin_m": ["effective_clearance_ratio", "vessel_draft_m"],
            "effective_clearance_ratio": ["stow_stress_index"],
            "stow_stress_index": ["ukc_margin_m"],
        }
        bridge = DraftSchemaBridgeService(SchemaBridgeConfig(derived_feature_graph=cyclic_graph))
        with self.assertRaises(DerivedGraphCycleError) as ctx:
            bridge.bridge_record({"vehicle_id": "CYC-1", "vessel_draft_m": 4.5})
        self.assertGreaterEqual(len(ctx.exception.cycle_path), 2)
        self.assertEqual(ctx.exception.cycle_path[0], ctx.exception.cycle_path[-1])

    def test_self_loop_in_derived_graph_rejected(self) -> None:
        self_loop = {"ukc_margin_m": ["ukc_margin_m", "tide_height_m"]}
        bridge = DraftSchemaBridgeService(SchemaBridgeConfig(derived_feature_graph=self_loop))
        with self.assertRaises(DerivedGraphCycleError) as ctx:
            bridge.validate_and_toposort_graph()
        self.assertEqual(ctx.exception.cycle_path, ["ukc_margin_m", "ukc_margin_m"])

    def test_topological_evaluation_order_respects_dependencies(self) -> None:
        bridge = DraftSchemaBridgeService()
        order = bridge.validate_and_toposort_graph()
        self.assertLess(order.index("ukc_margin_m"), order.index("effective_clearance_ratio"))
        self.assertLess(order.index("effective_clearance_ratio"), order.index("stow_stress_index"))
        self.assertLess(order.index("ramp_slope_deg"), order.index("stow_stress_index"))

    def test_config_hash_cache_hit_and_invalidation(self) -> None:
        bridge = DraftSchemaBridgeService(SchemaBridgeConfig(contract_version=3, config_hash="hash-v3"))
        payload = {"vehicle_id": "CACHE-1", "vessel_draft_m": 4.8, "axle_load_ton": 12.0, "ramp_slope_deg": 3.5}
        first = bridge.bridge_record(payload)
        second = bridge.bridge_record(payload)
        self.assertFalse(first.cache_hit)
        self.assertTrue(second.cache_hit)

        bridge.update_config(SchemaBridgeConfig(contract_version=4, config_hash="hash-v4", max_draft_m=6.0))
        third = bridge.bridge_record(payload)
        self.assertFalse(third.cache_hit)
        self.assertGreater(third.draft_utilization, first.draft_utilization)
        self.assertEqual(bridge.cache_stats()["invalidations"], 1)

    def test_low_ukc_and_non_positive_draft_warnings(self) -> None:
        bridge = DraftSchemaBridgeService(SchemaBridgeConfig(min_under_keel_clearance_m=1.5))
        res = bridge.bridge_record(
            {"vehicle_id": "WARN-1", "vessel_draft_m": -2.0, "axle_load_ton": -5.0},
            tide_height_m=0.0,
            chart_depth_m=1.2,
        )
        self.assertIn("NON_POSITIVE_DRAFT_CLAMPED", res.warnings)
        self.assertIn("NEGATIVE_AXLE_CLAMPED", res.warnings)
        self.assertIn("LOW_UKC_CLEARANCE", res.warnings)


if __name__ == "__main__":
    unittest.main()
