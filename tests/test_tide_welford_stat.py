"""Unit tests for tide_welford_stat online variance stability and zero-div protection."""

from __future__ import annotations

import math
import unittest

from ferry_berth_feats.tide_welford_stat import TideWelfordStatService


class TestTideWelfordStat(unittest.TestCase):
    def test_large_datum_offset_and_constant_zero_variance(self) -> None:
        rows = [
            {"sample_id": "S1", "tide_height_m": 100000.01, "swell_height_m": 0.5, "wind_cross_mps": 4.0, "berth_surge_cm": 7.5},
            {"sample_id": "S2", "tide_height_m": 100000.02, "swell_height_m": 0.5, "wind_cross_mps": 4.0, "berth_surge_cm": 7.5},
            {"sample_id": "S3", "tide_height_m": 100000.03, "swell_height_m": 0.5, "wind_cross_mps": 4.0, "berth_surge_cm": 7.5},
            {"sample_id": "S4", "tide_height_m": 100000.04, "swell_height_m": 0.5, "wind_cross_mps": 4.0, "berth_surge_cm": 7.5},
        ]
        svc = TideWelfordStatService()
        report = svc.fit_and_standardize(rows)
        self.assertIn("ZERO_VARIANCE_CHANNEL", report.warning_codes)
        self.assertIn("swell_height_m", report.zero_variance_channels)
        self.assertIn("berth_surge_cm", report.zero_variance_channels)

        tide_stats = report.channel_stats["tide_height_m"]
        self.assertAlmostEqual(tide_stats["mean"], 100000.025, places=6)
        self.assertGreater(tide_stats["population_variance"], 0.0)
        for sample in report.standardized_samples:
            self.assertTrue(math.isfinite(sample.z_norm))
            self.assertEqual(sample.z_scores["swell_height_m"], 0.0)

    def test_decimal_oracle_reconciliation_under_extreme_offset(self) -> None:
        values = [1e5 + 0.001 * i for i in range(1, 51)]
        audit = TideWelfordStatService.verify_against_decimal_oracle(values)
        self.assertLess(audit["mean_abs_err"], 1e-8)
        self.assertLess(audit["var_abs_err"], 1e-8)
        self.assertLess(audit["std_abs_err"], 1e-8)

    def test_parallel_chan_merge_matches_single_pass(self) -> None:
        rows_a = [{"tide_height_m": 1.2 + 0.1 * i, "swell_height_m": 0.4 + 0.05 * i} for i in range(6)]
        rows_b = [{"tide_height_m": 2.1 + 0.08 * i, "swell_height_m": 0.9 - 0.03 * i} for i in range(5)]

        full = TideWelfordStatService(channels=("tide_height_m", "swell_height_m"))
        full.fit_rows(rows_a + rows_b)

        part_a = TideWelfordStatService(channels=("tide_height_m", "swell_height_m"))
        part_a.fit_rows(rows_a)
        part_b = TideWelfordStatService(channels=("tide_height_m", "swell_height_m"))
        part_b.fit_rows(rows_b)
        part_a.merge_states(part_b)

        stats_full = full.snapshot_stats()
        stats_merged = part_a.snapshot_stats()
        for ch in ("tide_height_m", "swell_height_m"):
            self.assertAlmostEqual(stats_full[ch]["mean"], stats_merged[ch]["mean"], places=10)
            self.assertAlmostEqual(stats_full[ch]["population_variance"], stats_merged[ch]["population_variance"], places=10)

    def test_lock_prevents_test_time_mutation(self) -> None:
        svc = TideWelfordStatService()
        svc.fit_rows([{"tide_height_m": 1.5, "swell_height_m": 0.5}], lock_after=True)
        self.assertTrue(svc.is_locked())
        with self.assertRaises(RuntimeError):
            svc.fit_rows([{"tide_height_m": 3.0}])

    def test_empty_telemetry_batch_returns_safe_warning(self) -> None:
        svc = TideWelfordStatService()
        report = svc.fit_and_standardize([])
        self.assertEqual(report.row_count, 0)
        self.assertIn("EMPTY_TELEMETRY_BATCH", report.warning_codes)

    def test_non_finite_values_safely_imputed_during_standardization(self) -> None:
        svc = TideWelfordStatService()
        svc.fit_rows([
            {"tide_height_m": 1.6, "swell_height_m": 0.6},
            {"tide_height_m": 1.8, "swell_height_m": 0.8},
        ])
        sample = svc.standardize_row({"tide_height_m": float("nan"), "swell_height_m": None})
        self.assertAlmostEqual(sample.z_scores["tide_height_m"], 0.0, places=9)
        self.assertTrue(math.isfinite(sample.z_norm))


if __name__ == "__main__":
    unittest.main()
