"""Unit tests for ferry_drift_probe PSI/KS drift, calibration ECE, and empty/all-negative safety."""

from __future__ import annotations

import math
import unittest

from ferry_berth_feats.ferry_drift_probe import FerryDriftProbeService


class TestFerryDriftProbe(unittest.TestCase):
    def setUp(self) -> None:
        self.probe = FerryDriftProbeService(psi_bins=5)

    def test_empty_slice_and_all_negative_bucket_safe(self) -> None:
        empty_cal = self.probe.evaluate_calibration_slice([], [])
        self.assertEqual(empty_cal.status, "EMPTY_SLICE")
        self.assertEqual(empty_cal.sample_count, 0)
        self.assertIsNone(empty_cal.pr_auc)
        self.assertIsNone(empty_cal.f1_at_half)

        all_neg = self.probe.evaluate_calibration_slice([0.12, 0.25, 0.08], [0, 0, 0])
        self.assertEqual(all_neg.status, "ALL_NEGATIVE_BUCKET")
        self.assertEqual(all_neg.positive_count, 0)
        self.assertEqual(all_neg.negative_count, 3)
        self.assertTrue(math.isfinite(all_neg.ece))
        self.assertIsNone(all_neg.pr_auc)
        self.assertIsNone(all_neg.f1_at_half)

    def test_identical_distributions_yield_zero_psi_and_ks(self) -> None:
        base = [1.2, 1.4, 1.6, 1.8, 2.0, 2.2, 2.4, 2.6]
        psi, status = self.probe.compute_psi(base, list(base))
        ks = self.probe.compute_ks(base, list(base))
        self.assertEqual(status, "OK")
        self.assertAlmostEqual(psi, 0.0, places=6)
        self.assertAlmostEqual(ks, 0.0, places=6)

    def test_shifted_distribution_triggers_drift_alert(self) -> None:
        base = {"draft_m": [4.2, 4.3, 4.4, 4.5, 4.6, 4.7, 4.8, 4.9]}
        shifted = {"draft_m": [5.8, 5.9, 6.0, 6.1, 6.2, 6.3, 6.4, 6.5]}
        report = self.probe.run_probe(
            baseline_features=base,
            current_features=shifted,
            eval_records=[
                {"slice_name": "S1", "predicted_risk_prob": 0.9, "actual_overload_label": 1},
                {"slice_name": "S1", "predicted_risk_prob": 0.1, "actual_overload_label": 0},
            ],
        )
        self.assertEqual(report.overall_drift_status, "DRIFT_ALERT")
        self.assertIn("FEATURE_DRIFT_ALERT", report.status_codes)
        self.assertGreater(report.feature_drifts[0].psi, 0.25)
        self.assertAlmostEqual(report.feature_drifts[0].ks_statistic, 1.0, places=6)

    def test_constant_baseline_distribution_handled_without_div0(self) -> None:
        psi_same, st_same = self.probe.compute_psi([1.5, 1.5, 1.5], [1.5, 1.5, 1.5])
        psi_diff, st_diff = self.probe.compute_psi([1.5, 1.5, 1.5], [2.5, 2.6, 2.7])
        self.assertEqual(st_same, "CONSTANT_DISTRIBUTION")
        self.assertAlmostEqual(psi_same, 0.0, places=6)
        self.assertEqual(st_diff, "CONSTANT_DISTRIBUTION")
        self.assertGreater(psi_diff, 0.0)

    def test_empty_feature_lists_return_explicit_empty_status(self) -> None:
        drifts = self.probe.evaluate_feature_drift({"tide": []}, {"tide": [1.2, 1.4]})
        self.assertEqual(drifts[0].status, "EMPTY_BASELINE")
        drifts2 = self.probe.evaluate_feature_drift({"tide": [1.2, 1.4]}, {"tide": []})
        self.assertEqual(drifts2[0].status, "EMPTY_CURRENT")

    def test_well_calibrated_slice_computes_pr_auc_and_low_ece(self) -> None:
        records = [
            {"slice_name": "XK", "predicted_risk_prob": 0.92, "actual_overload_label": 1},
            {"slice_name": "XK", "predicted_risk_prob": 0.85, "actual_overload_label": 1},
            {"slice_name": "XK", "predicted_risk_prob": 0.15, "actual_overload_label": 0},
            {"slice_name": "XK", "predicted_risk_prob": 0.08, "actual_overload_label": 0},
        ]
        rep = self.probe.run_probe({"x": [1.0, 2.0]}, {"x": [1.1, 1.9]}, records)
        self.assertEqual(rep.global_calibration.status, "OK")
        self.assertAlmostEqual(rep.global_calibration.pr_auc or 0.0, 1.0, places=6)
        self.assertAlmostEqual(rep.global_calibration.f1_at_half or 0.0, 1.0, places=6)
        self.assertLess(rep.global_calibration.ece, 0.15)


if __name__ == "__main__":
    unittest.main()
