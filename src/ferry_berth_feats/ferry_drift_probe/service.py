"""Offline PSI, KS, ECE, and PR-AUC probe handling empty slices and all-negative buckets."""

from __future__ import annotations

import bisect
import math
from typing import Any

from ferry_berth_feats.stow_batch_packer.contracts import PackedBerthFrame

from .contracts import (
    DEFAULT_PSI_BINS,
    PSI_EPS,
    CalibrationMetrics,
    DriftProbeReport,
    FeatureDriftMetric,
    SliceProbeMetric,
)


class FerryDriftProbeService:
    """Evaluates offline feature drift (PSI/KS) and overload probability calibration safely."""

    def __init__(self, psi_bins: int = DEFAULT_PSI_BINS) -> None:
        self.psi_bins = max(2, int(psi_bins))

    def compute_ks(self, baseline_vals: list[float], current_vals: list[float]) -> float:
        """Exact two-sample Kolmogorov-Smirnov statistic."""
        if not baseline_vals or not current_vals:
            return 0.0
        a = sorted(baseline_vals)
        b = sorted(current_vals)
        n_a = len(a)
        n_b = len(b)
        i = 0
        j = 0
        max_diff = 0.0
        while i < n_a and j < n_b:
            v = min(a[i], b[j])
            while i < n_a and a[i] <= v:
                i += 1
            while j < n_b and b[j] <= v:
                j += 1
            diff = abs((i / float(n_a)) - (j / float(n_b)))
            if diff > max_diff:
                max_diff = diff
        return max_diff

    def compute_psi(
        self,
        baseline_vals: list[float],
        current_vals: list[float],
    ) -> tuple[float, str]:
        """Compute quantile-binned Population Stability Index with zero-bucket smoothing."""
        if not baseline_vals:
            return 0.0, "EMPTY_BASELINE"
        if not current_vals:
            return 0.0, "EMPTY_CURRENT"

        sorted_base = sorted(baseline_vals)
        lo = sorted_base[0]
        hi = sorted_base[-1]
        if math.isclose(lo, hi, abs_tol=1e-12):
            same_ratio = sum(1 for x in current_vals if math.isclose(x, lo, abs_tol=1e-9)) / float(len(current_vals))
            if math.isclose(same_ratio, 1.0, abs_tol=1e-9):
                return 0.0, "CONSTANT_DISTRIBUTION"
            # Base was constant, current diverged
            p_hit = max(PSI_EPS, same_ratio)
            p_miss = max(PSI_EPS, 1.0 - same_ratio)
            psi_val = (1.0 - PSI_EPS - p_hit) * math.log((1.0 - PSI_EPS) / p_hit) + (PSI_EPS - p_miss) * math.log(
                PSI_EPS / p_miss
            )
            return abs(psi_val), "CONSTANT_DISTRIBUTION"

        edges: list[float] = []
        for b_idx in range(1, self.psi_bins):
            q_pos = (len(sorted_base) - 1) * (b_idx / float(self.psi_bins))
            lo_i = int(math.floor(q_pos))
            hi_i = min(len(sorted_base) - 1, lo_i + 1)
            frac = q_pos - lo_i
            edge = sorted_base[lo_i] * (1.0 - frac) + sorted_base[hi_i] * frac
            if not edges or edge > edges[-1] + 1e-12:
                edges.append(edge)

        num_buckets = len(edges) + 1
        base_counts = [0] * num_buckets
        curr_counts = [0] * num_buckets
        for val in baseline_vals:
            base_counts[bisect.bisect_right(edges, val)] += 1
        for val in current_vals:
            curr_counts[bisect.bisect_right(edges, val)] += 1

        psi = 0.0
        n_b = float(len(baseline_vals))
        n_c = float(len(current_vals))
        for idx in range(num_buckets):
            p_i = max(PSI_EPS, base_counts[idx] / n_b)
            q_i = max(PSI_EPS, curr_counts[idx] / n_c)
            psi += (q_i - p_i) * math.log(q_i / p_i)
        return max(0.0, psi), "OK"

    def evaluate_feature_drift(
        self,
        baseline_map: dict[str, list[float]],
        current_map: dict[str, list[float]],
    ) -> list[FeatureDriftMetric]:
        """Evaluate PSI & KS across all feature channels present in baseline or current."""
        all_names = sorted(set(baseline_map.keys()) | set(current_map.keys()))
        results: list[FeatureDriftMetric] = []
        for name in all_names:
            b_vals = [float(x) for x in baseline_map.get(name, []) if math.isfinite(float(x))]
            c_vals = [float(x) for x in current_map.get(name, []) if math.isfinite(float(x))]
            psi, status = self.compute_psi(b_vals, c_vals)
            ks = self.compute_ks(b_vals, c_vals)
            if status in {"EMPTY_BASELINE", "EMPTY_CURRENT"}:
                alert = "STABLE"
            elif psi >= 0.25 or ks >= 0.30:
                alert = "DRIFT_ALERT"
            elif psi >= 0.10 or ks >= 0.18:
                alert = "WATCH"
            else:
                alert = "STABLE"
            results.append(
                FeatureDriftMetric(
                    feature_name=name,
                    status=status,
                    psi=psi,
                    ks_statistic=ks,
                    alert_level=alert,
                    baseline_count=len(b_vals),
                    current_count=len(c_vals),
                )
            )
        return results

    def evaluate_calibration_slice(
        self,
        probs: list[float],
        labels: list[int],
        num_bins: int = 5,
    ) -> CalibrationMetrics:
        """Compute ECE, Brier, PR-AUC, and F1 with explicit handling for empty/all-negative slices."""
        n = min(len(probs), len(labels))
        if n == 0:
            return CalibrationMetrics(
                status="EMPTY_SLICE",
                sample_count=0,
                positive_count=0,
                negative_count=0,
                ece=0.0,
                brier_score=0.0,
                pr_auc=None,
                f1_at_half=None,
            )

        pairs = [
            (max(0.0, min(1.0, float(probs[i]))), 1 if int(labels[i]) > 0 else 0)
            for i in range(n)
        ]
        pos_count = sum(lbl for _, lbl in pairs)
        neg_count = n - pos_count

        brier = sum((p - y) ** 2 for p, y in pairs) / float(n)
        # Binned ECE
        bin_totals = [0] * num_bins
        bin_prob_sums = [0.0] * num_bins
        bin_label_sums = [0.0] * num_bins
        for p, y in pairs:
            b_idx = min(num_bins - 1, int(p * num_bins))
            bin_totals[b_idx] += 1
            bin_prob_sums[b_idx] += p
            bin_label_sums[b_idx] += float(y)

        ece = 0.0
        for b_idx in range(num_bins):
            cnt = bin_totals[b_idx]
            if cnt == 0:
                continue
            avg_conf = bin_prob_sums[b_idx] / float(cnt)
            avg_acc = bin_label_sums[b_idx] / float(cnt)
            ece += (cnt / float(n)) * abs(avg_acc - avg_conf)

        if pos_count == 0:
            return CalibrationMetrics(
                status="ALL_NEGATIVE_BUCKET",
                sample_count=n,
                positive_count=0,
                negative_count=neg_count,
                ece=ece,
                brier_score=brier,
                pr_auc=None,
                f1_at_half=None,
            )

        # Compute F1 at 0.5 threshold safely
        tp = sum(1 for p, y in pairs if p >= 0.5 and y == 1)
        fp = sum(1 for p, y in pairs if p >= 0.5 and y == 0)
        fn = sum(1 for p, y in pairs if p < 0.5 and y == 1)
        f1_denom = 2 * tp + fp + fn
        f1 = (2.0 * tp / float(f1_denom)) if f1_denom > 0 else 0.0

        # Step-wise PR-AUC sorted by descending predicted probability
        sorted_pairs = sorted(pairs, key=lambda item: item[0], reverse=True)
        pr_auc = 0.0
        cum_tp = 0
        cum_fp = 0
        prev_recall = 0.0
        for _, y in sorted_pairs:
            if y == 1:
                cum_tp += 1
            else:
                cum_fp += 1
            precision = cum_tp / float(cum_tp + cum_fp)
            recall = cum_tp / float(pos_count)
            pr_auc += precision * (recall - prev_recall)
            prev_recall = recall

        status = "ALL_POSITIVE_BUCKET" if neg_count == 0 else "OK"
        return CalibrationMetrics(
            status=status,
            sample_count=n,
            positive_count=pos_count,
            negative_count=neg_count,
            ece=ece,
            brier_score=brier,
            pr_auc=pr_auc,
            f1_at_half=f1,
        )

    def run_probe(
        self,
        baseline_features: dict[str, list[float]],
        current_features: dict[str, list[float]],
        eval_records: list[dict[str, Any]],
    ) -> DriftProbeReport:
        """Run full offline PSI/KS drift + sliced calibration probe."""
        drifts = self.evaluate_feature_drift(baseline_features, current_features)
        probs = [float(r.get("predicted_risk_prob", 0.0)) for r in eval_records]
        labels = [int(r.get("actual_overload_label", 0)) for r in eval_records]
        global_cal = self.evaluate_calibration_slice(probs, labels)

        by_slice: dict[str, tuple[list[float], list[int]]] = {}
        for r in eval_records:
            s_name = str(r.get("slice_name") or r.get("route_code") or "DEFAULT_SLICE")
            p_list, l_list = by_slice.setdefault(s_name, ([], []))
            p_list.append(float(r.get("predicted_risk_prob", 0.0)))
            l_list.append(int(r.get("actual_overload_label", 0)))

        # Always preserve explicit empty slice if caller passed empty_slice_probe marker
        slice_metrics = [
            SliceProbeMetric(
                slice_name=s_name,
                metrics=self.evaluate_calibration_slice(p_list, l_list),
            )
            for s_name, (p_list, l_list) in sorted(by_slice.items())
        ]
        if not slice_metrics:
            slice_metrics.append(
                SliceProbeMetric(
                    slice_name="EMPTY_EVAL_SLICE",
                    metrics=self.evaluate_calibration_slice([], []),
                )
            )

        status_codes: set[str] = set()
        if global_cal.status != "OK":
            status_codes.add(global_cal.status)
        for sm in slice_metrics:
            if sm.metrics.status != "OK":
                status_codes.add(sm.metrics.status)
        for fd in drifts:
            if fd.status != "OK":
                status_codes.add(fd.status)
            if fd.alert_level == "DRIFT_ALERT":
                status_codes.add("FEATURE_DRIFT_ALERT")

        overall = "DRIFT_ALERT" if any(d.alert_level == "DRIFT_ALERT" for d in drifts) else (
            "WATCH" if any(d.alert_level == "WATCH" for d in drifts) else "STABLE"
        )
        return DriftProbeReport(
            overall_drift_status=overall,
            feature_drifts=drifts,
            global_calibration=global_cal,
            slice_calibrations=slice_metrics,
            status_codes=sorted(status_codes),
        )

    def summarize_frames_for_probe(self, frames: list[PackedBerthFrame]) -> dict[str, list[float]]:
        """Extract feature distributions from packed berth frames for drift comparison."""
        drafts: list[float] = []
        stress: list[float] = []
        stow_scores: list[float] = []
        for frame in frames:
            if frame.valid_count > 0:
                drafts.append(frame.berth_mean_vector[0])
                stress.append(frame.berth_max_stress)
                stow_scores.append(frame.berth_stow_score)
        return {
            "std_vessel_draft": drafts,
            "berth_max_stress": stress,
            "berth_stow_score": stow_scores,
        }
