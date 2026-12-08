"""Contracts for offline PSI/KS feature drift and calibration safety probe."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DEFAULT_PSI_BINS = 5
PSI_EPS = 1e-6


@dataclass(frozen=True)
class FeatureDriftMetric:
    """PSI and two-sample KS drift result for a single continuous feature."""

    feature_name: str
    status: str  # OK | EMPTY_BASELINE | EMPTY_CURRENT | CONSTANT_DISTRIBUTION
    psi: float
    ks_statistic: float
    alert_level: str  # STABLE | WATCH | DRIFT_ALERT
    baseline_count: int
    current_count: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize feature drift metric."""
        return {
            "feature_name": self.feature_name,
            "status": self.status,
            "psi": round(self.psi, 6),
            "ks_statistic": round(self.ks_statistic, 6),
            "alert_level": self.alert_level,
            "baseline_count": self.baseline_count,
            "current_count": self.current_count,
        }


@dataclass(frozen=True)
class CalibrationMetrics:
    """Calibration ECE, Brier score, and overload PR-AUC/F1 metrics."""

    status: str  # OK | EMPTY_SLICE | ALL_NEGATIVE_BUCKET | ALL_POSITIVE_BUCKET
    sample_count: int
    positive_count: int
    negative_count: int
    ece: float
    brier_score: float
    pr_auc: float | None
    f1_at_half: float | None

    def to_dict(self) -> dict[str, Any]:
        """Serialize calibration metrics."""
        return {
            "status": self.status,
            "sample_count": self.sample_count,
            "positive_count": self.positive_count,
            "negative_count": self.negative_count,
            "ece": round(self.ece, 6),
            "brier_score": round(self.brier_score, 6),
            "pr_auc": None if self.pr_auc is None else round(self.pr_auc, 6),
            "f1_at_half": None if self.f1_at_half is None else round(self.f1_at_half, 6),
        }


@dataclass(frozen=True)
class SliceProbeMetric:
    """Per-route or per-tier calibration & imbalance evaluation slice."""

    slice_name: str
    metrics: CalibrationMetrics

    def to_dict(self) -> dict[str, Any]:
        """Serialize slice probe metric."""
        out = self.metrics.to_dict()
        out["slice_name"] = self.slice_name
        return out


@dataclass(frozen=True)
class DriftProbeReport:
    """Complete offline drift & calibration probe report."""

    overall_drift_status: str
    feature_drifts: list[FeatureDriftMetric]
    global_calibration: CalibrationMetrics
    slice_calibrations: list[SliceProbeMetric]
    status_codes: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize complete drift probe report."""
        return {
            "overall_drift_status": self.overall_drift_status,
            "feature_drifts": [f.to_dict() for f in self.feature_drifts],
            "global_calibration": self.global_calibration.to_dict(),
            "slice_calibrations": [s.to_dict() for s in self.slice_calibrations],
            "status_codes": list(self.status_codes),
        }
