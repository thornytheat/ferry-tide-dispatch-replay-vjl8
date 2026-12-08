"""Data contracts for Welford tidal telemetry online statistics."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Any

DEFAULT_WELFORD_EPS = 1e-8
TELEMETRY_CHANNELS: tuple[str, ...] = (
    "tide_height_m",
    "swell_height_m",
    "wind_cross_mps",
    "berth_surge_cm",
)


@dataclass
class ChannelWelfordState:
    """Mutable single-pass Welford accumulator for one telemetry channel."""

    channel: str
    count: int = 0
    mean: float = 0.0
    sum_sq_diff: float = 0.0
    min_val: float = math.inf
    max_val: float = -math.inf

    def update(self, value: float) -> None:
        """Update running mean and centered squared-difference accumulator."""
        if not math.isfinite(value):
            raise ValueError(f"Non-finite telemetry value on channel {self.channel}: {value}")
        self.count += 1
        delta = value - self.mean
        self.mean += delta / float(self.count)
        delta2 = value - self.mean
        self.sum_sq_diff += delta * delta2
        if value < self.min_val:
            self.min_val = value
        if value > self.max_val:
            self.max_val = value

    def population_variance(self) -> float:
        """Return non-negative population variance."""
        if self.count <= 0:
            return 0.0
        return max(0.0, self.sum_sq_diff / float(self.count))

    def sample_variance(self) -> float:
        """Return non-negative Bessel-corrected sample variance."""
        if self.count <= 1:
            return 0.0
        return max(0.0, self.sum_sq_diff / float(self.count - 1))

    def std_with_eps(self, eps: float = DEFAULT_WELFORD_EPS) -> float:
        """Compute stabilized standard deviation with floor inside sqrt."""
        return math.sqrt(self.population_variance() + max(1e-15, eps))

    def is_zero_variance(self, tol: float = 1e-12) -> bool:
        """Return True if observed channel values are constant or empty."""
        return self.count <= 1 or self.population_variance() <= tol

    def to_dict(self, eps: float = DEFAULT_WELFORD_EPS) -> dict[str, Any]:
        """Serialize channel statistics."""
        return {
            "channel": self.channel,
            "count": self.count,
            "mean": round(self.mean, 8),
            "population_variance": round(self.population_variance(), 10),
            "std_stabilized": round(self.std_with_eps(eps), 8),
            "zero_variance": self.is_zero_variance(),
            "min_val": None if self.count == 0 else self.min_val,
            "max_val": None if self.count == 0 else self.max_val,
        }


@dataclass(frozen=True)
class TideStandardizedSample:
    """Standardized telemetry sample with channel Z-scores and aggregate Z-norm."""

    sample_id: str
    raw_values: dict[str, float]
    z_scores: dict[str, float]
    z_norm: float
    zero_variance_channels: list[str]

    def to_dict(self) -> dict[str, Any]:
        """Serialize standardized sample."""
        return {
            "sample_id": self.sample_id,
            "raw_values": {k: round(v, 6) for k, v in self.raw_values.items()},
            "z_scores": {k: round(v, 6) for k, v in self.z_scores.items()},
            "z_norm": round(self.z_norm, 6),
            "zero_variance_channels": list(self.zero_variance_channels),
        }


@dataclass(frozen=True)
class WelfordBatchReport:
    """Summary of Welford fitting and standardization across tidal telemetry rows."""

    row_count: int
    eps: float
    channel_stats: dict[str, dict[str, Any]]
    standardized_samples: list[TideStandardizedSample]
    zero_variance_channels: list[str]
    warning_codes: list[str] = field(default_factory=list)
