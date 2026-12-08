"""Contracts for multi-generation vessel draft, axle load, and ramp angle bridge."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

FEET_TO_METERS = 0.3048
DEFAULT_RAMP_LENGTH_M = 14.0

BASE_FEATURE_NODES: frozenset[str] = frozenset(
    {
        "vessel_draft_m",
        "tide_height_m",
        "berth_apron_elev_m",
        "chart_depth_m",
        "axle_load_ton",
        "axle_load_ratio",
        "draft_utilization",
    }
)


class DerivedGraphCycleError(ValueError):
    """Raised when derived feature dependency graph contains a self-loop or directed cycle."""

    def __init__(self, cycle_path: list[str]) -> None:
        self.cycle_path = list(cycle_path)
        joined = " -> ".join(self.cycle_path)
        super().__init__(f"DERIVED_GRAPH_CYCLE: {joined}")


@dataclass(frozen=True)
class SchemaBridgeConfig:
    """Contract-bound configuration for multi-generation schema bridging."""

    contract_version: int = 3
    config_hash: str = "default-hash"
    max_draft_m: float = 6.8
    min_under_keel_clearance_m: float = 0.95
    axle_load_limit_ton: float = 18.5
    ramp_angle_limit_deg: float = 7.5
    ramp_length_m: float = DEFAULT_RAMP_LENGTH_M
    binning_edges: dict[str, list[float]] = field(
        default_factory=lambda: {
            "draft_utilization": [0.4, 0.6, 0.75, 0.88, 0.95],
            "axle_ratio": [0.3, 0.55, 0.75, 0.9, 1.0],
        }
    )
    derived_feature_graph: dict[str, list[str]] = field(
        default_factory=lambda: {
            "ukc_margin_m": ["tide_height_m", "vessel_draft_m"],
            "ramp_slope_deg": ["tide_height_m", "berth_apron_elev_m"],
            "effective_clearance_ratio": ["ukc_margin_m", "vessel_draft_m"],
            "stow_stress_index": ["axle_load_ratio", "ramp_slope_deg", "effective_clearance_ratio"],
        }
    )


@dataclass(frozen=True)
class BridgedVehicleFeatures:
    """Normalized v3 vehicle & berth compatibility feature vector."""

    vehicle_id: str
    source_schema_gen: str
    vessel_draft_m: float
    axle_load_ton: float
    ramp_slope_deg: float
    draft_utilization: float
    axle_load_ratio: float
    ukc_margin_m: float
    effective_clearance_ratio: float
    stow_stress_index: float
    draft_bin_idx: int
    axle_bin_idx: int
    derived_eval_order: list[str]
    contract_version: int
    config_hash: str
    cache_hit: bool = False
    warnings: list[str] = field(default_factory=list)
    extra_derived: dict[str, float] = field(default_factory=dict)

    def as_vector(self) -> list[float]:
        """Return deterministic fixed-order numeric vector for downstream packing."""
        return [
            self.vessel_draft_m,
            self.axle_load_ton,
            self.ramp_slope_deg,
            self.draft_utilization,
            self.axle_load_ratio,
            self.ukc_margin_m,
            self.effective_clearance_ratio,
            self.stow_stress_index,
        ]

    def to_dict(self) -> dict[str, Any]:
        """Serialize bridged features to JSON-ready dictionary."""
        return {
            "vehicle_id": self.vehicle_id,
            "source_schema_gen": self.source_schema_gen,
            "vessel_draft_m": round(self.vessel_draft_m, 6),
            "axle_load_ton": round(self.axle_load_ton, 6),
            "ramp_slope_deg": round(self.ramp_slope_deg, 6),
            "draft_utilization": round(self.draft_utilization, 6),
            "axle_load_ratio": round(self.axle_load_ratio, 6),
            "ukc_margin_m": round(self.ukc_margin_m, 6),
            "effective_clearance_ratio": round(self.effective_clearance_ratio, 6),
            "stow_stress_index": round(self.stow_stress_index, 6),
            "draft_bin_idx": self.draft_bin_idx,
            "axle_bin_idx": self.axle_bin_idx,
            "derived_eval_order": list(self.derived_eval_order),
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "warnings": list(self.warnings),
        }
