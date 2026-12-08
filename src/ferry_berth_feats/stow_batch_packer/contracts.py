"""Contracts for batch-invariant Ro-Ro stowage feature frame packing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision

FEATURE_NAMES: tuple[str, ...] = (
    "vessel_draft_m",
    "axle_load_ton",
    "ramp_slope_deg",
    "draft_utilization",
    "axle_load_ratio",
    "ukc_margin_m",
    "effective_clearance_ratio",
    "stow_stress_index",
    "resolved_tide_m",
    "resolved_swell_m",
)

# Locked inference standardization statistics ensure batch=1 matches batch=N identically
LOCKED_FEATURE_MEANS: tuple[float, ...] = (4.65, 11.2, 4.1, 0.68, 0.61, 2.85, 0.62, 0.52, 1.75, 0.72)
LOCKED_FEATURE_STDS: tuple[float, ...] = (0.85, 4.2, 1.8, 0.14, 0.22, 0.95, 0.24, 0.21, 0.55, 0.35)


@dataclass(frozen=True)
class StowPackRequest:
    """Single berth dispatch request containing variable-length vehicle features and mux state."""

    request_id: str
    route_code: str
    vehicles: list[BridgedVehicleFeatures]
    mux_decision: GaugeMuxDecision
    padding_poison_vectors: list[list[float]] = field(default_factory=list)


@dataclass(frozen=True)
class PackedBerthFrame:
    """Batch-invariant packed feature frame for one berth request."""

    request_id: str
    route_code: str
    valid_count: int
    padded_length: int
    valid_mask: list[int]
    standardized_slots: list[list[float]]
    slot_risk_scores: list[float]
    berth_mean_vector: list[float]
    berth_max_stress: float
    berth_stow_score: float
    selected_tier: str
    ood_rejected: bool
    contract_version: int
    config_hash: str
    frame_digest: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize packed frame to JSON-compatible dict."""
        return {
            "request_id": self.request_id,
            "route_code": self.route_code,
            "valid_count": self.valid_count,
            "padded_length": self.padded_length,
            "valid_mask": list(self.valid_mask),
            "standardized_slots": [[round(x, 8) for x in row] for row in self.standardized_slots],
            "slot_risk_scores": [round(s, 8) for s in self.slot_risk_scores],
            "berth_mean_vector": [round(x, 8) for x in self.berth_mean_vector],
            "berth_max_stress": round(self.berth_max_stress, 8),
            "berth_stow_score": round(self.berth_stow_score, 8),
            "selected_tier": self.selected_tier,
            "ood_rejected": self.ood_rejected,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "frame_digest": self.frame_digest,
        }


@dataclass(frozen=True)
class PackedBatchResult:
    """Packed rectangular batch of berth frames."""

    batch_size: int
    max_slots: int
    feature_dim: int
    frames: list[PackedBerthFrame]
    batch_digest: str
