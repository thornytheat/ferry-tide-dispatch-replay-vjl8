"""Data contracts for ferry schema & binning contract versioning vault."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class ContractUpgradeSpec:
    """Parameters for optimistic contract upgrade."""

    expected_version: int
    version_tag: str | None = None
    draft_unit: str | None = None
    max_draft_m: float | None = None
    min_under_keel_clearance_m: float | None = None
    axle_load_limit_ton: float | None = None
    ramp_angle_limit_deg: float | None = None
    temperature: float | None = None
    ood_energy_threshold: float | None = None
    binning_edges: dict[str, list[float]] | None = None
    derived_feature_graph: dict[str, list[str]] | None = None
    change_note: str = "operator_upgrade"


@dataclass(frozen=True)
class ContractMutationReport:
    """Result of contract upgrade or rollback including cache invalidation ledger."""

    action: str
    previous_version: int
    active_version: int
    version_tag: str
    config_hash: str
    invalidated_modules: list[str]
    cleared_cache_entries: dict[str, int]
    degraded_storage: bool
    fallback_reason: str | None
    payload: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize mutation report to JSON-compatible dictionary."""
        return {
            "action": self.action,
            "previous_version": self.previous_version,
            "active_version": self.active_version,
            "version_tag": self.version_tag,
            "config_hash": self.config_hash,
            "invalidated_modules": list(self.invalidated_modules),
            "cleared_cache_entries": dict(self.cleared_cache_entries),
            "degraded_storage": self.degraded_storage,
            "fallback_reason": self.fallback_reason,
            "payload": dict(self.payload),
        }


@dataclass(frozen=True)
class ContractHistoryView:
    """Active contract state and full revision log."""

    active_version: int
    version_tag: str
    config_hash: str
    degraded_storage: bool
    fallback_reason: str | None
    active_path: str
    revisions: list[dict[str, Any]]
