"""Contracts for 3-tier tide-gauge outage fallback multiplexer and OOD anomaly detector."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

DEFAULT_TEMPERATURE = 1.35
DEFAULT_OOD_ENERGY_THRESHOLD = 6.5
DEFAULT_OOD_Z_THRESHOLD = 4.5

RISK_LABELS: tuple[str, ...] = ("SAFE_STOW", "CAUTION_TRIM", "HOLD_SURGE")


@dataclass(frozen=True)
class RouteHydroBaseline:
    """Historical route hydrological baseline and neighbor corridor buoy topology."""

    route_code: str
    apron_elev_m: float
    chart_depth_m: float
    primary_gauge_id: str
    corridor_buoy_ids: list[str]
    corridor_buoy_offset_m: dict[str, float]
    historical_tide_baseline_m: float
    historical_swell_baseline_m: float
    historical_tide_std_m: float
    historical_swell_std_m: float
    max_stale_minutes: float = 18.0


@dataclass(frozen=True)
class TideObservation:
    """Telemetry snapshot for either a primary tide gauge or corridor buoy."""

    station_id: str
    status: str  # ONLINE | OFFLINE | MAINTENANCE | CORRUPT
    age_minutes: float
    tide_height_m: float | None
    swell_height_m: float | None
    wind_cross_mps: float = 4.0
    berth_surge_cm: float = 6.0


@dataclass(frozen=True)
class GaugeMuxConfig:
    """Contract-bound configuration for gauge outage fallback and OOD rejection."""

    contract_version: int = 3
    config_hash: str = "default-hash"
    temperature: float = DEFAULT_TEMPERATURE
    ood_energy_threshold: float = DEFAULT_OOD_ENERGY_THRESHOLD
    ood_z_threshold: float = DEFAULT_OOD_Z_THRESHOLD
    max_physical_tide_m: float = 10.5
    min_physical_tide_m: float = -4.5


@dataclass(frozen=True)
class GaugeMuxDecision:
    """Resolved hydrological state with provenance tier, calibrated risk probs, and OOD status."""

    route_code: str
    selected_tier: str  # LIVE_SENSOR | CORRIDOR_BUOY | ROUTE_BASELINE
    source_station_id: str
    resolved_tide_m: float
    resolved_swell_m: float
    base_confidence: float
    calibrated_probs: dict[str, float]
    free_energy: float
    z_norm: float
    ood_rejected: bool
    reason_codes: list[str]
    contract_version: int
    config_hash: str
    cache_hit: bool = False
    diagnostics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        """Serialize mux decision to JSON-compatible dictionary."""
        return {
            "route_code": self.route_code,
            "selected_tier": self.selected_tier,
            "source_station_id": self.source_station_id,
            "resolved_tide_m": round(self.resolved_tide_m, 6),
            "resolved_swell_m": round(self.resolved_swell_m, 6),
            "base_confidence": round(self.base_confidence, 4),
            "calibrated_probs": {k: round(v, 6) for k, v in self.calibrated_probs.items()},
            "free_energy": round(self.free_energy, 6),
            "z_norm": round(self.z_norm, 6),
            "ood_rejected": self.ood_rejected,
            "reason_codes": list(self.reason_codes),
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "cache_hit": self.cache_hit,
            "diagnostics": dict(self.diagnostics),
        }
