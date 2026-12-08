"""Three-tier tide-gauge outage fallback mux with OOD free-energy rejection and config_hash cache."""

from __future__ import annotations

from .contracts import (
    DEFAULT_OOD_ENERGY_THRESHOLD,
    DEFAULT_OOD_Z_THRESHOLD,
    DEFAULT_TEMPERATURE,
    GaugeMuxConfig,
    GaugeMuxDecision,
    RouteHydroBaseline,
    TideObservation,
)
from .service import GaugeOutageMuxService

__all__ = [
    "DEFAULT_OOD_ENERGY_THRESHOLD",
    "DEFAULT_OOD_Z_THRESHOLD",
    "DEFAULT_TEMPERATURE",
    "GaugeMuxConfig",
    "GaugeMuxDecision",
    "RouteHydroBaseline",
    "TideObservation",
    "GaugeOutageMuxService",
]
