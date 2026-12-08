"""Causal point-in-time Ro-Ro boarding stream guard preventing future label leakage."""

from __future__ import annotations

from .contracts import (
    FUTURE_LEAK_FIELDS,
    NULL_SENTINELS,
    CausalGuardConfig,
    CausalStreamResult,
    GuardedVehicleRecord,
    parse_utc_epoch,
)
from .service import RoroStreamGuardService

__all__ = [
    "FUTURE_LEAK_FIELDS",
    "NULL_SENTINELS",
    "CausalGuardConfig",
    "CausalStreamResult",
    "GuardedVehicleRecord",
    "RoroStreamGuardService",
    "parse_utc_epoch",
]
