"""Contracts and UTC normalization primitives for Ro-Ro causal stream guard."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

FUTURE_LEAK_FIELDS: tuple[str, ...] = (
    "actual_departure_ts",
    "boarding_delay_min",
    "post_sailing_dwell_min",
    "actual_ramp_clear_ts",
    "actual_berth_turnaround_min",
    "post_voyage_delay_label",
    "future_berth_occupancy",
)

NULL_SENTINELS: frozenset[str] = frozenset({"", "-", "N/A", "NA", "NULL", "null", "None", "未知"})

FULLWIDTH_DIGITS = str.maketrans("０１２３４５６７８９．，－＋", "0123456789.,-+")


def normalize_numeric_text(raw: Any, default: float | None = None) -> float | None:
    """Parse dirty numeric fields with fullwidth digits, thousands separators, and null sentinels."""
    if raw is None or isinstance(raw, bool):
        return default
    if isinstance(raw, (int, float)):
        return float(raw)
    text = str(raw).replace("\ufeff", "").replace("\u200b", "").strip()
    text = text.translate(FULLWIDTH_DIGITS).replace(",", "")
    if text in NULL_SENTINELS:
        return default
    for suffix in ("ton", "t", "m", "ft", "deg", "cm", "kg", "min"):
        if text.lower().endswith(suffix):
            text = text[: -len(suffix)].strip()
            break
    try:
        return float(text)
    except ValueError:
        return default


def parse_utc_epoch(value: Any) -> float:
    """Convert numeric epoch or ISO-8601 string (with Z/+08:00/etc.) to UTC epoch seconds."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return float(value)
    if not isinstance(value, str):
        raise ValueError(f"Unsupported timestamp type: {type(value).__name__}")
    cleaned = value.replace("\ufeff", "").strip()
    if not cleaned or cleaned in NULL_SENTINELS:
        raise ValueError("Empty timestamp value")
    try:
        return float(cleaned)
    except ValueError:
        pass
    iso_text = cleaned[:-1] + "+00:00" if cleaned.endswith("Z") else cleaned
    dt = datetime.fromisoformat(iso_text)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc).timestamp()


@dataclass(frozen=True)
class CausalGuardConfig:
    """Configuration for strict point-in-time causal feature cutoff."""

    lookback_horizon_sec: float = 14400.0
    allow_equal_decision_ts: bool = True
    drop_corrupt_timestamps: bool = True


@dataclass(frozen=True)
class GuardedVehicleRecord:
    """Sanitized vehicle boarding record strictly bounded by decision_ts."""

    vehicle_id: str
    route_code: str
    berth_id: str
    event_ts: float
    lane_position: int
    vehicle_class: str
    schema_gen: str
    payload: dict[str, Any]
    historical_delay_prior_min: float


@dataclass(frozen=True)
class CausalStreamResult:
    """Output of point-in-time causal stream filtering and history aggregation."""

    decision_ts: float
    route_code: str
    accepted_records: list[GuardedVehicleRecord]
    pruned_future_count: int
    dropped_stale_count: int
    dropped_invalid_count: int
    stripped_leak_fields: list[str]
    reason_codes: list[str]
    rolling_queue_load_ton: float
    rolling_mean_delay_prior_min: float
    causal_digest: str
    metadata: dict[str, Any] = field(default_factory=dict)
