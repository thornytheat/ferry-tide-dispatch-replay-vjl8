"""Contracts for the idempotent stowage frame release ledger.

The ledger coordinates four time-sensitive concerns for one stowage order:

1. A deterministic *wait window* derived from the time remaining until boarding,
   deciding how long late buoy back-fill reports may be awaited.
2. Strict causal inclusion: a buoy reading whose ``measured_ts`` is later than the
   stowage point-in-time can never enter hydrology statistics or the risk score.
3. Idempotent, concurrency-safe frame publication: retries of the same order return
   the originally frozen frame instead of publishing a second one.
4. Revocable buoy readings with monotonic tombstones: an out-of-order replay of an
   older message can never resurrect a reading that was withdrawn.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from ferry_berth_feats.roro_stream_guard.contracts import parse_utc_epoch

# Frame lifecycle states.
FRAME_STATUS_WAITING = "WAITING"
FRAME_STATUS_PUBLISHED = "PUBLISHED"
FRAME_STATUS_REVOKED = "REVOKED"

# Buoy reading lifecycle marker persisted alongside every accepted reading.
BUOY_READING_ACTIVE = "ACTIVE"
BUOY_READING_TOMBSTONE = "TOMBSTONE"

# Wait-window policy names (ordered by remaining time until boarding).
WAIT_POLICY_SKIP = "NO_WAIT"          # boarding imminent: do not await any back-fill
WAIT_POLICY_SOFT = "SHORT_WAIT"       # tight schedule: await only a short grace window
WAIT_POLICY_DEADLINE = "BOARDED_DEADLINE"  # await up to a safety margin before boarding
WAIT_POLICY_HARD = "FULL_WINDOW"      # ample time: await the full configured back-fill window

# Reason codes emitted while ingesting late reports (mirrors SPEC reason-code style).
LATE_REPORT_ACCEPTED = "LATE_REPORT_ACCEPTED"
LATE_REPORT_AFTER_WINDOW = "LATE_REPORT_AFTER_WINDOW"
LATE_REPORT_FUTURE_MEASUREMENT = "FUTURE_MEASUREMENT_EXCLUDED"
LATE_REPORT_DUPLICATE = "LATE_REPORT_DUPLICATE"
LATE_REPORT_REVIVAL_BLOCKED = "TOMBSTONE_REVIVAL_BLOCKED"
LATE_REPORT_REVOKED = "BUOY_READING_REVOKED"
LATE_REPORT_STALE_REPLAY = "STALE_REPLAY_IGNORED"

#: Canonical reason-code enum-like tuple for documentation and validation.
LATE_REPORT_REASON: tuple[str, ...] = (
    LATE_REPORT_ACCEPTED,
    LATE_REPORT_AFTER_WINDOW,
    LATE_REPORT_FUTURE_MEASUREMENT,
    LATE_REPORT_DUPLICATE,
    LATE_REPORT_REVIVAL_BLOCKED,
    LATE_REPORT_REVOKED,
    LATE_REPORT_STALE_REPLAY,
)

WAIT_POLICIES: tuple[str, ...] = (
    WAIT_POLICY_SKIP,
    WAIT_POLICY_SOFT,
    WAIT_POLICY_DEADLINE,
    WAIT_POLICY_HARD,
)


class FrameReplayError(ValueError):
    """Raised when a stale or conflicting frame publication request is replayed."""

    def __init__(self, order_id: str, detail: str) -> None:
        self.order_id = order_id
        super().__init__(f"[order={order_id}] {detail}")


@dataclass(frozen=True)
class BuoyReading:
    """One corridor-buoy telemetry reading with explicit measurement and arrival clocks.

    ``measured_ts`` is the physical sampling instant (causal clock); ``received_ts``
    is when the gateway observed the message (ingestion clock). Late back-fill reports
    carry an old ``measured_ts`` but a recent ``received_ts``.
    """

    reading_id: str
    station_id: str
    measured_ts: float
    received_ts: float
    tide_height_m: float
    swell_height_m: float
    wind_cross_mps: float = 4.0
    berth_surge_cm: float = 6.0
    seq_no: int = 0
    status: str = "ONLINE"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "BuoyReading":
        """Parse a JSON payload, accepting ISO-8601 strings or epoch seconds."""
        measured = parse_utc_epoch(raw["measured_ts"])
        # Default the arrival clock to the measurement clock when absent (live report).
        received = parse_utc_epoch(raw.get("received_ts", raw["measured_ts"]))
        return cls(
            reading_id=str(raw["reading_id"]),
            station_id=str(raw["station_id"]),
            measured_ts=float(measured),
            received_ts=float(received),
            tide_height_m=float(raw["tide_height_m"]),
            swell_height_m=float(raw["swell_height_m"]),
            wind_cross_mps=float(raw.get("wind_cross_mps", 4.0)),
            berth_surge_cm=float(raw.get("berth_surge_cm", 6.0)),
            seq_no=int(raw.get("seq_no", 0)),
            status=str(raw.get("status", "ONLINE")).upper(),
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-compatible canonical dictionary."""
        return {
            "reading_id": self.reading_id,
            "station_id": self.station_id,
            "measured_ts": round(self.measured_ts, 3),
            "received_ts": round(self.received_ts, 3),
            "tide_height_m": round(self.tide_height_m, 6),
            "swell_height_m": round(self.swell_height_m, 6),
            "wind_cross_mps": round(self.wind_cross_mps, 6),
            "berth_surge_cm": round(self.berth_surge_cm, 6),
            "seq_no": self.seq_no,
            "status": self.status,
        }


@dataclass(frozen=True)
class WaitWindowPolicy:
    """Resolved wait-window decision for one stowage order.

    ``wait_deadline_ts`` is the absolute epoch second until which late back-fill
    reports may be incorporated. It never exceeds the boarding safety margin.
    """

    policy: str
    now_ts: float
    boarding_ts: float
    seconds_to_boarding: float
    wait_deadline_ts: float
    wait_seconds: float
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "policy": self.policy,
            "now_ts": round(self.now_ts, 3),
            "boarding_ts": round(self.boarding_ts, 3),
            "seconds_to_boarding": round(self.seconds_to_boarding, 3),
            "wait_deadline_ts": round(self.wait_deadline_ts, 3),
            "wait_seconds": round(self.wait_seconds, 3),
            "reason": self.reason,
        }


@dataclass(frozen=True)
class StowFrameRequest:
    """Publication request for one immutable stowage recommendation frame."""

    order_id: str
    route_code: str
    stow_decision_ts: float
    boarding_ts: float
    now_ts: float
    frame_payload: dict[str, Any]
    contract_version: int = 3
    config_hash: str = "default-hash"

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> "StowFrameRequest":
        decision = parse_utc_epoch(raw["stow_decision_ts"])
        boarding = parse_utc_epoch(raw["boarding_ts"])
        now = parse_utc_epoch(raw["now_ts"]) if raw.get("now_ts") is not None else decision
        if not isinstance(raw.get("frame_payload"), dict):
            raise ValueError("'frame_payload' must be an object")
        return cls(
            order_id=str(raw["order_id"]),
            route_code=str(raw.get("route_code", "HAIKOU_XUWEI")),
            stow_decision_ts=float(decision),
            boarding_ts=float(boarding),
            now_ts=float(now),
            frame_payload=dict(raw["frame_payload"]),
            contract_version=int(raw.get("contract_version", 3)),
            config_hash=str(raw.get("config_hash", "default-hash")),
        )


@dataclass(frozen=True)
class LateReportIngestion:
    """Result of attempting to fold one late buoy report into a waiting order."""

    order_id: str
    reading_id: str
    accepted: bool
    reason_code: str
    measured_ts: float
    received_ts: float
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "reading_id": self.reading_id,
            "accepted": self.accepted,
            "reason_code": self.reason_code,
            "measured_ts": round(self.measured_ts, 3),
            "received_ts": round(self.received_ts, 3),
            "detail": self.detail,
        }


@dataclass(frozen=True)
class StowFrameRelease:
    """Frozen, replayable record of a published stowage frame."""

    order_id: str
    route_code: str
    status: str
    stow_decision_ts: float
    boarding_ts: float
    published_ts: float
    wait_deadline_ts: float
    wait_policy: str
    frame_digest: str
    frame_payload: dict[str, Any]
    included_reading_ids: list[str]
    excluded_readings: list[dict[str, Any]]
    tombstoned_reading_ids: list[str]
    reason_codes: list[str]
    contract_version: int
    config_hash: str
    publication_seq: int
    retry_count: int = 0

    def to_dict(self) -> dict[str, Any]:
        return {
            "order_id": self.order_id,
            "route_code": self.route_code,
            "status": self.status,
            "stow_decision_ts": round(self.stow_decision_ts, 3),
            "boarding_ts": round(self.boarding_ts, 3),
            "published_ts": round(self.published_ts, 3),
            "wait_deadline_ts": round(self.wait_deadline_ts, 3),
            "wait_policy": self.wait_policy,
            "frame_digest": self.frame_digest,
            "frame_payload": self.frame_payload,
            "included_reading_ids": list(self.included_reading_ids),
            "excluded_readings": [dict(item) for item in self.excluded_readings],
            "tombstoned_reading_ids": list(self.tombstoned_reading_ids),
            "reason_codes": list(self.reason_codes),
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "publication_seq": self.publication_seq,
            "retry_count": self.retry_count,
        }


@dataclass(frozen=True)
class StowFrameLedgerConfig:
    """Tuning knobs for wait-window policy and causal reading inclusion."""

    #: Below this many seconds to boarding, do not wait for any back-fill.
    skip_wait_threshold_sec: float = 120.0
    #: Below this many seconds to boarding, only the short grace window is allowed.
    soft_wait_threshold_sec: float = 600.0
    #: Below this many seconds, wait until a safety margin before boarding.
    deadline_wait_threshold_sec: float = 1800.0
    #: Short grace window used under the SHORT_WAIT policy.
    soft_grace_sec: float = 90.0
    #: Safety margin reserved before boarding under BOARDED_DEADLINE.
    boarding_safety_margin_sec: float = 180.0
    #: Maximum back-fill wait under FULL_WINDOW regardless of schedule slack.
    max_wait_window_sec: float = 900.0

    def validate(self) -> None:
        if self.skip_wait_threshold_sec < 0:
            raise ValueError("skip_wait_threshold_sec must be >= 0")
        if not (
            self.skip_wait_threshold_sec
            <= self.soft_wait_threshold_sec
            <= self.deadline_wait_threshold_sec
        ):
            raise ValueError("Wait thresholds must be monotonically non-decreasing")
        if self.soft_grace_sec < 0 or self.boarding_safety_margin_sec < 0 or self.max_wait_window_sec < 0:
            raise ValueError("Wait window durations must be >= 0")


# Re-exported for callers that build tombstones outside the service package.
__all__ = [
    "BUOY_READING_ACTIVE",
    "BUOY_READING_TOMBSTONE",
    "FRAME_STATUS_PUBLISHED",
    "FRAME_STATUS_REVOKED",
    "FRAME_STATUS_WAITING",
    "LATE_REPORT_ACCEPTED",
    "LATE_REPORT_AFTER_WINDOW",
    "LATE_REPORT_DUPLICATE",
    "LATE_REPORT_FUTURE_MEASUREMENT",
    "LATE_REPORT_REVIVAL_BLOCKED",
    "LATE_REPORT_REVOKED",
    "LATE_REPORT_STALE_REPLAY",
    "LATE_REPORT_REASON",
    "WAIT_POLICIES",
    "WAIT_POLICY_DEADLINE",
    "WAIT_POLICY_HARD",
    "WAIT_POLICY_SKIP",
    "WAIT_POLICY_SOFT",
    "BuoyReading",
    "FrameReplayError",
    "LateReportIngestion",
    "StowFrameLedgerConfig",
    "StowFrameRelease",
    "StowFrameRequest",
    "WaitWindowPolicy",
]
