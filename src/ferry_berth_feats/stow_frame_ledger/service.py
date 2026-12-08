"""Idempotent stowage frame release ledger service.

The service is deliberately self-contained (Python standard library only) and
thread-safe: a single :class:`threading.RLock` guards every state transition so
concurrent retries of the same stowage order can never publish twice.

Design pillars
--------------
* **Wait window from schedule slack** :meth:`resolve_wait_window` maps the time
  remaining until boarding to one of four policies and an absolute deadline that
  always reserves a pre-boarding safety margin.
* **Causal reading registry** :meth:`eligible_readings` only returns readings whose
  physical ``measured_ts`` is within the stowage point-in-time; future measurements
  are recorded as exclusions and can never enter hydrology statistics or risk.
* **Monotonic tombstones** each reading keeps the highest observed ``seq_no``; a
  withdrawal writes a tombstone that out-of-order replays (lower/equal sequence,
  duplicate active payload) cannot override.
* **Frozen frames** once published, the frame digest and payload are immutable;
  retries and late reports return the original release with an incremented counter.
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass, field
from typing import Any

from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision
from ferry_berth_feats.gauge_outage_mux.service import GaugeOutageMuxService

from .contracts import (
    BUOY_READING_ACTIVE,
    BUOY_READING_TOMBSTONE,
    FRAME_STATUS_PUBLISHED,
    FRAME_STATUS_REVOKED,
    FRAME_STATUS_WAITING,
    LATE_REPORT_ACCEPTED,
    LATE_REPORT_AFTER_WINDOW,
    LATE_REPORT_DUPLICATE,
    LATE_REPORT_FUTURE_MEASUREMENT,
    LATE_REPORT_REVIVAL_BLOCKED,
    LATE_REPORT_REVOKED,
    LATE_REPORT_STALE_REPLAY,
    WAIT_POLICY_DEADLINE,
    WAIT_POLICY_HARD,
    WAIT_POLICY_SKIP,
    WAIT_POLICY_SOFT,
    BuoyReading,
    FrameReplayError,
    LateReportIngestion,
    StowFrameLedgerConfig,
    StowFrameRelease,
    StowFrameRequest,
    WaitWindowPolicy,
)


@dataclass
class _ReadingState:
    """Mutable per-reading lifecycle record held inside the registry."""

    reading: BuoyReading
    state: str = BUOY_READING_ACTIVE
    max_seq_no: int = 0
    revoked_ts: float | None = None
    revoke_reason: str | None = None


@dataclass
class _OrderState:
    """Mutable per-order publication state machine."""

    request: StowFrameRequest
    wait_window: WaitWindowPolicy
    status: str = FRAME_STATUS_WAITING
    candidate_reading_ids: list[str] = field(default_factory=list)
    excluded_readings: list[dict[str, Any]] = field(default_factory=list)
    reason_codes: list[str] = field(default_factory=list)
    release: StowFrameRelease | None = None
    retry_count: int = 0
    created_ts: float = 0.0


def canonical_frame_digest(payload: dict[str, Any]) -> str:
    """Compute a stable 16-char SHA-256 digest over the canonical frame payload."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


class StowFrameLedgerService:
    """Coordinates wait windows, causal buoy readings, tombstones, and frame releases."""

    def __init__(
        self,
        config: StowFrameLedgerConfig | None = None,
        mux_service: GaugeOutageMuxService | None = None,
    ) -> None:
        self.config = config or StowFrameLedgerConfig()
        self.config.validate()
        self.mux = mux_service or GaugeOutageMuxService()
        self._lock = threading.RLock()
        self._orders: dict[str, _OrderState] = {}
        self._readings: dict[str, _ReadingState] = {}
        self._publication_seq = 0

    # ------------------------------------------------------------------
    # Wait-window policy
    # ------------------------------------------------------------------
    def resolve_wait_window(
        self,
        now_ts: float,
        boarding_ts: float,
        config: StowFrameLedgerConfig | None = None,
    ) -> WaitWindowPolicy:
        """Decide how long one order may wait for late buoy back-fill reports.

        The policy is a pure function of the schedule slack ``boarding_ts - now_ts``
        and the configured thresholds. The resulting deadline never crosses the
        boarding instant minus the safety margin.
        """
        cfg = config or self.config
        cfg.validate()
        slack = float(boarding_ts) - float(now_ts)

        if slack <= cfg.skip_wait_threshold_sec:
            policy = WAIT_POLICY_SKIP
            wait_seconds = 0.0
            reason = "boarding imminent: back-fill wait skipped to protect loading schedule"
        elif slack <= cfg.soft_wait_threshold_sec:
            policy = WAIT_POLICY_SOFT
            wait_seconds = min(cfg.soft_grace_sec, max(0.0, slack))
            reason = "tight schedule: short grace window only"
        elif slack <= cfg.deadline_wait_threshold_sec:
            policy = WAIT_POLICY_DEADLINE
            wait_seconds = max(0.0, slack - cfg.boarding_safety_margin_sec)
            reason = "wait until pre-boarding safety margin"
        else:
            policy = WAIT_POLICY_HARD
            wait_seconds = min(cfg.max_wait_window_sec, slack - cfg.boarding_safety_margin_sec)
            reason = "ample schedule slack: bounded full back-fill window"

        wait_seconds = max(0.0, wait_seconds)
        deadline = float(now_ts) + wait_seconds
        # Hard guard: the deadline can never pass the boarding safety boundary.
        latest_allowed = float(boarding_ts) - cfg.boarding_safety_margin_sec
        if policy != WAIT_POLICY_SKIP and deadline > latest_allowed:
            deadline = max(float(now_ts), latest_allowed)
            wait_seconds = max(0.0, deadline - float(now_ts))

        return WaitWindowPolicy(
            policy=policy,
            now_ts=float(now_ts),
            boarding_ts=float(boarding_ts),
            seconds_to_boarding=slack,
            wait_deadline_ts=deadline,
            wait_seconds=wait_seconds,
            reason=reason,
        )

    # ------------------------------------------------------------------
    # Buoy reading registry with monotonic tombstones
    # ------------------------------------------------------------------
    def register_reading(self, reading: BuoyReading) -> LateReportIngestion:
        """Register or update a buoy reading, enforcing monotonic sequence semantics.

        Returns an ingestion result describing whether the reading became active.
        Tombstoned readings reject every replay, including equal-sequence duplicates.
        """
        with self._lock:
            existing = self._readings.get(reading.reading_id)
            if existing is not None:
                if existing.state == BUOY_READING_TOMBSTONE:
                    return LateReportIngestion(
                        order_id="",
                        reading_id=reading.reading_id,
                        accepted=False,
                        reason_code=LATE_REPORT_REVIVAL_BLOCKED,
                        measured_ts=reading.measured_ts,
                        received_ts=reading.received_ts,
                        detail=(
                            f"reading withdrawn at seq<={existing.max_seq_no}; "
                            f"replay seq={reading.seq_no} cannot resurrect it"
                        ),
                    )
                if reading.seq_no < existing.max_seq_no:
                    return LateReportIngestion(
                        order_id="",
                        reading_id=reading.reading_id,
                        accepted=False,
                        reason_code=LATE_REPORT_STALE_REPLAY,
                        measured_ts=reading.measured_ts,
                        received_ts=reading.received_ts,
                        detail=f"stale seq={reading.seq_no} < active seq={existing.max_seq_no}",
                    )
                if reading.seq_no == existing.max_seq_no:
                    return LateReportIngestion(
                        order_id="",
                        reading_id=reading.reading_id,
                        accepted=False,
                        reason_code=LATE_REPORT_DUPLICATE,
                        measured_ts=reading.measured_ts,
                        received_ts=reading.received_ts,
                        detail=f"duplicate replay at seq={reading.seq_no}; active reading retained",
                    )
            state = _ReadingState(
                reading=reading,
                state=BUOY_READING_ACTIVE,
                max_seq_no=max(reading.seq_no, existing.max_seq_no if existing else 0),
            )
            self._readings[reading.reading_id] = state
            return LateReportIngestion(
                order_id="",
                reading_id=reading.reading_id,
                accepted=True,
                reason_code=LATE_REPORT_ACCEPTED,
                measured_ts=reading.measured_ts,
                received_ts=reading.received_ts,
                detail="reading registered",
            )

    def revoke_reading(
        self,
        reading_id: str,
        revoked_ts: float,
        seq_no: int | None = None,
        reason: str = "operator_withdrawal",
    ) -> LateReportIngestion:
        """Write a tombstone for a buoy reading.

        A withdrawal always wins over replays. If the reading was never seen, a
        standalone tombstone is still recorded so a later replay cannot introduce it.
        """
        with self._lock:
            existing = self._readings.get(reading_id)
            effective_seq = seq_no if seq_no is not None else (existing.max_seq_no + 1 if existing else 1)
            if existing is not None and existing.state == BUOY_READING_TOMBSTONE:
                # Idempotent withdrawal: keep the earliest withdrawal record.
                return LateReportIngestion(
                    order_id="",
                    reading_id=reading_id,
                    accepted=False,
                    reason_code=LATE_REPORT_DUPLICATE,
                    measured_ts=existing.reading.measured_ts,
                    received_ts=revoked_ts,
                    detail="reading already tombstoned",
                )
            if existing is None:
                # Synthesize a placeholder so revival is blocked even for unknown ids.
                placeholder = BuoyReading(
                    reading_id=reading_id,
                    station_id="UNKNOWN",
                    measured_ts=float(revoked_ts),
                    received_ts=float(revoked_ts),
                    tide_height_m=0.0,
                    swell_height_m=0.0,
                    seq_no=effective_seq,
                    status="REVOKED",
                )
                state = _ReadingState(
                    reading=placeholder,
                    state=BUOY_READING_TOMBSTONE,
                    max_seq_no=effective_seq,
                    revoked_ts=float(revoked_ts),
                    revoke_reason=reason,
                )
            else:
                state = _ReadingState(
                    reading=existing.reading,
                    state=BUOY_READING_TOMBSTONE,
                    max_seq_no=max(existing.max_seq_no, effective_seq),
                    revoked_ts=float(revoked_ts),
                    revoke_reason=reason,
                )
            self._readings[reading_id] = state
            return LateReportIngestion(
                order_id="",
                reading_id=reading_id,
                accepted=True,
                reason_code=LATE_REPORT_REVOKED,
                measured_ts=state.reading.measured_ts,
                received_ts=float(revoked_ts),
                detail=f"tombstone written: {reason}",
            )

    def eligible_readings(
        self,
        route_code: str,
        stow_decision_ts: float,
        station_ids: list[str] | None = None,
    ) -> list[BuoyReading]:
        """Return active readings causally available at ``stow_decision_ts``.

        Excluded (tombstoned or future-measured) readings are deliberately absent;
        callers can fetch their diagnostics via :meth:`excluded_reading_diagnostics`.
        """
        with self._lock:
            allowed = set(station_ids) if station_ids is not None else None
            out: list[BuoyReading] = []
            for state in self._readings.values():
                if state.state != BUOY_READING_ACTIVE:
                    continue
                reading = state.reading
                if reading.measured_ts > stow_decision_ts:
                    continue
                if allowed is not None and reading.station_id not in allowed:
                    continue
                out.append(reading)
            out.sort(key=lambda r: (r.measured_ts, r.reading_id))
            return out

    def excluded_reading_diagnostics(self, stow_decision_ts: float) -> list[dict[str, Any]]:
        """Explain which readings are unavailable for a stowage point-in-time and why."""
        with self._lock:
            diagnostics: list[dict[str, Any]] = []
            for reading_id, state in self._readings.items():
                if state.state == BUOY_READING_TOMBSTONE:
                    diagnostics.append(
                        {
                            "reading_id": reading_id,
                            "station_id": state.reading.station_id,
                            "measured_ts": round(state.reading.measured_ts, 3),
                            "reason_code": LATE_REPORT_REVOKED,
                            "detail": state.revoke_reason or "withdrawn",
                        }
                    )
                elif state.reading.measured_ts > stow_decision_ts:
                    diagnostics.append(
                        {
                            "reading_id": reading_id,
                            "station_id": state.reading.station_id,
                            "measured_ts": round(state.reading.measured_ts, 3),
                            "reason_code": LATE_REPORT_FUTURE_MEASUREMENT,
                            "detail": "measurement later than stowage point-in-time",
                        }
                    )
            diagnostics.sort(key=lambda item: (item["reading_id"], item["reason_code"]))
            return diagnostics

    def reading_status(self, reading_id: str) -> dict[str, Any] | None:
        """Inspect the lifecycle state of one reading (for tests and diagnostics)."""
        with self._lock:
            state = self._readings.get(reading_id)
            if state is None:
                return None
            return {
                "reading_id": reading_id,
                "station_id": state.reading.station_id,
                "state": state.state,
                "max_seq_no": state.max_seq_no,
                "measured_ts": round(state.reading.measured_ts, 3),
                "revoked_ts": None if state.revoked_ts is None else round(state.revoked_ts, 3),
                "revoke_reason": state.revoke_reason,
            }

    # ------------------------------------------------------------------
    # Order registration and late-report ingestion
    # ------------------------------------------------------------------
    def open_order(self, request: StowFrameRequest) -> WaitWindowPolicy:
        """Register a stowage order and resolve its back-fill wait window."""
        with self._lock:
            if request.order_id in self._orders:
                raise FrameReplayError(request.order_id, "order already registered; use publish_frame retries")
            window = self.resolve_wait_window(request.now_ts, request.boarding_ts)
            self._orders[request.order_id] = _OrderState(
                request=request,
                wait_window=window,
                created_ts=request.now_ts,
            )
            return window

    def ingest_late_report(self, order_id: str, reading: BuoyReading) -> LateReportIngestion:
        """Fold a late buoy report into a waiting order under window and causal rules."""
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                raise FrameReplayError(order_id, "unknown order; open_order() required first")
            if order.status == FRAME_STATUS_PUBLISHED:
                # Frozen frame: the report is registered globally but cannot mutate it.
                self.register_reading(reading)
                return LateReportIngestion(
                    order_id=order_id,
                    reading_id=reading.reading_id,
                    accepted=False,
                    reason_code=LATE_REPORT_AFTER_WINDOW,
                    measured_ts=reading.measured_ts,
                    received_ts=reading.received_ts,
                    detail="frame already published; late report retained for future orders only",
                )

            # 1) Window gate on the ingestion clock.
            if reading.received_ts > order.wait_window.wait_deadline_ts:
                result = LateReportIngestion(
                    order_id=order_id,
                    reading_id=reading.reading_id,
                    accepted=False,
                    reason_code=LATE_REPORT_AFTER_WINDOW,
                    measured_ts=reading.measured_ts,
                    received_ts=reading.received_ts,
                    detail=(
                        f"received_ts {reading.received_ts} past wait deadline "
                        f"{order.wait_window.wait_deadline_ts}"
                    ),
                )
                order.excluded_readings.append(result.to_dict())
                if LATE_REPORT_AFTER_WINDOW not in order.reason_codes:
                    order.reason_codes.append(LATE_REPORT_AFTER_WINDOW)
                return result

            # 2) Causal gate on the physical measurement clock.
            if reading.measured_ts > order.request.stow_decision_ts:
                result = LateReportIngestion(
                    order_id=order_id,
                    reading_id=reading.reading_id,
                    accepted=False,
                    reason_code=LATE_REPORT_FUTURE_MEASUREMENT,
                    measured_ts=reading.measured_ts,
                    received_ts=reading.received_ts,
                    detail="measured_ts later than stow_decision_ts; excluded from statistics and risk",
                )
                order.excluded_readings.append(result.to_dict())
                if LATE_REPORT_FUTURE_MEASUREMENT not in order.reason_codes:
                    order.reason_codes.append(LATE_REPORT_FUTURE_MEASUREMENT)
                # Still register it (as active) so later orders with later cutoffs see it.
                self.register_reading(reading)
                return result

            # 3) Registry gate (tombstone / sequence / duplicate handling).
            registration = self.register_reading(reading)
            if not registration.accepted:
                wrapped = LateReportIngestion(
                    order_id=order_id,
                    reading_id=reading.reading_id,
                    accepted=False,
                    reason_code=registration.reason_code,
                    measured_ts=reading.measured_ts,
                    received_ts=reading.received_ts,
                    detail=registration.detail,
                )
                order.excluded_readings.append(wrapped.to_dict())
                if registration.reason_code not in order.reason_codes:
                    order.reason_codes.append(registration.reason_code)
                return wrapped

            if reading.reading_id not in order.candidate_reading_ids:
                order.candidate_reading_ids.append(reading.reading_id)
            accepted = LateReportIngestion(
                order_id=order_id,
                reading_id=reading.reading_id,
                accepted=True,
                reason_code=LATE_REPORT_ACCEPTED,
                measured_ts=reading.measured_ts,
                received_ts=reading.received_ts,
                detail="late back-fold report included for this order",
            )
            if LATE_REPORT_ACCEPTED not in order.reason_codes:
                order.reason_codes.append(LATE_REPORT_ACCEPTED)
            return accepted

    # ------------------------------------------------------------------
    # Hydrology resolution and risk scoring
    # ------------------------------------------------------------------
    def _observations_from_readings(self, readings: list[BuoyReading]) -> list[dict[str, Any]]:
        observations: list[dict[str, Any]] = []
        for reading in readings:
            age_minutes = max(0.0, (reading.received_ts - reading.measured_ts) / 60.0)
            observations.append(
                {
                    "station_id": reading.station_id,
                    "status": reading.status,
                    "age_minutes": age_minutes,
                    "tide_height_m": reading.tide_height_m,
                    "swell_height_m": reading.swell_height_m,
                    "wind_cross_mps": reading.wind_cross_mps,
                    "berth_surge_cm": reading.berth_surge_cm,
                }
            )
        return observations

    def resolve_order_hydrology(
        self,
        order_id: str,
        extra_observations: list[dict[str, Any]] | None = None,
    ) -> GaugeMuxDecision:
        """Resolve hydrology for an order using only causally eligible active readings."""
        with self._lock:
            order = self._orders.get(order_id)
            if order is None:
                raise FrameReplayError(order_id, "unknown order")
            request = order.request
            readings = self.eligible_readings(request.route_code, request.stow_decision_ts)
            observations = self._observations_from_readings(readings)
            if extra_observations:
                observations.extend(extra_observations)
            decision = self.mux.resolve_hydrology(request.route_code, observations, use_cache=False)
            # Surface tombstone-driven degradation reasons on the decision context.
            tombstoned = [
                rid
                for rid, state in self._readings.items()
                if state.state == BUOY_READING_TOMBSTONE
            ]
            if tombstoned and "BUOY_READING_REVOKED" not in decision.reason_codes:
                decision = GaugeMuxDecision(
                    route_code=decision.route_code,
                    selected_tier=decision.selected_tier,
                    source_station_id=decision.source_station_id,
                    resolved_tide_m=decision.resolved_tide_m,
                    resolved_swell_m=decision.resolved_swell_m,
                    base_confidence=decision.base_confidence,
                    calibrated_probs=dict(decision.calibrated_probs),
                    free_energy=decision.free_energy,
                    z_norm=decision.z_norm,
                    ood_rejected=decision.ood_rejected,
                    reason_codes=list(decision.reason_codes) + ["BUOY_READING_REVOKED"],
                    contract_version=decision.contract_version,
                    config_hash=decision.config_hash,
                    cache_hit=decision.cache_hit,
                    diagnostics=dict(decision.diagnostics),
                )
            return decision

    @staticmethod
    def risk_score(decision: GaugeMuxDecision) -> float:
        """Derive a deterministic 0..1 stowage risk score from calibrated probs."""
        probs = decision.calibrated_probs
        score = (
            0.15 * probs.get("SAFE_STOW", 0.0)
            + 0.55 * probs.get("CAUTION_TRIM", 0.0)
            + 1.0 * probs.get("HOLD_SURGE", 0.0)
        )
        if decision.ood_rejected:
            score = max(score, 0.95)
        return round(min(1.0, max(0.0, score)), 6)

    # ------------------------------------------------------------------
    # Idempotent frame publication
    # ------------------------------------------------------------------
    def publish_frame(
        self,
        request: StowFrameRequest,
        extra_observations: list[dict[str, Any]] | None = None,
    ) -> StowFrameRelease:
        """Publish an immutable frame once; concurrent and later retries return it as-is."""
        with self._lock:
            existing = self._orders.get(request.order_id)
            if existing is not None and existing.status == FRAME_STATUS_PUBLISHED:
                assert existing.release is not None
                # Idempotent replay: never republish, never overwrite the frozen frame.
                existing.retry_count += 1
                frozen = existing.release
                return StowFrameRelease(
                    order_id=frozen.order_id,
                    route_code=frozen.route_code,
                    status=frozen.status,
                    stow_decision_ts=frozen.stow_decision_ts,
                    boarding_ts=frozen.boarding_ts,
                    published_ts=frozen.published_ts,
                    wait_deadline_ts=frozen.wait_deadline_ts,
                    wait_policy=frozen.wait_policy,
                    frame_digest=frozen.frame_digest,
                    frame_payload=frozen.frame_payload,
                    included_reading_ids=list(frozen.included_reading_ids),
                    excluded_readings=[dict(item) for item in frozen.excluded_readings],
                    tombstoned_reading_ids=list(frozen.tombstoned_reading_ids),
                    reason_codes=list(frozen.reason_codes),
                    contract_version=frozen.contract_version,
                    config_hash=frozen.config_hash,
                    publication_seq=frozen.publication_seq,
                    retry_count=existing.retry_count,
                )

            if existing is None:
                window = self.open_order(request)
                order = self._orders[request.order_id]
            else:
                order = existing
                window = order.wait_window
                # Reject conflicting re-initialization attempts with different boundaries.
                if (
                    order.request.stow_decision_ts != request.stow_decision_ts
                    or order.request.boarding_ts != request.boarding_ts
                ):
                    raise FrameReplayError(
                        request.order_id,
                        "conflicting retry with different stow_decision_ts/boarding_ts",
                    )

            decision = self.resolve_order_hydrology(request.order_id, extra_observations)
            eligible = self.eligible_readings(request.route_code, request.stow_decision_ts)
            included_ids = [r.reading_id for r in eligible if r.reading_id in order.candidate_reading_ids]
            # Also include pre-existing eligible readings explicitly registered before open.
            for reading in eligible:
                if reading.reading_id not in included_ids:
                    included_ids.append(reading.reading_id)

            tombstoned_ids = sorted(
                rid
                for rid, state in self._readings.items()
                if state.state == BUOY_READING_TOMBSTONE
            )
            exclusions = self.excluded_reading_diagnostics(request.stow_decision_ts)
            # Merge order-level exclusions (window/future/duplicate events).
            known_ids = {item["reading_id"] for item in exclusions}
            for item in order.excluded_readings:
                if item["reading_id"] not in known_ids:
                    exclusions.append(dict(item))
                    known_ids.add(item["reading_id"])

            reason_codes = sorted(set(order.reason_codes + decision.reason_codes))
            risk = self.risk_score(decision)
            frozen_payload = {
                "order_id": request.order_id,
                "route_code": request.route_code,
                "stow_decision_ts": round(request.stow_decision_ts, 3),
                "boarding_ts": round(request.boarding_ts, 3),
                "contract_version": request.contract_version,
                "config_hash": request.config_hash,
                "gauge_mux": decision.to_dict(),
                "risk_score": risk,
                "included_reading_ids": sorted(included_ids),
                "frame_body": request.frame_payload,
            }
            digest = canonical_frame_digest(frozen_payload)

            self._publication_seq += 1
            release = StowFrameRelease(
                order_id=request.order_id,
                route_code=request.route_code,
                status=FRAME_STATUS_PUBLISHED,
                stow_decision_ts=request.stow_decision_ts,
                boarding_ts=request.boarding_ts,
                published_ts=request.now_ts,
                wait_deadline_ts=window.wait_deadline_ts,
                wait_policy=window.policy,
                frame_digest=digest,
                frame_payload=frozen_payload,
                included_reading_ids=sorted(included_ids),
                excluded_readings=exclusions,
                tombstoned_reading_ids=tombstoned_ids,
                reason_codes=reason_codes,
                contract_version=request.contract_version,
                config_hash=request.config_hash,
                publication_seq=self._publication_seq,
                retry_count=0,
            )
            order.status = FRAME_STATUS_PUBLISHED
            order.release = release
            return release

    def get_release(self, order_id: str) -> StowFrameRelease | None:
        """Return the frozen release for an order, or ``None`` if not published yet."""
        with self._lock:
            order = self._orders.get(order_id)
            if order is None or order.release is None:
                return None
            return order.release

    def revoke_order_frame(self, order_id: str) -> StowFrameRelease:
        """Mark a published frame as revoked downstream without altering its digest."""
        with self._lock:
            order = self._orders.get(order_id)
            if order is None or order.release is None:
                raise FrameReplayError(order_id, "no published frame to revoke")
            frozen = order.release
            revoked = StowFrameRelease(
                order_id=frozen.order_id,
                route_code=frozen.route_code,
                status=FRAME_STATUS_REVOKED,
                stow_decision_ts=frozen.stow_decision_ts,
                boarding_ts=frozen.boarding_ts,
                published_ts=frozen.published_ts,
                wait_deadline_ts=frozen.wait_deadline_ts,
                wait_policy=frozen.wait_policy,
                frame_digest=frozen.frame_digest,
                frame_payload=frozen.frame_payload,
                included_reading_ids=list(frozen.included_reading_ids),
                excluded_readings=[dict(item) for item in frozen.excluded_readings],
                tombstoned_reading_ids=list(frozen.tombstoned_reading_ids),
                reason_codes=list(frozen.reason_codes),
                contract_version=frozen.contract_version,
                config_hash=frozen.config_hash,
                publication_seq=frozen.publication_seq,
                retry_count=frozen.retry_count,
            )
            order.release = revoked
            order.status = FRAME_STATUS_REVOKED
            return revoked

    # ------------------------------------------------------------------
    # Diagnostics
    # ------------------------------------------------------------------
    def ledger_stats(self) -> dict[str, Any]:
        """Summary counters for observability and tests."""
        with self._lock:
            status_counts: dict[str, int] = {}
            for order in self._orders.values():
                status_counts[order.status] = status_counts.get(order.status, 0) + 1
            active = sum(1 for s in self._readings.values() if s.state == BUOY_READING_ACTIVE)
            tombstones = sum(1 for s in self._readings.values() if s.state == BUOY_READING_TOMBSTONE)
            return {
                "orders_total": len(self._orders),
                "order_status_counts": status_counts,
                "readings_active": active,
                "readings_tombstoned": tombstones,
                "publication_seq": self._publication_seq,
                "config": {
                    "skip_wait_threshold_sec": self.config.skip_wait_threshold_sec,
                    "soft_wait_threshold_sec": self.config.soft_wait_threshold_sec,
                    "deadline_wait_threshold_sec": self.config.deadline_wait_threshold_sec,
                    "soft_grace_sec": self.config.soft_grace_sec,
                    "boarding_safety_margin_sec": self.config.boarding_safety_margin_sec,
                    "max_wait_window_sec": self.config.max_wait_window_sec,
                },
            }
