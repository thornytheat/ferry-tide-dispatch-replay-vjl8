"""Point-in-time causal cutoff service for Ro-Ro vehicle stowage streams."""

from __future__ import annotations

import hashlib
import json
from typing import Any

from .contracts import (
    FUTURE_LEAK_FIELDS,
    CausalGuardConfig,
    CausalStreamResult,
    GuardedVehicleRecord,
    normalize_numeric_text,
    parse_utc_epoch,
)


class RoroStreamGuardService:
    """Enforces strict point-in-time cutoff on Ro-Ro boarding streams and strips future outcome columns."""

    def __init__(self, config: CausalGuardConfig | None = None) -> None:
        self.config = config or CausalGuardConfig()

    def sanitize_record_payload(self, raw_row: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
        """Remove any future boarding delay or post-sailing label fields before feature computation."""
        stripped: list[str] = []
        clean_row: dict[str, Any] = {}
        for key, value in raw_row.items():
            clean_key = str(key).replace("\ufeff", "").strip()
            if clean_key in FUTURE_LEAK_FIELDS or clean_key.startswith("post_sailing_") or clean_key.startswith("future_"):
                stripped.append(clean_key)
                continue
            clean_row[clean_key] = value
        return clean_row, sorted(set(stripped))

    def _infer_schema_gen(self, row: dict[str, Any]) -> str:
        explicit = str(row.get("schema_gen", "")).strip().lower()
        if explicit in {"v1", "v2", "v3"}:
            return explicit
        if "draft_ft" in row or "gross_weight_kg" in row or "apron_delta_cm" in row:
            return "v1"
        if "draft_m" in row or "axle_load_kg" in row or "ramp_grade_pct" in row:
            return "v2"
        return "v3"

    def _extract_weight_ton(self, row: dict[str, Any]) -> float:
        if (val := normalize_numeric_text(row.get("gross_weight_ton"))) is not None:
            return max(0.0, val)
        if (val_kg := normalize_numeric_text(row.get("gross_weight_kg"))) is not None:
            return max(0.0, val_kg / 1000.0)
        axle_load_ton = normalize_numeric_text(row.get("axle_load_ton"))
        if axle_load_ton is None and (akg := normalize_numeric_text(row.get("axle_load_kg"))) is not None:
            axle_load_ton = akg / 1000.0
        axle_count = normalize_numeric_text(row.get("axle_count"), default=2.0) or 2.0
        if axle_load_ton is not None:
            return max(0.0, axle_load_ton * max(1.0, axle_count))
        return 12.0

    def filter_stream(
        self,
        raw_rows: list[dict[str, Any]],
        decision_ts: float | str,
        route_code: str | None = None,
    ) -> CausalStreamResult:
        """Filter raw boarding events to <= decision_ts and compute leak-free historical priors."""
        cutoff_epoch = parse_utc_epoch(decision_ts)
        min_epoch = cutoff_epoch - max(0.0, float(self.config.lookback_horizon_sec))

        accepted: list[GuardedVehicleRecord] = []
        pruned_future = 0
        dropped_stale = 0
        dropped_invalid = 0
        all_stripped: set[str] = set()
        reason_codes: set[str] = set()

        for idx, raw_row in enumerate(raw_rows):
            if not isinstance(raw_row, dict):
                dropped_invalid += 1
                continue

            clean_row, stripped = self.sanitize_record_payload(raw_row)
            if stripped:
                all_stripped.update(stripped)
                reason_codes.add("LEAKAGE_FIELDS_STRIPPED")

            row_route = str(clean_row.get("route_code", route_code or "HAIKOU_XUWEI")).strip() or "HAIKOU_XUWEI"
            if route_code and row_route != route_code:
                continue

            ts_raw = clean_row.get("event_ts") or clean_row.get("arrival_ts") or clean_row.get("checkin_ts")
            try:
                event_epoch = parse_utc_epoch(ts_raw)
            except ValueError as exc:
                if self.config.drop_corrupt_timestamps:
                    dropped_invalid += 1
                    reason_codes.add("CORRUPT_TIMESTAMP_DROPPED")
                    continue
                raise ValueError(f"Invalid timestamp at row {idx}") from exc

            is_future = event_epoch > cutoff_epoch if self.config.allow_equal_decision_ts else event_epoch >= cutoff_epoch
            if is_future:
                pruned_future += 1
                reason_codes.add("FUTURE_EVENTS_PRUNED")
                continue

            if event_epoch < min_epoch:
                dropped_stale += 1
                continue

            vehicle_id = str(clean_row.get("vehicle_id", f"VEH-{idx:04d}")).strip() or f"VEH-{idx:04d}"
            berth_id = str(clean_row.get("berth_id", "BERTH-01")).strip() or "BERTH-01"
            lane_pos_val = normalize_numeric_text(clean_row.get("lane_position"), default=float(len(accepted) + 1))
            lane_position = max(1, int(round(lane_pos_val if lane_pos_val is not None else 1)))
            vehicle_class = str(clean_row.get("vehicle_class", "HEAVY_TRUCK")).strip().upper() or "HEAVY_TRUCK"
            prior_delay = normalize_numeric_text(clean_row.get("historical_delay_prior_min"), default=0.0) or 0.0
            prior_delay = max(0.0, prior_delay)

            accepted.append(
                GuardedVehicleRecord(
                    vehicle_id=vehicle_id,
                    route_code=row_route,
                    berth_id=berth_id,
                    event_ts=event_epoch,
                    lane_position=lane_position,
                    vehicle_class=vehicle_class,
                    schema_gen=self._infer_schema_gen(clean_row),
                    payload=clean_row,
                    historical_delay_prior_min=prior_delay,
                )
            )

        # Deterministic causal sort independent of future rows or input shuffling
        accepted.sort(key=lambda r: (r.event_ts, r.vehicle_id, r.berth_id))

        total_load_ton = 0.0
        delay_priors: list[float] = []
        for rec in accepted:
            total_load_ton += self._extract_weight_ton(rec.payload)
            delay_priors.append(rec.historical_delay_prior_min)

        mean_prior_delay = sum(delay_priors) / len(delay_priors) if delay_priors else 0.0
        digest_basis = [
            {
                "vehicle_id": r.vehicle_id,
                "event_ts": round(r.event_ts, 3),
                "berth_id": r.berth_id,
                "schema_gen": r.schema_gen,
                "prior": round(r.historical_delay_prior_min, 6),
            }
            for r in accepted
        ]
        causal_digest = hashlib.sha256(
            json.dumps(digest_basis, sort_keys=True, ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]

        target_route = route_code or (accepted[0].route_code if accepted else "HAIKOU_XUWEI")
        return CausalStreamResult(
            decision_ts=cutoff_epoch,
            route_code=target_route,
            accepted_records=accepted,
            pruned_future_count=pruned_future,
            dropped_stale_count=dropped_stale,
            dropped_invalid_count=dropped_invalid,
            stripped_leak_fields=sorted(all_stripped),
            reason_codes=sorted(reason_codes),
            rolling_queue_load_ton=round(total_load_ton, 6),
            rolling_mean_delay_prior_min=round(mean_prior_delay, 6),
            causal_digest=causal_digest,
            metadata={"lookback_horizon_sec": self.config.lookback_horizon_sec},
        )

    def verify_future_invariance(
        self,
        base_rows: list[dict[str, Any]],
        mutated_future_rows: list[dict[str, Any]],
        decision_ts: float | str,
        route_code: str | None = None,
    ) -> dict[str, Any]:
        """Verify that mutating records strictly after decision_ts leaves historical features identical."""
        base_res = self.filter_stream(base_rows, decision_ts=decision_ts, route_code=route_code)
        mut_res = self.filter_stream(mutated_future_rows, decision_ts=decision_ts, route_code=route_code)
        invariant = (
            base_res.causal_digest == mut_res.causal_digest
            and base_res.rolling_queue_load_ton == mut_res.rolling_queue_load_ton
            and base_res.rolling_mean_delay_prior_min == mut_res.rolling_mean_delay_prior_min
            and len(base_res.accepted_records) == len(mut_res.accepted_records)
        )
        return {
            "future_invariant": invariant,
            "base_digest": base_res.causal_digest,
            "mutated_digest": mut_res.causal_digest,
            "base_accepted": len(base_res.accepted_records),
            "mutated_accepted": len(mut_res.accepted_records),
        }
