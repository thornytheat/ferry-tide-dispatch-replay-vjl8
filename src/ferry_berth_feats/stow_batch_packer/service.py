"""Batch-invariant Ro-Ro stowage feature frame packer using strict valid_mask isolation."""

from __future__ import annotations

import hashlib
import json
import math
from typing import Any

from ferry_berth_feats.draft_schema_bridge.contracts import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxDecision

from .contracts import (
    FEATURE_NAMES,
    LOCKED_FEATURE_MEANS,
    LOCKED_FEATURE_STDS,
    PackedBatchResult,
    PackedBerthFrame,
    StowPackRequest,
)


class StowBatchPackerService:
    """Packs variable-length vehicle stowage frames into masked batches invariant to batch size."""

    def __init__(self) -> None:
        self.feature_names = FEATURE_NAMES
        self.feature_dim = len(FEATURE_NAMES)
        self._means = LOCKED_FEATURE_MEANS
        self._stds = LOCKED_FEATURE_STDS

    def _assemble_slot_raw(
        self,
        feat: BridgedVehicleFeatures,
        mux: GaugeMuxDecision,
    ) -> list[float]:
        vec = feat.as_vector()
        return [
            vec[0],
            vec[1],
            vec[2],
            vec[3],
            vec[4],
            vec[5],
            vec[6],
            vec[7],
            mux.resolved_tide_m,
            mux.resolved_swell_m,
        ]

    def _standardize_slot(self, raw_vec: list[float]) -> list[float]:
        out: list[float] = []
        for idx in range(self.feature_dim):
            val = float(raw_vec[idx])
            if not math.isfinite(val):
                val = self._means[idx]
            denom = math.sqrt(self._stds[idx] ** 2 + 1e-8)
            out.append((val - self._means[idx]) / denom)
        return out

    def _slot_risk_score(self, std_vec: list[float], mux: GaugeMuxDecision) -> float:
        # Linear scoring over locked standardized features + safe sigmoid
        raw_score = (
            0.35 * std_vec[7]  # stow_stress_index
            + 0.25 * std_vec[4]  # axle_load_ratio
            + 0.20 * std_vec[2]  # ramp_slope_deg
            - 0.25 * std_vec[5]  # ukc_margin_m
            + 0.15 * std_vec[9]  # swell_height_m
        )
        if mux.ood_rejected:
            raw_score += 2.0
        clamped = max(-40.0, min(40.0, raw_score))
        return 1.0 / (1.0 + math.exp(-clamped))

    def pack_batch(
        self,
        requests: list[StowPackRequest],
        target_max_slots: int | None = None,
    ) -> PackedBatchResult:
        """Pack a batch of variable-length requests with strict valid_mask=0 zeroing."""
        if not requests:
            return PackedBatchResult(
                batch_size=0,
                max_slots=0,
                feature_dim=self.feature_dim,
                frames=[],
                batch_digest=hashlib.sha256(b"empty-batch").hexdigest()[:16],
            )

        observed_max = max((len(req.vehicles) for req in requests), default=0)
        max_slots = max(observed_max, int(target_max_slots or 0), 1)
        frames: list[PackedBerthFrame] = []

        for req in requests:
            valid_count = len(req.vehicles)
            valid_mask: list[int] = []
            standardized_slots: list[list[float]] = []
            slot_risk_scores: list[float] = []

            # Build rectangular [max_slots, feature_dim] frame with optional poison values in padded tail
            for slot_idx in range(max_slots):
                if slot_idx < valid_count:
                    valid_mask.append(1)
                    raw_vec = self._assemble_slot_raw(req.vehicles[slot_idx], req.mux_decision)
                    std_vec = self._standardize_slot(raw_vec)
                    risk = self._slot_risk_score(std_vec, req.mux_decision)
                    standardized_slots.append(std_vec)
                    slot_risk_scores.append(risk)
                else:
                    valid_mask.append(0)
                    # Even if caller provides extreme padding noise, mask=0 strictly zeroes it out
                    pad_idx = slot_idx - valid_count
                    if pad_idx < len(req.padding_poison_vectors):
                        _poison = req.padding_poison_vectors[pad_idx]
                    standardized_slots.append([0.0] * self.feature_dim)
                    slot_risk_scores.append(0.0)

            # Strictly masked aggregation: only indices with mask == 1 contribute
            active_indices = [idx for idx, m in enumerate(valid_mask) if m == 1]
            if active_indices:
                berth_mean_vector: list[float] = []
                for col in range(self.feature_dim):
                    col_sum = math.fsum(standardized_slots[i][col] for i in active_indices)
                    berth_mean_vector.append(col_sum / float(len(active_indices)))
                berth_max_stress = max(req.vehicles[i].stow_stress_index for i in active_indices)
                mean_risk = math.fsum(slot_risk_scores[i] for i in active_indices) / float(len(active_indices))
                # Berth stow suitability score in [0, 1], penalized by OOD or fallback uncertainty
                berth_stow_score = max(0.0, min(1.0, (1.0 - mean_risk) * req.mux_decision.base_confidence))
            else:
                berth_mean_vector = [0.0] * self.feature_dim
                berth_max_stress = 0.0
                berth_stow_score = 0.0

            # Frame digest depends ONLY on valid slots & request metadata, never on trailing pad length
            digest_payload = {
                "request_id": req.request_id,
                "route_code": req.route_code,
                "valid_count": valid_count,
                "valid_slots": [
                    [round(v, 9) for v in standardized_slots[i]] for i in active_indices
                ],
                "berth_mean_vector": [round(v, 9) for v in berth_mean_vector],
                "berth_max_stress": round(berth_max_stress, 9),
                "berth_stow_score": round(berth_stow_score, 9),
                "config_hash": req.mux_decision.config_hash,
            }
            frame_digest = hashlib.sha256(
                json.dumps(digest_payload, sort_keys=True, ensure_ascii=False).encode("utf-8")
            ).hexdigest()[:16]

            frames.append(
                PackedBerthFrame(
                    request_id=req.request_id,
                    route_code=req.route_code,
                    valid_count=valid_count,
                    padded_length=max_slots,
                    valid_mask=valid_mask,
                    standardized_slots=standardized_slots,
                    slot_risk_scores=slot_risk_scores,
                    berth_mean_vector=berth_mean_vector,
                    berth_max_stress=berth_max_stress,
                    berth_stow_score=berth_stow_score,
                    selected_tier=req.mux_decision.selected_tier,
                    ood_rejected=req.mux_decision.ood_rejected,
                    contract_version=req.mux_decision.contract_version,
                    config_hash=req.mux_decision.config_hash,
                    frame_digest=frame_digest,
                )
            )

        batch_digest = hashlib.sha256(
            json.dumps([f.frame_digest for f in frames], ensure_ascii=False).encode("utf-8")
        ).hexdigest()[:16]

        return PackedBatchResult(
            batch_size=len(frames),
            max_slots=max_slots,
            feature_dim=self.feature_dim,
            frames=frames,
            batch_digest=batch_digest,
        )

    def compare_single_vs_batch(
        self,
        single_req: StowPackRequest,
        padded_batch: list[StowPackRequest],
        target_idx_in_batch: int = 0,
    ) -> dict[str, Any]:
        """Verify batch=1 output matches target slot in mixed-length padded batch within 1e-9."""
        single_res = self.pack_batch([single_req])
        batch_res = self.pack_batch(padded_batch)
        f1 = single_res.frames[0]
        f8 = batch_res.frames[target_idx_in_batch]

        max_vec_diff = 0.0
        for s_idx in range(f1.valid_count):
            for col in range(self.feature_dim):
                diff = abs(f1.standardized_slots[s_idx][col] - f8.standardized_slots[s_idx][col])
                if diff > max_vec_diff:
                    max_vec_diff = diff
        for col in range(self.feature_dim):
            diff = abs(f1.berth_mean_vector[col] - f8.berth_mean_vector[col])
            if diff > max_vec_diff:
                max_vec_diff = diff

        score_diff = abs(f1.berth_stow_score - f8.berth_stow_score)
        stress_diff = abs(f1.berth_max_stress - f8.berth_max_stress)
        max_total_diff = max(max_vec_diff, score_diff, stress_diff)

        return {
            "batch_invariant": max_total_diff < 1e-9 and f1.frame_digest == f8.frame_digest,
            "max_abs_diff": max_total_diff,
            "single_digest": f1.frame_digest,
            "batch_digest": f8.frame_digest,
            "single_padded_len": f1.padded_length,
            "batch_padded_len": f8.padded_length,
        }
