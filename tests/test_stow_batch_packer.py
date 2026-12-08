"""Unit tests for stow_batch_packer batch invariance and valid-slot masking."""

from __future__ import annotations

import unittest

from ferry_berth_feats.draft_schema_bridge import BridgedVehicleFeatures
from ferry_berth_feats.gauge_outage_mux import GaugeMuxDecision
from ferry_berth_feats.stow_batch_packer import StowBatchPackerService, StowPackRequest


def _make_vehicle(vid: str, draft: float, axle: float, slope: float) -> BridgedVehicleFeatures:
    return BridgedVehicleFeatures(
        vehicle_id=vid,
        source_schema_gen="v3",
        vessel_draft_m=draft,
        axle_load_ton=axle,
        ramp_slope_deg=slope,
        draft_utilization=draft / 6.8,
        axle_load_ratio=axle / 18.5,
        ukc_margin_m=2.8,
        effective_clearance_ratio=0.58,
        stow_stress_index=0.45,
        draft_bin_idx=2,
        axle_bin_idx=2,
        derived_eval_order=["ukc_margin_m", "ramp_slope_deg", "effective_clearance_ratio", "stow_stress_index"],
        contract_version=3,
        config_hash="hash-v3",
    )


def _make_mux(ood: bool = False) -> GaugeMuxDecision:
    return GaugeMuxDecision(
        route_code="HAIKOU_XUWEI",
        selected_tier="LIVE_SENSOR",
        source_station_id="TG-HKX-01",
        resolved_tide_m=1.72,
        resolved_swell_m=0.61,
        base_confidence=0.25 if ood else 0.96,
        calibrated_probs={"SAFE_STOW": 0.7, "CAUTION_TRIM": 0.2, "HOLD_SURGE": 0.1},
        free_energy=1.2,
        z_norm=0.4,
        ood_rejected=ood,
        reason_codes=["OOD_SURGE_REJECTED"] if ood else [],
        contract_version=3,
        config_hash="hash-v3",
    )


class TestStowBatchPacker(unittest.TestCase):
    def setUp(self) -> None:
        self.packer = StowBatchPackerService()

    def test_batch_one_equals_padded_batch_eight(self) -> None:
        mux = _make_mux()
        target_req = StowPackRequest(
            request_id="TARGET-REQ",
            route_code="HAIKOU_XUWEI",
            vehicles=[
                _make_vehicle("V1", 4.7, 11.2, 3.8),
                _make_vehicle("V2", 4.9, 13.4, 4.1),
            ],
            mux_decision=mux,
            padding_poison_vectors=[[1e6] * 10, [-1e6] * 10, [9999.0] * 10],
        )
        batch8 = [target_req]
        for b_idx in range(1, 8):
            count = 1 if b_idx % 2 == 1 else 6
            batch8.append(
                StowPackRequest(
                    request_id=f"PEER-{b_idx}",
                    route_code="HAIKOU_XUWEI",
                    vehicles=[_make_vehicle(f"P{b_idx}-{s}", 4.5 + 0.1 * s, 10.0 + s, 3.5) for s in range(count)],
                    mux_decision=mux,
                )
            )
        comp = self.packer.compare_single_vs_batch(target_req, batch8, target_idx_in_batch=0)
        self.assertTrue(comp["batch_invariant"])
        self.assertLess(comp["max_abs_diff"], 1e-9)
        self.assertEqual(comp["single_padded_len"], 2)
        self.assertEqual(comp["batch_padded_len"], 6)

    def test_padded_slots_are_strictly_zeroed_and_masked(self) -> None:
        mux = _make_mux()
        req_short = StowPackRequest(
            request_id="SHORT",
            route_code="HAIKOU_XUWEI",
            vehicles=[_make_vehicle("V1", 4.8, 12.0, 4.0)],
            mux_decision=mux,
            padding_poison_vectors=[[5e5] * 10, [-5e5] * 10],
        )
        req_long = StowPackRequest(
            request_id="LONG",
            route_code="HAIKOU_XUWEI",
            vehicles=[_make_vehicle(f"L{i}", 4.6, 11.0, 3.6) for i in range(4)],
            mux_decision=mux,
        )
        res = self.packer.pack_batch([req_short, req_long])
        short_frame = res.frames[0]
        self.assertEqual(short_frame.valid_mask, [1, 0, 0, 0])
        for pad_idx in range(1, 4):
            self.assertEqual(short_frame.standardized_slots[pad_idx], [0.0] * 10)
            self.assertEqual(short_frame.slot_risk_scores[pad_idx], 0.0)

    def test_empty_batch_returns_zero_frames(self) -> None:
        res = self.packer.pack_batch([])
        self.assertEqual(res.batch_size, 0)
        self.assertEqual(res.frames, [])

    def test_empty_vehicle_request_produces_zero_score_without_crash(self) -> None:
        req = StowPackRequest(
            request_id="EMPTY-VEH",
            route_code="HAIKOU_XUWEI",
            vehicles=[],
            mux_decision=_make_mux(),
        )
        res = self.packer.pack_batch([req], target_max_slots=3)
        frame = res.frames[0]
        self.assertEqual(frame.valid_count, 0)
        self.assertEqual(frame.valid_mask, [0, 0, 0])
        self.assertEqual(frame.berth_stow_score, 0.0)

    def test_ood_flag_penalizes_berth_stow_score(self) -> None:
        v = [_make_vehicle("V1", 4.7, 11.0, 3.8)]
        normal = self.packer.pack_batch([StowPackRequest("N", "HAIKOU_XUWEI", v, _make_mux(ood=False))]).frames[0]
        ood = self.packer.pack_batch([StowPackRequest("O", "HAIKOU_XUWEI", v, _make_mux(ood=True))]).frames[0]
        self.assertLess(ood.berth_stow_score, normal.berth_stow_score)

    def test_non_finite_slot_values_stabilized(self) -> None:
        bad_v = _make_vehicle("NAN-1", float("nan"), 11.0, 3.8)
        res = self.packer.pack_batch([StowPackRequest("NAN-REQ", "HAIKOU_XUWEI", [bad_v], _make_mux())])
        self.assertEqual(res.frames[0].standardized_slots[0][0], 0.0)


if __name__ == "__main__":
    unittest.main()
