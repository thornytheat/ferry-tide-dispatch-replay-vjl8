"""Unit tests for roro_stream_guard causal point-in-time feature cutoff."""

from __future__ import annotations

import unittest

from ferry_berth_feats.roro_stream_guard import (
    CausalGuardConfig,
    RoroStreamGuardService,
    parse_utc_epoch,
)


class TestRoroStreamGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.guard = RoroStreamGuardService(CausalGuardConfig(lookback_horizon_sec=7200.0))

    def test_future_sailing_mutation_never_changes_past_features(self) -> None:
        decision_ts = "2026-06-15T09:00:00+08:00"
        base_rows = [
            {
                "vehicle_id": "V1",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T08:20:00+08:00",
                "gross_weight_ton": 24.0,
                "historical_delay_prior_min": 3.0,
                "boarding_delay_min": 12.0,
            },
            {
                "vehicle_id": "V2",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T08:45:00+08:00",
                "gross_weight_ton": 18.0,
                "historical_delay_prior_min": 5.0,
            },
            {
                "vehicle_id": "FUTURE-1",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T09:10:00+08:00",
                "gross_weight_ton": 40.0,
                "historical_delay_prior_min": 45.0,
                "boarding_delay_min": 90.0,
            },
        ]
        mutated_rows = [
            dict(base_rows[0], boarding_delay_min=999.0, actual_departure_ts="2026-06-15T12:00:00+08:00"),
            dict(base_rows[1], post_sailing_dwell_min=180.0),
            {
                "vehicle_id": "FUTURE-1",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T09:10:00+08:00",
                "gross_weight_ton": 120.0,
                "historical_delay_prior_min": 220.0,
            },
            {
                "vehicle_id": "FUTURE-2",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T09:30:00+08:00",
                "gross_weight_ton": 55.0,
                "historical_delay_prior_min": 80.0,
            },
        ]
        check = self.guard.verify_future_invariance(
            base_rows, mutated_rows, decision_ts=decision_ts, route_code="HAIKOU_XUWEI"
        )
        self.assertTrue(check["future_invariant"])
        self.assertEqual(check["base_accepted"], 2)
        self.assertEqual(check["mutated_accepted"], 2)

    def test_strips_future_leak_fields_and_records_reason_codes(self) -> None:
        rows = [
            {
                "vehicle_id": "V1",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T08:30:00+08:00",
                "gross_weight_ton": 22.0,
                "boarding_delay_min": 31.5,
                "actual_departure_ts": "2026-06-15T10:00:00+08:00",
                "post_sailing_custom": 7,
            }
        ]
        res = self.guard.filter_stream(rows, decision_ts="2026-06-15T09:00:00+08:00")
        self.assertEqual(len(res.accepted_records), 1)
        payload = res.accepted_records[0].payload
        self.assertNotIn("boarding_delay_min", payload)
        self.assertNotIn("actual_departure_ts", payload)
        self.assertNotIn("post_sailing_custom", payload)
        self.assertIn("LEAKAGE_FIELDS_STRIPPED", res.reason_codes)

    def test_utc_timezone_equivalence_and_boundary_cutoff(self) -> None:
        decision_utc = "2026-06-15T01:00:00Z"
        rows = [
            {"vehicle_id": "ON-BOUNDARY", "event_ts": "2026-06-15T09:00:00+08:00", "gross_weight_ton": 10.0},
            {"vehicle_id": "ONE-SEC-AFTER", "event_ts": "2026-06-15T09:00:01+08:00", "gross_weight_ton": 10.0},
        ]
        res = self.guard.filter_stream(rows, decision_ts=decision_utc)
        self.assertEqual([r.vehicle_id for r in res.accepted_records], ["ON-BOUNDARY"])
        self.assertEqual(res.pruned_future_count, 1)
        self.assertEqual(parse_utc_epoch("2026-06-15T09:00:00+08:00"), parse_utc_epoch(decision_utc))

    def test_drops_stale_lookback_and_corrupt_timestamps(self) -> None:
        rows = [
            {"vehicle_id": "TOO-OLD", "event_ts": "2026-06-15T05:00:00+08:00", "gross_weight_ton": 10.0},
            {"vehicle_id": "CORRUPT", "event_ts": "N/A", "gross_weight_ton": 10.0},
            {"vehicle_id": "VALID", "event_ts": "2026-06-15T08:10:00+08:00", "gross_weight_ton": 14.0},
        ]
        res = self.guard.filter_stream(rows, decision_ts="2026-06-15T09:00:00+08:00")
        self.assertEqual([r.vehicle_id for r in res.accepted_records], ["VALID"])
        self.assertEqual(res.dropped_stale_count, 1)
        self.assertEqual(res.dropped_invalid_count, 1)
        self.assertIn("CORRUPT_TIMESTAMP_DROPPED", res.reason_codes)

    def test_dirty_fullwidth_bom_and_thousands_load_parsing(self) -> None:
        rows = [
            {
                "\ufeffvehicle_id": "DIRTY-1",
                "route_code": "YANTAI_DALIAN",
                "event_ts": "2026-06-15T08:30:00+08:00",
                "gross_weight_kg": "24,500 kg",
                "historical_delay_prior_min": "１２.５min",
            }
        ]
        res = self.guard.filter_stream(rows, decision_ts="2026-06-15T09:00:00+08:00", route_code="YANTAI_DALIAN")
        self.assertAlmostEqual(res.rolling_queue_load_ton, 24.5, places=6)
        self.assertAlmostEqual(res.rolling_mean_delay_prior_min, 12.5, places=6)

    def test_order_invariance_under_row_shuffling(self) -> None:
        rows = [
            {"vehicle_id": "V-B", "event_ts": "2026-06-15T08:40:00+08:00", "gross_weight_ton": 15.0},
            {"vehicle_id": "V-A", "event_ts": "2026-06-15T08:15:00+08:00", "gross_weight_ton": 21.0},
        ]
        res1 = self.guard.filter_stream(rows, decision_ts="2026-06-15T09:00:00+08:00")
        res2 = self.guard.filter_stream(list(reversed(rows)), decision_ts="2026-06-15T09:00:00+08:00")
        self.assertEqual(res1.causal_digest, res2.causal_digest)
        self.assertEqual([r.vehicle_id for r in res1.accepted_records], ["V-A", "V-B"])


if __name__ == "__main__":
    unittest.main()
