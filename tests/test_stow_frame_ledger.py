"""Unit tests for the idempotent stowage frame release ledger.

Covers the six required behaviors:
1. Immutable, replayable frames (retry / late report after publish return the same frame).
2. Wait-window policy derived from time remaining until boarding.
3. Causal exclusion of readings measured after the stowage point-in-time.
4. Concurrent retries of one order publishing exactly one frame.
5. Buoy withdrawal tombstones affecting later orders' risk and degradation reasons.
6. Out-of-order replay of old messages never resurrecting a withdrawn reading.
"""

from __future__ import annotations

import json
import threading
import unittest
from pathlib import Path

from ferry_berth_feats.gauge_outage_mux import GaugeOutageMuxService
from ferry_berth_feats.stow_frame_ledger import (
    BUOY_READING_TOMBSTONE,
    FRAME_STATUS_PUBLISHED,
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
    StowFrameLedgerConfig,
    StowFrameLedgerService,
    StowFrameRequest,
)

SEED_PATH = Path(__file__).resolve().parents[1] / "configs" / "berth_baselines_seed.json"
T0 = 1_000_000.0  # fixed clock base for deterministic window arithmetic


def _make_service(config: StowFrameLedgerConfig | None = None) -> StowFrameLedgerService:
    seed = json.loads(SEED_PATH.read_text(encoding="utf-8"))
    mux = GaugeOutageMuxService.from_seed_dict(seed)
    return StowFrameLedgerService(config=config, mux_service=mux)


def _reading(
    reading_id: str,
    station_id: str = "BUOY-QZ-MID",
    measured: float = T0 - 120.0,
    received: float = T0 - 60.0,
    tide: float = 1.79,
    swell: float = 0.68,
    seq_no: int = 1,
) -> BuoyReading:
    return BuoyReading(
        reading_id=reading_id,
        station_id=station_id,
        measured_ts=measured,
        received_ts=received,
        tide_height_m=tide,
        swell_height_m=swell,
        seq_no=seq_no,
    )


def _request(
    order_id: str = "ORD-1",
    decision: float = T0,
    boarding: float = T0 + 3600.0,
    now: float = T0,
    payload: dict | None = None,
) -> StowFrameRequest:
    return StowFrameRequest(
        order_id=order_id,
        route_code="HAIKOU_XUWEI",
        stow_decision_ts=decision,
        boarding_ts=boarding,
        now_ts=now,
        frame_payload=payload or {"berth": "XK-B02", "lanes": 4},
    )


class TestWaitWindowPolicy(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = _make_service()

    def test_skip_policy_when_boarding_imminent(self) -> None:
        window = self.svc.resolve_wait_window(now_ts=T0, boarding_ts=T0 + 60.0)
        self.assertEqual(window.policy, WAIT_POLICY_SKIP)
        self.assertEqual(window.wait_seconds, 0.0)
        self.assertEqual(window.wait_deadline_ts, T0)

    def test_soft_policy_uses_short_grace(self) -> None:
        window = self.svc.resolve_wait_window(now_ts=T0, boarding_ts=T0 + 300.0)
        self.assertEqual(window.policy, WAIT_POLICY_SOFT)
        self.assertEqual(window.wait_seconds, 90.0)
        self.assertEqual(window.wait_deadline_ts, T0 + 90.0)

    def test_deadline_policy_reserves_safety_margin(self) -> None:
        window = self.svc.resolve_wait_window(now_ts=T0, boarding_ts=T0 + 1200.0)
        self.assertEqual(window.policy, WAIT_POLICY_DEADLINE)
        # 1200 slack minus 180s safety margin.
        self.assertEqual(window.wait_seconds, 1020.0)
        self.assertEqual(window.wait_deadline_ts, T0 + 1020.0)

    def test_hard_policy_caps_window(self) -> None:
        window = self.svc.resolve_wait_window(now_ts=T0, boarding_ts=T0 + 7200.0)
        self.assertEqual(window.policy, WAIT_POLICY_HARD)
        self.assertEqual(window.wait_seconds, 900.0)
        self.assertEqual(window.wait_deadline_ts, T0 + 900.0)

    def test_deadline_never_crosses_boarding_safety_boundary(self) -> None:
        cfg = StowFrameLedgerConfig(
            soft_grace_sec=500.0,
            boarding_safety_margin_sec=180.0,
            max_wait_window_sec=10000.0,
        )
        # Soft policy with an over-large grace must still be clamped to the safety boundary.
        window = self.svc.resolve_wait_window(T0, T0 + 400.0, config=cfg)
        self.assertEqual(window.policy, WAIT_POLICY_SOFT)
        self.assertLessEqual(window.wait_deadline_ts, T0 + 400.0 - 180.0)

    def test_config_validation_rejects_non_monotonic_thresholds(self) -> None:
        bad = StowFrameLedgerConfig(
            skip_wait_threshold_sec=900.0,
            soft_wait_threshold_sec=100.0,
        )
        with self.assertRaises(ValueError):
            StowFrameLedgerService(config=bad)


class TestCausalReadingExclusion(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = _make_service()
        self.svc.open_order(_request(decision=T0, boarding=T0 + 3600.0))

    def test_future_measured_reading_never_enters_statistics_or_risk(self) -> None:
        future_reading = _reading(
            "R-FUTURE",
            measured=T0 + 240.0,   # measured strictly after the stowage point-in-time
            received=T0 + 30.0,
            tide=9.9,
            swell=5.5,
        )
        ingestion = self.svc.ingest_late_report("ORD-1", future_reading)
        self.assertFalse(ingestion.accepted)
        self.assertEqual(ingestion.reason_code, LATE_REPORT_FUTURE_MEASUREMENT)

        eligible = self.svc.eligible_readings("HAIKOU_XUWEI", T0)
        self.assertEqual(eligible, [])

        decision = self.svc.resolve_order_hydrology("ORD-1")
        # Extreme future values must not influence the resolved hydrology:
        # with no eligible readings the mux falls back to the route baseline (1.68 / 0.62).
        self.assertEqual(decision.selected_tier, "ROUTE_BASELINE")
        self.assertAlmostEqual(decision.resolved_tide_m, 1.68, places=6)
        self.assertAlmostEqual(decision.resolved_swell_m, 0.62, places=6)

        release = self.svc.publish_frame(_request(decision=T0, boarding=T0 + 3600.0))
        excluded_codes = {item["reason_code"] for item in release.excluded_readings}
        self.assertIn(LATE_REPORT_FUTURE_MEASUREMENT, excluded_codes)
        self.assertNotIn("R-FUTURE", release.included_reading_ids)
        self.assertLess(release.frame_payload["risk_score"], 0.95)

    def test_causal_reading_inside_window_is_accepted(self) -> None:
        good = _reading("R-OK", measured=T0 - 200.0, received=T0 + 40.0)
        ingestion = self.svc.ingest_late_report("ORD-1", good)
        self.assertTrue(ingestion.accepted)
        self.assertEqual(ingestion.reason_code, LATE_REPORT_ACCEPTED)
        eligible = self.svc.eligible_readings("HAIKOU_XUWEI", T0)
        self.assertEqual([r.reading_id for r in eligible], ["R-OK"])

    def test_report_after_wait_deadline_rejected(self) -> None:
        # Soft window: boarding in 300s -> deadline T0+90.
        svc = _make_service()
        svc.open_order(_request(order_id="ORD-S", now=T0, boarding=T0 + 300.0))
        late = _reading("R-LATE", measured=T0 - 300.0, received=T0 + 200.0)
        ingestion = svc.ingest_late_report("ORD-S", late)
        self.assertFalse(ingestion.accepted)
        self.assertEqual(ingestion.reason_code, LATE_REPORT_AFTER_WINDOW)


class TestIdempotentFramePublication(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = _make_service()

    def test_retry_returns_identical_frozen_frame(self) -> None:
        req = _request()
        first = self.svc.publish_frame(req)
        self.assertEqual(first.status, FRAME_STATUS_PUBLISHED)
        self.assertEqual(first.retry_count, 0)

        second = self.svc.publish_frame(req)
        third = self.svc.publish_frame(req)
        self.assertEqual(second.frame_digest, first.frame_digest)
        self.assertEqual(third.frame_digest, first.frame_digest)
        self.assertEqual(second.frame_payload, first.frame_payload)
        self.assertEqual(second.publication_seq, first.publication_seq)
        self.assertEqual(second.retry_count, 1)
        self.assertEqual(third.retry_count, 2)
        # Only one publication sequence was consumed.
        self.assertEqual(self.svc.ledger_stats()["publication_seq"], 1)

    def test_late_report_after_publish_keeps_original_frame(self) -> None:
        req = _request()
        first = self.svc.publish_frame(req)
        late = _reading("R-AFTER", measured=T0 - 100.0, received=T0 + 50.0)
        ingestion = self.svc.ingest_late_report("ORD-1", late)
        self.assertFalse(ingestion.accepted)
        self.assertEqual(ingestion.reason_code, LATE_REPORT_AFTER_WINDOW)

        fetched = self.svc.get_release("ORD-1")
        self.assertIsNotNone(fetched)
        assert fetched is not None
        self.assertEqual(fetched.frame_digest, first.frame_digest)
        self.assertNotIn("R-AFTER", fetched.included_reading_ids)
        # The late reading is retained in the registry for *future* orders.
        self.assertIsNotNone(self.svc.reading_status("R-AFTER"))

    def test_conflicting_retry_boundaries_rejected(self) -> None:
        self.svc.open_order(_request())
        conflict = _request(decision=T0 + 5.0)
        with self.assertRaises(FrameReplayError):
            self.svc.publish_frame(conflict)

    def test_concurrent_retries_publish_exactly_once(self) -> None:
        req = _request()
        barrier = threading.Barrier(8)
        releases: list = []
        errors: list[Exception] = []
        lock = threading.Lock()

        def worker() -> None:
            barrier.wait()
            try:
                release = self.svc.publish_frame(req)
                with lock:
                    releases.append(release)
            except Exception as exc:  # pragma: no cover - failure path
                with lock:
                    errors.append(exc)

        threads = [threading.Thread(target=worker) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()

        self.assertEqual(errors, [])
        self.assertEqual(len(releases), 8)
        digests = {r.frame_digest for r in releases}
        self.assertEqual(len(digests), 1)
        seq_values = {r.publication_seq for r in releases}
        self.assertEqual(seq_values, {1})
        self.assertEqual(self.svc.ledger_stats()["publication_seq"], 1)
        self.assertEqual(self.svc.ledger_stats()["order_status_counts"][FRAME_STATUS_PUBLISHED], 1)


class TestTombstoneAndReplay(unittest.TestCase):
    def setUp(self) -> None:
        self.svc = _make_service()

    def test_revoked_reading_changes_later_order_risk_and_reason(self) -> None:
        reading = _reading(
            "R-STORM",
            station_id="BUOY-QZ-MID",
            measured=T0 - 120.0,
            received=T0 - 60.0,
            tide=2.4,
            swell=1.1,
        )
        self.svc.register_reading(reading)

        # Order A: reading active -> buoy fallback tier with the reading's values.
        req_a = _request(order_id="ORD-A", decision=T0, boarding=T0 + 3600.0)
        release_a = self.svc.publish_frame(req_a)
        self.assertIn("R-STORM", release_a.included_reading_ids)
        risk_a = release_a.frame_payload["risk_score"]

        # Withdraw the reading before the next order.
        revocation = self.svc.revoke_reading("R-STORM", revoked_ts=T0 + 120.0, seq_no=2)
        self.assertTrue(revocation.accepted)
        self.assertEqual(revocation.reason_code, LATE_REPORT_REVOKED)
        status = self.svc.reading_status("R-STORM")
        assert status is not None
        self.assertEqual(status["state"], BUOY_READING_TOMBSTONE)

        # Order B: the withdrawn reading must be excluded; mux falls back further.
        req_b = StowFrameRequest(
            order_id="ORD-B",
            route_code="HAIKOU_XUWEI",
            stow_decision_ts=T0 + 300.0,
            boarding_ts=T0 + 3900.0,
            now_ts=T0 + 300.0,
            frame_payload={"berth": "XK-B02"},
        )
        release_b = self.svc.publish_frame(req_b)
        self.assertNotIn("R-STORM", release_b.included_reading_ids)
        self.assertIn("R-STORM", release_b.tombstoned_reading_ids)
        self.assertIn("BUOY_READING_REVOKED", release_b.reason_codes)
        excluded = {item["reading_id"]: item for item in release_b.excluded_readings}
        self.assertEqual(excluded["R-STORM"]["reason_code"], LATE_REPORT_REVOKED)

        decision_b = release_b.frame_payload["gauge_mux"]
        self.assertEqual(decision_b["selected_tier"], "ROUTE_BASELINE")
        self.assertNotAlmostEqual(decision_b["resolved_tide_m"], 2.45, places=4)
        risk_b = release_b.frame_payload["risk_score"]
        self.assertNotEqual(risk_a, risk_b)

    def test_out_of_order_replay_cannot_resurrect_withdrawn_reading(self) -> None:
        reading = _reading("R-REP", seq_no=3)
        self.svc.register_reading(reading)
        self.svc.revoke_reading("R-REP", revoked_ts=T0 + 30.0, seq_no=4)

        # Replay the exact old message (same sequence) -> blocked.
        replay_same = self.svc.register_reading(_reading("R-REP", seq_no=3))
        self.assertFalse(replay_same.accepted)
        self.assertEqual(replay_same.reason_code, LATE_REPORT_REVIVAL_BLOCKED)

        # Replay an even older message -> still blocked by the tombstone.
        replay_older = self.svc.register_reading(_reading("R-REP", seq_no=1, tide=8.8))
        self.assertFalse(replay_older.accepted)
        self.assertEqual(replay_older.reason_code, LATE_REPORT_REVIVAL_BLOCKED)

        status = self.svc.reading_status("R-REP")
        assert status is not None
        self.assertEqual(status["state"], BUOY_READING_TOMBSTONE)

        # A later order must not see the reading, even under replay pressure.
        req = StowFrameRequest(
            order_id="ORD-C",
            route_code="HAIKOU_XUWEI",
            stow_decision_ts=T0 + 600.0,
            boarding_ts=T0 + 4200.0,
            now_ts=T0 + 600.0,
            frame_payload={},
        )
        release = self.svc.publish_frame(req)
        self.assertNotIn("R-REP", release.included_reading_ids)
        self.assertIn("R-REP", release.tombstoned_reading_ids)

    def test_stale_sequence_and_duplicate_handling_while_active(self) -> None:
        self.svc.register_reading(_reading("R-SEQ", seq_no=5))
        stale = self.svc.register_reading(_reading("R-SEQ", seq_no=4))
        duplicate = self.svc.register_reading(_reading("R-SEQ", seq_no=5))
        self.assertEqual(stale.reason_code, LATE_REPORT_STALE_REPLAY)
        self.assertEqual(duplicate.reason_code, LATE_REPORT_DUPLICATE)
        # A newer sequence updates the active reading.
        newer = self.svc.register_reading(_reading("R-SEQ", seq_no=6, tide=2.1))
        self.assertTrue(newer.accepted)

    def test_revoke_unknown_id_blocks_late_first_arrival(self) -> None:
        self.svc.revoke_reading("R-GHOST", revoked_ts=T0, seq_no=1)
        arrival = self.svc.register_reading(_reading("R-GHOST", seq_no=1))
        self.assertFalse(arrival.accepted)
        self.assertEqual(arrival.reason_code, LATE_REPORT_REVIVAL_BLOCKED)

    def test_revocation_is_idempotent(self) -> None:
        self.svc.register_reading(_reading("R-IDEM", seq_no=1))
        first = self.svc.revoke_reading("R-IDEM", revoked_ts=T0 + 10, seq_no=2)
        second = self.svc.revoke_reading("R-IDEM", revoked_ts=T0 + 20, seq_no=3)
        self.assertTrue(first.accepted)
        self.assertFalse(second.accepted)
        self.assertEqual(second.reason_code, LATE_REPORT_DUPLICATE)


class TestFrameDigestStability(unittest.TestCase):
    def test_digest_is_canonical_and_payload_replayable(self) -> None:
        svc1 = _make_service()
        svc2 = _make_service()
        req = _request()
        r1 = svc1.publish_frame(req)
        r2 = svc2.publish_frame(req)
        self.assertEqual(r1.frame_digest, r2.frame_digest)
        # Round-trip serialization preserves the reviewable frame.
        cloned = json.loads(json.dumps(r1.to_dict()))
        self.assertEqual(cloned["frame_digest"], r1.frame_digest)
        self.assertEqual(cloned["frame_payload"], r1.frame_payload)


if __name__ == "__main__":
    unittest.main()
