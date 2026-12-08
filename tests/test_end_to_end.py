"""End-to-end tests covering pipeline orchestration, CLI subcommands, and HTTP API routes."""

from __future__ import annotations

import json
import tempfile
import threading
import unittest
import urllib.error
import urllib.request
from pathlib import Path

from ferry_berth_feats.cli import execute_cli
from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline
from ferry_berth_feats.server import create_berth_http_server


class TestEndToEndFerryBerthFeats(unittest.TestCase):
    def test_pipeline_demo_and_degraded_scenarios(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "pipe.sqlite")
            demo = pipe.run_demo_scenario()
            self.assertEqual(demo["gauge_mux"]["selected_tier"], "LIVE_SENSOR")
            self.assertTrue(demo["audit_chain_valid"])
            self.assertEqual(demo["packed_frame"]["valid_count"], 3)

            degraded = pipe.run_degraded_scenario()
            self.assertEqual(degraded["gauge_mux"]["selected_tier"], "CORRIDOR_BUOY")
            self.assertGreaterEqual(degraded["causal_guard"]["pruned_future_count"], 1)
            self.assertIn("LEAKAGE_FIELDS_STRIPPED", degraded["reason_codes"])
            self.assertIn("ZERO_VARIANCE_CHANNEL", degraded["reason_codes"])
            self.assertTrue(degraded["audit_chain_valid"])

    def test_cli_demo_degraded_contract_and_probe(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "cli.sqlite")
            code_demo, out_demo = execute_cli(["--db-path", db, "demo"])
            self.assertEqual(code_demo, 0)
            self.assertEqual(out_demo["contract_version"], 3)

            code_deg, out_deg = execute_cli(["--db-path", db, "degraded"])
            self.assertEqual(code_deg, 0)
            self.assertEqual(out_deg["gauge_mux"]["selected_tier"], "CORRIDOR_BUOY")

            code_up, out_up = execute_cli(
                ["--db-path", db, "contract", "--action", "upgrade", "--expected-version", "3", "--max-draft-m", "6.2"]
            )
            self.assertEqual(code_up, 0)
            self.assertEqual(out_up["active_version"], 4)

            code_stale, out_stale = execute_cli(
                ["--db-path", db, "contract", "--action", "upgrade", "--expected-version", "3", "--max-draft-m", "6.5"]
            )
            self.assertEqual(code_stale, 1)
            self.assertEqual(out_stale["error_code"], "STALE_CONTRACT_VERSION")

            code_probe, out_probe = execute_cli(["--db-path", db, "probe"])
            self.assertEqual(code_probe, 0)
            self.assertIn("overall_drift_status", out_probe)

    def test_cli_featurize_with_atomic_audit_export(self) -> None:
        sample_in = Path(__file__).resolve().parents[1] / "sample_data" / "dirty_roro_manifest_stream.json"
        with tempfile.TemporaryDirectory() as tmp:
            db = str(Path(tmp) / "feat.sqlite")
            export_file = str(Path(tmp) / "exported_audit.json")
            code, out = execute_cli(
                ["--db-path", db, "featurize", "--input", str(sample_in), "--export-audit", export_file]
            )
            self.assertEqual(code, 0)
            self.assertTrue(Path(export_file).is_file())
            self.assertEqual(out["audit_export"]["entry_count"], 1)

    def test_http_server_health_routes_and_full_workflow(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "http.sqlite")
            srv = create_berth_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                with urllib.request.urlopen(f"{base}/healthz", timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    health = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(health["status"], "ok")

                with urllib.request.urlopen(f"{base}/routes", timeout=3) as resp:
                    routes = json.loads(resp.read().decode("utf-8"))
                    self.assertGreaterEqual(routes["route_count"], 10)

                req = urllib.request.Request(
                    f"{base}/api/v1/featurize",
                    data=json.dumps(
                        {
                            "request_id": "HTTP-001",
                            "route_code": "HAIKOU_XUWEI",
                            "decision_ts": "2026-06-15T09:00:00+08:00",
                            "rows": [
                                {
                                    "vehicle_id": "V-HTTP-1",
                                    "event_ts": "2026-06-15T08:40:00+08:00",
                                    "schema_gen": "v2",
                                    "draft_m": 4.8,
                                    "axle_load_kg": 11500,
                                }
                            ],
                            "observations": [],
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with urllib.request.urlopen(req, timeout=3) as resp:
                    self.assertEqual(resp.status, 200)
                    feat_out = json.loads(resp.read().decode("utf-8"))
                    self.assertEqual(feat_out["data"]["gauge_mux"]["selected_tier"], "ROUTE_BASELINE")
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_http_server_returns_400_on_invalid_inputs_and_dag_cycle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "http_err.sqlite")
            srv = create_berth_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"
                # Malformed JSON -> HTTP 400
                bad_req = urllib.request.Request(
                    f"{base}/api/v1/featurize",
                    data=b"{not-json",
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx1:
                    urllib.request.urlopen(bad_req, timeout=3)
                self.assertEqual(ctx1.exception.code, 400)

                # Cyclic derived graph -> HTTP 400
                cyc_req = urllib.request.Request(
                    f"{base}/api/v1/schema/bridge",
                    data=json.dumps(
                        {
                            "payload": {"vessel_draft_m": 4.8},
                            "derived_feature_graph": {"x": ["y"], "y": ["x"]},
                        }
                    ).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                with self.assertRaises(urllib.error.HTTPError) as ctx2:
                    urllib.request.urlopen(cyc_req, timeout=3)
                self.assertEqual(ctx2.exception.code, 400)
                err_body = json.loads(ctx2.exception.read().decode("utf-8"))
                self.assertEqual(err_body["error_code"], "DERIVED_GRAPH_CYCLE")
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_stow_frame_ledger_http_release_retry_revoke_replay_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe = FerryBerthFeaturePipeline(db_path=Path(tmp) / "ledger.sqlite")
            srv = create_berth_http_server(host="127.0.0.1", port=0, pipeline=pipe)
            port = srv.server_address[1]
            thread = threading.Thread(target=srv.serve_forever, daemon=True)
            thread.start()
            try:
                base = f"http://127.0.0.1:{port}"

                def post(path: str, payload: dict):
                    req = urllib.request.Request(
                        f"{base}{path}",
                        data=json.dumps(payload).encode("utf-8"),
                        headers={"Content-Type": "application/json"},
                        method="POST",
                    )
                    with urllib.request.urlopen(req, timeout=3) as resp:
                        return resp.status, json.loads(resp.read().decode("utf-8"))

                decision = "2026-06-15T09:00:00+08:00"
                boarding = "2026-06-15T10:00:00+08:00"
                late_reading = {
                    "reading_id": "HTTP-BUOY-1",
                    "station_id": "BUOY-QZ-MID",
                    "measured_ts": "2026-06-15T08:55:00+08:00",
                    "received_ts": "2026-06-15T09:02:00+08:00",
                    "tide_height_m": 1.82,
                    "swell_height_m": 0.7,
                    "seq_no": 1,
                }
                body = {
                    "order_id": "HTTP-ORD-1",
                    "route_code": "HAIKOU_XUWEI",
                    "stow_decision_ts": decision,
                    "boarding_ts": boarding,
                    "frame_payload": {"berth": "XK-B02", "lanes": 3},
                    "late_readings": [late_reading],
                }
                status1, out1 = post("/api/v1/stow/frame/release", body)
                self.assertEqual(status1, 200)
                release1 = out1["data"]
                self.assertEqual(release1["status"], "PUBLISHED")
                self.assertIn("HTTP-BUOY-1", release1["included_reading_ids"])

                # Concurrent-style retry: same request returns the identical frozen digest,
                # and retry_count tracks publication retries only (not late-report touches).
                status2, out2 = post("/api/v1/stow/frame/release", body)
                self.assertEqual(status2, 200)
                self.assertEqual(out2["data"]["frame_digest"], release1["frame_digest"])
                self.assertEqual(out2["data"]["publication_seq"], release1["publication_seq"])
                self.assertEqual(out2["data"]["retry_count"], 1)

                # GET retrieves the frozen frame after back-fill.
                with urllib.request.urlopen(
                    f"{base}/api/v1/stow/frame?order_id=HTTP-ORD-1", timeout=3
                ) as resp:
                    fetched = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(fetched["data"]["frame_digest"], release1["frame_digest"])

                # Revoke the buoy reading.
                status3, revoke_out = post(
                    "/api/v1/stow/reading/revoke",
                    {
                        "reading_id": "HTTP-BUOY-1",
                        "revoked_ts": "2026-06-15T09:10:00+08:00",
                        "seq_no": 2,
                    },
                )
                self.assertEqual(status3, 200)
                self.assertEqual(revoke_out["data"]["reason_code"], "BUOY_READING_REVOKED")

                # Out-of-order replay of the old message cannot resurrect it.
                status4, replay_out = post(
                    "/api/v1/stow/reading/ingest",
                    {"order_id": "HTTP-ORD-1", "reading": late_reading},
                )
                self.assertEqual(status4, 200)
                self.assertEqual(replay_out["data"]["reason_code"], "LATE_REPORT_AFTER_WINDOW")

                # A later order reflects the tombstone in tier, reasons, and risk score.
                next_body = {
                    "order_id": "HTTP-ORD-2",
                    "route_code": "HAIKOU_XUWEI",
                    "stow_decision_ts": "2026-06-15T09:20:00+08:00",
                    "boarding_ts": "2026-06-15T10:20:00+08:00",
                    "frame_payload": {"berth": "XK-B03"},
                }
                status5, out5 = post("/api/v1/stow/frame/release", next_body)
                self.assertEqual(status5, 200)
                release2 = out5["data"]
                self.assertIn("HTTP-BUOY-1", release2["tombstoned_reading_ids"])
                self.assertIn("BUOY_READING_REVOKED", release2["reason_codes"])
                self.assertNotEqual(
                    release2["frame_payload"]["risk_score"],
                    release1["frame_payload"]["risk_score"],
                )

                with urllib.request.urlopen(f"{base}/api/v1/stow/ledger/stats", timeout=3) as resp:
                    stats = json.loads(resp.read().decode("utf-8"))["data"]
                self.assertEqual(stats["orders_total"], 2)
                self.assertEqual(stats["readings_tombstoned"], 1)
            finally:
                srv.shutdown()
                srv.server_close()
                thread.join(timeout=2)

    def test_end_to_end_causal_invariance_across_full_pipeline(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            pipe_a = FerryBerthFeaturePipeline(db_path=Path(tmp) / "a.sqlite")
            pipe_b = FerryBerthFeaturePipeline(db_path=Path(tmp) / "b.sqlite")
            past_row = {
                "vehicle_id": "V-PAST",
                "route_code": "HAIKOU_XUWEI",
                "event_ts": "2026-06-15T08:30:00+08:00",
                "schema_gen": "v3",
                "vessel_draft_m": 4.75,
                "axle_load_ton": 11.4,
                "ramp_slope_deg": 3.7,
            }
            obs = [{"station_id": "TG-HKX-01", "status": "ONLINE", "age_minutes": 2.0, "tide_height_m": 1.7, "swell_height_m": 0.6}]
            res_a = pipe_a.featurize_dispatch(
                "REQ-INV", "HAIKOU_XUWEI", "2026-06-15T09:00:00+08:00", [past_row], obs
            )
            res_b = pipe_b.featurize_dispatch(
                "REQ-INV",
                "HAIKOU_XUWEI",
                "2026-06-15T09:00:00+08:00",
                [
                    past_row,
                    {
                        "vehicle_id": "V-FUTURE",
                        "route_code": "HAIKOU_XUWEI",
                        "event_ts": "2026-06-15T09:20:00+08:00",
                        "vessel_draft_m": 6.5,
                        "boarding_delay_min": 140.0,
                    },
                ],
                obs,
            )
            self.assertEqual(res_a["packed_frame"]["frame_digest"], res_b["packed_frame"]["frame_digest"])
            self.assertEqual(res_a["packed_frame"]["berth_stow_score"], res_b["packed_frame"]["berth_stow_score"])


if __name__ == "__main__":
    unittest.main()
