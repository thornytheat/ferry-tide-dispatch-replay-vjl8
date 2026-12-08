"""Standard-library ThreadingHTTPServer exposing maritime Ro-Ro feature APIs."""

from __future__ import annotations

import json
import os
import sys
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from ferry_berth_feats.contract_wal_db import ContractConflictError, ContractStorageError
from ferry_berth_feats.draft_schema_bridge.contracts import DerivedGraphCycleError
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline
from ferry_berth_feats.stow_batch_packer.contracts import StowPackRequest

ROUTE_MANIFEST: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "summary": "Liveness and active contract fingerprint"},
    {"method": "GET", "path": "/routes", "summary": "List all registered HTTP endpoints"},
    {"method": "GET", "path": "/api/v1/contract/current", "summary": "Inspect active contract & revision history"},
    {"method": "GET", "path": "/api/v1/audit/chain", "summary": "Inspect and verify SHA-256 provenance chain"},
    {"method": "POST", "path": "/api/v1/stream/guard", "summary": "Point-in-time causal cutoff for boarding stream"},
    {"method": "POST", "path": "/api/v1/schema/bridge", "summary": "Migrate v1/v2/v3 draft/axle/ramp & check DAG"},
    {"method": "POST", "path": "/api/v1/tide/welford", "summary": "Online Welford tidal & swell standardization"},
    {"method": "POST", "path": "/api/v1/gauge/mux", "summary": "3-tier tide-gauge fallback & OOD energy check"},
    {"method": "POST", "path": "/api/v1/stow/pack", "summary": "Batch-invariant masked berth feature packing"},
    {"method": "POST", "path": "/api/v1/featurize", "summary": "Full end-to-end Ro-Ro berth featurization"},
    {"method": "POST", "path": "/api/v1/contract/upgrade", "summary": "WAL optimistic contract upgrade & cache purge"},
    {"method": "POST", "path": "/api/v1/contract/rollback", "summary": "WAL optimistic contract rollback & cache purge"},
    {"method": "POST", "path": "/api/v1/audit/export", "summary": "Atomic fsync + os.replace audit JSON export"},
    {"method": "POST", "path": "/api/v1/probe/drift", "summary": "Offline PSI/KS drift & calibration probe"},
]


class FerryApiBadRequest(ValueError):
    """Raised on malformed HTTP JSON payloads or missing required fields."""


def create_berth_http_server(
    host: str = "0.0.0.0",
    port: int = 8000,
    pipeline: FerryBerthFeaturePipeline | None = None,
) -> ThreadingHTTPServer:
    """Instantiate ThreadingHTTPServer bound to a shared FerryBerthFeaturePipeline."""
    engine = pipeline or FerryBerthFeaturePipeline()

    class BerthDispatchHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt: str, *args: Any) -> None:
            return

        def _send_envelope(self, status: int, body: dict[str, Any]) -> None:
            encoded = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("X-Ferry-Service", "ferry_berth_feats")
            self.end_headers()
            self.wfile.write(encoded)

        def _read_json_body(self) -> dict[str, Any]:
            raw_len = self.headers.get("Content-Length", "0")
            try:
                content_len = int(raw_len)
            except ValueError as exc:
                raise FerryApiBadRequest("Invalid Content-Length header") from exc
            if content_len <= 0:
                raise FerryApiBadRequest("Empty JSON request body")
            if content_len > 4 * 1024 * 1024:
                raise FerryApiBadRequest("Payload exceeds 4MB limit")
            raw_bytes = self.rfile.read(content_len)
            try:
                parsed = json.loads(raw_bytes.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise FerryApiBadRequest(f"Malformed JSON payload: {exc}") from exc
            if not isinstance(parsed, dict):
                raise FerryApiBadRequest("JSON request body must be an object")
            return parsed

        def do_GET(self) -> None:
            path = self.path.split("?", 1)[0]
            try:
                if path == "/healthz":
                    snap = engine.contract_vault.current_snapshot()
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "status": "ok",
                            "service": "ferry_berth_feats",
                            "contract_version": snap.version,
                            "version_tag": snap.version_tag,
                            "config_hash": snap.config_hash,
                            "degraded_storage": engine.contract_vault.store.degraded_storage,
                        },
                    )
                    return

                if path == "/routes":
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "service": "ferry_berth_feats",
                            "route_count": len(ROUTE_MANIFEST),
                            "routes": ROUTE_MANIFEST,
                        },
                    )
                    return

                if path == "/api/v1/contract/current":
                    hist = engine.contract_vault.history()
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "data": {
                                "active_version": hist.active_version,
                                "version_tag": hist.version_tag,
                                "config_hash": hist.config_hash,
                                "degraded_storage": hist.degraded_storage,
                                "fallback_reason": hist.fallback_reason,
                                "active_path": hist.active_path,
                                "revisions": hist.revisions,
                                "payload": engine.contract_vault.current_snapshot().payload,
                            },
                        },
                    )
                    return

                if path == "/api/v1/audit/chain":
                    ver = engine.feat_audit.verify_chain()
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "data": {
                                "valid": ver.valid,
                                "total_entries": ver.total_entries,
                                "head_hash": ver.head_hash,
                                "broken_seq_no": ver.broken_seq_no,
                                "failure_reason": ver.failure_reason,
                                "summary": engine.feat_audit.summarize_provenance(),
                                "entries": engine.feat_audit.list_entries(),
                            },
                        },
                    )
                    return

                self._send_envelope(
                    HTTPStatus.NOT_FOUND,
                    {"ok": False, "error_code": "ROUTE_NOT_FOUND", "detail": f"Unknown path: {path}"},
                )
            except Exception as exc:
                self._send_envelope(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"ok": False, "error_code": "INTERNAL_ERROR", "detail": str(exc)},
                )

        def do_POST(self) -> None:
            path = self.path.split("?", 1)[0]
            try:
                body = self._read_json_body()
                if path == "/api/v1/stream/guard":
                    if "decision_ts" not in body or not isinstance(body.get("rows"), list):
                        raise FerryApiBadRequest("Requires 'decision_ts' and list field 'rows'")
                    res = engine.stream_guard.filter_stream(
                        raw_rows=body["rows"],
                        decision_ts=body["decision_ts"],
                        route_code=body.get("route_code"),
                    )
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "data": {
                                "decision_ts": res.decision_ts,
                                "route_code": res.route_code,
                                "accepted_count": len(res.accepted_records),
                                "pruned_future_count": res.pruned_future_count,
                                "stripped_leak_fields": res.stripped_leak_fields,
                                "reason_codes": res.reason_codes,
                                "causal_digest": res.causal_digest,
                                "rolling_queue_load_ton": res.rolling_queue_load_ton,
                            },
                        },
                    )
                    return

                if path == "/api/v1/schema/bridge":
                    if not isinstance(body.get("payload"), dict):
                        raise FerryApiBadRequest("Requires dict field 'payload'")
                    if isinstance(body.get("derived_feature_graph"), dict):
                        engine.schema_bridge.validate_and_toposort_graph(body["derived_feature_graph"])
                    bridged = engine.schema_bridge.bridge_record(
                        payload=body["payload"],
                        tide_height_m=float(body.get("tide_height_m", 1.6)),
                        chart_depth_m=float(body.get("chart_depth_m", 7.9)),
                        berth_apron_elev_m=float(body.get("berth_apron_elev_m", 4.25)),
                    )
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": bridged.to_dict()})
                    return

                if path == "/api/v1/tide/welford":
                    rows = body.get("rows")
                    if not isinstance(rows, list):
                        raise FerryApiBadRequest("Requires list field 'rows'")
                    rep = engine.tide_welford.fit_and_standardize(rows)
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "data": {
                                "row_count": rep.row_count,
                                "zero_variance_channels": rep.zero_variance_channels,
                                "warning_codes": rep.warning_codes,
                                "channel_stats": rep.channel_stats,
                                "samples": [s.to_dict() for s in rep.standardized_samples],
                            },
                        },
                    )
                    return

                if path == "/api/v1/gauge/mux":
                    route_code = body.get("route_code")
                    observations = body.get("observations")
                    if not route_code or not isinstance(observations, list):
                        raise FerryApiBadRequest("Requires 'route_code' and list 'observations'")
                    decision = engine.gauge_mux.resolve_hydrology(str(route_code), observations)
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": decision.to_dict()})
                    return

                if path == "/api/v1/stow/pack":
                    reqs_raw = body.get("requests")
                    if not isinstance(reqs_raw, list) or not reqs_raw:
                        raise FerryApiBadRequest("Requires non-empty list field 'requests'")
                    pack_reqs: list[StowPackRequest] = []
                    for idx, item in enumerate(reqs_raw):
                        if not isinstance(item, dict) or not isinstance(item.get("vehicles"), list):
                            raise FerryApiBadRequest(f"Invalid pack request at index {idx}")
                        r_code = str(item.get("route_code", "HAIKOU_XUWEI"))
                        mux_dec = engine.gauge_mux.resolve_hydrology(r_code, item.get("observations", []))
                        vehicles = [engine.schema_bridge.bridge_record(v) for v in item["vehicles"]]
                        pack_reqs.append(
                            StowPackRequest(
                                request_id=str(item.get("request_id", f"REQ-{idx}")),
                                route_code=r_code,
                                vehicles=vehicles,
                                mux_decision=mux_dec,
                            )
                        )
                    packed = engine.batch_packer.pack_batch(pack_reqs)
                    self._send_envelope(
                        HTTPStatus.OK,
                        {
                            "ok": True,
                            "data": {
                                "batch_size": packed.batch_size,
                                "max_slots": packed.max_slots,
                                "feature_dim": packed.feature_dim,
                                "batch_digest": packed.batch_digest,
                                "frames": [f.to_dict() for f in packed.frames],
                            },
                        },
                    )
                    return

                if path == "/api/v1/featurize":
                    route_code = body.get("route_code")
                    decision_ts = body.get("decision_ts")
                    vehicles = body.get("rows", body.get("vehicles"))
                    if not route_code or decision_ts is None or not isinstance(vehicles, list):
                        raise FerryApiBadRequest("Requires 'route_code', 'decision_ts', and list 'rows'/'vehicles'")
                    res = engine.featurize_dispatch(
                        request_id=str(body.get("request_id", "API-FEAT-001")),
                        route_code=str(route_code),
                        decision_ts=decision_ts,
                        raw_vehicles=vehicles,
                        gauge_observations=list(body.get("observations", [])),
                        telemetry_history=list(body.get("telemetry_history", [])),
                    )
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": res})
                    return

                if path == "/api/v1/contract/upgrade":
                    if "expected_version" not in body:
                        raise FerryApiBadRequest("Requires integer 'expected_version'")
                    spec = ContractUpgradeSpec(
                        expected_version=int(body["expected_version"]),
                        version_tag=body.get("version_tag"),
                        draft_unit=body.get("draft_unit"),
                        max_draft_m=body.get("max_draft_m"),
                        min_under_keel_clearance_m=body.get("min_under_keel_clearance_m"),
                        axle_load_limit_ton=body.get("axle_load_limit_ton"),
                        ramp_angle_limit_deg=body.get("ramp_angle_limit_deg"),
                        temperature=body.get("temperature"),
                        ood_energy_threshold=body.get("ood_energy_threshold"),
                        binning_edges=body.get("binning_edges"),
                        derived_feature_graph=body.get("derived_feature_graph"),
                        change_note=str(body.get("change_note", "api_upgrade")),
                    )
                    rep = engine.contract_vault.upgrade_contract(spec)
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": rep.to_dict()})
                    return

                if path == "/api/v1/contract/rollback":
                    if "expected_version" not in body or "target_version" not in body:
                        raise FerryApiBadRequest("Requires 'expected_version' and 'target_version'")
                    rep = engine.contract_vault.rollback_contract(
                        expected_version=int(body["expected_version"]),
                        target_version=int(body["target_version"]),
                        change_note=str(body.get("change_note", "api_rollback")),
                    )
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": rep.to_dict()})
                    return

                if path == "/api/v1/audit/export":
                    target_path = body.get("export_path") or os.environ.get(
                        "FERRY_AUDIT_EXPORT_PATH", "runtime/roro_audit_export.json"
                    )
                    receipt = engine.feat_audit.export_atomic_json(str(target_path))
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": receipt.to_dict()})
                    return

                if path == "/api/v1/probe/drift":
                    if not isinstance(body.get("baseline_features"), dict) or not isinstance(
                        body.get("current_features"), dict
                    ):
                        raise FerryApiBadRequest("Requires dict 'baseline_features' and 'current_features'")
                    rep = engine.drift_probe.run_probe(
                        baseline_features=body["baseline_features"],
                        current_features=body["current_features"],
                        eval_records=list(body.get("eval_records", [])),
                    )
                    self._send_envelope(HTTPStatus.OK, {"ok": True, "data": rep.to_dict()})
                    return

                self._send_envelope(
                    HTTPStatus.NOT_FOUND,
                    {"ok": False, "error_code": "ROUTE_NOT_FOUND", "detail": f"Unknown path: {path}"},
                )
            except ContractConflictError as exc:
                self._send_envelope(
                    HTTPStatus.CONFLICT,
                    {
                        "ok": False,
                        "error_code": "STALE_CONTRACT_VERSION",
                        "expected_version": exc.expected_version,
                        "actual_version": exc.actual_version,
                        "detail": str(exc),
                    },
                )
            except DerivedGraphCycleError as exc:
                self._send_envelope(
                    HTTPStatus.BAD_REQUEST,
                    {
                        "ok": False,
                        "error_code": "DERIVED_GRAPH_CYCLE",
                        "cycle_path": exc.cycle_path,
                        "detail": str(exc),
                    },
                )
            except (FerryApiBadRequest, ValueError, TypeError, ContractStorageError) as exc:
                self._send_envelope(
                    HTTPStatus.BAD_REQUEST,
                    {"ok": False, "error_code": "BAD_REQUEST", "detail": str(exc)},
                )
            except Exception as exc:
                self._send_envelope(
                    HTTPStatus.INTERNAL_SERVER_ERROR,
                    {"ok": False, "error_code": "INTERNAL_ERROR", "detail": str(exc)},
                )

    return ThreadingHTTPServer((host, port), BerthDispatchHandler)


def main() -> int:
    """Start HTTP server using environment configuration."""
    host = os.environ.get("FERRY_HOST", "0.0.0.0")
    port = int(os.environ.get("FERRY_PORT", "8000"))
    server = create_berth_http_server(host=host, port=port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
