"""Structured JSON CLI for ferry_berth_feats."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any, Sequence

from ferry_berth_feats.contract_wal_db import ContractConflictError
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.pipeline import FerryBerthFeaturePipeline


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _load_json_file(path_str: str) -> dict[str, Any]:
    path = Path(path_str)
    if not path.is_file():
        raise FileNotFoundError(f"Input JSON file not found: {path}")
    raw = path.read_text(encoding="utf-8-sig")
    data = json.loads(raw)
    if not isinstance(data, dict):
        raise ValueError("Input JSON root must be an object")
    return data


def build_parser() -> argparse.ArgumentParser:
    """Construct CLI argument parser with demo, degraded, featurize, contract, and probe subcommands."""
    parser = argparse.ArgumentParser(
        prog="ferry_berth_feats.cli",
        description="Cross-strait Ro-Ro ferry berth stowage feature versioning & tide fallback CLI",
    )
    parser.add_argument("--db-path", default=None, help="Override SQLite WAL contract database path")
    parser.add_argument("--config-path", default=None, help="Override seed contract JSON path")
    parser.add_argument("--baselines-path", default=None, help="Override route baseline seed JSON path")

    subparsers = parser.add_subparsers(dest="command", required=True)

    subparsers.add_parser("demo", help="Run healthy cross-strait Ro-Ro feature pipeline demo")
    subparsers.add_parser("degraded", help="Run tide outage & dirty stream degraded pipeline demo")

    feat_p = subparsers.add_parser("featurize", help="Featurize Ro-Ro vehicle stream JSON payload")
    feat_p.add_argument("--input", required=True, help="Path to JSON input payload")
    feat_p.add_argument("--request-id", default="CLI-FEAT-001", help="Dispatch request identifier")
    feat_p.add_argument("--route-code", default=None, help="Override route code")
    feat_p.add_argument("--decision-ts", default=None, help="Override causal decision timestamp")
    feat_p.add_argument("--export-audit", default=None, help="Optional path for atomic audit JSON export")

    contract_p = subparsers.add_parser("contract", help="Inspect, upgrade, or rollback schema/binning contract")
    contract_p.add_argument(
        "--action",
        choices=["status", "history", "upgrade", "rollback"],
        default="status",
        help="Contract operation to perform",
    )
    contract_p.add_argument("--expected-version", type=int, default=None, help="Expected current contract version")
    contract_p.add_argument("--target-version", type=int, default=None, help="Target version for rollback")
    contract_p.add_argument("--version-tag", default=None, help="New version tag on upgrade")
    contract_p.add_argument("--draft-unit", choices=["m", "ft"], default=None, help="Draft unit override")
    contract_p.add_argument("--max-draft-m", type=float, default=None, help="Max draft limit in meters")
    contract_p.add_argument("--temperature", type=float, default=None, help="Calibration temperature")
    contract_p.add_argument("--note", default="cli_mutation", help="Audit change note")

    probe_p = subparsers.add_parser("probe", help="Run offline PSI/KS drift & calibration probe")
    probe_p.add_argument("--input", default=None, help="Path to drift/calibration eval JSON")
    probe_p.add_argument("--psi-bins", type=int, default=5, help="Number of quantile bins for PSI")

    ledger_p = subparsers.add_parser(
        "stow-ledger",
        help="Demo wait-window, idempotent frame release, buoy tombstones and replay protection",
    )
    ledger_p.add_argument(
        "--input",
        default=None,
        help="Path to stow frame ledger scenario JSON (defaults to sample_data)",
    )

    return parser


def _handle_featurize(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    doc = _load_json_file(args.input)
    route_code = args.route_code or str(doc.get("route_code", "HAIKOU_XUWEI"))
    decision_ts = args.decision_ts or doc.get("decision_ts", "2026-06-15T09:00:00+08:00")
    raw_vehicles = doc.get("rows", doc.get("vehicles", []))
    observations = doc.get("observations", [])
    telemetry_hist = doc.get("telemetry_history", [])
    res = pipeline.featurize_dispatch(
        request_id=args.request_id,
        route_code=route_code,
        decision_ts=decision_ts,
        raw_vehicles=raw_vehicles,
        gauge_observations=observations,
        telemetry_history=telemetry_hist,
    )
    if args.export_audit:
        receipt = pipeline.feat_audit.export_atomic_json(args.export_audit)
        res["audit_export"] = receipt.to_dict()
    return res


def _handle_contract(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    vault = pipeline.contract_vault
    if args.action == "status":
        snap = vault.current_snapshot()
        return {
            "action": "status",
            "active_version": snap.version,
            "version_tag": snap.version_tag,
            "config_hash": snap.config_hash,
            "storage": vault.storage_status(),
            "payload": snap.payload,
        }
    if args.action == "history":
        hist = vault.history()
        return {
            "action": "history",
            "active_version": hist.active_version,
            "version_tag": hist.version_tag,
            "config_hash": hist.config_hash,
            "degraded_storage": hist.degraded_storage,
            "fallback_reason": hist.fallback_reason,
            "revisions": hist.revisions,
        }
    if args.expected_version is None:
        raise ValueError("--expected-version is required for upgrade and rollback")
    if args.action == "upgrade":
        spec = ContractUpgradeSpec(
            expected_version=args.expected_version,
            version_tag=args.version_tag,
            draft_unit=args.draft_unit,
            max_draft_m=args.max_draft_m,
            temperature=args.temperature,
            change_note=args.note,
        )
        return vault.upgrade_contract(spec).to_dict()
    if args.target_version is None:
        raise ValueError("--target-version is required for rollback")
    return vault.rollback_contract(
        expected_version=args.expected_version,
        target_version=args.target_version,
        change_note=args.note,
    ).to_dict()


def _handle_probe(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    input_path = args.input or str(_project_root() / "sample_data" / "drift_calibration_eval.json")
    doc = _load_json_file(input_path)
    pipeline.drift_probe.psi_bins = max(2, int(args.psi_bins))
    report = pipeline.drift_probe.run_probe(
        baseline_features=doc.get("baseline_features", {}),
        current_features=doc.get("current_features", {}),
        eval_records=doc.get("eval_records", []),
    )
    return report.to_dict()


def _handle_stow_ledger(pipeline: FerryBerthFeaturePipeline, args: argparse.Namespace) -> dict[str, Any]:
    input_path = args.input or str(_project_root() / "sample_data" / "stow_frame_ledger_scenario.json")
    doc = _load_json_file(input_path)
    orders_out: list[dict[str, Any]] = []
    replay_results: list[dict[str, Any]] = []
    for order in doc.get("orders", []):
        # Revocations declared on the order are applied before its frame is built.
        for reading_id in order.get("revoked_reading_ids", []):
            pipeline.revoke_buoy_reading(
                reading_id=reading_id,
                revoked_ts=order["stow_decision_ts"],
                reason="scenario_withdrawal",
            )
        # Replays declared on the order are attempted while it is still waiting,
        # so tombstone protection is exercised directly on the ingestion path.
        # Open the order first so replay attempts target a real waiting order.
        from ferry_berth_feats.stow_frame_ledger.contracts import StowFrameRequest

        request = StowFrameRequest.from_dict(
            {
                "order_id": str(order["order_id"]),
                "route_code": str(doc.get("route_code", order.get("route_code", "HAIKOU_XUWEI"))),
                "stow_decision_ts": order["stow_decision_ts"],
                "boarding_ts": order["boarding_ts"],
                "now_ts": order["stow_decision_ts"],
                "frame_payload": dict(order.get("frame_payload", {})),
            }
        )
        pipeline.frame_ledger.open_order(request)
        for replay in order.get("replay_readings", []):
            replay_results.append(
                pipeline.ingest_buoy_reading(str(order["order_id"]), replay)
            )
        release = pipeline.release_stow_frame(
            order_id=str(order["order_id"]),
            route_code=str(doc.get("route_code", order.get("route_code", "HAIKOU_XUWEI"))),
            stow_decision_ts=order["stow_decision_ts"],
            boarding_ts=order["boarding_ts"],
            frame_payload=dict(order.get("frame_payload", {})),
            late_readings=list(order.get("late_readings", [])),
        )
        # Idempotent retry proves the frozen frame is returned unchanged.
        retry = pipeline.release_stow_frame(
            order_id=str(order["order_id"]),
            route_code=str(doc.get("route_code", order.get("route_code", "HAIKOU_XUWEI"))),
            stow_decision_ts=order["stow_decision_ts"],
            boarding_ts=order["boarding_ts"],
            frame_payload=dict(order.get("frame_payload", {})),
            late_readings=list(order.get("late_readings", [])),
        )
        assert retry["frame_digest"] == release["frame_digest"], "frame digest changed on retry"
        orders_out.append(release)
    return {
        "scenario": doc.get("scenario", "stow_frame_ledger"),
        "orders": orders_out,
        "replay_results": replay_results,
        "ledger_stats": pipeline.frame_ledger.ledger_stats(),
    }


def execute_cli(argv: Sequence[str] | None = None) -> tuple[int, dict[str, Any]]:
    """Execute CLI command and return (exit_code, json_payload)."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    pipeline = FerryBerthFeaturePipeline(
        db_path=args.db_path,
        config_path=args.config_path,
        baselines_path=args.baselines_path,
    )
    try:
        if args.command == "demo":
            return 0, pipeline.run_demo_scenario()
        if args.command == "degraded":
            return 0, pipeline.run_degraded_scenario()
        if args.command == "featurize":
            return 0, _handle_featurize(pipeline, args)
        if args.command == "contract":
            return 0, _handle_contract(pipeline, args)
        if args.command == "probe":
            return 0, _handle_probe(pipeline, args)
        if args.command == "stow-ledger":
            return 0, _handle_stow_ledger(pipeline, args)
        return 2, {"error_code": "UNKNOWN_COMMAND", "detail": str(args.command)}
    except ContractConflictError as exc:
        return 1, {
            "error_code": "STALE_CONTRACT_VERSION",
            "expected_version": exc.expected_version,
            "actual_version": exc.actual_version,
            "detail": str(exc),
        }
    except (FileNotFoundError, ValueError) as exc:
        return 1, {"error_code": "INVALID_INPUT", "detail": str(exc)}


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint printing structured JSON output."""
    code, payload = execute_cli(argv)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return code


if __name__ == "__main__":
    sys.exit(main())
