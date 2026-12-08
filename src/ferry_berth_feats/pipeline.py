"""End-to-end orchestration pipeline wiring all eight Ro-Ro berth feature subsystems."""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from ferry_berth_feats.draft_schema_bridge.service import DraftSchemaBridgeService
from ferry_berth_feats.ferry_contract_vault.contracts import ContractUpgradeSpec
from ferry_berth_feats.ferry_contract_vault.service import FerryContractVaultService
from ferry_berth_feats.ferry_drift_probe.service import FerryDriftProbeService
from ferry_berth_feats.gauge_outage_mux.service import GaugeOutageMuxService
from ferry_berth_feats.roro_feat_audit.service import RoroFeatAuditService
from ferry_berth_feats.roro_stream_guard.service import RoroStreamGuardService
from ferry_berth_feats.stow_batch_packer.contracts import StowPackRequest
from ferry_berth_feats.stow_batch_packer.service import StowBatchPackerService
from ferry_berth_feats.stow_frame_ledger.service import StowFrameLedgerService
from ferry_berth_feats.tide_welford_stat.service import TideWelfordStatService


def _project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _default_config_path() -> Path:
    env_path = os.environ.get("FERRY_CONFIG_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "ferry_contract.json"


def _default_baselines_path() -> Path:
    env_path = os.environ.get("FERRY_BASELINES_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "configs" / "berth_baselines_seed.json"


def _default_db_path() -> Path:
    env_path = os.environ.get("FERRY_DB_PATH")
    if env_path:
        return Path(env_path)
    return _project_root() / "runtime" / "ferry_contracts.sqlite"


class FerryBerthFeaturePipeline:
    """Coordinates contract versioning, causal cutoff, bridging, muxing, packing, and audit."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        config_path: str | Path | None = None,
        baselines_path: str | Path | None = None,
    ) -> None:
        cfg_file = Path(config_path) if config_path else _default_config_path()
        base_file = Path(baselines_path) if baselines_path else _default_baselines_path()
        db_target = Path(db_path) if db_path else _default_db_path()

        baselines_seed = json.loads(base_file.read_text(encoding="utf-8")) if base_file.is_file() else {"routes": {}}
        self.baselines_seed = baselines_seed

        self.stream_guard = RoroStreamGuardService()
        self.schema_bridge = DraftSchemaBridgeService()
        self.tide_welford = TideWelfordStatService()
        self.gauge_mux = GaugeOutageMuxService.from_seed_dict(baselines_seed)
        self.batch_packer = StowBatchPackerService()
        self.feat_audit = RoroFeatAuditService()
        self.drift_probe = FerryDriftProbeService()
        self.frame_ledger = StowFrameLedgerService(mux_service=self.gauge_mux)

        seed_cfg: dict[str, Any] | Path | None = cfg_file if cfg_file.is_file() else None
        self.contract_vault = FerryContractVaultService(
            db_path=db_target,
            seed_config=seed_cfg,
            bridge_service=self.schema_bridge,
            mux_service=self.gauge_mux,
            audit_service=self.feat_audit,
        )

    def featurize_dispatch(
        self,
        request_id: str,
        route_code: str,
        decision_ts: float | str,
        raw_vehicles: list[dict[str, Any]],
        gauge_observations: list[dict[str, Any]],
        telemetry_history: list[dict[str, Any]] | None = None,
        use_cache: bool = True,
    ) -> dict[str, Any]:
        """Execute full causal feature pipeline for a berth dispatch request."""
        stream_res = self.stream_guard.filter_stream(
            raw_rows=raw_vehicles,
            decision_ts=decision_ts,
            route_code=route_code,
        )
        welford_report = self.tide_welford.fit_and_standardize(telemetry_history or [])
        mux_decision = self.gauge_mux.resolve_hydrology(
            route_code=route_code,
            observations=gauge_observations,
            use_cache=use_cache,
        )

        baseline = self.gauge_mux.baselines.get(route_code)
        chart_depth = baseline.chart_depth_m if baseline else 7.8
        apron_elev = baseline.apron_elev_m if baseline else 4.2

        bridged_vehicles = [
            self.schema_bridge.bridge_record(
                payload=rec.payload,
                tide_height_m=mux_decision.resolved_tide_m,
                chart_depth_m=chart_depth,
                berth_apron_elev_m=apron_elev,
                use_cache=use_cache,
            )
            for rec in stream_res.accepted_records
        ]

        pack_req = StowPackRequest(
            request_id=request_id,
            route_code=route_code,
            vehicles=bridged_vehicles,
            mux_decision=mux_decision,
        )
        packed = self.batch_packer.pack_batch([pack_req])
        frame = packed.frames[0]

        combined_reasons = sorted(set(stream_res.reason_codes + mux_decision.reason_codes + welford_report.warning_codes))
        audit_entry = self.feat_audit.record_frame(
            frame=frame,
            stream_result=stream_res,
            reason_codes=combined_reasons,
        )
        chain_check = self.feat_audit.verify_chain()
        snap = self.contract_vault.current_snapshot()

        return {
            "request_id": request_id,
            "route_code": route_code,
            "contract_version": snap.version,
            "version_tag": snap.version_tag,
            "config_hash": snap.config_hash,
            "degraded_storage": self.contract_vault.store.degraded_storage,
            "fallback_reason": self.contract_vault.store.fallback_reason,
            "causal_guard": {
                "accepted_count": len(stream_res.accepted_records),
                "pruned_future_count": stream_res.pruned_future_count,
                "dropped_stale_count": stream_res.dropped_stale_count,
                "dropped_invalid_count": stream_res.dropped_invalid_count,
                "stripped_leak_fields": stream_res.stripped_leak_fields,
                "causal_digest": stream_res.causal_digest,
            },
            "tide_welford": {
                "row_count": welford_report.row_count,
                "zero_variance_channels": welford_report.zero_variance_channels,
                "channel_stats": welford_report.channel_stats,
            },
            "gauge_mux": mux_decision.to_dict(),
            "bridged_vehicles": [v.to_dict() for v in bridged_vehicles],
            "packed_frame": frame.to_dict(),
            "reason_codes": combined_reasons,
            "audit_entry": audit_entry.to_dict(),
            "audit_chain_valid": chain_check.valid,
        }

    def upgrade_and_invalidate(self, spec: ContractUpgradeSpec) -> dict[str, Any]:
        """Upgrade contract via vault and return mutation receipt."""
        return self.contract_vault.upgrade_contract(spec).to_dict()

    def release_stow_frame(
        self,
        order_id: str,
        route_code: str,
        stow_decision_ts: float | str,
        boarding_ts: float | str,
        frame_payload: dict[str, Any],
        now_ts: float | str | None = None,
        late_readings: list[dict[str, Any]] | None = None,
        extra_observations: list[dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Open an order, fold eligible late buoy reports, and publish one frozen frame.

        Retries with the same ``order_id`` always return the originally published frame.
        """
        from ferry_berth_feats.stow_frame_ledger.contracts import (
            BuoyReading,
            StowFrameRequest,
        )

        request = StowFrameRequest.from_dict(
            {
                "order_id": order_id,
                "route_code": route_code,
                "stow_decision_ts": stow_decision_ts,
                "boarding_ts": boarding_ts,
                "now_ts": now_ts if now_ts is not None else stow_decision_ts,
                "frame_payload": frame_payload,
            }
        )
        if order_id not in self.frame_ledger._orders:  # noqa: SLF001 - orchestration boundary
            self.frame_ledger.open_order(request)
        # Idempotent ingestion: duplicate/stale readings are rejected by the registry,
        # and published orders short-circuit inside the ledger, so retries stay safe.
        for raw_reading in late_readings or []:
            self.frame_ledger.ingest_late_report(order_id, BuoyReading.from_dict(raw_reading))
        release = self.frame_ledger.publish_frame(request, extra_observations=extra_observations)
        return release.to_dict()

    def ingest_buoy_reading(self, order_id: str, reading: dict[str, Any]) -> dict[str, Any]:
        """Attempt to fold one late buoy back-fill report into a waiting order."""
        from ferry_berth_feats.stow_frame_ledger.contracts import BuoyReading

        return self.frame_ledger.ingest_late_report(order_id, BuoyReading.from_dict(reading)).to_dict()

    def revoke_buoy_reading(
        self,
        reading_id: str,
        revoked_ts: float | str,
        seq_no: int | None = None,
        reason: str = "operator_withdrawal",
    ) -> dict[str, Any]:
        """Write a buoy-reading tombstone that survives any later out-of-order replay."""
        from ferry_berth_feats.roro_stream_guard.contracts import parse_utc_epoch

        return self.frame_ledger.revoke_reading(
            reading_id=reading_id,
            revoked_ts=parse_utc_epoch(revoked_ts),
            seq_no=seq_no,
            reason=reason,
        ).to_dict()

    def get_stow_frame(self, order_id: str) -> dict[str, Any] | None:
        """Fetch the frozen, replayable frame for an order (``None`` if unpublished)."""
        release = self.frame_ledger.get_release(order_id)
        return None if release is None else release.to_dict()

    def run_demo_scenario(self) -> dict[str, Any]:
        """Run deterministic healthy cross-strait Ro-Ro feature pipeline demonstration."""
        sample_vehicles = [
            {
                "vehicle_id": "QIONG-A88101",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T08:15:00+08:00",
                "schema_gen": "v1",
                "draft_ft": 15.2,
                "gross_weight_kg": 28400,
                "axle_count": 3,
                "apron_delta_cm": 54,
                "historical_delay_prior_min": 4.2,
            },
            {
                "vehicle_id": "YUE-G10294",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T08:25:00+08:00",
                "schema_gen": "v2",
                "draft_m": 4.72,
                "axle_load_kg": 11200,
                "ramp_grade_pct": 4.8,
                "historical_delay_prior_min": 3.5,
            },
            {
                "vehicle_id": "QIONG-B55312",
                "route_code": "HAIKOU_XUWEI",
                "berth_id": "XK-B02",
                "event_ts": "2026-06-15T00:30:00Z",
                "schema_gen": "v3",
                "vessel_draft_m": 4.85,
                "axle_load_ton": 12.1,
                "ramp_slope_deg": 3.9,
                "historical_delay_prior_min": 2.8,
            },
        ]
        observations = [
            {
                "station_id": "TG-HKX-01",
                "status": "ONLINE",
                "age_minutes": 3.0,
                "tide_height_m": 1.74,
                "swell_height_m": 0.58,
                "wind_cross_mps": 4.5,
                "berth_surge_cm": 5.2,
            }
        ]
        telemetry_hist = [
            {"sample_id": "H1", "tide_height_m": 100001.65, "swell_height_m": 0.55, "wind_cross_mps": 4.0, "berth_surge_cm": 5.0},
            {"sample_id": "H2", "tide_height_m": 100001.72, "swell_height_m": 0.61, "wind_cross_mps": 4.2, "berth_surge_cm": 5.4},
            {"sample_id": "H3", "tide_height_m": 100001.78, "swell_height_m": 0.58, "wind_cross_mps": 4.5, "berth_surge_cm": 5.2},
        ]
        return self.featurize_dispatch(
            request_id="DEMO-HKX-001",
            route_code="HAIKOU_XUWEI",
            decision_ts="2026-06-15T09:00:00+08:00",
            raw_vehicles=sample_vehicles,
            gauge_observations=observations,
            telemetry_history=telemetry_hist,
        )

    def run_degraded_scenario(self) -> dict[str, Any]:
        """Run degraded outage & dirty stream scenario using sample_data assets."""
        sample_dir = _project_root() / "sample_data"
        manifest_path = sample_dir / "dirty_roro_manifest_stream.json"
        outage_path = sample_dir / "outage_tide_telemetry.json"
        if manifest_path.is_file():
            manifest_doc = json.loads(manifest_path.read_text(encoding="utf-8"))
            raw_vehicles = manifest_doc.get("rows", [])
            decision_ts = manifest_doc.get("decision_ts", "2026-06-15T09:00:00+08:00")
            route_code = manifest_doc.get("route_code", "HAIKOU_XUWEI")
        else:
            raw_vehicles = []
            decision_ts = "2026-06-15T09:00:00+08:00"
            route_code = "HAIKOU_XUWEI"

        if outage_path.is_file():
            outage_doc = json.loads(outage_path.read_text(encoding="utf-8"))
            observations = outage_doc.get("observations", [])
            telemetry_hist = outage_doc.get("telemetry_history", [])
        else:
            observations = []
            telemetry_hist = []

        return self.featurize_dispatch(
            request_id="DEGRADED-HKX-001",
            route_code=route_code,
            decision_ts=decision_ts,
            raw_vehicles=raw_vehicles,
            gauge_observations=observations,
            telemetry_history=telemetry_hist,
        )
