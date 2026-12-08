"""Optimistic WAL contract vault coordinating upgrades, rollbacks, and downstream cache invalidation."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from ferry_berth_feats.contract_wal_db import (
    ContractConflictError,
    ContractSnapshot,
    FerryContractWalStore,
)
from ferry_berth_feats.draft_schema_bridge.contracts import SchemaBridgeConfig
from ferry_berth_feats.draft_schema_bridge.service import DraftSchemaBridgeService
from ferry_berth_feats.gauge_outage_mux.contracts import GaugeMuxConfig
from ferry_berth_feats.gauge_outage_mux.service import GaugeOutageMuxService
from ferry_berth_feats.roro_feat_audit.service import RoroFeatAuditService

from .contracts import (
    ContractHistoryView,
    ContractMutationReport,
    ContractUpgradeSpec,
)

DEFAULT_CONTRACT_SEED: dict[str, Any] = {
    "contract_version": 3,
    "version_tag": "v3.2-strait-spring",
    "draft_unit": "m",
    "max_draft_m": 6.8,
    "min_under_keel_clearance_m": 0.95,
    "axle_load_limit_ton": 18.5,
    "ramp_angle_limit_deg": 7.5,
    "binning_edges": {
        "draft_utilization": [0.4, 0.6, 0.75, 0.88, 0.95],
        "tide_height_m": [-0.5, 0.5, 1.5, 2.5, 3.5],
        "axle_ratio": [0.3, 0.55, 0.75, 0.9, 1.0],
    },
    "derived_feature_graph": {
        "ukc_margin_m": ["tide_height_m", "vessel_draft_m"],
        "ramp_slope_deg": ["tide_height_m", "berth_apron_elev_m"],
        "effective_clearance_ratio": ["ukc_margin_m", "vessel_draft_m"],
        "stow_stress_index": ["axle_load_ratio", "ramp_slope_deg", "effective_clearance_ratio"],
    },
    "temperature": 1.35,
    "ood_energy_threshold": 6.5,
    "active_route_codes": ["HAIKOU_XUWEI", "XINHAIGANG_HAIAN", "YANTAI_DALIAN", "PINGTAN_NORTH"],
}


class FerryContractVaultService:
    """Manages versioned schema/binning contracts in SQLite WAL and invalidates downstream caches."""

    def __init__(
        self,
        db_path: str | Path,
        seed_config: dict[str, Any] | Path | None = None,
        bridge_service: DraftSchemaBridgeService | None = None,
        mux_service: GaugeOutageMuxService | None = None,
        audit_service: RoroFeatAuditService | None = None,
    ) -> None:
        self.store = FerryContractWalStore(db_path)
        self.bridge_service = bridge_service
        self.mux_service = mux_service
        self.audit_service = audit_service

        if isinstance(seed_config, Path):
            seed_payload = json.loads(seed_config.read_text(encoding="utf-8"))
        elif isinstance(seed_config, dict):
            seed_payload = dict(seed_config)
        else:
            seed_payload = dict(DEFAULT_CONTRACT_SEED)

        snap = self.store.seed_if_empty(seed_payload)
        self._sync_downstream_configs(snap, invalidate=False)

    def attach_subscribers(
        self,
        bridge_service: DraftSchemaBridgeService | None = None,
        mux_service: GaugeOutageMuxService | None = None,
        audit_service: RoroFeatAuditService | None = None,
    ) -> None:
        """Attach downstream cache-holding services and synchronize current config_hash."""
        if bridge_service is not None:
            self.bridge_service = bridge_service
        if mux_service is not None:
            self.mux_service = mux_service
        if audit_service is not None:
            self.audit_service = audit_service
        self._sync_downstream_configs(self.store.get_active(), invalidate=False)

    def _build_bridge_config(self, snap: ContractSnapshot) -> SchemaBridgeConfig:
        p = snap.payload
        return SchemaBridgeConfig(
            contract_version=snap.version,
            config_hash=snap.config_hash,
            max_draft_m=float(p.get("max_draft_m", 6.8)),
            min_under_keel_clearance_m=float(p.get("min_under_keel_clearance_m", 0.95)),
            axle_load_limit_ton=float(p.get("axle_load_limit_ton", 18.5)),
            ramp_angle_limit_deg=float(p.get("ramp_angle_limit_deg", 7.5)),
            binning_edges={
                str(k): [float(x) for x in v]
                for k, v in p.get("binning_edges", DEFAULT_CONTRACT_SEED["binning_edges"]).items()
            },
            derived_feature_graph={
                str(k): [str(x) for x in v]
                for k, v in p.get("derived_feature_graph", DEFAULT_CONTRACT_SEED["derived_feature_graph"]).items()
            },
        )

    def _build_mux_config(self, snap: ContractSnapshot) -> GaugeMuxConfig:
        p = snap.payload
        return GaugeMuxConfig(
            contract_version=snap.version,
            config_hash=snap.config_hash,
            temperature=float(p.get("temperature", 1.35)),
            ood_energy_threshold=float(p.get("ood_energy_threshold", 6.5)),
        )

    def _sync_downstream_configs(
        self,
        snap: ContractSnapshot,
        invalidate: bool,
    ) -> tuple[list[str], dict[str, int]]:
        invalidated: list[str] = []
        cleared_counts: dict[str, int] = {}

        if self.bridge_service is not None:
            new_bridge_cfg = self._build_bridge_config(snap)
            if invalidate:
                cleared_counts["draft_schema_bridge"] = self.bridge_service.invalidate_cache(snap.config_hash)
                self.bridge_service.config = new_bridge_cfg
            else:
                self.bridge_service.update_config(new_bridge_cfg)
            invalidated.append("draft_schema_bridge")

        if self.mux_service is not None:
            new_mux_cfg = self._build_mux_config(snap)
            if invalidate:
                cleared_counts["gauge_outage_mux"] = self.mux_service.invalidate_cache(snap.config_hash)
                self.mux_service.config = new_mux_cfg
            else:
                self.mux_service.update_config(new_mux_cfg)
            invalidated.append("gauge_outage_mux")

        if self.audit_service is not None:
            cleared = self.audit_service.bind_contract(snap.version, snap.config_hash)
            if invalidate:
                cleared_counts["roro_feat_audit"] = cleared
            invalidated.append("roro_feat_audit")

        return invalidated, cleared_counts

    def current_snapshot(self) -> ContractSnapshot:
        """Return currently active contract snapshot."""
        return self.store.get_active()

    def history(self) -> ContractHistoryView:
        """Return active metadata and revision list."""
        active = self.store.get_active()
        revs = self.store.list_revisions()
        return ContractHistoryView(
            active_version=active.version,
            version_tag=active.version_tag,
            config_hash=active.config_hash,
            degraded_storage=self.store.degraded_storage,
            fallback_reason=self.store.fallback_reason,
            active_path=str(self.store.active_path),
            revisions=[
                {
                    "version": r.version,
                    "version_tag": r.version_tag,
                    "config_hash": r.config_hash,
                    "created_at_utc": r.created_at_utc,
                    "change_note": r.change_note,
                    "is_rollback": r.is_rollback,
                }
                for r in revs
            ],
        )

    def upgrade_contract(self, spec: ContractUpgradeSpec) -> ContractMutationReport:
        """Upgrade active schema/binning contract under WAL optimistic lock and purge downstream caches."""
        current = self.store.get_active()
        next_payload = dict(current.payload)

        if spec.draft_unit is not None:
            if spec.draft_unit not in {"m", "ft"}:
                raise ValueError(f"Unsupported draft_unit: {spec.draft_unit}")
            next_payload["draft_unit"] = spec.draft_unit
        if spec.max_draft_m is not None:
            if spec.max_draft_m <= 0:
                raise ValueError("max_draft_m must be positive")
            next_payload["max_draft_m"] = float(spec.max_draft_m)
        if spec.min_under_keel_clearance_m is not None:
            if spec.min_under_keel_clearance_m < 0:
                raise ValueError("min_under_keel_clearance_m must be non-negative")
            next_payload["min_under_keel_clearance_m"] = float(spec.min_under_keel_clearance_m)
        if spec.axle_load_limit_ton is not None:
            if spec.axle_load_limit_ton <= 0:
                raise ValueError("axle_load_limit_ton must be positive")
            next_payload["axle_load_limit_ton"] = float(spec.axle_load_limit_ton)
        if spec.ramp_angle_limit_deg is not None:
            if spec.ramp_angle_limit_deg <= 0:
                raise ValueError("ramp_angle_limit_deg must be positive")
            next_payload["ramp_angle_limit_deg"] = float(spec.ramp_angle_limit_deg)
        if spec.temperature is not None:
            if spec.temperature <= 0:
                raise ValueError("temperature must be positive")
            next_payload["temperature"] = float(spec.temperature)
        if spec.ood_energy_threshold is not None:
            next_payload["ood_energy_threshold"] = float(spec.ood_energy_threshold)
        if spec.binning_edges is not None:
            next_payload["binning_edges"] = {str(k): [float(x) for x in v] for k, v in spec.binning_edges.items()}
        if spec.derived_feature_graph is not None:
            # Validate DAG cycle safety before committing contract upgrade
            probe_bridge = DraftSchemaBridgeService(
                SchemaBridgeConfig(derived_feature_graph=spec.derived_feature_graph)
            )
            probe_bridge.validate_and_toposort_graph(spec.derived_feature_graph)
            next_payload["derived_feature_graph"] = spec.derived_feature_graph

        new_snap = self.store.upgrade_with_lock(
            expected_version=spec.expected_version,
            new_payload=next_payload,
            version_tag=spec.version_tag,
            change_note=spec.change_note,
        )
        invalidated, cleared = self._sync_downstream_configs(new_snap, invalidate=True)
        return ContractMutationReport(
            action="upgrade",
            previous_version=current.version,
            active_version=new_snap.version,
            version_tag=new_snap.version_tag,
            config_hash=new_snap.config_hash,
            invalidated_modules=invalidated,
            cleared_cache_entries=cleared,
            degraded_storage=self.store.degraded_storage,
            fallback_reason=self.store.fallback_reason,
            payload=new_snap.payload,
        )

    def rollback_contract(
        self,
        expected_version: int,
        target_version: int,
        change_note: str = "operator_rollback",
    ) -> ContractMutationReport:
        """Rollback contract payload to target_version under WAL optimistic lock and purge downstream caches."""
        current = self.store.get_active()
        new_snap = self.store.rollback_with_lock(
            expected_version=expected_version,
            target_version=target_version,
            change_note=change_note,
        )
        invalidated, cleared = self._sync_downstream_configs(new_snap, invalidate=True)
        return ContractMutationReport(
            action="rollback",
            previous_version=current.version,
            active_version=new_snap.version,
            version_tag=new_snap.version_tag,
            config_hash=new_snap.config_hash,
            invalidated_modules=invalidated,
            cleared_cache_entries=cleared,
            degraded_storage=self.store.degraded_storage,
            fallback_reason=self.store.fallback_reason,
            payload=new_snap.payload,
        )

    def storage_status(self) -> dict[str, Any]:
        """Expose underlying WAL storage diagnostics."""
        return self.store.storage_diagnostics()
