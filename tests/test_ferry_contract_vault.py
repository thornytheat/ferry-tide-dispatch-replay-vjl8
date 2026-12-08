"""Unit tests for ferry_contract_vault WAL optimistic locking, rollback, and cache invalidation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from ferry_berth_feats.contract_wal_db import ContractConflictError, ContractStorageError
from ferry_berth_feats.draft_schema_bridge import DerivedGraphCycleError, DraftSchemaBridgeService
from ferry_berth_feats.ferry_contract_vault import ContractUpgradeSpec, FerryContractVaultService
from ferry_berth_feats.gauge_outage_mux import GaugeOutageMuxService
from ferry_berth_feats.roro_feat_audit import RoroFeatAuditService
from ferry_berth_feats.stow_batch_packer import StowBatchPackerService, StowPackRequest


class TestFerryContractVault(unittest.TestCase):
    def test_stale_version_rejected_and_unwritable_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_dir = Path(tmp)
            db_path = tmp_dir / "contracts.sqlite"
            vault = FerryContractVaultService(db_path=db_path)
            self.assertFalse(vault.store.degraded_storage)

            up = vault.upgrade_contract(ContractUpgradeSpec(expected_version=3, max_draft_m=7.1))
            self.assertEqual(up.active_version, 4)

            with self.assertRaises(ContractConflictError) as ctx:
                vault.upgrade_contract(ContractUpgradeSpec(expected_version=3, max_draft_m=7.4))
            self.assertEqual(ctx.exception.expected_version, 3)
            self.assertEqual(ctx.exception.actual_version, 4)

            # Unwritable path fallback via blocker regular file (no chmod needed)
            blocker = tmp_dir / "blocker_regular_file"
            blocker.write_text("occupied", encoding="utf-8")
            blocked_target = blocker / "nested.sqlite"
            degraded_vault = FerryContractVaultService(db_path=blocked_target)
            self.assertTrue(degraded_vault.store.degraded_storage)
            self.assertIn("UNWRITABLE_DB_FALLBACK", degraded_vault.store.fallback_reason or "")
            snap = degraded_vault.current_snapshot()
            self.assertEqual(snap.version, 3)

    def test_upgrade_rollback_invalidates_downstream_caches(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            bridge = DraftSchemaBridgeService()
            mux = GaugeOutageMuxService()
            audit = RoroFeatAuditService()
            vault = FerryContractVaultService(
                db_path=Path(tmp) / "vault.sqlite",
                bridge_service=bridge,
                mux_service=mux,
                audit_service=audit,
            )

            inv_bridge_0 = bridge.cache_stats()["invalidations"]
            inv_mux_0 = mux.cache_stats()["invalidations"]
            inv_audit_0 = audit.cache_stats()["invalidations"]

            # Populate caches on all 3 downstream modules
            veh_payload = {"vehicle_id": "V1", "vessel_draft_m": 4.9, "axle_load_ton": 12.0, "ramp_slope_deg": 4.0}
            obs = [{"station_id": "TG-HAI-01", "status": "ONLINE", "age_minutes": 1.0, "tide_height_m": 1.7, "swell_height_m": 0.6}]
            b1 = bridge.bridge_record(veh_payload)
            m1 = mux.resolve_hydrology("HAIKOU_XUWEI", obs)
            frame1 = StowBatchPackerService().pack_batch([StowPackRequest("R1", "HAIKOU_XUWEI", [b1], m1)]).frames[0]
            audit.record_frame(frame1)
            s1 = audit.summarize_provenance()

            self.assertTrue(bridge.bridge_record(veh_payload).cache_hit)
            self.assertTrue(mux.resolve_hydrology("HAIKOU_XUWEI", obs).cache_hit)
            self.assertTrue(audit.summarize_provenance()["cache_hit"])

            # Upgrade contract -> must update config_hash and purge all 3 caches
            up_rep = vault.upgrade_contract(
                ContractUpgradeSpec(expected_version=3, max_draft_m=6.1, temperature=1.8, version_tag="v4.0-typhoon")
            )
            self.assertEqual(up_rep.active_version, 4)
            self.assertNotEqual(up_rep.config_hash, b1.config_hash)
            self.assertEqual(
                set(up_rep.invalidated_modules),
                {"draft_schema_bridge", "gauge_outage_mux", "roro_feat_audit"},
            )
            self.assertEqual(bridge.cache_stats()["entries"], 0)
            self.assertEqual(mux.cache_stats()["entries"], 0)
            self.assertEqual(audit.cache_stats()["entries"], 0)

            b2 = bridge.bridge_record(veh_payload)
            m2 = mux.resolve_hydrology("HAIKOU_XUWEI", obs)
            s2 = audit.summarize_provenance()
            self.assertFalse(b2.cache_hit)
            self.assertFalse(m2.cache_hit)
            self.assertFalse(s2["cache_hit"])
            self.assertGreater(b2.draft_utilization, b1.draft_utilization)
            self.assertNotEqual(s2["config_hash"], s1["config_hash"])

            # Rollback back to v3 -> creates monotonic v5 and purges caches again
            rb_rep = vault.rollback_contract(expected_version=4, target_version=3)
            self.assertEqual(rb_rep.active_version, 5)
            self.assertEqual(bridge.cache_stats()["invalidations"], inv_bridge_0 + 2)
            self.assertEqual(mux.cache_stats()["invalidations"], inv_mux_0 + 2)
            self.assertEqual(audit.cache_stats()["invalidations"], inv_audit_0 + 2)
            b3 = bridge.bridge_record(veh_payload)
            self.assertAlmostEqual(b3.draft_utilization, b1.draft_utilization, places=6)

    def test_cyclic_derived_graph_upgrade_rejected_before_commit(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vault = FerryContractVaultService(db_path=Path(tmp) / "vault.sqlite")
            with self.assertRaises(DerivedGraphCycleError):
                vault.upgrade_contract(
                    ContractUpgradeSpec(
                        expected_version=3,
                        derived_feature_graph={"a": ["b"], "b": ["a"]},
                    )
                )
            self.assertEqual(vault.current_snapshot().version, 3)

    def test_invalid_contract_parameters_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vault = FerryContractVaultService(db_path=Path(tmp) / "vault.sqlite")
            with self.assertRaises(ValueError):
                vault.upgrade_contract(ContractUpgradeSpec(expected_version=3, draft_unit="yards"))
            with self.assertRaises(ValueError):
                vault.upgrade_contract(ContractUpgradeSpec(expected_version=3, max_draft_m=-1.0))

    def test_rollback_nonexistent_target_version_raises_storage_error(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vault = FerryContractVaultService(db_path=Path(tmp) / "vault.sqlite")
            with self.assertRaises(ContractStorageError):
                vault.rollback_contract(expected_version=3, target_version=99)

    def test_revision_history_records_upgrades_and_rollbacks(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            vault = FerryContractVaultService(db_path=Path(tmp) / "vault.sqlite")
            vault.upgrade_contract(ContractUpgradeSpec(expected_version=3, temperature=1.6))
            vault.rollback_contract(expected_version=4, target_version=3)
            hist = vault.history()
            self.assertEqual(hist.active_version, 5)
            self.assertEqual([r["version"] for r in hist.revisions], [3, 4, 5])
            self.assertTrue(hist.revisions[-1]["is_rollback"])


if __name__ == "__main__":
    unittest.main()
