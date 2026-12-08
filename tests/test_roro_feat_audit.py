"""Unit tests for roro_feat_audit SHA-256 hash chain, cache invalidation, and atomic JSON export."""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from ferry_berth_feats.roro_feat_audit import GENESIS_AUDIT_HASH, RoroFeatAuditService
from ferry_berth_feats.stow_batch_packer.contracts import PackedBerthFrame


def _sample_frame(req_id: str, digest: str, cfg_hash: str = "cfg-1") -> PackedBerthFrame:
    return PackedBerthFrame(
        request_id=req_id,
        route_code="HAIKOU_XUWEI",
        valid_count=1,
        padded_length=1,
        valid_mask=[1],
        standardized_slots=[[0.1] * 10],
        slot_risk_scores=[0.22],
        berth_mean_vector=[0.1] * 10,
        berth_max_stress=0.42,
        berth_stow_score=0.75,
        selected_tier="LIVE_SENSOR",
        ood_rejected=False,
        contract_version=3,
        config_hash=cfg_hash,
        frame_digest=digest,
    )


class TestRoroFeatAudit(unittest.TestCase):
    def test_hash_chain_links_and_verifies_sequentially(self) -> None:
        audit = RoroFeatAuditService(contract_version=3, config_hash="cfg-1")
        e1 = audit.record_frame(_sample_frame("REQ-1", "dig-1"), recorded_at_utc="2026-06-15T01:00:00Z")
        e2 = audit.record_frame(_sample_frame("REQ-2", "dig-2"), recorded_at_utc="2026-06-15T01:05:00Z")
        self.assertEqual(e1.prev_hash, GENESIS_AUDIT_HASH)
        self.assertEqual(e2.prev_hash, e1.entry_hash)
        ver = audit.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.total_entries, 2)
        self.assertEqual(ver.head_hash, e2.entry_hash)

    def test_tampering_entry_breaks_chain_verification(self) -> None:
        audit = RoroFeatAuditService()
        audit.record_frame(_sample_frame("REQ-1", "dig-1"))
        audit.record_frame(_sample_frame("REQ-2", "dig-2"))
        audit.tamper_entry_for_test(0, "forged-digest")
        ver = audit.verify_chain()
        self.assertFalse(ver.valid)
        self.assertEqual(ver.broken_seq_no, 1)
        self.assertIn("mismatch", ver.failure_reason or "")

    def test_atomic_fsync_replace_export_roundtrip(self) -> None:
        audit = RoroFeatAuditService(contract_version=3, config_hash="cfg-exp")
        audit.record_frame(_sample_frame("REQ-1", "dig-1", cfg_hash="cfg-exp"))
        audit.record_frame(_sample_frame("REQ-2", "dig-2", cfg_hash="cfg-exp"))

        with tempfile.TemporaryDirectory() as tmp:
            export_path = Path(tmp) / "exports" / "audit_out.json"
            receipt = audit.export_atomic_json(export_path)
            self.assertTrue(export_path.is_file())
            self.assertEqual(receipt.entry_count, 2)
            self.assertTrue(receipt.chain_valid)
            loaded = json.loads(export_path.read_text(encoding="utf-8"))
            self.assertEqual(loaded["head_hash"], receipt.head_hash)
            self.assertEqual(len(loaded["entries"]), 2)
            # Ensure no leftover .tmp files remain after os.replace
            leftovers = list(export_path.parent.glob("*.tmp"))
            self.assertEqual(leftovers, [])

    def test_unwritable_export_path_falls_back_cleanly(self) -> None:
        audit = RoroFeatAuditService()
        audit.record_frame(_sample_frame("REQ-1", "dig-1"))
        with tempfile.TemporaryDirectory() as tmp:
            blocker = Path(tmp) / "export_blocker"
            blocker.write_text("file", encoding="utf-8")
            receipt = audit.export_atomic_json(blocker / "nested_audit.json")
            self.assertTrue(Path(receipt.export_path).is_file())
            self.assertTrue(any("UNWRITABLE_EXPORT_FALLBACK" in w for w in receipt.warnings))

    def test_summary_cache_hit_and_contract_invalidation(self) -> None:
        audit = RoroFeatAuditService(contract_version=3, config_hash="cfg-1")
        audit.record_frame(_sample_frame("REQ-1", "dig-1"))
        s1 = audit.summarize_provenance()
        s2 = audit.summarize_provenance()
        self.assertFalse(s1["cache_hit"])
        self.assertTrue(s2["cache_hit"])

        audit.bind_contract(4, "cfg-2")
        s3 = audit.summarize_provenance()
        self.assertFalse(s3["cache_hit"])
        self.assertEqual(s3["config_hash"], "cfg-2")
        self.assertEqual(audit.cache_stats()["invalidations"], 1)

    def test_empty_chain_verifies_with_genesis_head(self) -> None:
        audit = RoroFeatAuditService()
        ver = audit.verify_chain()
        self.assertTrue(ver.valid)
        self.assertEqual(ver.total_entries, 0)
        self.assertEqual(ver.head_hash, GENESIS_AUDIT_HASH)


if __name__ == "__main__":
    unittest.main()
