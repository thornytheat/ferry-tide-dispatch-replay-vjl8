"""SHA-256 hash-chained provenance service with config_hash summary cache and atomic export."""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
import threading
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ferry_berth_feats.roro_stream_guard.contracts import CausalStreamResult
from ferry_berth_feats.stow_batch_packer.contracts import PackedBerthFrame

from .contracts import (
    GENESIS_AUDIT_HASH,
    AuditChainEntry,
    AuditChainVerification,
    AuditExportReceipt,
)


def _hash_entry_body(body: dict[str, Any]) -> str:
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _utc_now() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class RoroFeatAuditService:
    """Maintains tamper-evident SHA-256 hash-chained provenance ledger for Ro-Ro feature frames."""

    def __init__(self, contract_version: int = 3, config_hash: str = "default-hash") -> None:
        self._lock = threading.RLock()
        self.contract_version = contract_version
        self.config_hash = config_hash
        self._entries: list[AuditChainEntry] = []
        self._summary_cache: dict[tuple[int, str, int], dict[str, Any]] = {}
        self.cache_invalidations = 0
        self.last_invalidation_hash: str | None = None

    def bind_contract(self, contract_version: int, config_hash: str) -> int:
        """Bind active contract version/hash and purge summary cache if changed."""
        with self._lock:
            changed = contract_version != self.contract_version or config_hash != self.config_hash
            self.contract_version = contract_version
            self.config_hash = config_hash
            if changed:
                return self.invalidate_cache(config_hash)
            return 0

    def invalidate_cache(self, new_config_hash: str | None = None) -> int:
        """Clear cached provenance summaries when contract updates or rolls back."""
        with self._lock:
            cleared = len(self._summary_cache)
            self._summary_cache.clear()
            self.cache_invalidations += 1
            self.last_invalidation_hash = new_config_hash
            return cleared

    def cache_stats(self) -> dict[str, Any]:
        """Return summary cache metrics."""
        with self._lock:
            return {
                "entries": len(self._summary_cache),
                "invalidations": self.cache_invalidations,
                "last_invalidation_hash": self.last_invalidation_hash,
                "active_contract_version": self.contract_version,
                "active_config_hash": self.config_hash,
            }

    def record_frame(
        self,
        frame: PackedBerthFrame,
        stream_result: CausalStreamResult | None = None,
        reason_codes: list[str] | None = None,
        recorded_at_utc: str | None = None,
    ) -> AuditChainEntry:
        """Append a packed berth frame to the SHA-256 hash chain."""
        with self._lock:
            seq_no = len(self._entries) + 1
            prev_hash = self._entries[-1].entry_hash if self._entries else GENESIS_AUDIT_HASH
            causal_digest = stream_result.causal_digest if stream_result is not None else "direct-frame"
            merged_reasons: list[str] = []
            if stream_result is not None:
                merged_reasons.extend(stream_result.reason_codes)
            if reason_codes:
                merged_reasons.extend(reason_codes)
            unique_reasons = sorted(set(merged_reasons))
            ts = recorded_at_utc or _utc_now()

            body = {
                "seq_no": seq_no,
                "recorded_at_utc": ts,
                "request_id": frame.request_id,
                "route_code": frame.route_code,
                "contract_version": frame.contract_version,
                "config_hash": frame.config_hash,
                "causal_digest": causal_digest,
                "frame_digest": frame.frame_digest,
                "selected_tier": frame.selected_tier,
                "ood_rejected": frame.ood_rejected,
                "valid_vehicle_count": frame.valid_count,
                "reason_codes": unique_reasons,
                "prev_hash": prev_hash,
            }
            entry_hash = _hash_entry_body(body)
            entry = AuditChainEntry(
                seq_no=seq_no,
                recorded_at_utc=ts,
                request_id=frame.request_id,
                route_code=frame.route_code,
                contract_version=frame.contract_version,
                config_hash=frame.config_hash,
                causal_digest=causal_digest,
                frame_digest=frame.frame_digest,
                selected_tier=frame.selected_tier,
                ood_rejected=frame.ood_rejected,
                valid_vehicle_count=frame.valid_count,
                reason_codes=unique_reasons,
                prev_hash=prev_hash,
                entry_hash=entry_hash,
            )
            self._entries.append(entry)
            return entry

    def verify_chain(self, entries: list[AuditChainEntry] | None = None) -> AuditChainVerification:
        """Verify prev_hash linkage and recompute SHA-256 digest for every record."""
        with self._lock:
            target = self._entries if entries is None else entries
            expected_prev = GENESIS_AUDIT_HASH
            for idx, entry in enumerate(target, start=1):
                if entry.seq_no != idx:
                    return AuditChainVerification(
                        valid=False,
                        total_entries=len(target),
                        broken_seq_no=entry.seq_no,
                        failure_reason=f"Sequence mismatch at index {idx}: got {entry.seq_no}",
                        head_hash=expected_prev,
                    )
                if entry.prev_hash != expected_prev:
                    return AuditChainVerification(
                        valid=False,
                        total_entries=len(target),
                        broken_seq_no=entry.seq_no,
                        failure_reason="prev_hash link broken",
                        head_hash=expected_prev,
                    )
                recomputed = _hash_entry_body(entry.body_dict())
                if recomputed != entry.entry_hash:
                    return AuditChainVerification(
                        valid=False,
                        total_entries=len(target),
                        broken_seq_no=entry.seq_no,
                        failure_reason="entry_hash payload digest mismatch",
                        head_hash=expected_prev,
                    )
                expected_prev = entry.entry_hash

            return AuditChainVerification(
                valid=True,
                total_entries=len(target),
                broken_seq_no=None,
                failure_reason=None,
                head_hash=expected_prev,
            )

    def summarize_provenance(self, use_cache: bool = True) -> dict[str, Any]:
        """Return cached summary keyed by (contract_version, config_hash, entry_count)."""
        with self._lock:
            cache_key = (self.contract_version, self.config_hash, len(self._entries))
            if use_cache and cache_key in self._summary_cache:
                cached = dict(self._summary_cache[cache_key])
                cached["cache_hit"] = True
                return cached

            tier_counts: dict[str, int] = {}
            ood_count = 0
            for e in self._entries:
                tier_counts[e.selected_tier] = tier_counts.get(e.selected_tier, 0) + 1
                if e.ood_rejected:
                    ood_count += 1
            ver = self.verify_chain()
            summary = {
                "contract_version": self.contract_version,
                "config_hash": self.config_hash,
                "total_entries": len(self._entries),
                "chain_valid": ver.valid,
                "head_hash": ver.head_hash,
                "tier_counts": tier_counts,
                "ood_rejected_count": ood_count,
                "cache_hit": False,
            }
            if use_cache:
                self._summary_cache[cache_key] = dict(summary)
            return summary

    def list_entries(self, limit: int = 100) -> list[dict[str, Any]]:
        """Return latest serialized audit entries."""
        with self._lock:
            slice_entries = self._entries[-max(1, limit) :] if self._entries else []
            return [e.to_dict() for e in slice_entries]

    def tamper_entry_for_test(self, index: int, new_frame_digest: str) -> None:
        """Simulate payload tampering at index without rehashing chain (for integrity testing)."""
        with self._lock:
            orig = self._entries[index]
            self._entries[index] = AuditChainEntry(
                seq_no=orig.seq_no,
                recorded_at_utc=orig.recorded_at_utc,
                request_id=orig.request_id,
                route_code=orig.route_code,
                contract_version=orig.contract_version,
                config_hash=orig.config_hash,
                causal_digest=orig.causal_digest,
                frame_digest=new_frame_digest,
                selected_tier=orig.selected_tier,
                ood_rejected=orig.ood_rejected,
                valid_vehicle_count=orig.valid_vehicle_count,
                reason_codes=orig.reason_codes,
                prev_hash=orig.prev_hash,
                entry_hash=orig.entry_hash,
            )

    def export_atomic_json(self, target_path: str | Path) -> AuditExportReceipt:
        """Atomically export provenance chain via temp file + flush + os.fsync + os.replace."""
        with self._lock:
            requested = Path(target_path)
            warnings: list[str] = []
            verification = self.verify_chain()
            payload = {
                "contract_version": self.contract_version,
                "config_hash": self.config_hash,
                "chain_valid": verification.valid,
                "head_hash": verification.head_hash,
                "total_entries": verification.total_entries,
                "entries": [e.to_dict() for e in self._entries],
            }
            encoded = (json.dumps(payload, indent=2, ensure_ascii=False) + "\n").encode("utf-8")

            try:
                if requested.parent.exists() and not requested.parent.is_dir():
                    raise NotADirectoryError(f"Parent is not a directory: {requested.parent}")
                requested.parent.mkdir(parents=True, exist_ok=True)
                actual_target = requested
            except OSError as exc:
                fallback_dir = Path(tempfile.gettempdir()) / "ferry_berth_feats_audit"
                fallback_dir.mkdir(parents=True, exist_ok=True)
                actual_target = fallback_dir / requested.name
                warnings.append(f"UNWRITABLE_EXPORT_FALLBACK: {type(exc).__name__}")

            fd, tmp_name = tempfile.mkstemp(
                prefix=".roro_audit_",
                suffix=".tmp",
                dir=str(actual_target.parent),
            )
            try:
                with os.fdopen(fd, "wb") as handle:
                    handle.write(encoded)
                    handle.flush()
                    os.fsync(handle.fileno())
                os.replace(tmp_name, actual_target)
            except Exception:
                if os.path.exists(tmp_name):
                    os.unlink(tmp_name)
                raise

            return AuditExportReceipt(
                export_path=str(actual_target),
                entry_count=len(self._entries),
                head_hash=verification.head_hash,
                chain_valid=verification.valid,
                bytes_written=len(encoded),
                contract_version=self.contract_version,
                config_hash=self.config_hash,
                warnings=warnings,
            )
