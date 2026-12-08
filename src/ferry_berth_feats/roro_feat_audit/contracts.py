"""Contracts for SHA-256 hash-chained Ro-Ro feature provenance audit and atomic export."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

GENESIS_AUDIT_HASH = "0" * 64


@dataclass(frozen=True)
class AuditChainEntry:
    """Immutable hash-chained provenance record for a packed berth feature frame."""

    seq_no: int
    recorded_at_utc: str
    request_id: str
    route_code: str
    contract_version: int
    config_hash: str
    causal_digest: str
    frame_digest: str
    selected_tier: str
    ood_rejected: bool
    valid_vehicle_count: int
    reason_codes: list[str]
    prev_hash: str
    entry_hash: str

    def body_dict(self) -> dict[str, Any]:
        """Return canonical body fields used for entry_hash computation."""
        return {
            "seq_no": self.seq_no,
            "recorded_at_utc": self.recorded_at_utc,
            "request_id": self.request_id,
            "route_code": self.route_code,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "causal_digest": self.causal_digest,
            "frame_digest": self.frame_digest,
            "selected_tier": self.selected_tier,
            "ood_rejected": self.ood_rejected,
            "valid_vehicle_count": self.valid_vehicle_count,
            "reason_codes": list(self.reason_codes),
            "prev_hash": self.prev_hash,
        }

    def to_dict(self) -> dict[str, Any]:
        """Serialize entry including entry_hash."""
        payload = self.body_dict()
        payload["entry_hash"] = self.entry_hash
        return payload


@dataclass(frozen=True)
class AuditChainVerification:
    """Verification report across the entire provenance hash chain."""

    valid: bool
    total_entries: int
    broken_seq_no: int | None
    failure_reason: str | None
    head_hash: str


@dataclass(frozen=True)
class AuditExportReceipt:
    """Receipt returned after atomic temp-file fsync + os.replace export."""

    export_path: str
    entry_count: int
    head_hash: str
    chain_valid: bool
    bytes_written: int
    contract_version: int
    config_hash: str
    warnings: list[str] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        """Serialize export receipt."""
        return {
            "export_path": self.export_path,
            "entry_count": self.entry_count,
            "head_hash": self.head_hash,
            "chain_valid": self.chain_valid,
            "bytes_written": self.bytes_written,
            "contract_version": self.contract_version,
            "config_hash": self.config_hash,
            "warnings": list(self.warnings),
        }
