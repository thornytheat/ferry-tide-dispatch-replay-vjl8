"""SQLite WAL storage backend with optimistic version lock and fallback resilience."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import threading
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class ContractConflictError(ValueError):
    """Raised when optimistic version check fails during contract upgrade or rollback."""

    def __init__(self, expected_version: int, actual_version: int, detail: str = "") -> None:
        self.expected_version = expected_version
        self.actual_version = actual_version
        msg = detail or f"Stale contract version: expected={expected_version}, actual={actual_version}"
        super().__init__(msg)


class ContractStorageError(RuntimeError):
    """Raised when persistent contract record integrity check fails."""


@dataclass(frozen=True)
class ContractSnapshot:
    """Immutable stored contract revision."""

    version: int
    version_tag: str
    config_hash: str
    payload: dict[str, Any]
    created_at_utc: str
    change_note: str
    is_rollback: bool = False


def compute_config_hash(payload: dict[str, Any]) -> str:
    """Compute canonical 16-char SHA-256 fingerprint for contract configuration."""
    canonical = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:16]


def utc_now_iso() -> str:
    """Return current UTC ISO-8601 timestamp with Z suffix."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


class FerryContractWalStore:
    """Thread-safe SQLite WAL store for ferry stowage contracts and provenance snapshots."""

    def __init__(self, db_path: str | Path) -> None:
        self.requested_path = Path(db_path)
        self._lock = threading.RLock()
        self.degraded_storage = False
        self.fallback_reason: str | None = None
        self.active_path = self._resolve_writable_path(self.requested_path)
        self._init_schema()

    def _resolve_writable_path(self, target: Path) -> Path:
        if str(target) == ":memory:":
            return target
        try:
            parent = target.parent
            if parent.exists() and not parent.is_dir():
                raise NotADirectoryError(f"Parent path is a regular file: {parent}")
            parent.mkdir(parents=True, exist_ok=True)
            if target.exists() and target.is_dir():
                raise IsADirectoryError(f"Database path points to directory: {target}")
            conn = sqlite3.connect(str(target), timeout=5.0, isolation_level=None)
            try:
                conn.execute("PRAGMA journal_mode=WAL;")
                conn.execute("CREATE TABLE IF NOT EXISTS _probe_rw (k INTEGER PRIMARY KEY);")
                conn.execute("DROP TABLE IF EXISTS _probe_rw;")
            finally:
                conn.close()
            return target
        except (OSError, sqlite3.Error) as exc:
            self.degraded_storage = True
            self.fallback_reason = f"UNWRITABLE_DB_FALLBACK: {type(exc).__name__}"
            digest = hashlib.sha256(str(target).encode("utf-8")).hexdigest()[:12]
            fallback_dir = Path(tempfile.gettempdir()) / "ferry_berth_feats_wal"
            fallback_dir.mkdir(parents=True, exist_ok=True)
            return fallback_dir / f"contracts_{digest}.sqlite"

    @contextmanager
    def _connect(self) -> Iterator[sqlite3.Connection]:
        conn = sqlite3.connect(str(self.active_path), timeout=5.0, isolation_level=None)
        conn.row_factory = sqlite3.Row
        try:
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            yield conn
        finally:
            conn.close()

    def _init_schema(self) -> None:
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS contract_state (
                        singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                        active_version INTEGER NOT NULL,
                        version_tag TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        updated_at_utc TEXT NOT NULL
                    );
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS contract_revisions (
                        version INTEGER PRIMARY KEY,
                        version_tag TEXT NOT NULL,
                        config_hash TEXT NOT NULL,
                        payload_json TEXT NOT NULL,
                        change_note TEXT NOT NULL,
                        is_rollback INTEGER NOT NULL DEFAULT 0,
                        created_at_utc TEXT NOT NULL
                    );
                    """
                )
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def seed_if_empty(self, payload: dict[str, Any], change_note: str = "seed_bootstrap") -> ContractSnapshot:
        """Insert initial contract state only if no active version exists yet."""
        version = int(payload.get("contract_version", 1))
        version_tag = str(payload.get("version_tag", f"v{version}.0"))
        normalized = dict(payload)
        normalized["contract_version"] = version
        normalized["version_tag"] = version_tag
        config_hash = compute_config_hash(normalized)
        now = utc_now_iso()
        serialized = json.dumps(normalized, sort_keys=True, ensure_ascii=False)
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                row = conn.execute(
                    "SELECT active_version, version_tag, config_hash, payload_json, updated_at_utc "
                    "FROM contract_state WHERE singleton_id = 1;"
                ).fetchone()
                if row is not None:
                    conn.execute("COMMIT;")
                    return ContractSnapshot(
                        version=int(row["active_version"]),
                        version_tag=str(row["version_tag"]),
                        config_hash=str(row["config_hash"]),
                        payload=json.loads(row["payload_json"]),
                        created_at_utc=str(row["updated_at_utc"]),
                        change_note="existing_active",
                        is_rollback=False,
                    )
                conn.execute(
                    """
                    INSERT INTO contract_state (
                        singleton_id, active_version, version_tag, config_hash, payload_json, updated_at_utc
                    ) VALUES (1, ?, ?, ?, ?, ?);
                    """,
                    (version, version_tag, config_hash, serialized, now),
                )
                conn.execute(
                    """
                    INSERT OR REPLACE INTO contract_revisions (
                        version, version_tag, config_hash, payload_json, change_note, is_rollback, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, 0, ?);
                    """,
                    (version, version_tag, config_hash, serialized, change_note, now),
                )
                conn.execute("COMMIT;")
                return ContractSnapshot(
                    version=version,
                    version_tag=version_tag,
                    config_hash=config_hash,
                    payload=normalized,
                    created_at_utc=now,
                    change_note=change_note,
                    is_rollback=False,
                )
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def get_active(self) -> ContractSnapshot:
        """Read current active contract snapshot."""
        with self._lock, self._connect() as conn:
            row = conn.execute(
                "SELECT active_version, version_tag, config_hash, payload_json, updated_at_utc "
                "FROM contract_state WHERE singleton_id = 1;"
            ).fetchone()
            if row is None:
                raise ContractStorageError("Contract store has not been seeded yet")
            rev_row = conn.execute(
                "SELECT change_note, is_rollback FROM contract_revisions WHERE version = ?;",
                (int(row["active_version"]),),
            ).fetchone()
            return ContractSnapshot(
                version=int(row["active_version"]),
                version_tag=str(row["version_tag"]),
                config_hash=str(row["config_hash"]),
                payload=json.loads(row["payload_json"]),
                created_at_utc=str(row["updated_at_utc"]),
                change_note=str(rev_row["change_note"]) if rev_row else "",
                is_rollback=bool(rev_row["is_rollback"]) if rev_row else False,
            )

    def list_revisions(self) -> list[ContractSnapshot]:
        """Return ordered contract revision history."""
        with self._lock, self._connect() as conn:
            rows = conn.execute(
                "SELECT version, version_tag, config_hash, payload_json, change_note, is_rollback, created_at_utc "
                "FROM contract_revisions ORDER BY version ASC;"
            ).fetchall()
            return [
                ContractSnapshot(
                    version=int(r["version"]),
                    version_tag=str(r["version_tag"]),
                    config_hash=str(r["config_hash"]),
                    payload=json.loads(r["payload_json"]),
                    created_at_utc=str(r["created_at_utc"]),
                    change_note=str(r["change_note"]),
                    is_rollback=bool(r["is_rollback"]),
                )
                for r in rows
            ]

    def upgrade_with_lock(
        self,
        expected_version: int,
        new_payload: dict[str, Any],
        version_tag: str | None = None,
        change_note: str = "contract_upgrade",
    ) -> ContractSnapshot:
        """Atomically bump active contract version via BEGIN IMMEDIATE optimistic lock."""
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    "SELECT active_version FROM contract_state WHERE singleton_id = 1;"
                ).fetchone()
                if cur is None:
                    raise ContractStorageError("Contract store has not been seeded yet")
                actual_version = int(cur["active_version"])
                if actual_version != expected_version:
                    raise ContractConflictError(expected_version, actual_version)

                max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS mv FROM contract_revisions;").fetchone()
                next_version = max(actual_version, int(max_row["mv"])) + 1
                next_tag = version_tag or str(new_payload.get("version_tag") or f"v{next_version}.0")
                stored_payload = dict(new_payload)
                stored_payload["contract_version"] = next_version
                stored_payload["version_tag"] = next_tag
                config_hash = compute_config_hash(stored_payload)
                serialized = json.dumps(stored_payload, sort_keys=True, ensure_ascii=False)
                now = utc_now_iso()

                conn.execute(
                    """
                    UPDATE contract_state
                    SET active_version = ?, version_tag = ?, config_hash = ?, payload_json = ?, updated_at_utc = ?
                    WHERE singleton_id = 1;
                    """,
                    (next_version, next_tag, config_hash, serialized, now),
                )
                conn.execute(
                    """
                    INSERT INTO contract_revisions (
                        version, version_tag, config_hash, payload_json, change_note, is_rollback, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, 0, ?);
                    """,
                    (next_version, next_tag, config_hash, serialized, change_note, now),
                )
                conn.execute("COMMIT;")
                return ContractSnapshot(
                    version=next_version,
                    version_tag=next_tag,
                    config_hash=config_hash,
                    payload=stored_payload,
                    created_at_utc=now,
                    change_note=change_note,
                    is_rollback=False,
                )
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def rollback_with_lock(
        self,
        expected_version: int,
        target_version: int,
        change_note: str = "contract_rollback",
    ) -> ContractSnapshot:
        """Create a new monotonic revision cloning target_version payload under optimistic lock."""
        with self._lock, self._connect() as conn:
            conn.execute("BEGIN IMMEDIATE;")
            try:
                cur = conn.execute(
                    "SELECT active_version FROM contract_state WHERE singleton_id = 1;"
                ).fetchone()
                if cur is None:
                    raise ContractStorageError("Contract store has not been seeded yet")
                actual_version = int(cur["active_version"])
                if actual_version != expected_version:
                    raise ContractConflictError(expected_version, actual_version)

                target_row = conn.execute(
                    "SELECT version_tag, payload_json FROM contract_revisions WHERE version = ?;",
                    (target_version,),
                ).fetchone()
                if target_row is None:
                    raise ContractStorageError(f"Target rollback version {target_version} does not exist")

                max_row = conn.execute("SELECT COALESCE(MAX(version), 0) AS mv FROM contract_revisions;").fetchone()
                next_version = max(actual_version, int(max_row["mv"])) + 1
                restored_payload = json.loads(target_row["payload_json"])
                next_tag = f"{target_row['version_tag']}-rb{next_version}"
                restored_payload["contract_version"] = next_version
                restored_payload["version_tag"] = next_tag
                config_hash = compute_config_hash(restored_payload)
                serialized = json.dumps(restored_payload, sort_keys=True, ensure_ascii=False)
                now = utc_now_iso()

                conn.execute(
                    """
                    UPDATE contract_state
                    SET active_version = ?, version_tag = ?, config_hash = ?, payload_json = ?, updated_at_utc = ?
                    WHERE singleton_id = 1;
                    """,
                    (next_version, next_tag, config_hash, serialized, now),
                )
                conn.execute(
                    """
                    INSERT INTO contract_revisions (
                        version, version_tag, config_hash, payload_json, change_note, is_rollback, created_at_utc
                    ) VALUES (?, ?, ?, ?, ?, 1, ?);
                    """,
                    (next_version, next_tag, config_hash, serialized, f"{change_note}:from_v{target_version}", now),
                )
                conn.execute("COMMIT;")
                return ContractSnapshot(
                    version=next_version,
                    version_tag=next_tag,
                    config_hash=config_hash,
                    payload=restored_payload,
                    created_at_utc=now,
                    change_note=f"{change_note}:from_v{target_version}",
                    is_rollback=True,
                )
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    def storage_diagnostics(self) -> dict[str, Any]:
        """Return storage health metadata including fallback status."""
        return {
            "requested_path": str(self.requested_path),
            "active_path": str(self.active_path),
            "degraded_storage": self.degraded_storage,
            "fallback_reason": self.fallback_reason,
            "exists": os.path.exists(self.active_path) if str(self.active_path) != ":memory:" else True,
        }
