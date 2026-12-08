"""Append-only persistence for research MCP tool-call records.

This store follows the same discipline as
:class:`aq_next.research.team_records.TeamRecordStore`: the payload and its
content hash are written in one SQLite transaction, an existing record id can
only be replayed byte-for-byte, and the store accepts no model secret.  Records
carry digests only — never tool arguments or result text — so a leaked database
cannot reconstruct a credential or a private prompt.  Records are never
deleted; retention policy is a later, separate decision.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
from contextlib import closing
import json
from pathlib import Path
import sqlite3
from typing import Any

from aq_next.contracts import digest
from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)


IMMUTABILITY_VIOLATION = "TOOL_RECORD_IMMUTABILITY_VIOLATION"


@dataclass(frozen=True)
class ToolCallRecord:
    """Immutable record of one MCP tool invocation (digests only)."""

    record_id: str
    run_id: str
    task_id: str
    role_id: str
    turn: int
    server_id: str
    tool_name: str
    arguments_digest: str
    result_digest: str
    result_bytes: int
    truncated: bool
    status: str
    error: str | None
    model_request_id: str
    tool_request_id: str
    created_at: str


class ToolRecordStore:
    """Profile-owned append-only store for MCP tool-call records."""

    def __init__(self, profile: Path, *, profile_lease: ProfileLease) -> None:
        profile = Path(profile).expanduser().absolute().resolve(strict=True)
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease,
            profile / "research-tool-records.sqlite3",
            profile_root=profile,
        )
        self.path = self._profile_store_target

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path)
        try:
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    def _connect_readonly(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            db.execute("PRAGMA query_only=ON")
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    @profile_store_sqlite_commit
    def _ensure(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._profile_lease.assert_store_path(self.path)
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS tool_call_records ("
                "record_id TEXT PRIMARY KEY, run_id TEXT NOT NULL, task_id TEXT NOT NULL, "
                "payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            db.commit()

    @staticmethod
    def _serialize(record: ToolCallRecord) -> tuple[str, str]:
        payload_dict = asdict(record)
        payload = json.dumps(payload_dict, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        return payload, digest(payload_dict)

    @profile_store_sqlite_commit
    def put(self, record: ToolCallRecord) -> ToolCallRecord:
        self._ensure()
        payload, payload_hash = self._serialize(record)
        with closing(self._connect()) as db:
            row = db.execute(
                "SELECT payload_hash, payload FROM tool_call_records WHERE record_id=?",
                (record.record_id,),
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError(IMMUTABILITY_VIOLATION)
                return record
            db.execute(
                "INSERT INTO tool_call_records(record_id,run_id,task_id,payload,payload_hash,created_at)"
                " VALUES(?,?,?,?,?,?)",
                (record.record_id, record.run_id, record.task_id, payload, payload_hash, record.created_at),
            )
            db.commit()
        return record

    @profile_store_sqlite_operation
    def list(self, run_id: str | None = None) -> tuple[dict[str, Any], ...]:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return ()
        with closing(self._connect_readonly()) as db:
            tables = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tool_call_records'"
            ).fetchone()
            if tables is None:
                return ()
            if run_id is None:
                rows = db.execute(
                    "SELECT payload FROM tool_call_records ORDER BY created_at, record_id"
                ).fetchall()
            else:
                rows = db.execute(
                    "SELECT payload FROM tool_call_records WHERE run_id=? ORDER BY created_at, record_id",
                    (run_id,),
                ).fetchall()
        return tuple(json.loads(row[0]) for row in rows)


__all__ = ["IMMUTABILITY_VIOLATION", "ToolCallRecord", "ToolRecordStore"]
