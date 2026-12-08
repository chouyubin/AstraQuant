"""Durable records for the product's real TradingAgents graph path."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from contextlib import closing
from datetime import datetime, timezone
import json
from pathlib import Path
import sqlite3
from threading import RLock, local
from typing import Any, Mapping

from aq_next.contracts import ResearchDecision, digest
from aq_next.persistence.event_facts import ensure_record_sequence, next_record_sequence, source_page, verified_payload, verify_record_sequence
from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.persistence.path_guard import assert_owned_directory, assert_sqlite_owned_paths


@dataclass(frozen=True)
class GraphResearchRecord:
    record_id: str
    snapshot_id: str
    snapshot_hash: str
    revision_id: str
    instrument_id: str
    created_at: str
    status: str
    decision: Mapping[str, Any] | None
    graph_evidence: Mapping[str, Any]
    error: str | None = None

    @staticmethod
    def execution_record_id(execution_id: str, instrument_id: str) -> str:
        return "GR-" + digest({"execution": execution_id, "instrument": instrument_id.upper()})[:24]

    @classmethod
    def from_decision(
        cls,
        *,
        snapshot: Any,
        decision: ResearchDecision,
        graph_evidence: Mapping[str, Any],
    ) -> "GraphResearchRecord":
        payload = asdict(decision)
        payload["action_bias"] = decision.action_bias.value
        payload["confidence"] = str(decision.confidence)
        execution_id = graph_evidence.get("execution_id")
        return cls(
            record_id=(cls.execution_record_id(execution_id, decision.instrument_id) if execution_id
                       else "GR-" + digest({"run": decision.research_run_id, "snapshot": snapshot.content_hash})[:24]),
            snapshot_id=snapshot.snapshot_id,
            snapshot_hash=snapshot.content_hash,
            revision_id=snapshot.revision_id,
            instrument_id=decision.instrument_id,
            created_at=datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            status="COMPLETED",
            decision=payload,
            graph_evidence=dict(graph_evidence),
        )

    @classmethod
    def from_failure(
        cls, *, snapshot: Any, instrument_id: str,
        graph_evidence: Mapping[str, Any], error: str,
    ) -> "GraphResearchRecord":
        execution_id = graph_evidence.get("execution_id")
        return cls(
            record_id=(cls.execution_record_id(execution_id, instrument_id) if execution_id
                       else "GR-" + digest({"snapshot": snapshot.content_hash, "instrument": instrument_id, "error": error})[:24]),
            snapshot_id=snapshot.snapshot_id,
            snapshot_hash=snapshot.content_hash,
            revision_id=snapshot.revision_id,
            instrument_id=instrument_id,
            created_at=datetime.now(timezone.utc).replace(microsecond=0).isoformat(),
            status="FAILED",
            decision=None,
            graph_evidence=dict(graph_evidence),
            error=error,
        )

    def as_json(self) -> dict[str, Any]:
        return asdict(self)


class GraphResearchRecordStore:
    """Append-only, profile-owned graph record store.

    The record payload and its content hash are written in one SQLite transaction;
    an existing record id can only be replayed byte-for-byte. No model secret is
    accepted by this store.
    """

    def __init__(self, profile: Path, *, profile_lease: ProfileLease):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease,
            Path(profile) / "research-graph-records.sqlite3",
            profile_root=profile,
        )
        self.path = self._profile_store_target
        self._schema_ready = False

    @profile_store_commit
    def _ensure(self) -> None:
        if self._schema_ready:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            existing_tables = {row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            )}
            current_user_version = db.execute("PRAGMA user_version").fetchone()[0]
            if current_user_version not in {0, 1, 2} or (not existing_tables and current_user_version != 0):
                raise ValueError("GRAPH_RESEARCH_SCHEMA_VERSION_UNKNOWN")
            if existing_tables:
                try:
                    verify_profile_backup_connection(db)
                except ValueError:
                    if not _graph_schema_is_unmarked_v2_intermediate(db, current_user_version):
                        raise
            # Preserve the database's current journal mode. Reconfiguring WAL
            # on every lazy open races with another instance's initialization.
            db.execute(
                "CREATE TABLE IF NOT EXISTS graph_records ("
                "record_id TEXT PRIMARY KEY, snapshot_hash TEXT NOT NULL, payload TEXT NOT NULL, "
                "payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS graph_executions ("
                "execution_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL)"
            )
            db.execute(
                "CREATE TABLE IF NOT EXISTS graph_execution_scopes ("
                "execution_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL, account_id TEXT NOT NULL, "
                "profile_id TEXT NOT NULL, profile_binding TEXT NOT NULL, scope_digest TEXT NOT NULL)"
            )
            db.commit()
            ensure_record_sequence(db, "graph_records")
            db.execute("PRAGMA user_version=2")
            db.commit()
        self._schema_ready = True

    def _connect(self, *, read_only: bool = False) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.path.parent)
        assert_sqlite_owned_paths(self.path, allow_missing=not read_only)
        target = self.path.as_uri() + "?mode=ro" if read_only else self.path
        db = sqlite3.connect(target, uri=read_only)
        try:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            if read_only:
                db.execute("PRAGMA query_only=ON")
        except BaseException:
            db.close()
            raise
        return db

    @profile_store_commit
    def bind_execution(self, execution_id: str, request_hash: str) -> None:
        """Bind a command before any model dispatch, including after restart."""
        if (type(execution_id) is not str or not execution_id.strip()
                or type(request_hash) is not str or not request_hash.strip()):
            raise ValueError("GRAPH_RESEARCH_COMMAND_INVALID")
        self._ensure()
        from aq_next.paper_profile import load_paper_profile

        manifest_path = self._profile_lease.profile_root / "paper-profile.json"
        profile = load_paper_profile(self._profile_lease) if manifest_path.is_file() else None
        scope = None if profile is None else {
            "schema": "AQN-GRAPH-EXECUTION-SCOPE/1",
            "execution_id": execution_id,
            "request_hash": request_hash,
            "account_id": profile.account_id,
            "profile_id": profile.profile_id,
            "profile_binding": profile.profile_binding,
        }
        scope_digest = digest(scope) if scope is not None else None
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute("SELECT request_hash FROM graph_executions WHERE execution_id=?", (execution_id,)).fetchone()
            if row is not None:
                if row[0] != request_hash:
                    raise ValueError("GRAPH_RESEARCH_COMMAND_CONFLICT")
                if profile is None:
                    db.commit()
                    return
                prior_scope = db.execute(
                    "SELECT request_hash,account_id,profile_id,profile_binding,scope_digest "
                    "FROM graph_execution_scopes WHERE execution_id=?", (execution_id,),
                ).fetchone()
                if prior_scope is None:
                    # A pre-scope execution is historical evidence. Never turn it
                    # into scoped evidence just because a later caller reused its id.
                    raise ValueError("GRAPH_RESEARCH_EXECUTION_SCOPE_LEGACY_UNBOUND")
                if prior_scope != (
                    request_hash, profile.account_id, profile.profile_id,
                    profile.profile_binding, scope_digest,
                ):
                    raise ValueError("GRAPH_RESEARCH_EXECUTION_SCOPE_MISMATCH")
            else:
                db.execute("INSERT INTO graph_executions(execution_id,request_hash) VALUES(?,?)", (execution_id, request_hash))
                if profile is not None:
                    db.execute(
                        "INSERT INTO graph_execution_scopes(execution_id,request_hash,account_id,profile_id,profile_binding,scope_digest) "
                        "VALUES(?,?,?,?,?,?)",
                        (execution_id, request_hash, profile.account_id, profile.profile_id,
                         profile.profile_binding, scope_digest),
                    )
            db.commit()

    @profile_store_operation
    def get(self, record_id: str) -> dict[str, Any] | None:
        if not self.path.is_file():
            return None
        with self._connect() as db:
            row = db.execute("SELECT payload,payload_hash FROM graph_records WHERE record_id=?", (record_id,)).fetchone()
        if row is None:
            return None
        payload = json.loads(row[0])
        if digest(payload) != row[1]:
            raise ValueError("GRAPH_RECORD_IMMUTABILITY_VIOLATION")
        return payload

    @profile_store_commit
    def put(self, record: GraphResearchRecord) -> GraphResearchRecord:
        self._ensure()
        payload = json.dumps(record.as_json(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))
        payload_hash = digest(record.as_json())
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            row = db.execute(
                "SELECT payload_hash, payload FROM graph_records WHERE record_id=?", (record.record_id,)
            ).fetchone()
            if row is not None:
                if row[0] != payload_hash or row[1] != payload:
                    raise ValueError("GRAPH_RECORD_IMMUTABILITY_VIOLATION")
                return record
            db.execute(
                "INSERT INTO graph_records(record_id,snapshot_hash,payload,payload_hash,created_at,event_seq) VALUES(?,?,?,?,?,?)",
                (record.record_id, record.snapshot_hash, payload, payload_hash, record.created_at,
                 next_record_sequence(db, "graph_records")),
            )
            db.commit()
        return record

    @profile_store_operation
    def list(self) -> tuple[dict[str, Any], ...]:
        if not self.path.is_file():
            return ()
        with self._connect() as db:
            rows = db.execute("SELECT payload,payload_hash FROM graph_records ORDER BY created_at, record_id").fetchall()
        return tuple(verified_payload(row[0], row[1], error="GRAPH_RECORD_IMMUTABILITY_VIOLATION") for row in rows)

    @profile_store_commit
    def event_facts(self, *, cursor=None, limit=100):
        if not self.path.is_file():
            if cursor and cursor["seq"]:
                raise ValueError("SOURCE_FACTS_INVALID")
            return dict(rows=[], cursor={"seq": 0, "digest": None}, head_seq=0, has_more=False)
        self._ensure()
        with closing(self._connect()) as db:
            db.execute("BEGIN")
            verify_record_sequence(db, "graph_records")
            return source_page(db, "SELECT event_seq AS seq,payload_hash AS digest,payload AS body FROM graph_records",
                cursor=cursor, limit=limit, decode=lambda row: dict(seq=row[0], digest=row[1],
                    body=verified_payload(row[2], row[1], error="GRAPH_RECORD_IMMUTABILITY_VIOLATION")))

    @profile_store_operation
    def archive_records(self):
        """Original payloads from a strictly read-only source snapshot."""
        if not self.path.is_file():
            return ()
        from aq_next.persistence.path_guard import assert_sqlite_owned_paths
        assert_sqlite_owned_paths(self.path, allow_missing=False)
        with closing(self._connect(read_only=True)) as db:
            assert_sqlite_owned_paths(self.path, allow_missing=False)
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='event_record_heads'").fetchone():
                verify_record_sequence(db, "graph_records")
            rows = db.execute("SELECT payload,payload_hash FROM graph_records ORDER BY created_at,record_id").fetchall()
            return tuple(verified_payload(row[0], row[1], error="GRAPH_RECORD_IMMUTABILITY_VIOLATION") for row in rows)

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not GraphResearchRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            version = facts.get("schema_version") if type(facts) is dict else None
            if result.get("result") != "PASS" or type(version) is not int or version not in {1, 2}:
                return {"result": "UNVERIFIED"}
            return {
                "result": "PASS",
                "schema_id": f"AQN-GRAPH-RECORDS/{version}",
                "schema_version": version,
            }

        return _capture_profile_backup_v8_owner_row(
            owner_id="GraphResearchRecordStore",
            schema_id="AQN-GRAPH-RECORDS",
            schema_version=2,
            owned_path="research-graph-records.sqlite3",
            expected_account_id=expected_account_id,
            profile_lease=self._profile_lease,
            snapshot_cut=snapshot_cut,
            validator=validate,
        )

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, object]:
        if cls is not GraphResearchRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            version = facts.get("schema_version") if type(facts) is dict else None
            if result.get("result") != "PASS" or type(version) is not int or version not in {1, 2}:
                return {"result": "UNVERIFIED"}
            return {
                "result": "PASS",
                "schema_id": f"AQN-GRAPH-RECORDS/{version}",
                "schema_version": version,
            }

        return _recompute_profile_backup_v8_owner_row(
            owner_id="GraphResearchRecordStore",
            schema_id="AQN-GRAPH-RECORDS",
            schema_version=2,
            owned_path="research-graph-records.sqlite3",
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not GraphResearchRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        owner_row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="GraphResearchRecordStore",
            owner_path="research-graph-records.sqlite3",
            path=self.path,
            owner_row=owner_row,
            immutable=False,
            error_cls=ValueError,
        )
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity, profile_lease_generation: int,
    ) -> dict[str, Any]:
        if cls is not GraphResearchRecordStore:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="GraphResearchRecordStore",
            owner_path="research-graph-records.sqlite3",
            path=cold_owned_path,
            owner_row=owner_row,
            immutable=True,
            error_cls=ValueError,
        )

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease, target_snapshot_cut,
    ):
        if cls is not GraphResearchRecordStore:
            raise ValueError("GRAPH_RECORD_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
            prepare_owner_successor,
        )

        material = prepare_owner_successor(
            owner_cls=cls,
            owner_id="GraphResearchRecordStore",
            owner_path="research-graph-records.sqlite3",
            error_cls=ValueError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_graph_successor_target_store_factory,
        )
        context, grant = material["context"], restore_target_grant
        receipt, root = context["receipt"], context["target_root_identity"]
        row = ProfileBackupOwnerSuccessorRow(
            checkpoint_row=material["checkpoint_row"],
            stable_target_semantic_head=material["stable_target_semantic_head"],
            current_target_proof_head=material["current_target_proof_head"],
            target_profile_id=grant.profile_id,
            target_account_id=grant.account_id,
            target_profile_binding=root.profile_binding_sha256,
            target_root_identity=root,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=context["receipt_sha256"],
            source_manifest_sha256=context["evidence"].manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=context["grant_sha256"],
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=context["target_lease_generation"],
            owner_seal=_PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_SEAL,
            _target_profile_lease=target_profile_lease,
            _target_snapshot_cut=target_snapshot_cut,
        )
        facts = {
            "material": material,
            "authority_verified_cut_evidence": context["revalidation"],
            "restore_target_grant": grant,
            "bundle_dir": context["bundle_root"],
            "target_profile_lease": target_profile_lease,
            "target_snapshot_cut": target_snapshot_cut,
            "issued_row_snapshot": issued_row_snapshot(row),
        }
        with _PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_LOCK:
            _graph_owner_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not GraphResearchRecordStore:
            raise ValueError("GRAPH_RECORD_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            assert_owner_successor_material_current,
            issued_row_snapshot,
            prepare_owner_successor,
        )
        from aq_next.persistence.profile_cut_authority import _assert_profile_cut_revalidation_issued

        try:
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != "GraphResearchRecordStore"
                or value.owner_seal is not _PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_LOCK:
                issued = _graph_owner_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
            evidence = revalidation.source_evidence
            source_rows = [row for row in evidence.owners if row.owner_id == "GraphResearchRecordStore"]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE")
            fresh = prepare_owner_successor(
                owner_cls=cls,
                owner_id="GraphResearchRecordStore",
                owner_path="research-graph-records.sqlite3",
                error_cls=ValueError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_graph_successor_target_store_factory,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="GraphResearchRecordStore",
                error_cls=ValueError,
                material=facts["material"],
                fresh_material=fresh,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE")
        except Exception as exc:
            if isinstance(exc, ValueError) and str(exc).startswith("GRAPH_RECORD_OWNER_SUCCESSOR"):
                raise
            raise ValueError("GRAPH_RECORD_OWNER_SUCCESSOR_STALE") from exc


_PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_ISSUED = local()


def _graph_owner_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune Graph proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_GRAPH_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _graph_successor_target_store_factory(profile_lease: ProfileLease, target_path: Path):
    return GraphResearchRecordStore(Path(profile_lease.profile_root), profile_lease=profile_lease)


__all__ = ["GraphResearchRecord", "GraphResearchRecordStore"]


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, Any]:
    """Verify a known Graph owner schema and its rows without migration or repair."""
    from aq_next.persistence.event_facts import verified_payload, verify_record_sequence

    tables = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
    )}
    if not tables:
        return {"validator_id": "GraphResearchRecordStore.archive_records/2", "result": "UNVERIFIED",
                "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN", "facts": {"record_count": 0}}
    user_version = db.execute("PRAGMA user_version").fetchone()[0]
    if user_version not in {0, 1, 2}:
        raise ValueError("PROFILE_BACKUP_GRAPH_SCHEMA_VERSION_UNKNOWN")
    schema_version = _graph_schema_version(db, user_version=user_version)
    counts = {name: db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
              for name in ("graph_records", "graph_executions")}
    scopes: dict[str, tuple[str, str, str, str]] = {}
    if schema_version == 2:
        for execution_id, request_hash, account_id, profile_id, profile_binding, scope_digest in db.execute(
            "SELECT execution_id,request_hash,account_id,profile_id,profile_binding,scope_digest "
            "FROM graph_execution_scopes ORDER BY execution_id"
        ):
            payload = {
                "schema": "AQN-GRAPH-EXECUTION-SCOPE/1",
                "execution_id": execution_id,
                "request_hash": request_hash,
                "account_id": account_id,
                "profile_id": profile_id,
                "profile_binding": profile_binding,
            }
            execution = db.execute(
                "SELECT request_hash FROM graph_executions WHERE execution_id=?", (execution_id,)
            ).fetchone()
            if (not execution_id or execution is None or execution[0] != request_hash
                    or not account_id or not profile_id or not _sha256_lower(profile_binding)
                    or not request_hash or digest(payload) != scope_digest):
                raise ValueError("PROFILE_BACKUP_GRAPH_SCOPE_INVALID")
            scopes[execution_id] = (account_id, profile_id, profile_binding, request_hash)
        counts["graph_execution_scopes"] = len(scopes)
    for execution_id, request_hash in db.execute("SELECT execution_id,request_hash FROM graph_executions"):
        if not execution_id or type(request_hash) is not str or not request_hash:
            raise ValueError("PROFILE_BACKUP_GRAPH_EXECUTION_INVALID")
    records_missing_scope = 0
    for record_id, snapshot_hash, raw, stored_hash, created_at in db.execute(
        "SELECT record_id,snapshot_hash,payload,payload_hash,created_at FROM graph_records ORDER BY created_at,record_id"
    ):
        payload = verified_payload(raw, stored_hash, error="GRAPH_RECORD_IMMUTABILITY_VIOLATION")
        if (payload.get("record_id") != record_id or payload.get("snapshot_hash") != snapshot_hash
                or payload.get("created_at") != created_at or not _sha256_lower(snapshot_hash)):
            raise ValueError("PROFILE_BACKUP_GRAPH_ROW_BINDING_INVALID")
        evidence = payload.get("graph_evidence")
        if type(evidence) is not dict:
            raise ValueError("PROFILE_BACKUP_GRAPH_ROW_BINDING_INVALID")
        execution_id = evidence.get("execution_id")
        if execution_id is not None:
            if type(execution_id) is not str or not execution_id:
                raise ValueError("PROFILE_BACKUP_GRAPH_ROW_BINDING_INVALID")
            request = db.execute(
                "SELECT request_hash FROM graph_executions WHERE execution_id=?", (execution_id,)
            ).fetchone()
            if request is None:
                raise ValueError("PROFILE_BACKUP_GRAPH_EXECUTION_REFERENCE_INVALID")
            if schema_version == 2 and execution_id not in scopes:
                records_missing_scope += 1
    if schema_version in {1, 2} and "event_record_heads" in {
        row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")
    }:
        verify_record_sequence(db, "graph_records")
    return {"validator_id": "GraphResearchRecordStore.archive_records/2", "result": "PASS",
            "facts": {"record_count": counts["graph_records"], "table_counts": counts,
                      "schema_result": "PASS", "schema_version": schema_version,
                      "row_chain_result": "PASS",
                      "scoped_execution_count": len(scopes),
                      "legacy_or_unscoped_record_count": records_missing_scope}}


def _sha256_lower(value: Any) -> bool:
    return (type(value) is str and len(value) == 64
            and all(character in "0123456789abcdef" for character in value))


def _graph_schema_objects(*, sequenced: bool, scoped: bool) -> tuple[tuple[Any, ...], ...]:
    from aq_next.persistence.event_facts import ensure_record_sequence

    with closing(sqlite3.connect(":memory:")) as expected_db:
        expected_db.execute(
            "CREATE TABLE IF NOT EXISTS graph_records (record_id TEXT PRIMARY KEY, snapshot_hash TEXT NOT NULL, "
            "payload TEXT NOT NULL, payload_hash TEXT NOT NULL, created_at TEXT NOT NULL)"
        )
        expected_db.execute(
            "CREATE TABLE IF NOT EXISTS graph_executions (execution_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL)"
        )
        if scoped:
            expected_db.execute(
                "CREATE TABLE IF NOT EXISTS graph_execution_scopes (execution_id TEXT PRIMARY KEY, request_hash TEXT NOT NULL, "
                "account_id TEXT NOT NULL, profile_id TEXT NOT NULL, profile_binding TEXT NOT NULL, "
                "scope_digest TEXT NOT NULL)"
            )
        if sequenced:
            expected_db.commit()
            ensure_record_sequence(expected_db, "graph_records")
        expected_db.execute("PRAGMA user_version=2" if scoped else "PRAGMA user_version=1")
        return tuple(tuple(row) for row in expected_db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
        ))


def _graph_schema_version(db: sqlite3.Connection, *, user_version: int) -> int:
    actual = tuple(tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ))
    tables = {row[1] for row in actual if row[0] == "table"}
    if not {"graph_records", "graph_executions"} <= tables:
        raise ValueError("PROFILE_BACKUP_GRAPH_SCHEMA_INVALID")
    for version in (2, 1):
        if version == 2 and user_version != 2:
            continue
        if version == 1 and user_version not in {0, 1}:
            continue
        for sequenced in (True, False):
            if version == 2 and not sequenced:
                continue
            expected = _graph_schema_objects(sequenced=sequenced, scoped=version == 2)
            if actual == expected:
                return version
    raise ValueError("PROFILE_BACKUP_GRAPH_SCHEMA_INVALID")


def _graph_schema_is_unmarked_v2_intermediate(db: sqlite3.Connection, user_version: int) -> bool:
    """Recognize only the exact in-writer V2 prefix between DDL and marker commits."""
    if user_version != 0:
        return False
    actual = tuple(tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%' ORDER BY name"
    ))
    return actual in {
        _graph_schema_objects(sequenced=False, scoped=True),
        _graph_schema_objects(sequenced=True, scoped=True),
    }


def verify_archive_references(
    db: sqlite3.Connection, references: list[dict[str, Any]], *,
    expected_account_id: str, expected_profile_id: str, expected_profile_binding: str,
) -> dict[str, Any]:
    """Resolve exact Graph archive rows through the original read-only owner."""
    validation = verify_profile_backup_connection(db)
    if validation.get("result") == "UNVERIFIED":
        if references:
            return {"result": "FAIL", "detail_code": "GRAPH_ARCHIVE_REFERENCE_MISSING"}
        return {"result": "UNVERIFIED", "detail_code": "GRAPH_ARCHIVE_OWNER_SCHEMA_UNVERIFIED"}
    scopes = {}
    if validation.get("facts", {}).get("schema_version") == 2:
        for execution_id, account_id, profile_id, profile_binding, request_hash in db.execute(
            "SELECT execution_id,account_id,profile_id,profile_binding,request_hash FROM graph_execution_scopes"
        ):
            scopes[execution_id] = (account_id, profile_id, profile_binding, request_hash)
    for reference in references:
        record_id = reference.get("id")
        row = db.execute(
            "SELECT payload,payload_hash FROM graph_records WHERE record_id=?", (record_id,)
        ).fetchone()
        if row is None:
            return {"result": "FAIL", "detail_code": "GRAPH_ARCHIVE_REFERENCE_MISSING"}
        payload = verified_payload(row[0], row[1], error="GRAPH_RECORD_IMMUTABILITY_VIOLATION")
        if digest(payload) != reference.get("digest"):
            return {"result": "FAIL", "detail_code": "GRAPH_ARCHIVE_REFERENCE_DIGEST_MISMATCH"}
        evidence = payload.get("graph_evidence")
        execution_id = evidence.get("execution_id") if type(evidence) is dict else None
        if type(execution_id) is not str or not execution_id:
            return {"result": "UNVERIFIED", "detail_code": "GRAPH_ARCHIVE_LEGACY_SCOPE_UNAVAILABLE"}
        scope = scopes.get(execution_id)
        if scope is None:
            detail = (
                "GRAPH_ARCHIVE_LEGACY_SCOPE_UNAVAILABLE"
                if validation.get("facts", {}).get("schema_version") == 1
                else "GRAPH_ARCHIVE_SCOPE_UNAVAILABLE"
            )
            return {"result": "UNVERIFIED", "detail_code": detail}
        if scope[:3] != (expected_account_id, expected_profile_id, expected_profile_binding):
            return {"result": "FAIL", "detail_code": "GRAPH_ARCHIVE_SCOPE_MISMATCH"}
    return {"result": "PASS", "detail_code": None}
