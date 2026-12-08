"""Durable references to imported bytes and their separate knowledge cutoffs.

The index confers no observed/synthetic origin or trading authority. Restoring a
view always requires revalidating its original bytes with the snapshot store.
"""
from contextlib import closing
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import sqlite3
from threading import RLock, local
from typing import Any

from .path_guard import assert_owned_directory, assert_sqlite_owned_paths
from .profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)


_IMPORT_VIEWS_SCHEMA_DDL = (
    "CREATE TABLE IF NOT EXISTS import_views("
    "view_id TEXT PRIMARY KEY, content_hash TEXT NOT NULL, cutoff TEXT NOT NULL)"
)


def _normalized_schema_sql(sql: str | None) -> str:
    parts = re.split(r"('(?:''|[^'])*')", sql or "")
    compact = "".join(
        part if part.startswith("'") else "".join(part.casefold().split())
        for part in parts
    ).rstrip(";")
    return compact.replace("createtableifnotexists", "createtable", 1)


def view_id(content_hash: str, cutoff: str) -> str:
    if not isinstance(content_hash, str) or not re.fullmatch(r"[0-9a-f]{64}", content_hash):
        raise ValueError("IMPORT_VIEW_HASH_INVALID")
    if not isinstance(cutoff, str) or len(cutoff) > 64:
        raise ValueError("IMPORT_VIEW_CUTOFF_INVALID")
    instant = datetime.fromisoformat(cutoff)
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ValueError("IMPORT_VIEW_CUTOFF_INVALID")
    body = json.dumps(["AQN-IMPORT-VIEW/1", content_hash, cutoff], separators=(",", ":"))
    return hashlib.sha256(body.encode("utf-8")).hexdigest()


class ImportViewIndex:
    def __init__(self, path: Path, *, profile_lease: ProfileLease):
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(profile_lease, path)
        self.path = self._profile_store_target

    @profile_store_operation
    def read(self):
        assert_owned_directory(self.path.parent, allow_missing=True)
        if assert_sqlite_owned_paths(self.path, allow_missing=True) is None:
            return ()
        with closing(sqlite3.connect(self.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            assert_sqlite_owned_paths(self.path)
            rows = db.execute("SELECT view_id,content_hash,cutoff FROM import_views ORDER BY rowid").fetchall()
        for key, content_hash, cutoff in rows:
            if key != view_id(content_hash, cutoff):
                raise ValueError("IMPORT_VIEW_INDEX_INVALID")
        return tuple(rows)

    @profile_store_commit
    def record(self, content_hash: str, cutoff: str):
        key = view_id(content_hash, cutoff)
        assert_owned_directory(self.path.parent, allow_missing=True)
        assert_sqlite_owned_paths(self.path, allow_missing=True)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        assert_owned_directory(self.path.parent)
        with closing(sqlite3.connect(self.path, timeout=10)) as db:
            assert_sqlite_owned_paths(self.path)
            db.execute("PRAGMA synchronous=FULL")
            with db:
                db.execute(_IMPORT_VIEWS_SCHEMA_DDL)
                db.execute("INSERT OR IGNORE INTO import_views VALUES(?,?,?)", (key, content_hash, cutoff))
                if db.execute("SELECT content_hash,cutoff FROM import_views WHERE view_id=?", (key,)).fetchone() != (content_hash, cutoff):
                    raise ValueError("IMPORT_VIEW_INDEX_CONFLICT")
        return key

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        if type(self) is not ImportViewIndex:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            if (
                type(facts) is not dict
                or facts.get("schema_result") != "PASS"
                or facts.get("index_row_result") != "PASS"
            ):
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _capture_profile_backup_v8_owner_row(
            owner_id="ImportViewIndex",
            schema_id="AQN-IMPORT-VIEW-INDEX/1",
            schema_version=1,
            owned_path="import_views.sqlite3",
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
        from aq_next.persistence.profile_backup import _recompute_profile_backup_v8_owner_row

        def validate(db: sqlite3.Connection, _account_id: str) -> dict[str, object]:
            result = verify_profile_backup_connection(db)
            facts = result.get("facts", {})
            if (
                type(facts) is not dict
                or facts.get("schema_result") != "PASS"
                or facts.get("index_row_result") != "PASS"
            ):
                return {"result": "UNVERIFIED"}
            return {"result": "PASS"}

        return _recompute_profile_backup_v8_owner_row(
            owner_id="ImportViewIndex",
            schema_id="AQN-IMPORT-VIEW-INDEX/1",
            schema_version=1,
            owned_path="import_views.sqlite3",
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            validator=validate,
        )

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id: str, target_snapshot_cut: object,
    ) -> dict[str, Any]:
        if type(self) is not ImportViewIndex:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        self._profile_lease.assert_snapshot_cut(target_snapshot_cut)
        owner_row = self.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=target_snapshot_cut,
            expected_account_id=expected_account_id,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        projection = owner_semantic_projection(
            owner_id="ImportViewIndex",
            owner_path="import_views.sqlite3",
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
        if cls is not ImportViewIndex:
            raise ValueError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        owner_row = cls.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_owned_path,
            expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
        )
        from aq_next.persistence.profile_backup_owner_successor import owner_semantic_projection

        return owner_semantic_projection(
            owner_id="ImportViewIndex",
            owner_path="import_views.sqlite3",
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
        if cls is not ImportViewIndex:
            raise ValueError("IMPORT_VIEW_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
            prepare_owner_successor,
        )

        material = prepare_owner_successor(
            owner_cls=cls,
            owner_id="ImportViewIndex",
            owner_path="import_views.sqlite3",
            error_cls=ValueError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            target_store_factory=_import_view_successor_target_store_factory,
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
            owner_seal=_PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_SEAL,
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
        with _PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_LOCK:
            _import_view_owner_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls, value, *, authority_verified_cut_evidence, restore_target_grant,
        target_profile_lease, target_snapshot_cut,
    ) -> None:
        if cls is not ImportViewIndex:
            raise ValueError("IMPORT_VIEW_ORIGINAL_OWNER_REQUIRED")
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
                or value.owner_id != "ImportViewIndex"
                or value.owner_seal is not _PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_LOCK:
                issued = _import_view_owner_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
            evidence = revalidation.source_evidence
            source_rows = [row for row in evidence.owners if row.owner_id == "ImportViewIndex"]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or len(source_rows) != 1
            ):
                raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE")
            fresh = prepare_owner_successor(
                owner_cls=cls,
                owner_id="ImportViewIndex",
                owner_path="import_views.sqlite3",
                error_cls=ValueError,
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                target_store_factory=_import_view_successor_target_store_factory,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="ImportViewIndex",
                error_cls=ValueError,
                material=facts["material"],
                fresh_material=fresh,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE")
        except Exception as exc:
            if isinstance(exc, ValueError) and str(exc).startswith("IMPORT_VIEW_OWNER_SUCCESSOR"):
                raise
            raise ValueError("IMPORT_VIEW_OWNER_SUCCESSOR_STALE") from exc


_PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_ISSUED = local()


def _import_view_owner_successor_registry() -> dict[int, tuple[object, dict[str, Any]]]:
    """Only inspect and prune ImportView proofs on their issuing thread."""
    registry = getattr(_PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_V8_IMPORT_VIEW_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _import_view_successor_target_store_factory(profile_lease: ProfileLease, target_path: Path):
    return ImportViewIndex(target_path, profile_lease=profile_lease)


def verify_profile_backup_connection(db: sqlite3.Connection) -> dict[str, object]:
    """Validate this index without initializing, migrating, or writing it.

    A locally valid index cannot prove its referenced bytes still exist in
    SnapshotStore, so the cross-store qualification remains UNVERIFIED.
    """
    objects = db.execute(
        "SELECT type,name,sql FROM sqlite_master "
        "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
    ).fetchall()
    if not objects:
        return {
            "validator_id": "ImportViewIndex.backup_connection/1",
            "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
            "facts": {
                "schema_result": "UNVERIFIED",
                "index_row_result": "UNVERIFIED",
                "snapshot_content_cross_reference": "UNVERIFIED",
                "view_count": 0,
            },
        }
    if {(row[0], row[1]) for row in objects} != {("table", "import_views")}:
        raise ValueError("PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID")
    if _normalized_schema_sql(objects[0][2]) != _normalized_schema_sql(_IMPORT_VIEWS_SCHEMA_DDL):
        raise ValueError("PROFILE_BACKUP_IMPORT_VIEW_SCHEMA_INVALID")

    rows = db.execute("SELECT view_id,content_hash,cutoff FROM import_views ORDER BY rowid").fetchall()
    for key, content_hash, cutoff in rows:
        try:
            expected = view_id(content_hash, cutoff)
        except (TypeError, ValueError) as exc:
            raise ValueError("PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID") from exc
        if key != expected:
            raise ValueError("PROFILE_BACKUP_IMPORT_VIEW_ROW_INVALID")
    return {
        "validator_id": "ImportViewIndex.backup_connection/1",
        "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_IMPORT_VIEW_SNAPSHOT_CROSS_REFERENCE_PENDING",
        "facts": {
            "schema_result": "PASS",
            "index_row_result": "PASS",
            "snapshot_content_cross_reference": "UNVERIFIED",
            "view_count": len(rows),
        },
    }
