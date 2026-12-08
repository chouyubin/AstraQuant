"""Mechanical support for original V8 owner successor callbacks.

Each registered owner module retains its own private seal, row registry, and
public callback methods. This module only validates common inputs, invokes the
original owner projections, and returns data-only comparison material.
"""

from __future__ import annotations

from dataclasses import asdict
import json
from pathlib import Path
from typing import Any, Callable

from aq_next.persistence.profile_lease import ProfileLease

MECHANICS_VERSION = "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-MECHANICS/1"


def _digest(value: object) -> str:
    from aq_next.persistence.profile_backup import _canonical, _sha256_bytes

    return _sha256_bytes(_canonical(value))


def owner_evidence_payload(value: object, *, owner_id: str, error_cls) -> dict[str, Any]:
    """Validate one exact source V8 owner row, without creating a capability."""
    from aq_next.persistence.profile_backup import ProfileBackupOwnerEvidence

    if type(value) is not ProfileBackupOwnerEvidence or value.owner_id != owner_id:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_ROW_INVALID")
    payload = {
        "owner_id": value.owner_id,
        "schema_id": value.schema_id,
        "schema_version": value.schema_version,
        "owned_paths": list(value.owned_paths),
        "disposition": value.disposition,
        "head_sha256": value.head_sha256,
        "validation_result": value.validation_result,
    }
    if (
        type(payload["schema_id"]) is not str
        or type(payload["schema_version"]) is not int
        or payload["schema_version"] < 1
        or type(value.owned_paths) is not tuple
        or any(type(path) is not str for path in value.owned_paths)
        or value.disposition not in {"INITIALIZED", "NOT_INITIALIZED"}
        or type(value.head_sha256) is not str
        or len(value.head_sha256) != 64
        or any(ch not in "0123456789abcdef" for ch in value.head_sha256)
        or value.validation_result != "PASS"
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_ROW_INVALID")
    return payload


def _owner_row_mapping(value: object, *, owner_id: str, owner_path: str, error_cls):
    required = {
        "owner_id", "schema_id", "schema_version", "owned_paths",
        "disposition", "head_sha256", "validation_result",
    }
    if type(value) is not dict or set(value) != required:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_OWNER_ROW_INVALID")
    row = dict(value)
    if (
        row["owner_id"] != owner_id
        or type(row["schema_id"]) is not str
        or type(row["schema_version"]) is not int
        or row["schema_version"] < 1
        or type(row["owned_paths"]) is not list
        or any(type(path) is not str for path in row["owned_paths"])
        or row["disposition"] not in {"INITIALIZED", "NOT_INITIALIZED"}
        or type(row["head_sha256"]) is not str
        or len(row["head_sha256"]) != 64
        or any(ch not in "0123456789abcdef" for ch in row["head_sha256"])
        or row["validation_result"] != "PASS"
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_OWNER_ROW_INVALID")
    expected_paths = {
        "INITIALIZED": [owner_path],
        "FILE_ABSENT": [],
        "SHARED_NAMESPACE_ABSENT": [owner_path],
    }
    if row["disposition"] == "INITIALIZED":
        paths_ok = row["owned_paths"] == expected_paths["INITIALIZED"]
    elif not row["owned_paths"]:
        paths_ok = row["owned_paths"] == expected_paths["FILE_ABSENT"]
    else:
        paths_ok = row["owned_paths"] == expected_paths["SHARED_NAMESPACE_ABSENT"]
    if not paths_ok:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_OWNER_PATHS_INVALID")
    return row


def _absence_kind(row: dict, *, owner_id: str, allow_shared_namespace_absence: bool, error_cls):
    if row["disposition"] == "INITIALIZED":
        return None
    kind = "FILE_ABSENT" if not row["owned_paths"] else "SHARED_NAMESPACE_ABSENT"
    if kind == "SHARED_NAMESPACE_ABSENT" and (
        not allow_shared_namespace_absence
        or owner_id not in {
            "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
            "RoundQuotaLedger",
        }
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SHARED_ABSENCE_INVALID")
    return kind


def _validate_projection(
    projection: object,
    *,
    owner_id: str,
    owner_path: str,
    error_cls,
    allow_shared_namespace_absence: bool,
):
    if type(projection) is not dict or set(projection) != {
        "owner_id", "owner_row", "disposition", "absence_kind", "semantic_payload",
    }:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_PROJECTION_INVALID")
    if projection["owner_id"] != owner_id or type(projection["semantic_payload"]) is not dict:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_PROJECTION_INVALID")
    owner_row = _owner_row_mapping(
        projection["owner_row"], owner_id=owner_id, owner_path=owner_path,
        error_cls=error_cls,
    )
    absence = _absence_kind(
        owner_row,
        owner_id=owner_id,
        allow_shared_namespace_absence=allow_shared_namespace_absence,
        error_cls=error_cls,
    )
    if (
        projection["disposition"] != owner_row["disposition"]
        or projection["absence_kind"] != absence
        or not projection["semantic_payload"]
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_PROJECTION_INVALID")
    return {
        "owner_id": owner_id,
        "owner_row": owner_row,
        "disposition": owner_row["disposition"],
        "absence_kind": absence,
        "semantic_payload": json.loads(json.dumps(
            projection["semantic_payload"], ensure_ascii=True, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        )),
    }


def owner_semantic_projection(
    *,
    owner_id: str,
    owner_path: str,
    path: str | Path,
    owner_row: object,
    immutable: bool,
    error_cls,
    table_names=None,
    object_names=None,
    sequence_table_names=(),
    allow_shared_namespace_absence: bool = False,
) -> dict[str, Any]:
    """Return complete stable semantics after the original owner validates a row."""
    from aq_next.persistence.profile_backup import (
        _canonical,
        _sha256_bytes,
        _v8_open_readonly_database,
        _v8_sqlite_semantic_payload,
    )

    row = _owner_row_mapping(
        owner_row, owner_id=owner_id, owner_path=owner_path, error_cls=error_cls,
    )
    absence = _absence_kind(
        row,
        owner_id=owner_id,
        allow_shared_namespace_absence=allow_shared_namespace_absence,
        error_cls=error_cls,
    )
    if absence is not None:
        payload = {
            "schema": "AQN-PROFILE-BACKUP-OWNER-ABSENCE-SEMANTIC/1",
            "owner_id": owner_id,
            "disposition": row["disposition"],
            "absence_kind": absence,
            "owned_path": owner_path,
        }
    else:
        from contextlib import closing

        with closing(_v8_open_readonly_database(Path(path), immutable=immutable)) as db:
            payload = _v8_sqlite_semantic_payload(
                db,
                owner_id=owner_id,
                schema_id=row["schema_id"],
                schema_version=row["schema_version"],
                table_names=table_names,
                object_names=object_names,
                sequence_table_names=sequence_table_names,
            )
        if _sha256_bytes(_canonical(payload)) != row["head_sha256"]:
            raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SEMANTIC_HEAD_MISMATCH")
    return {
        "owner_id": owner_id,
        "owner_row": row,
        "disposition": row["disposition"],
        "absence_kind": absence,
        "semantic_payload": payload,
    }


def issued_row_snapshot(value: object) -> tuple[bytes, tuple[object, ...]]:
    """Freeze full checkpoint bytes and every scalar binding of one issued row."""
    from aq_next.persistence.profile_backup import (
        ProfileBackupOwnerSuccessorRow,
        _canonical,
        _profile_backup_owner_successor_checkpoint_row_payload,
    )

    if type(value) is not ProfileBackupOwnerSuccessorRow:
        raise ValueError("PROFILE_BACKUP_OWNER_SUCCESSOR_ROW_INVALID")
    checkpoint_bytes = _canonical(
        _profile_backup_owner_successor_checkpoint_row_payload(value.checkpoint_row),
    )
    root = value.target_root_identity
    scalars = (
        value.owner_id,
        value.stable_target_semantic_head,
        value.current_target_proof_head,
        value.target_profile_id,
        value.target_account_id,
        value.target_profile_binding,
        root.profile_binding_sha256,
        root.volume_id,
        root.file_id,
        value.source_cut_id,
        value.source_cut_receipt_sha256,
        value.source_manifest_sha256,
        value.grant_id,
        value.grant_sha256,
        value.stopped_marker_sha256,
        value.target_lease_generation,
        id(value.owner_seal),
        id(value._target_profile_lease),
        id(value._target_snapshot_cut),
        id(value.checkpoint_row),
    )
    return checkpoint_bytes, scalars


def _source_target_context(
    *,
    owner_id: str,
    owner_path: str,
    error_cls,
    authority_verified_cut_evidence,
    authority_verified_owner_row,
    restore_target_grant,
    bundle_dir,
    target_profile_lease,
    target_snapshot_cut,
):
    from aq_next.persistence.profile_backup import (
        MANIFEST_SCHEMA_V8,
        ProfileBackupCutEvidence,
        ProfileBackupRootIdentity,
        _v8_source_root_identity,
    )
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutReceipt,
        ProfileCutRevalidation,
        ProfileRestoreTargetGrant,
        _assert_profile_cut_revalidation_issued,
    )

    if (
        type(authority_verified_cut_evidence) is not ProfileCutRevalidation
        or type(restore_target_grant) is not ProfileRestoreTargetGrant
        or type(target_profile_lease) is not ProfileLease
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_CONTEXT_INVALID")
    revalidation = _assert_profile_cut_revalidation_issued(authority_verified_cut_evidence)
    evidence = revalidation.source_evidence
    receipt = revalidation.receipt
    source_owner_row = owner_evidence_payload(
        authority_verified_owner_row, owner_id=owner_id, error_cls=error_cls,
    )
    if (
        type(evidence) is not ProfileBackupCutEvidence
        or type(evidence.source_root_identity) is not ProfileBackupRootIdentity
        or type(receipt) is not ProfileCutReceipt
        or evidence.manifest_schema != MANIFEST_SCHEMA_V8
        or receipt.scope != "PRODUCTION"
        or receipt.manifest_schema != evidence.manifest_schema
        or evidence.manifest_sha256 != receipt.manifest_sha256
        or evidence.inventory_sha256 != receipt.inventory_sha256
        or evidence.profile_id != receipt.profile_id
        or evidence.account_id != receipt.account_id
        or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
        or evidence.source_root_identity.profile_binding_sha256
        != evidence.profile_binding_sha256
        or evidence.source_root_identity.volume_id != receipt.source_volume_id
        or evidence.source_root_identity.file_id != receipt.source_file_id
        or evidence.lease_cut_generation != receipt.lease_cut_generation
        or evidence.owner_evidence_sha256 != receipt.owner_evidence_sha256
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_CUT_INVALID")
    expected_source_paths = {
        "INITIALIZED": [owner_path],
        "FILE_ABSENT": [],
        "SHARED_NAMESPACE_ABSENT": [owner_path],
    }
    source_absence = (
        None if authority_verified_owner_row.disposition == "INITIALIZED"
        else "FILE_ABSENT" if not authority_verified_owner_row.owned_paths
        else "SHARED_NAMESPACE_ABSENT"
    )
    if (
        authority_verified_owner_row.disposition not in {"INITIALIZED", "NOT_INITIALIZED"}
        or list(authority_verified_owner_row.owned_paths)
        != expected_source_paths[
            "INITIALIZED" if source_absence is None else source_absence
        ]
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_PATHS_INVALID")
    source_rows = [row for row in evidence.owners if row.owner_id == owner_id]
    if (
        len(source_rows) != 1
        or owner_evidence_payload(
            source_rows[0], owner_id=owner_id, error_cls=error_cls,
        ) != source_owner_row
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH")

    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
    target_root_record = _v8_source_root_identity(target_profile_lease)
    target_root_identity = ProfileBackupRootIdentity(**target_root_record)
    receipt_sha256 = _digest(asdict(receipt))
    grant_sha256 = _digest(asdict(restore_target_grant))
    if (
        restore_target_grant.scope != "PRODUCTION"
        or restore_target_grant.authority_id != receipt.authority_id
        or restore_target_grant.key_id != receipt.key_id
        or restore_target_grant.cut_id != receipt.cut_id
        or restore_target_grant.cut_generation != receipt.cut_generation
        or restore_target_grant.cut_receipt_sha256 != receipt_sha256
        or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
        or restore_target_grant.profile_id != evidence.profile_id
        or restore_target_grant.account_id != evidence.account_id
        or restore_target_grant.source_profile_binding != evidence.profile_binding_sha256
        or restore_target_grant.target_profile_binding != target_root_identity.profile_binding_sha256
        or restore_target_grant.staging_root_device != int(target_root_identity.volume_id)
        or restore_target_grant.staging_root_file_id != int(target_root_identity.file_id)
        or type(restore_target_grant.marker_sha256) is not str
        or len(restore_target_grant.marker_sha256) != 64
        or any(ch not in "0123456789abcdef" for ch in restore_target_grant.marker_sha256)
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_TARGET_BINDING_INVALID")
    return {
        "revalidation": revalidation,
        "evidence": evidence,
        "receipt": receipt,
        "source_owner_row": source_owner_row,
        "source_absence_kind": source_absence,
        "bundle_root": Path(bundle_dir).expanduser().absolute(),
        "source_path": Path(bundle_dir).expanduser().absolute() / owner_path,
        "target_root_record": target_root_record,
        "target_root_identity": target_root_identity,
        "receipt_sha256": receipt_sha256,
        "grant_sha256": grant_sha256,
        "target_lease_generation": target_snapshot_cut.generation,
    }


def _target_owner_path(*, owner_path: str, error_cls, target_profile_lease: ProfileLease):
    root = Path(target_profile_lease.profile_root).absolute()
    target_path = target_profile_lease.assert_store_path(root / owner_path)
    if target_path.relative_to(root).as_posix() != owner_path:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_TARGET_PATH_INVALID")
    return target_path


def _assert_owner_projections_match(
    source_projection: dict[str, Any],
    target_projection: dict[str, Any],
    *,
    owner_id: str,
    error_cls,
) -> None:
    from aq_next.persistence.profile_backup import _canonical

    if (
        source_projection["owner_id"] != owner_id
        or target_projection["owner_id"] != owner_id
        or source_projection["disposition"] != target_projection["disposition"]
        or source_projection["absence_kind"] != target_projection["absence_kind"]
        or _canonical(source_projection["semantic_payload"])
        != _canonical(target_projection["semantic_payload"])
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SEMANTIC_MISMATCH")


def prepare_owner_successor(
    *,
    owner_cls,
    owner_id: str,
    owner_path: str,
    error_cls,
    authority_verified_cut_evidence,
    authority_verified_owner_row,
    restore_target_grant,
    bundle_dir,
    target_profile_lease,
    target_snapshot_cut,
    target_store_factory: Callable[[ProfileLease, Path], object],
    allow_shared_namespace_absence: bool = False,
) -> dict[str, Any]:
    """Return a full comparison draft; the original owner issues its own row."""
    from aq_next.persistence.profile_backup import (
        ProfileBackupOwnerSuccessorCheckpointRow,
        _PROFILE_BACKUP_V8_RISK_OWNER_IDS,
        _canonical,
        _sha256_bytes,
    )
    from aq_next.persistence.sqlite_schema import _encode_v8_risk_witness_for_archive

    try:
        context = _source_target_context(
            owner_id=owner_id,
            owner_path=owner_path,
            error_cls=error_cls,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        evidence = context["evidence"]
        projection_kwargs = {
            "cold_owned_path": context["source_path"],
            "expected_account_id": evidence.account_id,
            "source_root_identity": asdict(evidence.source_root_identity),
            "profile_lease_generation": evidence.lease_cut_generation,
        }
        strategy_reference_context = None
        archived_risk_sqlite_version = None
        if owner_id in _PROFILE_BACKUP_V8_RISK_OWNER_IDS and context["source_absence_kind"] != "FILE_ABSENT":
            from aq_next.persistence.profile_backup import (
                _read_authority_bound_v8_manifest,
                _v8_archived_risk_sqlite_version,
            )

            manifest = _read_authority_bound_v8_manifest(
                context["bundle_root"],
                expected_manifest_sha256=evidence.manifest_sha256,
                expected_profile_id=evidence.profile_id,
                expected_account_id=evidence.account_id,
                expected_profile_binding_sha256=evidence.profile_binding_sha256,
                expected_source_root_identity=asdict(evidence.source_root_identity),
            )
            archived_risk_sqlite_version = _v8_archived_risk_sqlite_version(manifest["objects"])
            if archived_risk_sqlite_version is None:
                raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID")
        if owner_id == "StrategyWorkspaceStore":
            from aq_next.persistence.profile_backup import (
                _strategy_workspace_archive_reference_context_from_bundle,
            )

            strategy_reference_context = (
                _strategy_workspace_archive_reference_context_from_bundle(
                    context["bundle_root"],
                    expected_manifest_sha256=evidence.manifest_sha256,
                    expected_profile_id=evidence.profile_id,
                    expected_account_id=evidence.account_id,
                    expected_profile_binding_sha256=evidence.profile_binding_sha256,
                    expected_source_root_identity=asdict(evidence.source_root_identity),
                )
            )
            projection_kwargs["reference_context"] = strategy_reference_context
        with _encode_v8_risk_witness_for_archive(archived_risk_sqlite_version):
            source_projection = owner_cls.recompute_profile_backup_v8_owner_semantic_projection(
                **projection_kwargs,
            )
        source_projection = _validate_projection(
            source_projection,
            owner_id=owner_id,
            owner_path=owner_path,
            error_cls=error_cls,
            allow_shared_namespace_absence=allow_shared_namespace_absence,
        )
        if source_projection["owner_row"] != context["source_owner_row"]:
            raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_PROJECTION_MISMATCH")

        target_path = _target_owner_path(
            owner_path=owner_path,
            error_cls=error_cls,
            target_profile_lease=target_profile_lease,
        )
        target_store = target_store_factory(target_profile_lease, target_path)
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        target_projection_kwargs = {
            "expected_account_id": evidence.account_id,
            "target_snapshot_cut": target_snapshot_cut,
        }
        if strategy_reference_context is not None:
            target_projection_kwargs["reference_context"] = strategy_reference_context
        with _encode_v8_risk_witness_for_archive(archived_risk_sqlite_version):
            target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
                **target_projection_kwargs,
            )
        target_projection = _validate_projection(
            target_projection,
            owner_id=owner_id,
            owner_path=owner_path,
            error_cls=error_cls,
            allow_shared_namespace_absence=allow_shared_namespace_absence,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        _assert_owner_projections_match(
            source_projection,
            target_projection,
            owner_id=owner_id,
            error_cls=error_cls,
        )

        source_payload = json.loads(_canonical(source_projection["semantic_payload"]))
        target_payload = json.loads(_canonical(target_projection["semantic_payload"]))
        source_semantic_sha256 = _sha256_bytes(_canonical(source_payload))
        target_semantic_sha256 = _sha256_bytes(_canonical(target_payload))
        checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
            schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
            policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
            owner_id=owner_id,
            source_disposition=source_projection["disposition"],
            source_absence_kind=source_projection["absence_kind"],
            target_disposition=target_projection["disposition"],
            target_absence_kind=target_projection["absence_kind"],
            source_semantic_payload=source_payload,
            target_semantic_payload=target_payload,
            source_semantic_sha256=source_semantic_sha256,
            target_semantic_sha256=target_semantic_sha256,
            comparison_kind=(
                "EXACT_ABSENCE_MATCH"
                if source_projection["absence_kind"] is not None
                else "EXACT_SEMANTIC_MATCH"
            ),
            source_owner_head_sha256=context["source_owner_row"]["head_sha256"],
            target_owner_head_sha256=target_semantic_sha256,
            path_rebindings=(),
        )
        target_owner_row = target_projection["owner_row"]
        return {
            "context": context,
            "source_projection": source_projection,
            "target_projection": target_projection,
            "source_semantic_payload": source_payload,
            "target_semantic_payload": target_payload,
            "checkpoint_row": checkpoint_row,
            "stable_target_semantic_head": target_semantic_sha256,
            "current_target_proof_head": target_owner_row["head_sha256"],
            "target_store": target_store,
        }
    except error_cls:
        raise
    except Exception as exc:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_UNVERIFIED") from exc


def assert_owner_successor_material_current(
    *,
    value,
    owner_id: str,
    error_cls,
    material: dict,
    fresh_material: dict,
    restore_target_grant,
    target_profile_lease,
    target_snapshot_cut,
) -> None:
    """Compare a fresh data-only draft to one row after owner seal checks."""
    from aq_next.persistence.profile_backup import (
        ProfileBackupOwnerSuccessorRow,
        _canonical,
        _profile_backup_owner_successor_checkpoint_row_payload,
    )

    if type(value) is not ProfileBackupOwnerSuccessorRow:
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_STALE")
    context = fresh_material["context"]
    target_row = fresh_material["target_projection"]["owner_row"]
    checkpoint_row = fresh_material["checkpoint_row"]
    if (
        value.owner_id != owner_id
        or _canonical(_profile_backup_owner_successor_checkpoint_row_payload(
            value.checkpoint_row,
        )) != _canonical(_profile_backup_owner_successor_checkpoint_row_payload(
            checkpoint_row,
        ))
        or value.stable_target_semantic_head
        != fresh_material["stable_target_semantic_head"]
        or value.current_target_proof_head
        != fresh_material["current_target_proof_head"]
        or value.target_profile_id != restore_target_grant.profile_id
        or value.target_account_id != restore_target_grant.account_id
        or value.target_profile_binding
        != context["target_root_identity"].profile_binding_sha256
        or value.target_root_identity != context["target_root_identity"]
        or value.source_cut_id != context["receipt"].cut_id
        or value.source_cut_receipt_sha256 != context["receipt_sha256"]
        or value.source_manifest_sha256 != context["evidence"].manifest_sha256
        or value.grant_id != restore_target_grant.grant_id
        or value.grant_sha256 != context["grant_sha256"]
        or value.stopped_marker_sha256 != restore_target_grant.marker_sha256
        or value.target_lease_generation != target_snapshot_cut.generation
        or value._target_profile_lease is not target_profile_lease
        or value._target_snapshot_cut is not target_snapshot_cut
        or target_row != material["target_projection"]["owner_row"]
        or fresh_material["target_projection"]["semantic_payload"]
        != material["target_projection"]["semantic_payload"]
        or fresh_material["source_projection"] != material["source_projection"]
    ):
        raise error_cls("PROFILE_BACKUP_OWNER_SUCCESSOR_STALE")
    target_profile_lease.assert_snapshot_cut(target_snapshot_cut)


__all__ = [
    "MECHANICS_VERSION",
    "assert_owner_successor_material_current",
    "issued_row_snapshot",
    "owner_evidence_payload",
    "owner_semantic_projection",
    "prepare_owner_successor",
]
