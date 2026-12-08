"""V8 owner-row parser tests; synthetic rows here are never cut qualification."""

from __future__ import annotations

import hashlib
import importlib
import json
import sqlite3
from contextlib import closing
from dataclasses import asdict, fields, replace
from pathlib import Path
import uuid
import weakref

import pytest

from aq_next.persistence import profile_backup
from aq_next.persistence.profile_backup import (
    MANIFEST_SCHEMA_V8,
    ProfileBackupError,
    ProfileBackupReceipt,
    _PROFILE_BACKUP_V8_OWNER_IDS,
    _PROFILE_BACKUP_V8_OWNER_PATHS,
    _capture_profile_backup_v8_owner_rows,
    _recompute_profile_backup_v8_owner_rows,
    _v8_missing_store_paths_proven,
    _v8_source_root_identity,
    _profile_backup_cut_evidence,
    _v8_owner_evidence_from_records,
    verify_profile_backup,
    verify_profile_backup_cut,
)
from aq_next.persistence.profile_lease import ProfileLeaseError


def _synthetic_owner_records() -> list[dict[str, object]]:
    by_path: dict[str, dict[str, object]] = {}
    for owner_id in sorted(_PROFILE_BACKUP_V8_OWNER_IDS):
        path = _PROFILE_BACKUP_V8_OWNER_PATHS[owner_id]
        record = by_path.setdefault(path, {"relative_path": path, "validator_results": []})
        result = record["validator_results"]
        assert isinstance(result, list)
        result.append({
            "owner_id": owner_id,
            "schema_id": f"CONTROLLED/{owner_id}/1",
            "schema_version": 1,
            "owned_paths": [path],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(owner_id.encode()).hexdigest(),
            "validation_result": "PASS",
        })
    return list(by_path.values())


def _v8_manifest() -> dict[str, object]:
    binding = "1" * 64
    return {
        "schema": MANIFEST_SCHEMA_V8,
        "status": "INCOMPLETE",
        "backup_id": str(uuid.uuid4()),
        "captured_at_utc": "2026-10-11T00:00:00Z",
        "inventory_contract_id": profile_backup.INVENTORY_CONTRACT,
        "source": {
            "profile_id": "controlled-profile@1",
            "account_id": "controlled-account@1",
            "profile_binding_sha256": binding,
            "root_identity": {
                "profile_binding_sha256": binding,
                "volume_id": "controlled-volume",
                "file_id": "controlled-file",
            },
        },
        "cut": {
            "contract_id": profile_backup.SNAPSHOT_BARRIER,
            "asserted_before_inventory": True,
            "asserted_before_manifest": True,
            "token_serialized": False,
            "capture_time_basis": "PROCESS_DIAGNOSTIC_UNTRUSTED",
            "lease_cut_generation": 1,
        },
        "objects": [],
        "owner_cut_rows": [],
        "references": [],
        "excluded": [],
        "unclassified": [],
        "issues": [],
    }


def _successor_checkpoint() -> profile_backup.ProfileBackupOwnerSuccessorCheckpoint:
    checkpoint_rows = []
    for owner_id in sorted(_PROFILE_BACKUP_V8_OWNER_IDS):
        semantic = {
            "schema_id": f"CONTROLLED-SEMANTICS/{owner_id}/1",
            "persisted_facts": {"owner_id": owner_id, "entries": []},
        }
        semantic_sha = profile_backup._sha256_bytes(profile_backup._canonical(semantic))
        checkpoint_rows.append(profile_backup.ProfileBackupOwnerSuccessorCheckpointRow(
            schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
            policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
            owner_id=owner_id,
            source_disposition="INITIALIZED",
            source_absence_kind=None,
            target_disposition="INITIALIZED",
            target_absence_kind=None,
            source_semantic_payload=semantic,
            target_semantic_payload=semantic,
            source_semantic_sha256=semantic_sha,
            target_semantic_sha256=semantic_sha,
            comparison_kind="EQUAL_STABLE_SEMANTICS",
            source_owner_head_sha256=hashlib.sha256(
                f"source:{owner_id}".encode()
            ).hexdigest(),
            target_owner_head_sha256=hashlib.sha256(
                f"stable-target:{owner_id}".encode()
            ).hexdigest(),
            path_rebindings=(),
        ))
    source_binding = "1" * 64
    target_binding = "2" * 64
    return profile_backup.ProfileBackupOwnerSuccessorCheckpoint(
        schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT/1",
        policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
        transition_kind="INITIAL_STOPPED_ADOPTION",
        cut_id="controlled-cut-1",
        cut_receipt_sha256="3" * 64,
        source_manifest_sha256="4" * 64,
        source_profile_id="controlled-profile@1",
        source_account_id="controlled-account@1",
        source_profile_binding=source_binding,
        source_root_identity=profile_backup.ProfileBackupRootIdentity(
            source_binding, "source-volume", "source-file",
        ),
        source_lease_generation=7,
        target_profile_id="controlled-profile@1",
        target_account_id="controlled-account@1",
        target_profile_binding=target_binding,
        target_root_identity=profile_backup.ProfileBackupRootIdentity(
            target_binding, "target-volume", "target-file",
        ),
        grant_id="controlled-grant-1",
        grant_sha256="5" * 64,
        stopped_marker_sha256="6" * 64,
        stopped_state="STOPPED",
        owner_rows=tuple(checkpoint_rows),
    )


def test_legacy_receipt_constructor_keeps_default_cut_receipt():
    receipt = ProfileBackupReceipt("INCOMPLETE", "bundle", False, None, ())
    assert receipt.cut_receipt is None


def test_successor_checkpoint_roundtrips_full_stable_semantic_payloads():
    checkpoint = _successor_checkpoint()
    payload = profile_backup._profile_backup_owner_successor_checkpoint_payload(checkpoint)

    assert set(payload) == profile_backup._OWNER_SUCCESSOR_CHECKPOINT_FIELDS
    assert len(payload["owner_rows"]) == 16
    assert all(
        set(row) == profile_backup._OWNER_SUCCESSOR_CHECKPOINT_ROW_FIELDS
        for row in payload["owner_rows"]
    )
    assert profile_backup._profile_backup_owner_successor_checkpoint_payload(
        profile_backup._profile_backup_owner_successor_checkpoint_from_payload(payload)
    ) == payload
    assert "target_lease_generation" not in payload
    assert "owner_seal" not in payload


def test_successor_dispatch_registry_is_sorted_and_checkpoint_rejects_old_dispatch_order():
    dispatch_ids = tuple(
        owner_id for owner_id, _module_name, _class_name
        in profile_backup._PROFILE_BACKUP_V8_OWNER_CLASS_SPECS
    )
    assert dispatch_ids == tuple(sorted(_PROFILE_BACKUP_V8_OWNER_IDS))
    assert set(dispatch_ids) == _PROFILE_BACKUP_V8_OWNER_IDS

    checkpoint = _successor_checkpoint()
    assert tuple(row.owner_id for row in checkpoint.owner_rows) == dispatch_ids
    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_CHECKPOINT_INVALID"):
        replace(checkpoint, owner_rows=tuple(reversed(checkpoint.owner_rows)))


def test_successor_checkpoint_semantic_payload_is_detached_and_read_only():
    semantic = {"facts": ["first"]}
    semantic_sha = profile_backup._sha256_bytes(profile_backup._canonical(semantic))
    owner_id = "PaperLedgerStore"
    row = profile_backup.ProfileBackupOwnerSuccessorCheckpointRow(
        schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
        policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
        owner_id=owner_id,
        source_disposition="INITIALIZED",
        source_absence_kind=None,
        target_disposition="INITIALIZED",
        target_absence_kind=None,
        source_semantic_payload=semantic,
        target_semantic_payload=semantic,
        source_semantic_sha256=semantic_sha,
        target_semantic_sha256=semantic_sha,
        comparison_kind="EQUAL_STABLE_SEMANTICS",
        source_owner_head_sha256="7" * 64,
        target_owner_head_sha256="8" * 64,
        path_rebindings=(),
    )
    semantic["facts"].append("caller-mutation")

    assert profile_backup._profile_backup_owner_successor_checkpoint_row_payload(row)[
        "source_semantic_payload"
    ] == {"facts": ["first"]}
    with pytest.raises(TypeError):
        row.source_semantic_payload["new"] = "mutation"


@pytest.mark.parametrize("mutate", [
    lambda payload: payload.update(unrecognized="field"),
    lambda payload: payload.pop("owner_rows"),
    lambda payload: payload.update(target_lease_generation=7),
    lambda payload: payload["owner_rows"].pop(),
    lambda payload: payload["owner_rows"].reverse(),
    lambda payload: payload.update(source_lease_generation=True),
    lambda payload: payload["owner_rows"][0].update(extra_fact="no"),
    lambda payload: payload["owner_rows"][0].update(target_owner_head_sha256="short"),
])
def test_successor_checkpoint_parser_rejects_shape_and_type_drift(mutate):
    payload = profile_backup._profile_backup_owner_successor_checkpoint_payload(
        _successor_checkpoint(),
    )
    mutate(payload)

    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_CHECKPOINT_INVALID"):
        profile_backup._profile_backup_owner_successor_checkpoint_from_payload(payload)


def test_checkpoint_parser_does_not_issue_current_owner_proof():
    checkpoint = _successor_checkpoint()

    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_EVIDENCE_UNVERIFIED"):
        profile_backup._assert_profile_backup_owner_successor_evidence_issued(checkpoint)


def test_successor_owner_row_separates_stable_head_from_cut_bound_proof_head(
    tmp_path, isolated_profile_lease_factory,
):
    checkpoint = _successor_checkpoint()
    target_lease = isolated_profile_lease_factory(tmp_path / "target-profile")
    checkpoint_row = checkpoint.owner_rows[0]
    proof_head = "9" * 64
    assert proof_head != checkpoint_row.target_owner_head_sha256

    with target_lease.snapshot_barrier(timeout_seconds=2.0) as target_cut:
        current = profile_backup.ProfileBackupOwnerSuccessorRow(
            checkpoint_row=checkpoint_row,
            stable_target_semantic_head=checkpoint_row.target_owner_head_sha256,
            current_target_proof_head=proof_head,
            target_profile_id=checkpoint.target_profile_id,
            target_account_id=checkpoint.target_account_id,
            target_profile_binding=checkpoint.target_profile_binding,
            target_root_identity=checkpoint.target_root_identity,
            source_cut_id=checkpoint.cut_id,
            source_cut_receipt_sha256=checkpoint.cut_receipt_sha256,
            source_manifest_sha256=checkpoint.source_manifest_sha256,
            grant_id=checkpoint.grant_id,
            grant_sha256=checkpoint.grant_sha256,
            stopped_marker_sha256=checkpoint.stopped_marker_sha256,
            target_lease_generation=target_cut.generation,
            owner_seal=object(),
            _target_profile_lease=target_lease,
            _target_snapshot_cut=target_cut,
        )
        assert current.stable_target_semantic_head == checkpoint_row.target_owner_head_sha256
        assert current.current_target_proof_head == proof_head
        assert current._target_snapshot_cut is target_cut
        assert weakref.ref(current)() is current
        assert tuple(item.name for item in fields(current)) == (
            "checkpoint_row",
            "stable_target_semantic_head",
            "current_target_proof_head",
            "target_profile_id",
            "target_account_id",
            "target_profile_binding",
            "target_root_identity",
            "source_cut_id",
            "source_cut_receipt_sha256",
            "source_manifest_sha256",
            "grant_id",
            "grant_sha256",
            "stopped_marker_sha256",
            "target_lease_generation",
            "owner_seal",
            "_target_profile_lease",
            "_target_snapshot_cut",
        )
        assert tuple(asdict(current.checkpoint_row)) == tuple(
            item.name for item in fields(current.checkpoint_row)
        )
        from aq_next.persistence.profile_backup_owner_successor import issued_row_snapshot

        issued_snapshot = issued_row_snapshot(current)
        checkpoint_row = current.checkpoint_row
        rebind = profile_backup.OwnerPathRebinding(
            schema_id="CONTROLLED-REBIND/1",
            owner_id=checkpoint_row.owner_id,
            field_path="persisted.binding",
            relative_path=_PROFILE_BACKUP_V8_OWNER_PATHS[checkpoint_row.owner_id],
            source_binding_sha256="7" * 64,
            target_binding_sha256="8" * 64,
            owner_operation_id="controlled-operation",
            owner_operation_schema_id="CONTROLLED-REBIND-OPERATION/1",
            source_proof_sha256="9" * 64,
            target_lease_generation=target_cut.generation,
            owner_seal="controlled-owner-seal",
        )
        mutations = (
            ("comparison_kind", "ALTERED_COMPARISON"),
            ("source_semantic_sha256", "a" * 64),
            ("source_semantic_payload", {"tampered": True}),
            ("path_rebindings", (rebind,)),
        )
        for field_name, changed_value in mutations:
            original_value = getattr(checkpoint_row, field_name)
            object.__setattr__(checkpoint_row, field_name, changed_value)
            assert issued_row_snapshot(current) != issued_snapshot
            object.__setattr__(checkpoint_row, field_name, original_value)
            assert issued_row_snapshot(current) == issued_snapshot
        original_cut_id = current.source_cut_id
        object.__setattr__(current, "source_cut_id", "tampered-cut")
        assert issued_row_snapshot(current) != issued_snapshot
        object.__setattr__(current, "source_cut_id", original_cut_id)
        assert issued_row_snapshot(current) == issued_snapshot

    with pytest.raises(ProfileLeaseError):
        target_lease.assert_snapshot_cut(current._target_snapshot_cut)
    target_lease.close()


def test_successor_owner_absence_requires_empty_path_and_reproduces_exact_absence():
    from aq_next.persistence.profile_backup_owner_successor import (
        _assert_owner_projections_match,
        _validate_projection,
    )

    owner_id = "KnowledgeStore"
    owner_path = "research-knowledge.sqlite3"

    def absent_projection(head: str):
        return _validate_projection(
            {
                "owner_id": owner_id,
                "owner_row": {
                    "owner_id": owner_id,
                    "schema_id": "AQN-KNOWLEDGE/1",
                    "schema_version": 1,
                    "owned_paths": [],
                    "disposition": "NOT_INITIALIZED",
                    "head_sha256": head,
                    "validation_result": "PASS",
                },
                "disposition": "NOT_INITIALIZED",
                "absence_kind": "FILE_ABSENT",
                "semantic_payload": {
                    "schema": "AQN-PROFILE-BACKUP-OWNER-ABSENCE-SEMANTIC/1",
                    "owner_id": owner_id,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "owned_path": owner_path,
                },
            },
            owner_id=owner_id,
            owner_path=owner_path,
            error_cls=ValueError,
            allow_shared_namespace_absence=False,
        )

    source = absent_projection("1" * 64)
    target = absent_projection("2" * 64)
    _assert_owner_projections_match(source, target, owner_id=owner_id, error_cls=ValueError)

    initialized_target = _validate_projection(
        {
            "owner_id": owner_id,
            "owner_row": {
                "owner_id": owner_id,
                "schema_id": "AQN-KNOWLEDGE/1",
                "schema_version": 1,
                "owned_paths": [owner_path],
                "disposition": "INITIALIZED",
                "head_sha256": "3" * 64,
                "validation_result": "PASS",
            },
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {"schema": "INITIALIZED", "owner_id": owner_id},
        },
        owner_id=owner_id,
        owner_path=owner_path,
        error_cls=ValueError,
        allow_shared_namespace_absence=False,
    )
    with pytest.raises(ValueError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_SEMANTIC_MISMATCH"):
        _assert_owner_projections_match(
            source, initialized_target, owner_id=owner_id, error_cls=ValueError,
        )


def test_successor_shared_absence_is_limited_to_optional_risk_owners():
    from aq_next.persistence.profile_backup_owner_successor import _validate_projection

    def shared_projection(owner_id: str):
        return _validate_projection(
            {
                "owner_id": owner_id,
                "owner_row": {
                    "owner_id": owner_id,
                    "schema_id": "CONTROLLED/1",
                    "schema_version": 1,
                    "owned_paths": ["paper-risk.sqlite3"],
                    "disposition": "NOT_INITIALIZED",
                    "head_sha256": "4" * 64,
                    "validation_result": "PASS",
                },
                "disposition": "NOT_INITIALIZED",
                "absence_kind": "SHARED_NAMESPACE_ABSENT",
                "semantic_payload": {
                    "schema": "AQN-PROFILE-BACKUP-OWNER-ABSENCE-SEMANTIC/1",
                    "owner_id": owner_id,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "SHARED_NAMESPACE_ABSENT",
                    "owned_path": "paper-risk.sqlite3",
                },
            },
            owner_id=owner_id,
            owner_path="paper-risk.sqlite3",
            error_cls=ValueError,
            allow_shared_namespace_absence=owner_id in {
                "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
                "RoundQuotaLedger",
            },
        )

    for owner_id in (
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    ):
        assert shared_projection(owner_id)["absence_kind"] == "SHARED_NAMESPACE_ABSENT"
    with pytest.raises(ValueError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_SHARED_ABSENCE_INVALID"):
        shared_projection("RiskPolicyStore")


def test_v8_full_semantic_payload_hash_matches_owner_head_with_blob_and_sequence(tmp_path):
    db_path = tmp_path / "semantic-owner.sqlite3"
    with sqlite3.connect(db_path) as db:
        db.execute("PRAGMA user_version=17")
        db.execute("PRAGMA application_id=241")
        db.execute(
            "CREATE TABLE semantic_facts ("
            "id INTEGER PRIMARY KEY AUTOINCREMENT, label TEXT NOT NULL, payload BLOB NOT NULL)"
        )
        db.execute("CREATE INDEX idx_semantic_facts_label ON semantic_facts(label)")
        db.execute(
            "INSERT INTO semantic_facts(label,payload) VALUES(?,?)",
            ("controlled-row", sqlite3.Binary(b"\x00\xff\x80")),
        )
        db.commit()
        scope = {
            "owner_id": "ControlledOwner",
            "schema_id": "CONTROLLED-OWNER-SCHEMA/1",
            "schema_version": 1,
            "table_names": ("semantic_facts",),
            "object_names": ("idx_semantic_facts_label",),
            "sequence_table_names": ("semantic_facts",),
        }
        payload = profile_backup._v8_sqlite_semantic_payload(db, **scope)
        owner_head = profile_backup._v8_sqlite_semantic_head(db, **scope)

    assert hashlib.sha256(profile_backup._canonical(payload)).hexdigest() == owner_head
    assert payload["table_rows"]["semantic_facts"][0][2] == {
        "sqlite_blob_hex": "00ff80",
    }
    assert payload["table_rows"]["sqlite_sequence(owner-scope)"] == [
        ["semantic_facts", 1],
    ]


def test_v8_owner_row_parser_requires_all_exact_owner_rows():
    rows, issues = _v8_owner_evidence_from_records(_synthetic_owner_records())

    assert issues == ()
    assert rows is not None
    assert len(rows) == 16
    assert {row.owner_id for row in rows} == _PROFILE_BACKUP_V8_OWNER_IDS
    assert all(row.validation_result == "PASS" for row in rows)


def test_live_and_cold_owner_rows_reproduce_physical_file_absence(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    account_id = "controlled-account@1"
    configuration = {"account_id": account_id, "digest": "a" * 64}
    bundle = tmp_path / "bundle"
    bundle.mkdir()

    with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
        live_rows, live_issues = _capture_profile_backup_v8_owner_rows(
            profile_lease=lease,
            snapshot_cut=cut,
            expected_account_id=account_id,
            configuration=configuration,
        )
        assert live_issues == []
        assert len(live_rows) == 16
        assert {row["owner_id"] for row in live_rows} == _PROFILE_BACKUP_V8_OWNER_IDS
        assert all(row["disposition"] == "NOT_INITIALIZED" for row in live_rows)
        assert all(row["owned_paths"] == [] for row in live_rows)
        assert all(row["validation_result"] == "PASS" for row in live_rows)
        assert all(
            not (root / path).exists()
            for path in set(_PROFILE_BACKUP_V8_OWNER_PATHS.values())
        )

        cold_body = {
            "source": {
                "account_id": account_id,
                "root_identity": _v8_source_root_identity(lease),
            },
            "cut": {"lease_cut_generation": cut.generation},
            "owner_cut_rows": live_rows,
        }
        cold_rows, cold_issues = _recompute_profile_backup_v8_owner_rows(
            bundle_root=bundle,
            body=cold_body,
            deadline=profile_backup._Deadline(5.0),
        )
        assert cold_issues == []
        assert cold_rows == live_rows
        assert _v8_missing_store_paths_proven(
            profile_backup._SQLITE_RELATIVES, cold_rows,
        )


def test_knowledge_exact_schema_and_payload_chain_pass_live_and_cold(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.persistence.knowledge import KnowledgeStore, verify_profile_backup_connection

    root = tmp_path / "knowledge-profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = KnowledgeStore(root, profile_lease=lease)
    lesson = store.record_lesson(
        run_id="controlled-knowledge-run",
        instrument_id="600000.SH",
        response_hash="controlled-response",
        snapshot_hash="a" * 64,
        strategy_version="paper-default@1",
        action="HOLD",
        rationale="controlled immutable lesson",
        created_at="2026-10-11T09:00:00+08:00",
    )
    store.record_outcome(
        lesson_id=lesson.lesson_id,
        outcome="UNKNOWN",
        resolved_at="2026-10-11T09:01:00+08:00",
    )
    cold_path = tmp_path / "bundle" / "research-knowledge.sqlite3"
    cold_path.parent.mkdir()
    account_id = "controlled-account@1"

    with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
        live_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=account_id,
        )
        identity = _v8_source_root_identity(lease)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)

        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            validation = verify_profile_backup_connection(db)
        assert validation == {
            "validator_id": "KnowledgeStore.immutable_rows/1",
            "result": "PASS",
            "detail_code": None,
            "facts": {
                "lesson_count": 1,
                "outcome_count": 1,
                "payload_chain_result": "PASS",
                "schema_result": "PASS",
            },
        }

        body = {
            "source": {"account_id": account_id, "root_identity": identity},
            "cut": {"lease_cut_generation": cut.generation},
            "owner_cut_rows": [live_row],
        }
        cold_rows, cold_issues = _recompute_profile_backup_v8_owner_rows(
            bundle_root=cold_path.parent,
            body=body,
            deadline=profile_backup._Deadline(5.0),
        )

    assert cold_issues == []
    assert cold_rows == [live_row]


@pytest.mark.parametrize(
    ("mutation", "expected_error"),
    [
        ("partial-schema", "PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID"),
        ("extra-object", "PROFILE_BACKUP_KNOWLEDGE_SCHEMA_INVALID"),
        ("bad-payload-hash", "PROFILE_BACKUP_KNOWLEDGE_PAYLOAD_INVALID"),
    ],
)
def test_knowledge_backup_validator_keeps_invalid_schema_and_payload_fail_closed(
    tmp_path, isolated_profile_lease_factory, mutation, expected_error,
):
    from aq_next.persistence.knowledge import KnowledgeStore, verify_profile_backup_connection

    root = tmp_path / mutation
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = KnowledgeStore(root, profile_lease=lease)
    if mutation == "partial-schema":
        with closing(sqlite3.connect(store.path)) as db:
            db.execute(
                "CREATE TABLE knowledge_lessons (lesson_id TEXT PRIMARY KEY)"
            )
            db.commit()
    else:
        store._ensure()
        if mutation == "extra-object":
            with closing(sqlite3.connect(store.path)) as db:
                db.execute(
                    "CREATE VIEW unclassified_knowledge_view AS "
                    "SELECT lesson_id FROM knowledge_lessons"
                )
                db.commit()
        else:
            lesson = store.record_lesson(
                run_id="controlled-corrupt-run",
                instrument_id="600000.SH",
                response_hash="controlled-response",
                snapshot_hash="b" * 64,
                strategy_version="paper-default@1",
                action="HOLD",
                rationale="controlled corrupt payload",
                created_at="2026-10-11T09:02:00+08:00",
            )
            with closing(sqlite3.connect(store.path)) as db:
                db.execute(
                    "UPDATE knowledge_lessons SET payload_hash=? WHERE lesson_id=?",
                    ("0" * 64, lesson.lesson_id),
                )
                db.commit()

    with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.execute("PRAGMA query_only=ON")
        with pytest.raises(ValueError, match=expected_error):
            verify_profile_backup_connection(db)


@pytest.mark.parametrize(
    ("column", "replacement"),
    [
        ("outcome", "CORRUPTED_OUTCOME_ONLY"),
        ("realized_pnl", "999999.99"),
        ("resolved_at", "2099-12-31T23:59:59+08:00"),
    ],
)
def test_knowledge_outcome_projection_must_match_canonical_payload_live_and_cold(
    tmp_path, isolated_profile_lease_factory, column, replacement,
):
    from aq_next.persistence.knowledge import KnowledgeStore, verify_profile_backup_connection

    root = tmp_path / f"knowledge-projection-{column}"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = KnowledgeStore(root, profile_lease=lease)
    lesson = store.record_lesson(
        run_id="controlled-knowledge-projection-run",
        instrument_id="600000.SH",
        response_hash="controlled-response",
        snapshot_hash="c" * 64,
        strategy_version="paper-default@1",
        action="HOLD",
        rationale="writer-generated source lesson",
        created_at="2026-10-11T09:00:00+08:00",
    )
    outcome = store.record_outcome(
        lesson_id=lesson.lesson_id,
        outcome="REALIZED_PROFIT",
        realized_pnl="12.50",
        resolved_at="2026-10-11T09:01:00+08:00",
        detail={"controlled_origin": "original-writer"},
    )
    try:
        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            valid_row = store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="controlled-account@1",
            )
            source_identity = _v8_source_root_identity(lease)
            source_generation = cut.generation
        assert valid_row["validation_result"] == "PASS"

        columns = (
            "outcome_id", "lesson_id", "outcome", "realized_pnl",
            "resolved_at", "payload", "payload_hash",
        )
        with closing(sqlite3.connect(store.path)) as db:
            before = db.execute(
                "SELECT outcome_id,lesson_id,outcome,realized_pnl,resolved_at,payload,payload_hash "
                "FROM knowledge_outcomes WHERE outcome_id=?",
                (outcome["outcome_id"],),
            ).fetchone()
            db.execute(
                f"UPDATE knowledge_outcomes SET {column}=? WHERE outcome_id=?",
                (replacement, outcome["outcome_id"]),
            )
            db.commit()
            after = db.execute(
                "SELECT outcome_id,lesson_id,outcome,realized_pnl,resolved_at,payload,payload_hash "
                "FROM knowledge_outcomes WHERE outcome_id=?",
                (outcome["outcome_id"],),
            ).fetchone()
        before_map = dict(zip(columns, before))
        after_map = dict(zip(columns, after))
        assert [name for name in columns if before_map[name] != after_map[name]] == [column]
        from aq_next.contracts import digest

        payload = json.loads(after_map["payload"])
        assert digest(payload) == after_map["payload_hash"]
        assert payload[column] != after_map[column]

        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            with pytest.raises(ValueError, match="PROFILE_BACKUP_KNOWLEDGE_OUTCOME_INVALID"):
                verify_profile_backup_connection(db)

        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            with pytest.raises((ProfileBackupError, ValueError)):
                store.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=cut, expected_account_id="controlled-account@1",
                )

        cold_path = tmp_path / "cold" / f"{column}-research-knowledge.sqlite3"
        cold_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)
        with pytest.raises((ProfileBackupError, ValueError)):
            KnowledgeStore.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=cold_path,
                expected_account_id="controlled-account@1",
                source_root_identity=source_identity,
                profile_lease_generation=source_generation,
            )
    finally:
        lease.close()


def test_knowledge_lazy_empty_store_stays_unproven_without_creating_tables(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.persistence.knowledge import KnowledgeStore, verify_profile_backup_connection

    root = tmp_path / "knowledge-lazy-empty"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = KnowledgeStore(root, profile_lease=lease)
    try:
        with closing(sqlite3.connect(store.path)):
            pass

        def user_tables(path):
            with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
                db.execute("PRAGMA query_only=ON")
                return [row[0] for row in db.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name"
                )]

        assert user_tables(store.path) == []
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            result = verify_profile_backup_connection(db)
        assert result["result"] == "UNVERIFIED"
        assert result["detail_code"] == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN"

        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            source_identity = _v8_source_root_identity(lease)
            source_generation = cut.generation
            with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_CUT_VALIDATION_UNVERIFIED"):
                store.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=cut, expected_account_id="controlled-account@1",
                )
        assert user_tables(store.path) == []

        cold_path = tmp_path / "cold-lazy" / "research-knowledge.sqlite3"
        cold_path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)
        with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_CUT_VALIDATION_UNVERIFIED"):
            KnowledgeStore.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=cold_path,
                expected_account_id="controlled-account@1",
                source_root_identity=source_identity,
                profile_lease_generation=source_generation,
            )
        assert user_tables(store.path) == []
        assert user_tables(cold_path) == []
    finally:
        lease.close()


def test_knowledge_orphan_outcome_still_fails_direct_live_and_cold_owner_gates(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.persistence.knowledge import KnowledgeStore, verify_profile_backup_connection

    root = tmp_path / "knowledge-orphan-outcome"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = KnowledgeStore(root, profile_lease=lease)
    lesson = store.record_lesson(
        run_id="controlled-orphan-run",
        instrument_id="600000.SH",
        response_hash="controlled-response",
        snapshot_hash="d" * 64,
        strategy_version="paper-default@1",
        action="HOLD",
        rationale="writer-generated orphan setup",
        created_at="2026-10-11T09:00:00+08:00",
    )
    outcome = store.record_outcome(
        lesson_id=lesson.lesson_id,
        outcome="REALIZED_PROFIT",
        realized_pnl="12.50",
        resolved_at="2026-10-11T09:01:00+08:00",
    )
    try:
        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            source_identity = _v8_source_root_identity(lease)
            source_generation = cut.generation
            store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="controlled-account@1",
            )
        with closing(sqlite3.connect(store.path)) as db:
            db.execute("DELETE FROM knowledge_lessons WHERE lesson_id=?", (lesson.lesson_id,))
            db.commit()
            counts = db.execute(
                "SELECT (SELECT COUNT(*) FROM knowledge_lessons), "
                "(SELECT COUNT(*) FROM knowledge_outcomes WHERE outcome_id=?)",
                (outcome["outcome_id"],),
            ).fetchone()
        assert counts == (0, 1)

        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            with pytest.raises(ValueError, match="PROFILE_BACKUP_KNOWLEDGE_OUTCOME_INVALID"):
                verify_profile_backup_connection(db)

        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            with pytest.raises((ProfileBackupError, ValueError)):
                store.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=cut, expected_account_id="controlled-account@1",
                )

        cold_path = tmp_path / "cold-orphan" / "research-knowledge.sqlite3"
        cold_path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)
        with pytest.raises((ProfileBackupError, ValueError)):
            KnowledgeStore.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=cold_path,
                expected_account_id="controlled-account@1",
                source_root_identity=source_identity,
                profile_lease_generation=source_generation,
            )
    finally:
        lease.close()


def test_v8_risk_object_dispatch_uses_namespace_v8_and_five_original_owner_rows(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
    from aq_next.execution.risk_event_stream import RiskEventStream
    from aq_next.execution.risk_lock_store import RiskLockStore
    from aq_next.execution.risk_policy_store import RiskPolicyStore
    from aq_next.execution.round_quota_ledger import RoundQuotaLedger

    root = tmp_path / "risk-policy-only"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    risk_path = root / "paper-risk.sqlite3"
    policy = RiskPolicyStore(risk_path, profile_lease=lease)
    policy.save(
        "controlled-account@1", 1, {"mode": "REDUCE_ONLY"}, confirmation="USER_INTENT",
    )
    owners = {
        "RiskLockStore": RiskLockStore(risk_path, profile_lease=lease),
        "RiskPolicyStore": policy,
        "RiskEventStream": RiskEventStream(risk_path, profile_lease=lease),
        "DailyNavSnapshotStore": DailyNavSnapshotStore(risk_path, profile_lease=lease),
        "RoundQuotaLedger": RoundQuotaLedger(risk_path, profile_lease=lease),
    }
    try:
        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            owner_rows = {
                owner_id: owner.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=cut, expected_account_id="controlled-account@1",
                )
                for owner_id, owner in owners.items()
            }
        assert owner_rows["RiskPolicyStore"]["disposition"] == "INITIALIZED"
        assert owner_rows["RiskPolicyStore"]["validation_result"] == "PASS"
        for owner_id in {
            "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger",
        }:
            assert owner_rows[owner_id]["disposition"] == "NOT_INITIALIZED"
            assert owner_rows[owner_id]["owned_paths"] == ["paper-risk.sqlite3"]
            assert owner_rows[owner_id]["validation_result"] == "PASS"

        v8_record, _state = profile_backup._validate_sqlite_copy_for_manifest(
            "paper-risk.sqlite3", risk_path, profile_backup._Deadline(5.0), {}, MANIFEST_SCHEMA_V8,
        )
        assert profile_backup._v8_dispatch_record_shape(v8_record, "paper-risk.sqlite3")
        assert v8_record["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/8"
        assert v8_record["result"] == "PASS"
        assert v8_record["facts"]["peer_namespace_validation"]["facts"]["owner_namespace_states"] == {
            "RiskLockStore": "SHARED_NAMESPACE_ABSENT",
            "RiskPolicyStore": "PRESENT",
            "RiskEventStream": "SHARED_NAMESPACE_ABSENT",
            "DailyNavSnapshotStore": "SHARED_NAMESPACE_ABSENT",
            "RoundQuotaLedger": "SHARED_NAMESPACE_ABSENT",
        }

        legacy_record, _state = profile_backup._validate_sqlite_copy_for_manifest(
            "paper-risk.sqlite3", risk_path, profile_backup._Deadline(5.0), {},
            profile_backup.MANIFEST_SCHEMA_V7,
        )
        assert profile_backup._v4_dispatch_record_shape(legacy_record, "paper-risk.sqlite3")
        assert legacy_record["result"] != "PASS"
    finally:
        lease.close()


@pytest.mark.parametrize("damage", ["missing-policy", "partial-owner", "extra-object"])
def test_v8_risk_namespace_dispatch_rejects_missing_partial_or_extra_ddl(
    tmp_path, isolated_profile_lease_factory, damage,
):
    from aq_next.execution.risk_policy_store import RiskPolicyStore

    root = tmp_path / damage
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    risk_path = root / "paper-risk.sqlite3"
    try:
        if damage == "missing-policy":
            with closing(sqlite3.connect(risk_path)):
                pass
        else:
            policy = RiskPolicyStore(risk_path, profile_lease=lease)
            policy.save(
                "controlled-account@1", 1, {"mode": "REDUCE_ONLY"}, confirmation="USER_INTENT",
            )
            with closing(sqlite3.connect(risk_path)) as db:
                if damage == "partial-owner":
                    db.execute("CREATE TABLE risk_lock (lock_id TEXT)")
                else:
                    db.execute("CREATE TABLE unknown_owner_object (id INTEGER)")
                db.commit()

        record, _state = profile_backup._validate_sqlite_copy_for_manifest(
            "paper-risk.sqlite3", risk_path, profile_backup._Deadline(5.0), {}, MANIFEST_SCHEMA_V8,
        )
        assert profile_backup._v8_dispatch_record_shape(record, "paper-risk.sqlite3")
        assert record["result"] == "FAIL"
    finally:
        lease.close()


def test_v8_policy_owner_cut_rejects_invalid_rows_even_when_namespace_is_exact(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.execution.risk_policy_store import RiskPolicyStore, RiskPolicyStoreError

    root = tmp_path / "invalid-policy-row"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    risk_path = root / "paper-risk.sqlite3"
    policy = RiskPolicyStore(risk_path, profile_lease=lease)
    policy.save(
        "controlled-account@1", 1, {"mode": "REDUCE_ONLY"}, confirmation="USER_INTENT",
    )
    try:
        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            valid_row = policy.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="controlled-account@1",
            )
            source_identity = _v8_source_root_identity(lease)
            source_generation = cut.generation
        assert valid_row["validation_result"] == "PASS"

        with closing(sqlite3.connect(risk_path)) as db:
            db.execute(
                "UPDATE risk_policy_store SET policy_json=? WHERE account_id=?",
                ("{", "controlled-account@1"),
            )
            db.commit()

        record, _state = profile_backup._validate_sqlite_copy_for_manifest(
            "paper-risk.sqlite3", risk_path, profile_backup._Deadline(5.0), {}, MANIFEST_SCHEMA_V8,
        )
        assert profile_backup._v8_dispatch_record_shape(record, "paper-risk.sqlite3")
        assert record["result"] == "PASS"
        with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
            with pytest.raises(RiskPolicyStoreError):
                policy.capture_profile_backup_v8_cut_owner_row(
                    snapshot_cut=cut, expected_account_id="controlled-account@1",
                )

        cold_path = tmp_path / "cold" / "paper-risk.sqlite3"
        cold_path.parent.mkdir(parents=True, exist_ok=True)
        with closing(sqlite3.connect(risk_path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)
        with pytest.raises(RiskPolicyStoreError):
            RiskPolicyStore.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=cold_path,
                expected_account_id="controlled-account@1",
                source_root_identity=source_identity,
                profile_lease_generation=source_generation,
            )
    finally:
        lease.close()


def test_strategy_workspace_cold_owner_recompute_uses_capture_archive_binding(
    tmp_path, isolated_profile_lease_factory,
):
    from aq_next.research.archives import ResearchArchives
    from aq_next.strategy_workspace import StrategyWorkspaceStore, verify_profile_backup_connection

    root = tmp_path / "strategy-profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    store = StrategyWorkspaceStore(root, profile_lease=lease)
    chat = store.chat(
        command_key="archive-local-discussion",
        channel="room",
        message="controlled archive seed",
        model_client=None,
        model_ready=False,
        model_name=None,
        model_reason="CONTROLLED_NO_MODEL",
        context={},
    )
    assert chat["status"] == "NOT_READY"
    archives = ResearchArchives(root, lease)
    source = archives.sources("DISCUSSION")[0][0]
    archives.write("save_research_archive", {
        "command_key": "archive-controlled-discussion",
        "source_kind": source["source_kind"],
        "source_id": source["source_id"],
        "source_digest": source["source_digest"],
    })

    cold_path = tmp_path / "bundle" / "strategy-workspace.sqlite3"
    cold_path.parent.mkdir()
    account_id = "controlled-account@1"
    with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
        live_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id=account_id,
        )
        identity = _v8_source_root_identity(lease)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as source_db:
            source_db.execute("PRAGMA query_only=ON")
            source_db.execute("BEGIN")
            with closing(sqlite3.connect(cold_path)) as cold_db:
                source_db.backup(cold_db)
        with closing(sqlite3.connect(store.path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            validation = verify_profile_backup_connection(db, profile_root=root)

        captured_validator = {
            "validator_id": validation["validator_id"],
            "result": validation["result"],
            "detail_code": validation["detail_code"],
            **validation["facts"],
        }
        archive_binding = captured_validator["archive_profile_binding_sha256"]
        assert archive_binding != identity["profile_binding_sha256"]
        body = {
            "source": {
                "profile_id": "controlled-profile@1",
                "account_id": account_id,
                "profile_binding_sha256": identity["profile_binding_sha256"],
                "root_identity": identity,
            },
            "cut": {"lease_cut_generation": cut.generation},
            "objects": [{
                "relative_path": "strategy-workspace.sqlite3",
                "validator_results": [captured_validator],
            }],
            "owner_cut_rows": [live_row],
        }
        cold_rows, cold_issues = _recompute_profile_backup_v8_owner_rows(
            bundle_root=cold_path.parent,
            body=body,
            deadline=profile_backup._Deadline(5.0),
        )
        wrong_binding_body = json.loads(json.dumps(body))
        wrong_binding_body["objects"][0]["validator_results"][0][
            "archive_profile_binding_sha256"
        ] = identity["profile_binding_sha256"]
        wrong_binding_rows, wrong_binding_issues = _recompute_profile_backup_v8_owner_rows(
            bundle_root=cold_path.parent,
            body=wrong_binding_body,
            deadline=profile_backup._Deadline(5.0),
        )

    assert validation["result"] == "PASS"
    assert validation["facts"]["archive_reference_result"] == "PASS"
    assert cold_issues == []
    assert cold_rows == [live_row]
    assert wrong_binding_rows == []
    assert "PROFILE_BACKUP_OWNER_CUT_COLD_RECOMPUTE_UNAVAILABLE:StrategyWorkspaceStore" in wrong_binding_issues


def test_strategy_workspace_bundle_context_uses_manifest_bound_profile_digest(tmp_path):
    from aq_next.paper_profile import parse_paper_profile

    bundle = tmp_path / "bundle"
    bundle.mkdir()
    profile_binding = "a" * 64
    archive_binding = "b" * 64
    session_configuration_digest = "c" * 64
    source_root_identity = {
        "profile_binding_sha256": profile_binding,
        "volume_id": "1",
        "file_id": "2",
    }
    profile_body = {
        "schema": "AQN-PAPER-PROFILE/1",
        "profile_id": "controlled-profile@1",
        "profile_binding": profile_binding,
        "account_id": "controlled-account@1",
        "initial_cash": "100000.00",
        "strategy_version": "paper-default@1",
        "policy_id": "paper-policy@1",
        "policy_digest": "1" * 64,
        "calendar_digest": "2" * 64,
        "schedule": {
            "schema": "AQN-PAPER-SCHEDULE/1",
            "schedule_id": "controlled-schedule@1",
            "version": 1,
            "calendar_id": "controlled-calendar@1",
            "trading_days": ["2026-09-28", "2026-09-29"],
            "run_times": ["18:02:00"],
            "window_start": "18:00:00",
            "window_end": "19:00:00",
            "freeze_time": "19:00:00",
            "max_lateness_seconds": 60,
            "max_clock_uncertainty_seconds": 1,
            "timezone": "Asia/Shanghai",
        },
        "symbols": ["600519.SH"],
        "model_grant_id": "controlled-model@1",
        "model_grant_version": 1,
        "model_account_id": "controlled-model-account@1",
        "model_name": "controlled-model",
        "model_provider_id": "controlled-provider",
        "data_binding_id": "controlled-data@1",
        "clock_binding_id": "controlled-clock@1",
    }
    profile_raw = json.dumps(
        profile_body, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    parsed_profile = parse_paper_profile(profile_raw)
    profile_object = {
        "relative_path": "paper-profile.json",
        "artifact_bytes": len(profile_raw),
        "artifact_sha256": hashlib.sha256(profile_raw).hexdigest(),
        "validator_results": [],
    }
    (bundle / "paper-profile.json").write_bytes(profile_raw)
    session_owner_validation = {
        "validator_id": "PaperSessionStore.backup/2",
        "result": "PASS",
        "facts": {
            "schema": {"result": "PASS"},
            "row_facts": {
                "result": "PASS",
                "facts": {
                    "configuration_digest": session_configuration_digest,
                    "row_chain_result": "PASS",
                },
            },
        },
    }
    body = {
        "schema": MANIFEST_SCHEMA_V8,
        "source": {
            "profile_id": "controlled-profile@1",
            "account_id": "controlled-account@1",
            "profile_binding_sha256": profile_binding,
            "root_identity": source_root_identity,
        },
        "objects": [
            profile_object,
            {
                "relative_path": "strategy-workspace.sqlite3",
                "validator_results": [{
                    "validator_id": "StrategyWorkspaceStore+ResearchArchives.readonly/3",
                    "result": "PASS",
                    "facts": {
                        "archive_profile_binding_result": "PASS",
                        "archive_profile_binding_sha256": archive_binding,
                    },
                }],
            },
            {
                "relative_path": "paper-session.sqlite3",
                "validator_results": [{
                    "validator_id": profile_backup._SQLITE_OWNER_DISPATCH_V2,
                    "result": "PASS",
                    "facts": {"owner_validation": session_owner_validation},
                }],
            },
        ],
    }
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode("utf-8")
    (bundle / "manifest.json").write_bytes(raw)

    reference_context = profile_backup._strategy_workspace_archive_reference_context_from_bundle(
        bundle,
        expected_manifest_sha256=hashlib.sha256(raw).hexdigest(),
        expected_profile_id="controlled-profile@1",
        expected_account_id="controlled-account@1",
        expected_profile_binding_sha256=profile_binding,
        expected_source_root_identity=source_root_identity,
    )

    assert reference_context["archive_profile_binding_hash"] == archive_binding
    assert reference_context["configuration_digest"] == parsed_profile.digest
    assert reference_context["configuration_digest"] != session_configuration_digest
    assert reference_context["profile"].digest == parsed_profile.digest
    assert reference_context["source_profile"] == body["source"]
    assert profile_backup._profile_backup_v8_session_configuration_digest([]) is None

    (bundle / "paper-profile.json").write_bytes(profile_raw + b" ")
    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID"):
        profile_backup._strategy_workspace_archive_reference_context_from_bundle(
            bundle,
            expected_manifest_sha256=hashlib.sha256(raw).hexdigest(),
            expected_profile_id="controlled-profile@1",
            expected_account_id="controlled-account@1",
            expected_profile_binding_sha256=profile_binding,
            expected_source_root_identity=source_root_identity,
        )

    mismatched_profile_body = {**profile_body, "profile_id": "different-profile@1"}
    mismatched_profile_raw = json.dumps(
        mismatched_profile_body, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    profile_object.update({
        "artifact_bytes": len(mismatched_profile_raw),
        "artifact_sha256": hashlib.sha256(mismatched_profile_raw).hexdigest(),
    })
    (bundle / "paper-profile.json").write_bytes(mismatched_profile_raw)
    mismatched_manifest_raw = json.dumps(
        body, sort_keys=True, separators=(",", ":"),
    ).encode("utf-8")
    (bundle / "manifest.json").write_bytes(mismatched_manifest_raw)
    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_SOURCE_CONTEXT_INVALID"):
        profile_backup._strategy_workspace_archive_reference_context_from_bundle(
            bundle,
            expected_manifest_sha256=hashlib.sha256(mismatched_manifest_raw).hexdigest(),
            expected_profile_id="controlled-profile@1",
            expected_account_id="controlled-account@1",
            expected_profile_binding_sha256=profile_binding,
            expected_source_root_identity=source_root_identity,
        )


def test_runtime_archive_reference_uses_cold_configuration_digest(monkeypatch):
    from aq_next.research import archives

    class ReadOnlyOwner:
        closed = False

        def close(self):
            self.closed = True

    owner_db = ReadOnlyOwner()
    observed: dict[str, object] = {}
    monkeypatch.setattr(
        archives, "_open_archive_owner_db",
        lambda _context, _kind: (owner_db, "PASS", None),
    )

    def verify_runtime(_db, _references, **kwargs):
        observed.update(kwargs)
        return {"result": "PASS", "detail_code": None}

    monkeypatch.setattr(archives, "_verify_runtime_archive_references", verify_runtime)
    context = {
        "source_profile": {
            "profile_id": "controlled-profile@1",
            "account_id": "controlled-account@1",
            "profile_binding_sha256": "a" * 64,
        },
        "profile": None,
        "configuration_digest": "c" * 64,
    }

    result = archives._verify_external_archive_references(
        None, "RUNTIME", "controlled-session:research:controlled", [], context,
    )
    assert result["result"] == "PASS"
    assert observed["expected_configuration_digest"] == "c" * 64
    assert owner_db.closed is True


def test_strategy_workspace_successor_replay_passes_reference_context(monkeypatch, tmp_path):
    from types import SimpleNamespace

    from aq_next.persistence import profile_backup_owner_successor as successor

    reference_context = {"configuration_digest": "c" * 64}
    identity = profile_backup.ProfileBackupRootIdentity(
        profile_binding_sha256="a" * 64,
        volume_id="1",
        file_id="2",
    )
    evidence = SimpleNamespace(
        manifest_sha256="b" * 64,
        profile_id="controlled-profile@1",
        account_id="controlled-account@1",
        profile_binding_sha256="a" * 64,
        source_root_identity=identity,
        lease_cut_generation=3,
    )
    context = {
        "evidence": evidence,
        "bundle_root": tmp_path,
        "source_path": tmp_path / "strategy-workspace.sqlite3",
    }
    monkeypatch.setattr(successor, "_source_target_context", lambda **_kwargs: context)
    monkeypatch.setattr(
        profile_backup,
        "_strategy_workspace_archive_reference_context_from_bundle",
        lambda *_args, **_kwargs: reference_context,
    )
    observed: dict[str, object] = {}

    class StrategyOwner:
        @classmethod
        def recompute_profile_backup_v8_owner_semantic_projection(cls, **kwargs):
            observed.update(kwargs)
            raise RuntimeError("stop after context capture")

    with pytest.raises(ValueError, match="PROFILE_BACKUP_OWNER_SUCCESSOR_UNVERIFIED"):
        successor.prepare_owner_successor(
            owner_cls=StrategyOwner,
            owner_id="StrategyWorkspaceStore",
            owner_path="strategy-workspace.sqlite3",
            error_cls=ValueError,
            authority_verified_cut_evidence=None,
            authority_verified_owner_row=None,
            restore_target_grant=None,
            bundle_dir=tmp_path,
            target_profile_lease=None,
            target_snapshot_cut=None,
            target_store_factory=lambda *_args: None,
        )

    assert observed["reference_context"] is reference_context
    assert observed["expected_account_id"] == evidence.account_id
    assert observed["source_root_identity"] == {
        "profile_binding_sha256": "a" * 64,
        "volume_id": "1",
        "file_id": "2",
    }


def test_strategy_workspace_semantic_recompute_forwards_reference_context(
    monkeypatch, tmp_path,
):
    from aq_next import strategy_workspace
    from aq_next.persistence import profile_backup_owner_successor as successor

    reference_context = {"configuration_digest": "c" * 64}
    observed: dict[str, object] = {}
    owner_row = {"owner_id": "StrategyWorkspaceStore"}

    def recompute_cut(cls, **kwargs):
        observed.update(kwargs)
        return owner_row

    monkeypatch.setattr(
        strategy_workspace.StrategyWorkspaceStore,
        "recompute_profile_backup_v8_cut_owner_row",
        classmethod(recompute_cut),
    )
    monkeypatch.setattr(
        successor,
        "owner_semantic_projection",
        lambda **kwargs: {"owner_row": kwargs["owner_row"]},
    )

    result = strategy_workspace.StrategyWorkspaceStore.recompute_profile_backup_v8_owner_semantic_projection(
        cold_owned_path=tmp_path / "strategy-workspace.sqlite3",
        expected_account_id="controlled-account@1",
        source_root_identity={"profile_binding_sha256": "a" * 64},
        profile_lease_generation=3,
        reference_context=reference_context,
    )

    assert result == {"owner_row": owner_row}
    assert observed["reference_context"] is reference_context


@pytest.mark.parametrize("budget_file_exists", [False, True])
def test_budget_dispatch_uses_original_owner_without_initializing(
    tmp_path, isolated_profile_lease_factory, monkeypatch, budget_file_exists,
):
    root = tmp_path / "profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    account_id = "controlled-account@1"
    configuration = {"account_id": account_id, "digest": "a" * 64}
    budget_path = root / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
    if budget_file_exists:
        budget_path.write_bytes(b"controlled placeholder; fake owner only")
    calls: list[str] = []
    budgeted_module = importlib.import_module("aq_next.providers.budgeted")

    def binding_for_path(path):
        absolute = str(Path(path).resolve(strict=False))
        payload = json.dumps(
            {"budget_store_path": absolute}, ensure_ascii=True, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(payload).hexdigest()

    def facts_for_path(path, profile_lease, generation):
        owner_head = {
            "owner_id": "BudgetStore",
            "schema_id": budgeted_module._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": budgeted_module._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": account_id,
            "budget_schema_version": budgeted_module._BUDGET_SCHEMA_VERSION,
            "policy_schema_id": "AQN-BUDGET-POLICY-OWNER/1",
            "usage_policy": {"model_policy": {}, "data_policy": {}},
            "store_profile_binding_sha256": binding_for_path(path),
            "grants": [{"account_id": account_id}],
            "source_root_identity": _v8_source_root_identity(profile_lease),
            "profile_lease_generation": generation,
        }
        encoded_head = json.dumps(
            owner_head, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        owner_row = {
            "owner_id": "BudgetStore",
            "schema_id": budgeted_module._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": budgeted_module._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [budget_path.name],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(encoded_head).hexdigest(),
            "validation_result": "PASS",
        }
        return {
            "schema_id": "AQN-BUDGET-PROFILE-BACKUP-REFERENCE-FACTS/1",
            "owner_row": owner_row,
            "owner_head": owner_head,
        }

    expected = facts_for_path(
        budget_path, lease, 1,
    )["owner_row"] if budget_file_exists else {
        "owner_id": "BudgetStore",
        "schema_id": budgeted_module._PROFILE_BACKUP_V8_OWNER_SCHEMA,
        "schema_version": budgeted_module._PROFILE_BACKUP_V8_OWNER_VERSION,
        "owned_paths": [],
        "disposition": "NOT_INITIALIZED",
        "head_sha256": hashlib.sha256(b"controlled BudgetStore absent row").hexdigest(),
        "validation_result": "PASS",
    }

    class FakeBudgetStore:
        def __init__(self, *_args, **_kwargs):
            raise AssertionError("BudgetStore.__init__ must not run during capture")

        @classmethod
        def open_existing_read_only(cls, path, *, profile_lease, allow_missing):
            assert allow_missing is True
            calls.append("open_existing_read_only")
            instance = cls.__new__(cls)
            instance.path = Path(path)
            instance._profile_lease = profile_lease
            instance._read_only = True
            return instance

        def capture_profile_backup_v8_cut_owner_row(
            self, *, snapshot_cut, expected_account_id,
        ):
            assert self._read_only is True
            assert expected_account_id == account_id
            assert snapshot_cut.generation > 0
            calls.append("capture")
            return facts_for_path(
                self.path, self._profile_lease, snapshot_cut.generation,
            )["owner_row"] if budget_file_exists else expected

        def capture_profile_backup_v8_reference_facts(
            self, *, snapshot_cut, expected_account_id,
        ):
            assert self._read_only is True
            assert expected_account_id == account_id
            assert snapshot_cut.generation > 0
            calls.append("reference_facts")
            return facts_for_path(
                self.path, self._profile_lease, snapshot_cut.generation,
            )

        @staticmethod
        def profile_binding_hash_for_path(path):
            return binding_for_path(path)

        @classmethod
        def recompute_profile_backup_v8_cut_owner_row(
            cls, *, cold_owned_path, expected_account_id,
            source_root_identity, profile_lease_generation,
        ):
            assert Path(cold_owned_path).name == budget_path.name
            assert expected_account_id == account_id
            assert profile_lease_generation > 0
            assert set(source_root_identity) == {
                "profile_binding_sha256", "volume_id", "file_id",
            }
            calls.append("recompute")
            return expected

    budgeted_module = importlib.import_module("aq_next.providers.budgeted")
    monkeypatch.setattr(budgeted_module, "BudgetStore", FakeBudgetStore)
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    reference_facts: dict[str, object] = {}

    with lease.snapshot_barrier(timeout_seconds=2.0) as cut:
        live_rows, live_issues = _capture_profile_backup_v8_owner_rows(
            profile_lease=lease,
            snapshot_cut=cut,
            expected_account_id=account_id,
            configuration=configuration,
            budget_reference_facts_out=reference_facts,
        )
        assert live_issues == []
        assert next(row for row in live_rows if row["owner_id"] == "BudgetStore") == expected
        assert budget_path.exists() is budget_file_exists

        cold_body = {
            "source": {
                "account_id": account_id,
                "root_identity": _v8_source_root_identity(lease),
            },
            "cut": {"lease_cut_generation": cut.generation},
            "owner_cut_rows": live_rows,
        }
        cold_rows, cold_issues = _recompute_profile_backup_v8_owner_rows(
            bundle_root=bundle,
            body=cold_body,
            deadline=profile_backup._Deadline(5.0),
        )
        assert cold_issues == []
        assert cold_rows == live_rows

    assert calls.count("capture") == 1
    assert calls.count("recompute") == 1
    assert calls.count("open_existing_read_only") == 1
    assert ("BudgetStore" in reference_facts) is budget_file_exists
    if budget_file_exists:
        assert reference_facts["BudgetStore"]["owner_row"] == expected
    assert calls.count("reference_facts") is (1 if budget_file_exists else 0)


def test_v8_public_capture_and_cold_verify_reproduce_budget_reference_facts(
    tmp_path, monkeypatch,
):
    from aq_next import runtime_paths
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.persistence.profile_backup import capture_profile_backup_v8
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.persistence.knowledge import KnowledgeStore
    from aq_next.providers.budgeted import BudgetStore
    from aq_next.research.archives import ResearchArchives
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    run = tmp_path / "budget-reference-public-capture"
    run.mkdir()
    user_data = run / "user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)
    authority = ProfileCutAuthority.open(run / "authority")
    authority.initialize()
    source = run / "source-profile"
    source.mkdir()
    bundles = run / "bundles"
    bundles.mkdir()

    with ProfileLease.acquire(source) as source_lease:
        app = create_bootstrap_application(source, source_lease)
        try:
            bench = bootstrap_workbench_for(app)
            initialized = bench.execute(
                "initialize_account",
                {"command_key": "budget-reference-capture-init", "initial_cash": "100000.00"},
            )
            assert initialized["status"] == "INITIALIZED"
            account_id = initialized["account_id"]
            derived = bench.execute(
                "derive_account_configuration",
                {"minimal": {
                    "symbols": ["600519.SH"],
                    "strategy_version": "paper-default@1",
                    "model_name": "controlled-no-inference",
                    "model_provider_id": "openai-compatible",
                    "trading_days": ["2026-09-28", "2026-09-29"],
                }},
            )
            assert derived["status"] == "DERIVED"
            configured = bench.execute(
                "configure_account",
                {"command_key": "budget-reference-capture-config",
                 "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = bench.execute(
                "assemble_account",
                {"command_key": "budget-reference-capture-assemble"},
            )
            assert assembled["status"] == "ASSEMBLED"

            budget_path = source / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
            budget = BudgetStore(budget_path, profile_lease=source_lease)
            budget.ensure_data_usage_grant(
                "controlled-data-grant@1", 1, account_id,
                source_config={"source": "controlled-profile-backup-test"},
            )
            knowledge = KnowledgeStore(source, profile_lease=source_lease)
            lesson = knowledge.record_lesson(
                run_id="controlled-profile-backup-knowledge-run",
                instrument_id="600000.SH",
                response_hash="controlled-profile-backup-knowledge-response",
                snapshot_hash="c" * 64,
                strategy_version="paper-default@1",
                action="HOLD",
                rationale="controlled persisted lesson",
                created_at="2026-10-11T09:03:00+08:00",
            )
            knowledge.record_outcome(
                lesson_id=lesson.lesson_id,
                outcome="UNKNOWN",
                resolved_at="2026-10-11T09:04:00+08:00",
            )
            workspace = StrategyWorkspaceStore(source, profile_lease=source_lease)
            chat = workspace.chat(
                command_key="strategy-archive-cold-recompute-seed",
                channel="room",
                message="controlled local archive seed",
                model_client=None,
                model_ready=False,
                model_name=None,
                model_reason="CONTROLLED_NO_MODEL",
                context={},
            )
            assert chat["status"] == "NOT_READY"
            archives = ResearchArchives(source, source_lease)
            archive_source = archives.sources("DISCUSSION")[0][0]
            archives.write("save_research_archive", {
                "command_key": "strategy-archive-cold-recompute-save",
                "source_kind": archive_source["source_kind"],
                "source_id": archive_source["source_id"],
                "source_digest": archive_source["source_digest"],
            })
            source_budget_bytes = budget_path.read_bytes()
            receipt = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=15,
            )
            assert receipt.cut_receipt is not None, receipt.issues
            assert budget_path.read_bytes() == source_budget_bytes
        finally:
            app.close()

    bundle = Path(receipt.bundle_path)
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    knowledge_object = next(
        item for item in manifest["objects"]
        if item["relative_path"] == "research-knowledge.sqlite3"
    )
    knowledge_validation = knowledge_object["validator_results"][0]
    assert knowledge_validation["validator_id"] == "KnowledgeStore.immutable_rows/1"
    assert knowledge_validation["result"] == "PASS"
    assert knowledge_validation["schema_result"] == "PASS"
    assert knowledge_validation["payload_chain_result"] == "PASS"
    workspace_object = next(
        item for item in manifest["objects"]
        if item["relative_path"] == "strategy-workspace.sqlite3"
    )
    workspace_validation = workspace_object["validator_results"][0]
    assert workspace_validation["validator_id"] == "StrategyWorkspaceStore+ResearchArchives.readonly/3"
    assert workspace_validation["result"] == "PASS"
    assert workspace_validation["archive_profile_binding_result"] == "PASS"
    assert workspace_validation["archive_reference_result"] == "PASS"
    references = [
        item for item in manifest["references"]
        if item.get("source_object") == "model-budget.sqlite3"
    ]
    assert len(references) == 1
    reference = references[0]
    assert reference["validator_id"] == "BudgetStore.reference-facts/1"
    assert reference["relation"] == "producer-reference-closure"
    assert reference["result"] == "MATCH"
    reference_facts = reference["compared"]
    assert reference_facts["schema_id"] == "AQN-BUDGET-PROFILE-BACKUP-REFERENCE-FACTS/1"
    assert reference_facts["owner_row"]["owner_id"] == "BudgetStore"
    assert reference_facts["owner_head"]["account_id"] == account_id
    assert reference_facts["owner_head"]["source_root_identity"] == manifest["source"]["root_identity"]
    assert reference_facts["owner_head"]["profile_lease_generation"] == (
        manifest["cut"]["lease_cut_generation"]
    )
    budget_owner_row = next(
        row for row in manifest["owner_cut_rows"]
        if row["owner_id"] == "BudgetStore"
    )
    source_store_binding = BudgetStore.profile_binding_hash_for_path(
        source / _PROFILE_BACKUP_V8_OWNER_PATHS["BudgetStore"]
    )
    for mutate in (
        lambda facts: facts["owner_head"].update(account_id="forged-account@1"),
        lambda facts: facts["owner_head"]["source_root_identity"].update(file_id="forged-file"),
        lambda facts: facts["owner_head"].update(profile_lease_generation=0),
        lambda facts: facts["owner_head"].update(store_profile_binding_sha256="0" * 64),
        lambda facts: facts["owner_head"]["usage_policy"].update(model_policy={"tampered": True}),
        lambda facts: facts["owner_row"].update(head_sha256="0" * 64),
        lambda facts: facts.update(schema_id="AQN-BUDGET-PROFILE-BACKUP-REFERENCE-FACTS/0"),
    ):
        forged = json.loads(json.dumps(reference_facts))
        mutate(forged)
        assert not profile_backup._budget_v8_reference_facts_valid(
            forged,
            expected_account_id=account_id,
            source_root_identity=manifest["source"]["root_identity"],
            profile_lease_generation=manifest["cut"]["lease_cut_generation"],
            expected_owner_row=budget_owner_row,
            expected_store_binding_sha256=source_store_binding,
        )
    budget_validation = next(
        item for item in manifest["objects"]
        if item["relative_path"] == "model-budget.sqlite3"
    )["validator_results"][0]
    assert budget_validation["validator_id"] == "BudgetStore.backup_connection/1"
    assert budget_validation["result"] == "PASS"
    assert budget_validation["profile_binding_result"] == "PASS"

    cold_budget_path = bundle / "model-budget.sqlite3"
    cold_budget_bytes = cold_budget_path.read_bytes()
    cold_facts = BudgetStore.recompute_profile_backup_v8_reference_facts(
        cold_owned_path=cold_budget_path,
        expected_account_id=account_id,
        source_root_identity=manifest["source"]["root_identity"],
        profile_lease_generation=manifest["cut"]["lease_cut_generation"],
    )
    assert cold_facts == {
        "schema_id": reference_facts["schema_id"],
        "owner_row": reference_facts["owner_row"],
        "owner_head": reference_facts["owner_head"],
    }
    assert cold_budget_path.read_bytes() == cold_budget_bytes
    cold = verify_profile_backup(
        bundle, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert cold.status == "PASS", cold.issues
    assert cold_budget_path.read_bytes() == cold_budget_bytes

    manifest_path = bundle / "manifest.json"
    original_manifest_bytes = manifest_path.read_bytes()
    try:
        tampered_manifest = json.loads(original_manifest_bytes)
        budget_reference = next(
            item for item in tampered_manifest["references"]
            if item.get("source_object") == "model-budget.sqlite3"
        )
        budget_reference["compared"]["owner_head"]["account_id"] = "forged-account@1"
        tampered_manifest_bytes = profile_backup._canonical(tampered_manifest) + b"\n"
        manifest_path.write_bytes(tampered_manifest_bytes)
        tampered = verify_profile_backup(
            bundle,
            expected_manifest_sha256=hashlib.sha256(tampered_manifest_bytes).hexdigest(),
        )
        assert tampered.status != "PASS"
        assert "PROFILE_BACKUP_REFERENCES_NOT_REPRODUCED" in tampered.issues
    finally:
        manifest_path.write_bytes(original_manifest_bytes)


def test_budget_legacy_schema_keeps_producer_reference_unverified(tmp_path):
    from aq_next.persistence.profile_backup import (
        _budget_v8_owner_validation,
        _validate_cross_references,
    )

    path = tmp_path / "model-budget.sqlite3"
    with sqlite3.connect(path):
        pass
    source = {
        "account_id": "controlled-account@1",
        "root_identity": {
            "profile_binding_sha256": "a" * 64,
            "volume_id": "controlled-volume",
            "file_id": "controlled-file",
        },
    }
    context = {
        "source_profile": source,
        "source_root_identity": source["root_identity"],
        "cut": {"lease_cut_generation": 1},
        "profile_lease_generation": 1,
        "owner_cut_rows": [],
        "current_sqlite_path": path,
    }
    db = sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    try:
        validation = _budget_v8_owner_validation(
            db, context, manifest_schema=MANIFEST_SCHEMA_V8,
        )
    finally:
        db.close()
    assert validation["result"] == "UNVERIFIED"
    assert "budget_v8_reference_facts" not in context
    record = {"relative_path": "model-budget.sqlite3", "validator_results": [validation]}
    references = _validate_cross_references(
        context, [record], [], MANIFEST_SCHEMA_V8,
    )
    reference = next(
        item for item in references
        if item["source_object"] == "model-budget.sqlite3"
    )
    assert reference["validator_id"] == "profile-cross-store-closure/1"
    assert reference["result"] == "UNVERIFIED"
    assert reference["compared"] == {}


def test_v8_inventory_digest_changes_when_declared_artifact_identity_changes():
    records = _synthetic_owner_records()
    for index, record in enumerate(records):
        record["artifact_bytes"] = index + 1
        record["artifact_sha256"] = hashlib.sha256(
            str(index).encode()
        ).hexdigest()
    body = _v8_manifest()
    body["objects"] = records

    before, before_issues = _profile_backup_cut_evidence(
        body, manifest_sha256="a" * 64, owner_records=records,
    )
    assert before is not None and before_issues == ()
    records[0]["artifact_sha256"] = "f" * 64
    after, after_issues = _profile_backup_cut_evidence(
        body, manifest_sha256="a" * 64, owner_records=records,
    )

    assert after is not None and after_issues == ()
    assert after.inventory_sha256 != before.inventory_sha256


def test_v8_source_identity_metadata_is_closed():
    body = _v8_manifest()
    source = body["source"]
    assert isinstance(source, dict)
    root_identity = source["root_identity"]
    assert isinstance(root_identity, dict)
    root_identity["unrecognized"] = "not-allowed"

    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_SOURCE_IDENTITY_INVALID"):
        profile_backup._preflight_manifest_metadata(body)


@pytest.mark.parametrize("mutation,expected_issue", [
    (lambda row: row.pop("head_sha256"), "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE"),
    (lambda row: row.update(head_sha256="short"), "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID"),
    (lambda row: row.update(schema_version=True), "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID"),
    (lambda row: row.update(validation_result="UNVERIFIED"), "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE"),
    (lambda row: row.update(extra_owner_fact="not-allowed"), "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE"),
])
def test_v8_owner_row_tampering_fails_closed(mutation, expected_issue):
    records = _synthetic_owner_records()
    first_results = records[0]["validator_results"]
    assert isinstance(first_results, list)
    mutation(first_results[0])

    rows, issues = _v8_owner_evidence_from_records(records)
    assert rows is None
    assert expected_issue in issues


def test_v8_shared_risk_namespace_absence_is_limited_to_optional_owners():
    def mark_shared_absent(records, owner_id: str) -> None:
        for record in records:
            validations = record["validator_results"]
            assert isinstance(validations, list)
            for row in validations:
                if row.get("owner_id") == owner_id:
                    row.update(
                        disposition="NOT_INITIALIZED",
                        owned_paths=["paper-risk.sqlite3"],
                    )
                    return
        raise AssertionError(owner_id)

    for owner_id in (
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger",
    ):
        records = _synthetic_owner_records()
        mark_shared_absent(records, owner_id)
        rows, issues = _v8_owner_evidence_from_records(records)
        assert issues == ()
        assert rows is not None
        row = next(item for item in rows if item.owner_id == owner_id)
        assert row.owned_paths == ("paper-risk.sqlite3",)
        assert row.disposition == "NOT_INITIALIZED"

    records = _synthetic_owner_records()
    mark_shared_absent(records, "RiskPolicyStore")
    rejected, rejection_issues = _v8_owner_evidence_from_records(records)
    assert rejected is None
    assert "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID" in rejection_issues


def test_v8_cut_evidence_cannot_be_built_with_a_missing_owner(tmp_path):
    body = _v8_manifest()
    records = _synthetic_owner_records()
    cut, issues = _profile_backup_cut_evidence(
        body,
        manifest_sha256="a" * 64,
        owner_records=records,
    )
    assert cut is not None and issues == ()

    missing_owner = sorted(_PROFILE_BACKUP_V8_OWNER_IDS)[0]
    for record in records:
        validations = record["validator_results"]
        assert isinstance(validations, list)
        validations[:] = [row for row in validations if row.get("owner_id") != missing_owner]
    cut, issues = _profile_backup_cut_evidence(
        body,
        manifest_sha256="a" * 64,
        owner_records=records,
    )
    assert cut is None
    assert "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INCOMPLETE" in issues


def test_public_cold_verifier_does_not_qualify_missing_v8_owner_evidence(tmp_path):
    bundle = tmp_path / "incomplete-v8-bundle"
    bundle.mkdir()
    raw = json.dumps(_v8_manifest(), sort_keys=True, separators=(",", ":")).encode() + b"\n"
    (bundle / "manifest.json").write_bytes(raw)
    expected = hashlib.sha256(raw).hexdigest()

    result = verify_profile_backup(bundle, expected_manifest_sha256=expected)
    assert result.status != "PASS"
    assert result.restore_eligible is False
    assert result.cut_evidence is None
    assert any("OWNER_CUT_EVIDENCE" in issue for issue in result.issues)
    with pytest.raises(ProfileBackupError, match="PROFILE_BACKUP_CUT_EVIDENCE_INCOMPLETE"):
        verify_profile_backup_cut(bundle, expected_manifest_sha256=expected)


def test_manually_constructed_cut_evidence_is_not_reported_as_verified():
    binding = "1" * 64
    evidence = profile_backup.ProfileBackupCutEvidence(
        manifest_schema=MANIFEST_SCHEMA_V8,
        manifest_sha256="2" * 64,
        inventory_sha256="3" * 64,
        profile_id="controlled-profile",
        account_id="controlled-account",
        profile_binding_sha256=binding,
        source_root_identity=profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256=binding,
            volume_id="controlled-volume",
            file_id="controlled-file",
        ),
        lease_cut_generation=1,
        owners=(),
        owner_evidence_sha256="4" * 64,
    )

    assert evidence.status == "UNVERIFIED"
    assert evidence.issues == ("PROFILE_BACKUP_CUT_EVIDENCE_UNVERIFIED",)


def test_v8_public_model_and_mcp_settings_restore_without_credentials(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.persistence.profile_restore_stage import (
        restore_profile_backup_to_stage, verify_restore_pending_marker,
        restore_pending_blocks_execution, ProfileRestoreStageError,
    )
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.providers.mcp_config import McpServerConfigStore
    from test_profile_backup import (
        _save_public_model_and_mcp_settings, _forbid_backup_secret_reads,
    )
    from test_profile_backup_http import _prepare_controlled_source

    data_root = tmp_path / "public-config-user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, account_id = _prepare_controlled_source(data_root, seed_history_fill=False)
    source = data_root / source_name
    authority = ProfileCutAuthority.open()
    authority.initialize()
    bundles = data_root / "bundles"
    bundles.mkdir()
    with ProfileLease.acquire(source) as lease:
        app = create_bootstrap_application(source, lease)
        try:
            public_bytes, sentinels = _save_public_model_and_mcp_settings(source, lease)
            with monkeypatch.context() as guard:
                _forbid_backup_secret_reads(guard)
                receipt = profile_backup.capture_profile_backup_v8(
                    profile_lease=lease, destination_parent=bundles,
                    profile_cut_authority=authority, timeout_seconds=15,
                )
            assert receipt.status == "COMPLETE", receipt.issues
            assert receipt.cut_receipt is not None
        finally:
            app.close()

    bundle = Path(receipt.bundle_path)
    target = data_root / "restored-public-config"
    with monkeypatch.context() as guard:
        _forbid_backup_secret_reads(guard)
        cold = profile_backup.verify_profile_backup(
            bundle, expected_manifest_sha256=receipt.manifest_sha256,
        )
        assert cold.status == "PASS", cold.issues
        assert cold.restore_eligible is False  # A hash does not replace the signed cut.
        restore_profile_backup_to_stage(
            target_profile_id=receipt.cut_receipt.profile_id,
            bundle_dir=bundle, destination_profile_root=target,
            expected_manifest_sha256=receipt.manifest_sha256,
            profile_cut_authority=authority, cut_receipt=receipt.cut_receipt,
        )
    assert verify_restore_pending_marker(target) == "PENDING"
    assert restore_pending_blocks_execution(target)
    marker = json.loads((target / "restore_pending.json").read_bytes())
    assert marker["runtime_state"] == "STOPPED"
    assert marker["activation_authorized"] is False
    assert marker["account_id"] == account_id
    for root in (bundle, target):
        assert not any(path.name.casefold() in {"secrets.dpapi", "mcp-secrets.dpapi"}
                       for path in root.rglob("*"))
        for name, raw in public_bytes.items():
            assert (root / name).read_bytes() == raw
        assert all(secret.encode() not in path.read_bytes()
                   for path in root.rglob("*") if path.is_file()
                   for secret in sentinels)
    with ProfileLease.acquire(target) as lease:
        settings = LLMSettingsStore(target, profile_lease=lease)
        team, saved = settings.team_model_settings()
        assert saved and team == json.loads(public_bytes["settings.json"])["team_model_config"]
        assert settings.api_key() == ""
        assert settings.config().enabled is False
        mcp = McpServerConfigStore(target, profile_lease=lease)
        assert [item.server_id for item in mcp.list()] == ["controlled-data"]
        assert not mcp.secrets_path.exists()  # Reentry is required on every destination.

    # The successful cut must not authorize a subsequently damaged public document.
    (bundle / "mcp-servers.json").write_bytes(b'{}')
    damaged = profile_backup.verify_profile_backup(
        bundle, expected_manifest_sha256=receipt.manifest_sha256,
    )
    assert damaged.status == "FAIL" and not damaged.restore_eligible
    refused_target = data_root / "damaged-restore-target"
    with pytest.raises(ProfileRestoreStageError):
        restore_profile_backup_to_stage(
            target_profile_id=receipt.cut_receipt.profile_id,
            bundle_dir=bundle, destination_profile_root=refused_target,
            expected_manifest_sha256=receipt.manifest_sha256,
            profile_cut_authority=authority, cut_receipt=receipt.cut_receipt,
        )
    assert not refused_target.exists()
    assert (target / "mcp-servers.json").read_bytes() == public_bytes["mcp-servers.json"]

