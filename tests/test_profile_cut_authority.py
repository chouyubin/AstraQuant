from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import threading
import uuid
import hashlib
from dataclasses import asdict, replace
from types import SimpleNamespace

import pytest

from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthority,
    ProfileCutAuthorityError,
    ProfileCutReceipt,
    ProfileCutRevalidation,
    ProfileMigrationRecord,
    ProfileRestoreTargetGrant,
    _assert_controlled_test_profile_cut_revalidation,
    _assert_profile_cut_revalidation_issued,
    _validate_successor_checkpoint_payload,
)
from aq_next.persistence import profile_backup
from aq_next.persistence import profile_cut_authority as authority_module
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore


_REPO_ROOT = Path(__file__).resolve().parents[1]
_TEST_ROOT_ENV = "AQ_NEXT_AUTHORITY_TEST_ROOT"
_TEST_RUN_ROOT = Path(os.environ[_TEST_ROOT_ENV]) if os.environ.get(_TEST_ROOT_ENV) else Path(
    tempfile.mkdtemp(prefix="aq-next-profile-cut-authority-")
)
_TEST_RUN_ROOT.mkdir(parents=True, exist_ok=True)


def _fresh_root(name: str) -> Path:
    root = _TEST_RUN_ROOT / name / str(uuid.uuid4())
    root.mkdir(parents=True, exist_ok=False)
    return root


def _assert_code(expected: str, action) -> None:
    with pytest.raises(ProfileCutAuthorityError) as caught:
        action()
    assert caught.value.code == expected


def _prepare_live_budget_restore(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    """Build a fresh, real V8 BudgetStore restore target for Authority component tests."""
    from aq_next import runtime_paths
    from aq_next.paper_bootstrap import (
        bootstrap_workbench_for,
        create_bootstrap_application,
    )
    from aq_next.persistence.profile_backup import capture_profile_backup_v8
    from aq_next.persistence.profile_restore_stage import restore_profile_backup_to_stage
    from aq_next.providers.budgeted import BudgetStore

    run = tmp_path / "live-budget-owner-restore"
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
                {"command_key": "authority-budget-owner-init", "initial_cash": "100000.00"},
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
                {"command_key": "authority-budget-owner-config",
                 "configuration": derived["configuration"]},
            )
            assert configured["status"] == "CONFIGURED"
            assembled = bench.execute(
                "assemble_account",
                {"command_key": "authority-budget-owner-assemble"},
            )
            assert assembled["status"] == "ASSEMBLED"

            budget_path = source / profile_backup._PROFILE_BACKUP_V8_OWNER_PATHS[
                "BudgetStore"
            ]
            budget = BudgetStore(budget_path, profile_lease=source_lease)
            budget.ensure_data_usage_grant(
                "authority-budget-owner-data@1", 1, account_id,
                source_config={"source": "authority-owner-rebinding-test"},
            )
            receipt = capture_profile_backup_v8(
                profile_lease=source_lease,
                destination_parent=bundles,
                profile_cut_authority=authority,
                timeout_seconds=15,
            )
            assert receipt.cut_receipt is not None, receipt.issues
        finally:
            app.close()

    bundle = Path(receipt.bundle_path)
    target = run / "restored-profile"
    restore_profile_backup_to_stage(
        target_profile_id=receipt.cut_receipt.profile_id,
        bundle_dir=bundle,
        destination_profile_root=target,
        profile_cut_authority=authority,
        cut_receipt=receipt.cut_receipt,
    )
    target_lease = ProfileLease.acquire(target)
    try:
        marker = json.loads((target / "restore_pending.json").read_bytes())
        grant = authority.load_restore_target_grant(
            marker["restore_grant_id"],
            bundle_dir=bundle,
            target_profile_lease=target_lease,
        )
    except BaseException:
        target_lease.close()
        raise
    return authority, receipt.cut_receipt, grant, bundle, target, target_lease


def _assert_restore_target_pending_without_activation(target: Path) -> None:
    from aq_next.persistence.profile_restore_stage import (
        restore_pending_blocks_execution,
        verify_restore_pending_marker,
    )

    marker = json.loads((target / "restore_pending.json").read_bytes())
    assert verify_restore_pending_marker(target) == "PENDING"
    assert restore_pending_blocks_execution(target) is True
    assert marker["state"] == "RESTORE_PENDING"
    assert marker["runtime_state"] == "STOPPED"
    assert marker["activation_authorized"] is False


def _synthetic_cut_evidence(
    *,
    source_root_identity: profile_backup.ProfileBackupRootIdentity | None = None,
    lease_cut_generation: int = 7,
    absent_owner_ids: frozenset[str] = frozenset(),
    shared_namespace_absence_owner_ids: frozenset[str] = frozenset(),
) -> profile_backup.ProfileBackupCutEvidence:
    if source_root_identity is None:
        source_root_identity = profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256="a" * 64,
            volume_id="controlled-volume",
            file_id="controlled-file",
        )
    rows = []
    identity = asdict(source_root_identity)
    for owner_id in sorted(profile_backup._PROFILE_BACKUP_V8_OWNER_IDS):
        owned_path = profile_backup._PROFILE_BACKUP_V8_OWNER_PATHS[owner_id]
        schema_id = f"controlled-owner-schema/{owner_id}/1"
        if owner_id in absent_owner_ids:
            shared_absence = owner_id in shared_namespace_absence_owner_ids
            owned_paths = (owned_path,) if shared_absence else ()
            head_sha256 = profile_backup._v8_absence_head_sha256(
                owner_id=owner_id,
                schema_id=schema_id,
                owned_path=owned_path,
                expected_account_id="controlled-account",
                absence_kind=(
                    "SHARED_NAMESPACE_ABSENT" if shared_absence else "FILE_ABSENT"
                ),
                source_root_identity=identity,
                profile_lease_generation=lease_cut_generation,
            )
            disposition = "NOT_INITIALIZED"
        else:
            owned_paths = (owned_path,)
            head_sha256 = hashlib.sha256(
                f"controlled-owner-head:{owner_id}".encode("utf-8")
            ).hexdigest()
            disposition = "INITIALIZED"
        rows.append(profile_backup.ProfileBackupOwnerEvidence(
            owner_id=owner_id,
            schema_id=schema_id,
            schema_version=1,
            owned_paths=owned_paths,
            head_sha256=head_sha256,
            disposition=disposition,
            validation_result="PASS",
        ))
    owners = tuple(rows)
    return profile_backup.ProfileBackupCutEvidence(
        manifest_schema=profile_backup.MANIFEST_SCHEMA_V8,
        manifest_sha256="1" * 64,
        inventory_sha256="2" * 64,
        profile_id="controlled-profile",
        account_id="controlled-account",
        profile_binding_sha256=source_root_identity.profile_binding_sha256,
        source_root_identity=source_root_identity,
        lease_cut_generation=lease_cut_generation,
        owners=owners,
        owner_evidence_sha256=profile_backup._owner_evidence_sha256(owners),
    )


def _synthetic_successor_checkpoint(
    receipt: ProfileCutReceipt,
    grant: ProfileRestoreTargetGrant,
    *,
    absent_owner_ids: frozenset[str] = frozenset(),
    shared_namespace_absence_owner_ids: frozenset[str] = frozenset(),
) -> profile_backup.ProfileBackupOwnerSuccessorCheckpoint:
    def digest(value: object) -> str:
        raw = json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    owner_rows = []
    for owner_id in sorted(profile_backup._PROFILE_BACKUP_V8_OWNER_IDS):
        semantic: dict[str, object] = {}
        absent = owner_id in absent_owner_ids
        absence_kind = (
            "SHARED_NAMESPACE_ABSENT"
            if owner_id in shared_namespace_absence_owner_ids
            else "FILE_ABSENT"
        ) if absent else None
        owner_rows.append(
            profile_backup.ProfileBackupOwnerSuccessorCheckpointRow(
                schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
                policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
                owner_id=owner_id,
                source_disposition="NOT_INITIALIZED" if absent else "INITIALIZED",
                source_absence_kind=absence_kind,
                target_disposition="NOT_INITIALIZED" if absent else "INITIALIZED",
                target_absence_kind=absence_kind,
                source_semantic_payload=semantic,
                target_semantic_payload=semantic,
                source_semantic_sha256=digest(semantic),
                target_semantic_sha256=digest(semantic),
                comparison_kind=(
                    "SAME_HEAD_IDENTICAL"
                    if owner_id == "PaperLedgerStore"
                    else "SEMANTIC_EQUAL"
                ),
                source_owner_head_sha256="d" * 64,
                target_owner_head_sha256="d" * 64,
                path_rebindings=(),
            )
        )
    return profile_backup.ProfileBackupOwnerSuccessorCheckpoint(
        schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT/1",
        policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
        transition_kind="INITIAL_STOPPED_ADOPTION",
        cut_id=receipt.cut_id,
        cut_receipt_sha256=digest(asdict(receipt)),
        source_manifest_sha256=receipt.manifest_sha256,
        source_profile_id=receipt.profile_id,
        source_account_id=receipt.account_id,
        source_profile_binding=receipt.profile_binding_sha256,
        source_root_identity=profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256=receipt.profile_binding_sha256,
            volume_id=receipt.source_volume_id,
            file_id=receipt.source_file_id,
        ),
        source_lease_generation=receipt.lease_cut_generation,
        target_profile_id=grant.profile_id,
        target_account_id=grant.account_id,
        target_profile_binding=grant.target_profile_binding,
        target_root_identity=profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256=grant.target_profile_binding,
            volume_id=str(grant.staging_root_device),
            file_id=str(grant.staging_root_file_id),
        ),
        grant_id=grant.grant_id,
        grant_sha256=digest(asdict(grant)),
        stopped_marker_sha256=grant.marker_sha256,
        stopped_state="STOPPED",
        owner_rows=tuple(owner_rows),
    )


def _replace_cut_evidence_owners(
    evidence: profile_backup.ProfileBackupCutEvidence,
    owners: tuple[profile_backup.ProfileBackupOwnerEvidence, ...],
) -> profile_backup.ProfileBackupCutEvidence:
    return replace(
        evidence,
        owners=owners,
        owner_evidence_sha256=profile_backup._owner_evidence_sha256(owners),
    )


def test_authority_owned_reader_allows_only_cross_view_ctime_noise(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    path = tmp_path / "manifest.json"
    payload = b"{\"controlled\":true}\n"
    path.write_bytes(payload)

    def stat(*, inode: int = 17, ctime: int = 100) -> SimpleNamespace:
        return SimpleNamespace(
            st_dev=11,
            st_ino=inode,
            st_mode=0o100600,
            st_size=len(payload),
            st_mtime_ns=200,
            st_ctime_ns=ctime,
            st_nlink=1,
            st_file_attributes=0,
        )

    def read_with(path_stats, handle_stats) -> bytes:
        with monkeypatch.context() as context:
            path_iter = iter(path_stats)
            handle_iter = iter(handle_stats)
            context.setattr(
                authority_module,
                "assert_regular_owned_file",
                lambda _path: next(path_iter),
            )
            context.setattr(
                authority_module.os,
                "fstat",
                lambda _fd: next(handle_iter),
            )
            return authority_module._read_owned_file_bytes(path, max_bytes=1024)

    # Windows can report a different ctime for the path and the open handle.
    assert read_with(
        [stat(ctime=100), stat(ctime=100)],
        [stat(ctime=101), stat(ctime=101)],
    ) == payload

    for path_stats, handle_stats in (
        (
            [stat(inode=17), stat(inode=18)],
            [stat(inode=17), stat(inode=17)],
        ),
        (
            [stat(ctime=100), stat(ctime=100)],
            [stat(ctime=101), stat(ctime=102)],
        ),
        (
            [stat(inode=17), stat(inode=17)],
            [stat(inode=18), stat(inode=18)],
        ),
    ):
        with pytest.raises(ProfileCutAuthorityError) as caught:
            read_with(path_stats, handle_stats)
        assert caught.value.code == "PROFILE_CUT_RESTORE_MARKER_INVALID"


def test_authority_cut_evidence_accepts_closed_owner_absence_proofs() -> None:
    evidence = _synthetic_cut_evidence(
        absent_owner_ids=frozenset({"BudgetStore", "RoundQuotaLedger"}),
        shared_namespace_absence_owner_ids=frozenset({"RoundQuotaLedger"}),
    )

    checked = ProfileCutAuthority._validate_cut_evidence(
        profile_backup, evidence, evidence.manifest_sha256,
    )

    assert checked == evidence


def test_authority_cut_evidence_accepts_only_registered_shared_risk_absences() -> None:
    shared_namespace_owners = frozenset({
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    })
    evidence = _synthetic_cut_evidence(
        absent_owner_ids=shared_namespace_owners,
        shared_namespace_absence_owner_ids=shared_namespace_owners,
    )

    checked = ProfileCutAuthority._validate_cut_evidence(
        profile_backup, evidence, evidence.manifest_sha256,
    )

    assert checked == evidence
    assert next(
        row for row in checked.owners if row.owner_id == "RiskPolicyStore"
    ).disposition == "INITIALIZED"


def test_authority_cut_evidence_requires_risk_policy_for_shared_namespace_absence() -> None:
    shared_namespace_owners = frozenset({
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    })
    evidence = _synthetic_cut_evidence(
        absent_owner_ids=shared_namespace_owners | frozenset({"RiskPolicyStore"}),
        shared_namespace_absence_owner_ids=shared_namespace_owners,
    )

    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, evidence, evidence.manifest_sha256,
        ),
    )

    unregistered = _synthetic_cut_evidence(
        absent_owner_ids=frozenset({"RiskPolicyStore"}),
        shared_namespace_absence_owner_ids=frozenset({"RiskPolicyStore"}),
    )
    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, unregistered, unregistered.manifest_sha256,
        ),
    )


def test_authority_cut_evidence_rejects_incomplete_or_fabricated_owner_proofs() -> None:
    evidence = _synthetic_cut_evidence(
        absent_owner_ids=frozenset({"BudgetStore", "RoundQuotaLedger"}),
        shared_namespace_absence_owner_ids=frozenset({"RoundQuotaLedger"}),
    )
    owners = evidence.owners
    absent_index = next(
        index for index, row in enumerate(owners) if row.owner_id == "BudgetStore"
    )

    missing = _replace_cut_evidence_owners(evidence, owners[:-1])
    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, missing, evidence.manifest_sha256,
        ),
    )

    duplicate = _replace_cut_evidence_owners(evidence, owners + (owners[-1],))
    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, duplicate, evidence.manifest_sha256,
        ),
    )

    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup,
            replace(evidence, schema_id="AQN-PROFILE-BACKUP-CUT-EVIDENCE/2"),
            evidence.manifest_sha256,
        ),
    )

    wrong_owner_schema = list(owners)
    wrong_owner_schema[absent_index] = replace(
        wrong_owner_schema[absent_index], schema_id="wrong-owner-schema/1",
    )
    wrong_owner_schema_evidence = _replace_cut_evidence_owners(
        evidence, tuple(wrong_owner_schema),
    )
    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, wrong_owner_schema_evidence, evidence.manifest_sha256,
        ),
    )

    fabricated_absence = list(owners)
    fabricated_absence[absent_index] = replace(
        fabricated_absence[absent_index], head_sha256="f" * 64,
    )
    fabricated_absence_evidence = _replace_cut_evidence_owners(
        evidence, tuple(fabricated_absence),
    )
    _assert_code(
        "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, fabricated_absence_evidence, evidence.manifest_sha256,
        ),
    )

    _assert_code(
        "PROFILE_CUT_MANIFEST_MISMATCH",
        lambda: ProfileCutAuthority._validate_cut_evidence(
            profile_backup, evidence, "9" * 64,
        ),
    )


def test_profile_migration_checkpoint_rejects_digest_only_payload() -> None:
    _assert_code(
        "PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID",
        lambda: _validate_successor_checkpoint_payload(
            profile_backup,
            {"owner_successor_sha256": "a" * 64},
            receipt=None,
            grant=None,
        ),
    )


def test_successor_checkpoint_stability_ignores_only_reissued_owner_seals() -> None:
    issued = {
        "source_manifest_sha256": "a" * 64,
        "owner_rows": [{
            "owner_id": "PaperCoordinator",
            "path_rebindings": [{
                "owner_id": "PaperCoordinator",
                "field_path": "paper_session_binding.session_seq/session_digest",
                "source_proof_sha256": "b" * 64,
                "target_lease_generation": 4,
                "owner_seal": "issued-seal-1",
            }],
        }],
    }
    reissued = json.loads(json.dumps(issued))
    reissued["owner_rows"][0]["path_rebindings"][0]["owner_seal"] = "issued-seal-2"

    assert (
        authority_module._successor_checkpoint_stability_payload(issued)
        == authority_module._successor_checkpoint_stability_payload(reissued)
    )
    reissued["owner_rows"][0]["path_rebindings"][0]["source_proof_sha256"] = "c" * 64
    assert (
        authority_module._successor_checkpoint_stability_payload(issued)
        != authority_module._successor_checkpoint_stability_payload(reissued)
    )


def test_checkpoint_parser_preserves_owner_scoped_historical_rebinding_values() -> None:
    def digest(value: object) -> str:
        raw = json.dumps(
            value,
            ensure_ascii=True,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")
        return hashlib.sha256(raw).hexdigest()

    source_binding = "1" * 64
    target_binding = "2" * 64
    receipt = ProfileCutReceipt(
        schema_id="AQN-PROFILE-CUT-RECEIPT/1",
        scope="PRODUCTION",
        authority_id=str(uuid.uuid4()),
        key_id="3" * 64,
        cut_id=str(uuid.uuid4()),
        cut_generation=1,
        issued_sequence=1,
        manifest_schema="AQN-PROFILE-BACKUP-MANIFEST/8",
        manifest_sha256="4" * 64,
        inventory_sha256="5" * 64,
        profile_id="profile-1",
        account_id="account-1",
        profile_binding_sha256=source_binding,
        source_volume_id="10",
        source_file_id="20",
        lease_cut_generation=7,
        owner_evidence_sha256="6" * 64,
        signature="7" * 64,
    )
    grant = ProfileRestoreTargetGrant(
        schema_id="AQN-PROFILE-RESTORE-TARGET-GRANT/1",
        scope="PRODUCTION",
        authority_id=receipt.authority_id,
        key_id=receipt.key_id,
        grant_id=str(uuid.uuid4()),
        cut_id=receipt.cut_id,
        cut_receipt_sha256=digest(asdict(receipt)),
        cut_generation=1,
        source_manifest_sha256=receipt.manifest_sha256,
        profile_id=receipt.profile_id,
        account_id=receipt.account_id,
        source_profile_binding=source_binding,
        target_profile_binding=target_binding,
        staging_root_device=30,
        staging_root_file_id=40,
        destination_path_sha256=target_binding,
        destination_parent_device=30,
        destination_parent_file_id=50,
        marker_sha256="8" * 64,
        issued_sequence=2,
        signature="9" * 64,
    )

    owner_rows = []
    for owner_id in sorted(profile_backup._PROFILE_BACKUP_V8_OWNER_IDS):
        source_semantics = {"owner_id": owner_id, "state": "unchanged"}
        target_semantics = source_semantics
        rebindings = ()
        if owner_id == "TeamRecordStore":
            target_semantics = {"owner_id": owner_id, "state": "rebound"}
            rebindings = (
                profile_backup.OwnerPathRebinding(
                    schema_id="TEAM-RECORD-PROFILE-BINDING-REBIND/1",
                    owner_id=owner_id,
                    field_path="records.profile_binding_sha256",
                    relative_path=profile_backup._PROFILE_BACKUP_V8_OWNER_PATHS[owner_id],
                    source_binding_sha256="a" * 64,
                    target_binding_sha256="b" * 64,
                    owner_operation_id="operation-1",
                    owner_operation_schema_id="team-record-operation/1",
                    source_proof_sha256="c" * 64,
                    target_lease_generation=99,
                    owner_seal="owner-issued-seal",
                ),
            )
        owner_rows.append(
            profile_backup.ProfileBackupOwnerSuccessorCheckpointRow(
                schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
                policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
                owner_id=owner_id,
                source_disposition="INITIALIZED",
                source_absence_kind=None,
                target_disposition="INITIALIZED",
                target_absence_kind=None,
                source_semantic_payload=source_semantics,
                target_semantic_payload=target_semantics,
                source_semantic_sha256=digest(source_semantics),
                target_semantic_sha256=digest(target_semantics),
                comparison_kind=(
                    "SAME_HEAD_IDENTICAL"
                    if owner_id == "PaperLedgerStore"
                    else "SEMANTIC_EQUAL"
                ),
                source_owner_head_sha256="d" * 64,
                target_owner_head_sha256="e" * 64,
                path_rebindings=rebindings,
            )
        )
    checkpoint = profile_backup.ProfileBackupOwnerSuccessorCheckpoint(
        schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT/1",
        policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
        transition_kind="INITIAL_STOPPED_ADOPTION",
        cut_id=receipt.cut_id,
        cut_receipt_sha256=digest(asdict(receipt)),
        source_manifest_sha256=receipt.manifest_sha256,
        source_profile_id=receipt.profile_id,
        source_account_id=receipt.account_id,
        source_profile_binding=source_binding,
        source_root_identity=profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256=source_binding,
            volume_id=receipt.source_volume_id,
            file_id=receipt.source_file_id,
        ),
        source_lease_generation=receipt.lease_cut_generation,
        target_profile_id=grant.profile_id,
        target_account_id=grant.account_id,
        target_profile_binding=target_binding,
        target_root_identity=profile_backup.ProfileBackupRootIdentity(
            profile_binding_sha256=target_binding,
            volume_id=str(grant.staging_root_device),
            file_id=str(grant.staging_root_file_id),
        ),
        grant_id=grant.grant_id,
        grant_sha256=digest(asdict(grant)),
        stopped_marker_sha256=grant.marker_sha256,
        stopped_state="STOPPED",
        owner_rows=tuple(owner_rows),
    )
    payload = profile_backup._profile_backup_owner_successor_checkpoint_payload(
        checkpoint,
    )

    parsed = _validate_successor_checkpoint_payload(
        profile_backup,
        payload,
        receipt=receipt,
        grant=grant,
    )

    assert type(parsed) is profile_backup.ProfileBackupOwnerSuccessorCheckpoint
    team_row = next(
        row for row in parsed.owner_rows if row.owner_id == "TeamRecordStore"
    )
    mapping = team_row.path_rebindings[0]
    assert mapping.source_binding_sha256 == "a" * 64
    assert mapping.target_binding_sha256 == "b" * 64
    assert mapping.target_lease_generation == 99

    shared_namespace_owners = frozenset({
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    })
    shared_checkpoint = _synthetic_successor_checkpoint(
        receipt,
        grant,
        absent_owner_ids=shared_namespace_owners,
        shared_namespace_absence_owner_ids=shared_namespace_owners,
    )
    shared_payload = profile_backup._profile_backup_owner_successor_checkpoint_payload(
        shared_checkpoint,
    )
    parsed_shared = _validate_successor_checkpoint_payload(
        profile_backup,
        shared_payload,
        receipt=receipt,
        grant=grant,
    )
    assert {
        row.owner_id for row in parsed_shared.owner_rows
        if row.source_absence_kind == "SHARED_NAMESPACE_ABSENT"
    } == shared_namespace_owners
    assert next(
        row for row in parsed_shared.owner_rows if row.owner_id == "RiskPolicyStore"
    ).source_disposition == "INITIALIZED"

    policy_absent_checkpoint = _synthetic_successor_checkpoint(
        receipt,
        grant,
        absent_owner_ids=shared_namespace_owners | frozenset({"RiskPolicyStore"}),
        shared_namespace_absence_owner_ids=shared_namespace_owners,
    )
    policy_absent_payload = (
        profile_backup._profile_backup_owner_successor_checkpoint_payload(
            policy_absent_checkpoint,
        )
    )
    _assert_code(
        "PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID",
        lambda: _validate_successor_checkpoint_payload(
            profile_backup,
            policy_absent_payload,
            receipt=receipt,
            grant=grant,
        ),
    )


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_budget_path_bindings_are_accepted_through_the_original_owner_verifier(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aq_next import persistence
    from aq_next.providers.budgeted import BudgetStore

    authority, receipt, grant, bundle, target, target_lease = (
        _prepare_live_budget_restore(tmp_path, monkeypatch)
    )
    verifier_calls: list[str] = []
    original_verify = BudgetStore.verify_profile_backup_v8_owner_successor.__func__

    def traced_verify(cls, **kwargs):
        verifier_calls.append(kwargs["authority_verified_owner_row"].owner_id)
        return original_verify(cls, **kwargs)

    monkeypatch.setattr(
        BudgetStore,
        "verify_profile_backup_v8_owner_successor",
        classmethod(traced_verify),
    )
    try:
        migration = authority.record_restore_adoption(
            grant,
            receipt,
            bundle_dir=bundle,
            target_profile_lease=target_lease,
        )
        assert "BudgetStore" in verifier_calls

        budget_row = next(
            row for row in migration.owner_successor_checkpoint.owner_rows
            if row.owner_id == "BudgetStore"
        )
        assert budget_row.comparison_kind == "OWNER_PATH_REBOUND_EXACT_SEMANTIC_MATCH"
        assert len(budget_row.path_rebindings) == 1
        mapping = budget_row.path_rebindings[0]
        source_binding = BudgetStore._profile_backup_v8_store_binding_values(
            bundle / "model-budget.sqlite3", cold=True,
        )
        target_binding = BudgetStore._profile_backup_v8_store_binding_values(
            target / "model-budget.sqlite3", cold=False,
        )
        assert len(source_binding) == 1
        assert len(target_binding) == 1
        assert mapping.field_path == "budget_policy_events.profile_binding_hash"
        assert mapping.relative_path == "model-budget.sqlite3"
        assert mapping.source_binding_sha256 == source_binding[0]
        assert mapping.target_binding_sha256 == target_binding[0]
        assert mapping.source_binding_sha256 != receipt.profile_binding_sha256
        assert mapping.target_binding_sha256 != grant.target_profile_binding
        assert mapping.source_binding_sha256 != mapping.target_binding_sha256
        assert mapping.target_lease_generation > 0
        _assert_restore_target_pending_without_activation(target)

        # Root-profile bindings remain checked against the signed receipt and grant.
        payload = persistence.profile_backup._profile_backup_owner_successor_checkpoint_payload(
            migration.owner_successor_checkpoint,
        )
        forged_root = json.loads(persistence.profile_backup._canonical(payload))
        wrong_root_binding = (
            "0" if grant.target_profile_binding[0] != "0" else "1"
        ) + grant.target_profile_binding[1:]
        forged_root["target_profile_binding"] = wrong_root_binding
        forged_root["target_root_identity"]["profile_binding_sha256"] = wrong_root_binding
        _assert_code(
            "PROFILE_CUT_MIGRATION_CHECKPOINT_INVALID",
            lambda: _validate_successor_checkpoint_payload(
                persistence.profile_backup,
                forged_root,
                receipt=receipt,
                grant=grant,
            ),
        )
    finally:
        target_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
@pytest.mark.parametrize(
    "tamper",
    ["source_binding_sha256", "target_binding_sha256", "target_lease_generation", "missing_proof"],
)
def test_forged_budget_owner_rebinding_is_rejected_and_target_stays_pending(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    tamper: str,
) -> None:
    from aq_next.providers.budgeted import BudgetStore

    authority, receipt, grant, bundle, target, target_lease = (
        _prepare_live_budget_restore(tmp_path, monkeypatch)
    )
    verifier_calls: list[str] = []
    original_rebind = BudgetStore.rebind_profile_backup_v8_owner_path.__func__
    original_verify = BudgetStore.verify_profile_backup_v8_owner_successor.__func__

    def alter_persisted_owner_proof(cls, **kwargs):
        mapping = original_rebind(cls, **kwargs)
        target_path = Path(kwargs["target_profile_lease"].profile_root) / "model-budget.sqlite3"
        with kwargs["target_profile_lease"].commit_operation():
            with sqlite3.connect(target_path) as db:
                row = db.execute(
                    "SELECT operation_seq,record_json FROM budget_owner_path_rebindings "
                    "ORDER BY operation_seq DESC LIMIT 1",
                ).fetchone()
                assert row is not None
                if tamper == "missing_proof":
                    db.execute(
                        "DELETE FROM budget_owner_path_rebindings WHERE operation_seq=?",
                        (row[0],),
                    )
                else:
                    payload = json.loads(row[1])
                    if tamper.endswith("_binding_sha256"):
                        prior = payload[tamper]
                        payload[tamper] = (
                            "0" if prior[0] != "0" else "1"
                        ) + prior[1:]
                    else:
                        payload[tamper] += 1
                    raw = json.dumps(
                        payload,
                        ensure_ascii=True,
                        sort_keys=True,
                        separators=(",", ":"),
                        allow_nan=False,
                    )
                    db.execute(
                        "UPDATE budget_owner_path_rebindings "
                        "SET record_json=?,record_sha256=? WHERE operation_seq=?",
                        (
                            raw,
                            hashlib.sha256(raw.encode("utf-8")).hexdigest(),
                            row[0],
                        ),
                    )
        return mapping

    def traced_verify(cls, **kwargs):
        verifier_calls.append(kwargs["authority_verified_owner_row"].owner_id)
        return original_verify(cls, **kwargs)

    monkeypatch.setattr(
        BudgetStore,
        "rebind_profile_backup_v8_owner_path",
        classmethod(alter_persisted_owner_proof),
    )
    monkeypatch.setattr(
        BudgetStore,
        "verify_profile_backup_v8_owner_successor",
        classmethod(traced_verify),
    )
    try:
        with pytest.raises(ProfileCutAuthorityError) as caught:
            authority.record_restore_adoption(
                grant,
                receipt,
                bundle_dir=bundle,
                target_profile_lease=target_lease,
            )
        assert caught.value.code == "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED"
        assert "BudgetStore" in verifier_calls
        _assert_restore_target_pending_without_activation(target)
    finally:
        target_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_wrong_budget_target_root_is_rejected_and_original_target_stays_pending(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    authority, receipt, grant, bundle, target, target_lease = (
        _prepare_live_budget_restore(tmp_path, monkeypatch)
    )
    wrong_root = tmp_path / "wrong-target-root"
    wrong_root.mkdir()
    wrong_lease = ProfileLease.acquire(wrong_root)
    try:
        with pytest.raises(ProfileCutAuthorityError):
            authority.record_restore_adoption(
                grant,
                receipt,
                bundle_dir=bundle,
                target_profile_lease=wrong_lease,
            )
        _assert_restore_target_pending_without_activation(target)
    finally:
        wrong_lease.close()
        target_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_production_authority_uses_dpapi_and_reopens_in_a_new_process() -> None:
    root = _fresh_root("production-reopen")
    first = ProfileCutAuthority.open(root)
    identity = first.initialize()

    assert identity == first.identity()
    assert identity.scope == "PRODUCTION"
    protected_key = root / "profile-cut-signing-key.dpapi"
    assert protected_key.read_bytes().startswith(b"AQN-DPAPI-1\n")
    assert (root / "profile-cut-events.json").is_file()

    code = (
        "import json,sys; "
        "from aq_next.persistence.profile_cut_authority import ProfileCutAuthority; "
        "i=ProfileCutAuthority.open(sys.argv[1]).identity(); "
        "print(json.dumps({'authority_id':i.authority_id,'key_id':i.key_id,'scope':i.scope}))"
    )
    environment = os.environ.copy()
    source_path = str(_REPO_ROOT / "src")
    environment["PYTHONPATH"] = source_path + os.pathsep + environment.get("PYTHONPATH", "")
    process = subprocess.run(
        [sys.executable, "-c", code, str(root)],
        cwd=_REPO_ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert process.returncode == 0, process.stderr
    observed = json.loads(process.stdout.strip())
    assert observed == {
        "authority_id": identity.authority_id,
        "key_id": identity.key_id,
        "scope": "PRODUCTION",
    }


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_load_profile_migration_rejects_unknown_ids_and_nonproduction_scope() -> None:
    authority = ProfileCutAuthority.open(_fresh_root("migration-load-unknown"))
    authority.initialize()
    _assert_code(
        "PROFILE_CUT_MIGRATION_RECORD_INVALID",
        lambda: authority.load_profile_migration(str(uuid.uuid4())),
    )
    _assert_code(
        "PROFILE_CUT_MIGRATION_RECORD_INVALID",
        lambda: authority.load_profile_migration("not-an-id"),
    )

    controlled = ProfileCutAuthority._open_controlled_test(
        _fresh_root("migration-load-controlled-scope"),
    )
    controlled.initialize()
    _assert_code(
        "PROFILE_CUT_TEST_ISSUER_DENIED",
        lambda: controlled.load_profile_migration(str(uuid.uuid4())),
    )


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_load_profile_migration_replays_and_rejects_tampered_journal() -> None:
    root = _fresh_root("migration-load-tampered-journal")
    authority = ProfileCutAuthority.open(root)
    authority.initialize()
    journal = root / "profile-cut-events.json"
    journal.write_bytes(journal.read_bytes() + b" ")

    _assert_code(
        "PROFILE_CUT_AUTHORITY_TAMPERED",
        lambda: authority.load_profile_migration(str(uuid.uuid4())),
    )


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
@pytest.mark.parametrize(
    "append_failure",
    [
        None,
        "before_pending_anchor",
        "before_journal_append",
        "after_journal_append",
        "after_anchor_commit",
        "missing_pending_blob",
        "tampered_pending_blob",
    ],
)
def test_load_profile_migration_uses_bounded_pending_blob_and_recovers(
    append_failure: str | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from aq_next.persistence import profile_cut_authority as authority_module

    root = _fresh_root("migration-load-cross-process")
    authority = ProfileCutAuthority.open(root)
    authority.initialize()
    source_identity = profile_backup.ProfileBackupRootIdentity(
        profile_binding_sha256="1" * 64,
        volume_id="100",
        file_id="200",
    )
    shared_namespace_owners = frozenset({
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    })
    absent_owner_ids = frozenset(
        profile_backup._PROFILE_BACKUP_V8_OWNER_IDS - {"RiskPolicyStore"}
    )
    evidence = _synthetic_cut_evidence(
        source_root_identity=source_identity,
        absent_owner_ids=absent_owner_ids,
        shared_namespace_absence_owner_ids=shared_namespace_owners,
    )

    # This is a complete test-signed journal fixture. It exercises authenticated
    # decoding in a new process, without claiming current owner revalidation.
    with authority._locked() as (lease, secret_store):
        state = authority._load_state(lease, secret_store)
        receipt_values = {
            "schema_id": "AQN-PROFILE-CUT-RECEIPT/1",
            "scope": "PRODUCTION",
            "authority_id": state.authority_id,
            "key_id": state.key_id,
            "cut_id": str(uuid.uuid4()),
            "cut_generation": 1,
            "issued_sequence": 1,
            "manifest_schema": evidence.manifest_schema,
            "manifest_sha256": evidence.manifest_sha256,
            "inventory_sha256": evidence.inventory_sha256,
            "profile_id": evidence.profile_id,
            "account_id": evidence.account_id,
            "profile_binding_sha256": evidence.profile_binding_sha256,
            "source_volume_id": source_identity.volume_id,
            "source_file_id": source_identity.file_id,
            "lease_cut_generation": evidence.lease_cut_generation,
            "owner_evidence_sha256": evidence.owner_evidence_sha256,
        }
        receipt = ProfileCutReceipt(
            **receipt_values,
            signature=authority_module._sign(state.key, receipt_values),
        )
        authority._append_event(
            lease,
            secret_store,
            state,
            "CUT_ISSUED",
            {
                "receipt": asdict(receipt),
                "source_evidence": json.loads(
                    authority_module._canonical(asdict(evidence)),
                ),
            },
        )

        grant_values = {
            "schema_id": "AQN-PROFILE-RESTORE-TARGET-GRANT/1",
            "scope": "PRODUCTION",
            "authority_id": state.authority_id,
            "key_id": state.key_id,
            "grant_id": str(uuid.uuid4()),
            "cut_id": receipt.cut_id,
            "cut_receipt_sha256": authority_module._sha256(
                authority_module._canonical(asdict(receipt)),
            ),
            "cut_generation": receipt.cut_generation,
            "source_manifest_sha256": receipt.manifest_sha256,
            "profile_id": receipt.profile_id,
            "account_id": receipt.account_id,
            "source_profile_binding": receipt.profile_binding_sha256,
            "target_profile_binding": "3" * 64,
            "staging_root_device": 30,
            "staging_root_file_id": 50,
            "destination_path_sha256": "4" * 64,
            "destination_parent_device": 30,
            "destination_parent_file_id": 40,
            "marker_sha256": "5" * 64,
            "issued_sequence": 2,
        }
        grant = ProfileRestoreTargetGrant(
            **grant_values,
            signature=authority_module._sign(state.key, grant_values),
        )
        authority._append_event(
            lease,
            secret_store,
            state,
            "RESTORE_GRANT_ISSUED",
            {"grant": asdict(grant)},
        )

        checkpoint = _synthetic_successor_checkpoint(
            receipt,
            grant,
            absent_owner_ids=absent_owner_ids,
            shared_namespace_absence_owner_ids=shared_namespace_owners,
        )
        checkpoint_payload = (
            authority_module._profile_backup_owner_successor_checkpoint_payload(
                profile_backup,
                checkpoint,
            )
        )
        migration_values = {
            "schema_id": "AQN-PROFILE-MIGRATION-RECORD/2",
            "scope": "PRODUCTION",
            "authority_id": state.authority_id,
            "key_id": state.key_id,
            "migration_id": str(uuid.uuid4()),
            "cut_id": receipt.cut_id,
            "grant_id": grant.grant_id,
            "cut_receipt_sha256": state.receipt_digests[receipt.cut_id],
            "target_profile_binding": grant.target_profile_binding,
            "target_root_device": grant.staging_root_device,
            "target_root_file_id": grant.staging_root_file_id,
            "destination_path_sha256": grant.destination_path_sha256,
            "destination_parent_device": grant.destination_parent_device,
            "destination_parent_file_id": grant.destination_parent_file_id,
            "marker_sha256": grant.marker_sha256,
            "profile_id": grant.profile_id,
            "account_id": grant.account_id,
            "adoption_target_lease_generation": 9,
            "owner_successor_checkpoint": checkpoint,
            "owner_successor_sha256": authority_module._sha256(
                authority_module._canonical(checkpoint_payload),
            ),
            "issued_sequence": 3,
            "cut_generation": grant.cut_generation,
        }
        record_body = authority_module._migration_record_body_from_values(
            migration_values,
            checkpoint_payload,
        )
        record = ProfileMigrationRecord(
            **migration_values,
            signature=authority_module._sign(state.key, record_body),
        )
        migration_payload = {
            "migration_record": authority_module._migration_record_payload(
                profile_backup,
                record,
            ),
        }
        original_save_anchor = ProfileCutAuthority._save_anchor
        if append_failure == "before_pending_anchor":
            def fail_pending_anchor(_authority, _store, pending_anchor):
                if pending_anchor.get("pending", {}).get("schema_id") == (
                    authority_module._PENDING_EVENT_REF_SCHEMA
                ):
                    raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE")
                return original_save_anchor(_authority, _store, pending_anchor)

            monkeypatch.setattr(ProfileCutAuthority, "_save_anchor", fail_pending_anchor)
        elif append_failure in {
            "before_journal_append", "missing_pending_blob", "tampered_pending_blob",
        }:
            def fail_journal_write(_authority, *_args, **_kwargs):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE")

            monkeypatch.setattr(ProfileCutAuthority, "_write_journal", fail_journal_write)
        elif append_failure == "after_journal_append":
            def fail_anchor_commit(_authority, _store, candidate_anchor):
                if (
                    candidate_anchor.get("pending") is None
                    and candidate_anchor.get("sequence") == 3
                ):
                    raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE")
                return original_save_anchor(_authority, _store, candidate_anchor)

            monkeypatch.setattr(ProfileCutAuthority, "_save_anchor", fail_anchor_commit)
        elif append_failure == "after_anchor_commit":
            def fail_blob_cleanup(_authority, *_args, **_kwargs):
                raise ProfileCutAuthorityError("PROFILE_CUT_AUTHORITY_UNAVAILABLE")

            monkeypatch.setattr(
                ProfileCutAuthority,
                "_remove_pending_event_blob",
                fail_blob_cleanup,
            )

        if append_failure is None:
            authority._append_event(
                lease,
                secret_store,
                state,
                "RESTORE_ADOPTION_RECORDED",
                migration_payload,
            )
        else:
            with pytest.raises(ProfileCutAuthorityError) as caught:
                authority._append_event(
                    lease,
                    secret_store,
                    state,
                    "RESTORE_ADOPTION_RECORDED",
                    migration_payload,
                )
            assert caught.value.code == "PROFILE_CUT_AUTHORITY_UNAVAILABLE"

    pending_blob_path = root / authority_module._PENDING_EVENT_FILE_NAME
    if append_failure == "missing_pending_blob":
        pending_blob_path.unlink()
        _assert_code(
            "PROFILE_CUT_AUTHORITY_TAMPERED",
            lambda: ProfileCutAuthority.open(root).identity(),
        )
        return
    if append_failure == "tampered_pending_blob":
        pending_blob_path.write_bytes(pending_blob_path.read_bytes() + b" ")
        _assert_code(
            "PROFILE_CUT_AUTHORITY_TAMPERED",
            lambda: ProfileCutAuthority.open(root).identity(),
        )
        return

    if append_failure is not None:
        assert pending_blob_path.is_file()
        pending_blob_raw = pending_blob_path.read_bytes()
        pending_blob = json.loads(pending_blob_raw)
        assert pending_blob["schema_id"] == authority_module._PENDING_EVENT_BLOB_SCHEMA
        assert "key_b64" not in pending_blob
        assert len(pending_blob_raw) > authority_module._MAX_ANCHOR_CHARS
        lease = ProfileLease.acquire(root)
        try:
            store = ProtectedSecretStore(
                root,
                file_name="profile-cut-signing-key.dpapi",
                profile_lease=lease,
            )
            protected_anchor = json.loads(store.read())
        finally:
            lease.close()
        if append_failure == "before_pending_anchor":
            assert protected_anchor["pending"] is None
            assert json.loads(
                (root / "profile-cut-events.json").read_text(encoding="utf-8"),
            )["events"][-1]["kind"] != "RESTORE_ADOPTION_RECORDED"
        elif append_failure == "after_anchor_commit":
            assert protected_anchor["pending"] is None
            committed_events = json.loads(
                (root / "profile-cut-events.json").read_text(encoding="utf-8"),
            )["events"]
            assert committed_events[-1]["kind"] == "RESTORE_ADOPTION_RECORDED"
        else:
            reference = protected_anchor["pending"]
            assert reference["schema_id"] == authority_module._PENDING_EVENT_REF_SCHEMA
            assert len(json.dumps(reference, sort_keys=True).encode("utf-8")) < (
                authority_module._MAX_ANCHOR_CHARS
            )
            journal_events = json.loads(
                (root / "profile-cut-events.json").read_text(encoding="utf-8"),
            )["events"]
            has_migration_event = journal_events[-1]["kind"] == "RESTORE_ADOPTION_RECORDED"
            assert has_migration_event is (append_failure == "after_journal_append")

    monkeypatch.undo()
    reopened = ProfileCutAuthority.open(root)
    assert reopened.load_profile_migration(record.migration_id) == record
    assert not pending_blob_path.exists()
    with reopened._locked() as (_lease, store):
        committed_anchor = json.loads(store.read())
    assert committed_anchor["pending"] is None

    if append_failure is not None:
        return

    assert authority.load_profile_migration(record.migration_id) == record
    journal = json.loads((root / "profile-cut-events.json").read_text(encoding="utf-8"))
    migration_event = journal["events"][-1]
    assert migration_event["kind"] == "RESTORE_ADOPTION_RECORDED"
    lease = ProfileLease.acquire(root)
    try:
        store = ProtectedSecretStore(
            root,
            file_name="profile-cut-signing-key.dpapi",
            profile_lease=lease,
        )
        committed_anchor = json.loads(store.read())
    finally:
        lease.close()
    would_be_inline_anchor = {
        **committed_anchor,
        "sequence": migration_event["sequence"] - 1,
        "head_sha256": migration_event["previous_sha256"],
        "pending": {
            "previous_sequence": migration_event["sequence"] - 1,
            "previous_head_sha256": migration_event["previous_sha256"],
            "event": migration_event,
        },
    }
    assert len(authority_module._canonical(would_be_inline_anchor)) > (
        authority_module._MAX_ANCHOR_CHARS
    )
    code = (
        "import json,sys; "
        "from aq_next.persistence.profile_cut_authority import ProfileCutAuthority; "
        "r=ProfileCutAuthority.open(sys.argv[1]).load_profile_migration(sys.argv[2]); "
        "print(json.dumps({'migration_id':r.migration_id,'issued_sequence':r.issued_sequence,"
        "'authority_id':r.authority_id,'signature':r.signature},sort_keys=True))"
    )
    environment = os.environ.copy()
    source_path = str(_REPO_ROOT / "src")
    environment["PYTHONPATH"] = source_path + os.pathsep + environment.get("PYTHONPATH", "")
    process = subprocess.run(
        [sys.executable, "-c", code, str(root), record.migration_id],
        cwd=_REPO_ROOT,
        env=environment,
        text=True,
        capture_output=True,
        timeout=30,
        check=False,
    )
    assert process.returncode == 0, process.stderr
    assert json.loads(process.stdout.strip()) == {
        "migration_id": record.migration_id,
        "issued_sequence": record.issued_sequence,
        "authority_id": record.authority_id,
        "signature": record.signature,
    }


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_initialized_root_is_idempotent_and_partial_root_is_never_reseeded() -> None:
    root = _fresh_root("partial-state")
    authority = ProfileCutAuthority.open(root)
    original = authority.initialize()
    assert authority.initialize() == original

    # An anchor without its matching event journal is partial state. Calling
    # initialize again must preserve the denial and must not replace the key.
    (root / "profile-cut-events.json").unlink()
    _assert_code("PROFILE_CUT_AUTHORITY_TAMPERED", authority.identity)
    _assert_code("PROFILE_CUT_AUTHORITY_TAMPERED", authority.initialize)

    unreadable_root = _fresh_root("missing-anchor")
    missing_anchor = ProfileCutAuthority.open(unreadable_root)
    missing_anchor.initialize()
    (unreadable_root / "profile-cut-signing-key.dpapi").unlink()
    _assert_code("PROFILE_CUT_AUTHORITY_TAMPERED", missing_anchor.identity)


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_manifest_lookup_uses_unique_current_receipt_and_rejects_revocation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    empty = ProfileCutAuthority.open(_fresh_root("manifest-lookup-uninitialized"))
    _assert_code(
        "PROFILE_CUT_AUTHORITY_UNINITIALIZED",
        lambda: empty.find_profile_cut_by_manifest_sha256("a" * 64),
    )
    _assert_code(
        "PROFILE_CUT_MANIFEST_HASH_INVALID",
        lambda: empty.find_profile_cut_by_manifest_sha256("not-a-hash"),
    )

    authority, receipt, _grant, bundle, _target, target_lease = (
        _prepare_live_budget_restore(tmp_path, monkeypatch)
    )
    try:
        _assert_code(
            "PROFILE_CUT_RECEIPT_NOT_FOUND",
            lambda: authority.find_profile_cut_by_manifest_sha256("0" * 64),
        )
        found = authority.find_profile_cut_by_manifest_sha256(receipt.manifest_sha256)
        assert found == receipt
        authority.revalidate_profile_cut(found, bundle_dir=bundle)
        authority.revoke_profile_cut(found, reason_code="LOOKUP_TEST_REVOKED")
        _assert_code(
            "PROFILE_CUT_REVOKED",
            lambda: authority.find_profile_cut_by_manifest_sha256(receipt.manifest_sha256),
        )
    finally:
        target_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_manifest_lookup_rejects_ambiguous_authenticated_journal_matches() -> None:
    root = _fresh_root("manifest-lookup-ambiguous")
    authority = ProfileCutAuthority._open_controlled_test(root)
    authority.initialize()
    first = authority._issue_controlled_test_cut()
    second = authority._issue_controlled_test_cut()
    assert first.manifest_sha256 == second.manifest_sha256

    with authority._locked() as (lease, secret_store):
        state = authority._load_state(lease, secret_store)
    with pytest.raises(ProfileCutAuthorityError) as caught:
        ProfileCutAuthority._select_unique_profile_cut(state, first.manifest_sha256)
    assert caught.value.code == "PROFILE_CUT_RECEIPT_AMBIGUOUS"


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_legacy_authority_schema_is_rejected_without_silent_upgrade() -> None:
    root = _fresh_root("legacy-schema-rejected")
    authority = ProfileCutAuthority.open(root)
    authority.initialize()

    lease = ProfileLease.acquire(root)
    try:
        store = ProtectedSecretStore(
            root,
            file_name="profile-cut-signing-key.dpapi",
            profile_lease=lease,
        )
        anchor = json.loads(store.read())
        anchor["schema_id"] = "AQN-PROFILE-CUT-AUTHORITY-ANCHOR/1"
        store.save(json.dumps(anchor, sort_keys=True, separators=(",", ":")))
    finally:
        lease.close()

    _assert_code("PROFILE_CUT_AUTHORITY_TAMPERED", authority.identity)


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_event_chain_tampering_is_detected_and_test_receipts_never_enter_production() -> None:
    test_root = _fresh_root("controlled-test")
    test_authority = ProfileCutAuthority._open_controlled_test(test_root)
    test_authority.initialize()
    receipt = test_authority._issue_controlled_test_cut()

    production_view = ProfileCutAuthority.open(test_root)
    _assert_code(
        "PROFILE_CUT_TEST_ISSUER_DENIED",
        lambda: production_view.revalidate_profile_cut(receipt, bundle_dir=test_root),
    )
    _assert_code(
        "PROFILE_CUT_TEST_ISSUER_DENIED",
        lambda: ProfileCutAuthority.open(_fresh_root("prod-test-issuer-denied"))
        ._issue_controlled_test_cut(),
    )

    revoked = test_authority.revoke_profile_cut(receipt, reason_code="CONTROLLED_TEST")
    assert revoked.previous_cut_generation == 1
    assert revoked.cut_generation == 2
    assert revoked.issued_sequence == 2
    _assert_code(
        "PROFILE_CUT_REVOKED",
        lambda: test_authority._revalidate_controlled_test_cut(receipt),
    )
    _assert_code(
        "PROFILE_CUT_REVOKED",
        lambda: test_authority.revoke_profile_cut(receipt, reason_code="CONTROLLED_TEST"),
    )

    journal_path = test_root / "profile-cut-events.json"
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    journal["events"][0]["payload"]["receipt"]["profile_id"] = "changed"
    journal_path.write_text(
        json.dumps(journal, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )
    _assert_code("PROFILE_CUT_AUTHORITY_TAMPERED", test_authority.identity)


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
@pytest.mark.parametrize("journal_has_pending_event", [False, True])
def test_pending_event_recovers_before_or_after_journal_append(
    journal_has_pending_event: bool,
) -> None:
    root = _fresh_root("pending-recovery")
    authority = ProfileCutAuthority._open_controlled_test(root)
    authority.initialize()
    receipt = authority._issue_controlled_test_cut()
    journal_path = root / "profile-cut-events.json"
    journal = json.loads(journal_path.read_text(encoding="utf-8"))
    pending_event = journal["events"][0]
    if not journal_has_pending_event:
        journal["events"] = []
        journal_path.write_text(
            json.dumps(journal, sort_keys=True, separators=(",", ":")),
            encoding="utf-8",
        )

    lease = ProfileLease.acquire(root)
    try:
        store = ProtectedSecretStore(
            root,
            file_name="profile-cut-signing-key.dpapi",
            profile_lease=lease,
        )
        anchor = json.loads(store.read())
        anchor["sequence"] = 0
        anchor["head_sha256"] = "0" * 64
        anchor["pending"] = {
            "previous_sequence": 0,
            "previous_head_sha256": "0" * 64,
            "event": pending_event,
        }
        store.save(json.dumps(anchor, sort_keys=True, separators=(",", ":")))
    finally:
        lease.close()

    assert authority.identity().scope == "CONTROLLED_TEST"
    assert authority.load_profile_cut(receipt.cut_id) == receipt


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_fake_production_capture_and_second_process_lease_are_denied() -> None:
    root = _fresh_root("capture-and-lease")
    authority = ProfileCutAuthority.open(root)
    authority.initialize()

    for fake in (True, {}, object()):
        with pytest.raises(ProfileCutAuthorityError) as caught:
            authority.issue_profile_cut(fake)
        assert caught.value.code in {
            "PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID",
            "PROFILE_CUT_OWNER_VERIFIER_UNAVAILABLE",
            "PROFILE_CUT_OWNER_EVIDENCE_INCOMPLETE",
        }

    lease = ProfileLease.acquire(root)
    try:
        other = ProfileCutAuthority.open(root)
        _assert_code("PROFILE_CUT_AUTHORITY_BUSY", other.identity)
    finally:
        lease.close()

    journal = json.loads((root / "profile-cut-events.json").read_text(encoding="utf-8"))
    assert journal["events"] == []


@pytest.mark.skipif(os.name != "nt", reason="reproduces Windows same-process file-lock contention")
def test_same_process_authority_instances_serialize_two_threads(monkeypatch: pytest.MonkeyPatch) -> None:
    root = _fresh_root("same-process-authority-serialization")
    expected = ProfileCutAuthority.open(root).initialize()
    first = ProfileCutAuthority.open(root)
    second = ProfileCutAuthority.open(root)
    first_has_lease = threading.Event()
    release_first = threading.Event()
    second_started = threading.Event()
    second_reached_os_lease = threading.Event()
    results: dict[str, object] = {}
    failures: list[BaseException] = []
    original_acquire = ProfileLease.acquire

    def coordinated_acquire(cls, profile_root):
        if threading.current_thread().name == "authority-second":
            second_reached_os_lease.set()
        lease = original_acquire(profile_root)
        if threading.current_thread().name == "authority-first":
            first_has_lease.set()
            if not release_first.wait(3.0):
                lease.close()
                raise AssertionError("test did not release the first authority Lease")
        return lease

    monkeypatch.setattr(ProfileLease, "acquire", classmethod(coordinated_acquire))

    def read_identity(name, authority, started=None):
        try:
            if started is not None:
                started.set()
            results[name] = authority.identity()
        except BaseException as exc:
            failures.append(exc)

    first_thread = threading.Thread(
        target=read_identity, args=("first", first), name="authority-first",
    )
    second_thread = threading.Thread(
        target=read_identity, args=("second", second, second_started), name="authority-second",
    )
    first_thread.start()
    try:
        assert first_has_lease.wait(2.0)
        second_thread.start()
        assert second_started.wait(2.0)
        assert not second_reached_os_lease.wait(0.05)
    finally:
        release_first.set()
        first_thread.join(4.0)
        if second_thread.ident is not None:
            second_thread.join(4.0)

    assert not first_thread.is_alive() and not second_thread.is_alive()
    assert failures == []
    assert results == {"first": expected, "second": expected}


def test_authority_local_lock_timeout_remains_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    root = _fresh_root("authority-local-lock-timeout")
    authority = ProfileCutAuthority.open(root)
    authority.initialize()
    lock = authority_module._profile_cut_authority_root_lock(root)
    assert lock.acquire(timeout=0.1)
    monkeypatch.setattr(
        authority_module, "_PROFILE_CUT_AUTHORITY_LOCAL_LOCK_TIMEOUT_SECONDS", 0.01,
    )
    try:
        _assert_code("PROFILE_CUT_AUTHORITY_BUSY", authority.identity)
    finally:
        lock.release()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_production_authority_issues_revalidates_and_revokes_synthetic_closed_cut(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    authority_root = _fresh_root("synthetic-production-issue")
    source_root = _fresh_root("synthetic-production-source")
    bundle_dir = _fresh_root("synthetic-production-bundle")
    authority = ProfileCutAuthority.open(authority_root)
    authority.initialize()
    source_lease = ProfileLease.acquire(source_root)

    try:
        with source_lease.snapshot_barrier() as snapshot_cut:
            source_identity = profile_backup.ProfileBackupRootIdentity(
                **profile_backup._v8_source_root_identity(source_lease)
            )
            evidence = _synthetic_cut_evidence(
                source_root_identity=source_identity,
                lease_cut_generation=snapshot_cut.generation,
                absent_owner_ids=frozenset({"BudgetStore", "RoundQuotaLedger"}),
                shared_namespace_absence_owner_ids=frozenset({"RoundQuotaLedger"}),
            )
            monkeypatch.setattr(
                profile_backup,
                "verify_profile_backup_cut",
                lambda _bundle_dir, *, expected_manifest_sha256: evidence,
            )
            capture = profile_backup.ProfileBackupReceipt(
                status="COMPLETE",
                bundle_path=str(bundle_dir),
                manifest_installed=True,
                manifest_sha256=evidence.manifest_sha256,
                issues=(),
            )
            profile_backup._register_profile_backup_cut_admission(
                capture,
                profile_lease=source_lease,
                cut_token=snapshot_cut,
                evidence=evidence,
            )

            receipt = authority.issue_profile_cut(capture)

        assert receipt.scope == "PRODUCTION"
        assert receipt.owner_evidence_sha256 == evidence.owner_evidence_sha256
        assert authority.load_profile_cut(receipt.cut_id) == receipt

        revalidation = authority.revalidate_profile_cut(
            receipt, bundle_dir=bundle_dir,
        )
        assert revalidation.receipt == receipt
        assert revalidation.source_evidence == evidence

        revocation = authority.revoke_profile_cut(
            receipt, reason_code="CONTROLLED_SYNTHETIC_TEST",
        )
        assert revocation.cut_id == receipt.cut_id
        _assert_code(
            "PROFILE_CUT_REVOKED",
            lambda: authority.revalidate_profile_cut(
                receipt, bundle_dir=bundle_dir,
            ),
        )
    finally:
        source_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_restore_successor_operations_fail_closed_while_owner_composite_is_incomplete() -> None:
    authority_root = _fresh_root("successor-verifier-missing")
    target_root = _fresh_root("successor-target")
    authority = ProfileCutAuthority.open(authority_root)
    authority.initialize()

    target_lease = ProfileLease.acquire(target_root)
    try:
        _assert_code(
            "PROFILE_CUT_SOURCE_RECEIPT_TYPE_INVALID",
            lambda: authority.revalidate_restore_target(
                None,
                None,
                bundle_dir=authority_root,
                target_profile_lease=target_lease,
            ),
        )
        _assert_code(
            "PROFILE_CUT_OWNER_SUCCESSOR_UNVERIFIED",
            lambda: authority.record_restore_adoption(
                None,
                None,
                bundle_dir=authority_root,
                target_profile_lease=target_lease,
            ),
        )
        _assert_code(
            "PROFILE_CUT_MIGRATION_RECORD_INVALID",
            lambda: authority.revalidate_migration(
                None,
                bundle_dir=authority_root,
                target_profile_lease=target_lease,
            ),
        )
    finally:
        target_lease.close()


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_profile_cut_revalidation_is_identity_sealed_tamper_evident_and_production_only() -> None:
    root = _fresh_root("revalidation-seal")
    authority = ProfileCutAuthority._open_controlled_test(root)
    authority.initialize()
    receipt = authority._issue_controlled_test_cut()
    revalidation = authority._issue_controlled_test_revalidation(
        receipt,
        source_evidence={"controlled_test_only": True},
    )

    assert _assert_controlled_test_profile_cut_revalidation(revalidation) is revalidation
    _assert_code(
        "PROFILE_CUT_TEST_ISSUER_DENIED",
        lambda: _assert_profile_cut_revalidation_issued(revalidation),
    )
    _assert_code(
        "PROFILE_CUT_REVALIDATION_UNVERIFIED",
        lambda: ProfileCutRevalidation(
            receipt=receipt,
            source_evidence={"controlled_test_only": True},
            authority_sequence=revalidation.authority_sequence,
            cut_generation=revalidation.cut_generation,
        ),
    )
    _assert_code(
        "PROFILE_CUT_REVALIDATION_UNVERIFIED",
        lambda: replace(revalidation, authority_sequence=revalidation.authority_sequence),
    )
    forged = object.__new__(ProfileCutRevalidation)
    _assert_code(
        "PROFILE_CUT_REVALIDATION_UNVERIFIED",
        lambda: _assert_profile_cut_revalidation_issued(forged),
    )

    tampered = authority._issue_controlled_test_revalidation(
        receipt,
        source_evidence={"controlled_test_only": True},
    )
    object.__setattr__(tampered, "authority_sequence", tampered.authority_sequence + 1)
    _assert_code(
        "PROFILE_CUT_REVALIDATION_TAMPERED",
        lambda: _assert_controlled_test_profile_cut_revalidation(tampered),
    )


@pytest.mark.skipif(os.name != "nt", reason="DPAPI persistence is Windows-only")
def test_restore_grant_lookup_requires_target_lease_and_authenticated_journal_entry() -> None:
    authority_root = _fresh_root("grant-lookup-authority")
    target_root = _fresh_root("grant-lookup-target")
    authority = ProfileCutAuthority.open(authority_root)
    authority.initialize()
    target_lease = ProfileLease.acquire(target_root)
    try:
        _assert_code(
            "PROFILE_CUT_TARGET_LEASE_REQUIRED",
            lambda: authority.load_restore_target_grant(
                str(uuid.uuid4()),
                bundle_dir=authority_root,
                target_profile_lease=None,
            ),
        )
        _assert_code(
            "PROFILE_CUT_RESTORE_GRANT_INVALID",
            lambda: authority.load_restore_target_grant(
                "not-an-id",
                bundle_dir=authority_root,
                target_profile_lease=target_lease,
            ),
        )
        _assert_code(
            "PROFILE_CUT_RESTORE_GRANT_INVALID",
            lambda: authority.load_restore_target_grant(
                str(uuid.uuid4()),
                bundle_dir=authority_root,
                target_profile_lease=target_lease,
            ),
        )
    finally:
        target_lease.close()

