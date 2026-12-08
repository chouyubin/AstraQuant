"""V3 marker parser/writer contract; these tests do not grant restore authority."""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest

from aq_next.paper_profile import profile_binding
from aq_next.persistence import profile_restore_stage as restore_stage
from test_profile_backup import _profile_body


_GRANT_ID = "00000000-0000-4000-8000-000000000001"


def _profile_with_v3_marker(tmp_path: Path) -> tuple[Path, dict[str, object]]:
    root = tmp_path / "stopped-profile"
    root.mkdir()
    profile = _profile_body(root)
    profile_raw = json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()
    (root / "paper-profile.json").write_bytes(profile_raw)
    facts: dict[str, object] = {
        "source_manifest_sha256": "a" * 64,
        "source_profile_manifest_sha256": "b" * 64,
        "restored_profile_manifest_sha256": hashlib.sha256(profile_raw).hexdigest(),
        "source_profile_binding": "c" * 64,
        "target_profile_binding": profile_binding(root),
        "profile_id": profile["profile_id"],
        "account_id": profile["account_id"],
    }
    restore_stage._write_pending_v3(
        root,
        restore_grant_id=_GRANT_ID,
        source_manifest_sha256="a" * 64,
        rebind_facts=facts,
    )
    return root, facts


def _write_marker(root: Path, marker: dict[str, object]) -> None:
    raw = json.dumps(
        marker,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8") + b"\n"
    (root / "restore_pending.json").write_bytes(raw)


def test_v3_marker_is_exact_canonical_and_keeps_profile_blocked(tmp_path):
    root, _facts = _profile_with_v3_marker(tmp_path)
    raw = (root / "restore_pending.json").read_bytes()
    marker = json.loads(raw)

    assert marker["schema_id"] == "AQN-PROFILE-RESTORE-PENDING/3"
    assert set(marker) == {
        "schema_id", "state", "runtime_state", "activation_authorized",
        "source_manifest_sha256", "source_profile_manifest_sha256",
        "restored_profile_manifest_sha256", "source_profile_binding",
        "target_profile_binding", "profile_id", "account_id", "restore_grant_id",
    }
    assert raw == json.dumps(
        marker,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8") + b"\n"
    assert marker["runtime_state"] == "STOPPED"
    assert marker["activation_authorized"] is False
    assert restore_stage.verify_restore_pending_marker(root) == "PENDING"
    assert restore_stage.restore_pending_blocks_execution(root) is True


@pytest.mark.parametrize("change", [
    lambda marker: marker.update(restore_grant_id="not-a-grant"),
    lambda marker: marker.update(restore_grant_id="00000000-0000-4000-8000-ABCDEFABCDEF"),
    lambda marker: marker.update(runtime_state="RUNNING"),
    lambda marker: marker.update(activation_authorized=True),
    lambda marker: marker.update(target_profile_binding="f" * 64),
    lambda marker: marker.update(account_id="other-account"),
    lambda marker: marker.update(extra="not-allowed"),
    lambda marker: marker.pop("restore_grant_id"),
])
def test_v3_marker_mutations_fail_closed(tmp_path, change):
    root, _facts = _profile_with_v3_marker(tmp_path)
    marker = json.loads((root / "restore_pending.json").read_bytes())
    change(marker)
    _write_marker(root, marker)

    assert restore_stage.verify_restore_pending_marker(root) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(root) is True


def test_v3_marker_duplicate_key_fails_closed(tmp_path):
    root, _facts = _profile_with_v3_marker(tmp_path)
    (root / "restore_pending.json").write_bytes(
        b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/3",'
        b'"schema_id":"AQN-PROFILE-RESTORE-PENDING/3"}'
    )

    assert restore_stage.verify_restore_pending_marker(root) == "INVALID"
    assert restore_stage.restore_pending_blocks_execution(root) is True


def test_v8_source_root_identity_shape_rebinds_profile_for_exact_target(tmp_path):
    source_root = tmp_path / "source-profile"
    stage = tmp_path / "stage"
    source_root.mkdir()
    stage.mkdir()
    target = tmp_path / "restored-profile"
    profile = _profile_body(source_root)
    profile_raw = json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()
    profile_path = stage / "paper-profile.json"
    profile_path.write_bytes(profile_raw)
    file_sha256 = hashlib.sha256(profile_raw).hexdigest()
    source = {
        "profile_id": profile["profile_id"],
        "account_id": profile["account_id"],
        "profile_binding_sha256": profile["profile_binding"],
        "root_identity": {
            "profile_binding_sha256": profile["profile_binding"],
            "volume_id": "controlled-volume",
            "file_id": "controlled-file",
        },
    }
    expected_files = {"paper-profile.json": (len(profile_raw), file_sha256)}

    facts = restore_stage._rebind_staged_profile_manifest(
        stage=stage,
        destination=target,
        source=source,
        source_manifest_sha256="d" * 64,
        records=(("paper-profile.json", len(profile_raw), file_sha256),),
        expected_files=expected_files,
    )

    assert facts is not None
    rebound = json.loads(profile_path.read_bytes())
    assert rebound["profile_id"] == profile["profile_id"]
    assert rebound["account_id"] == profile["account_id"]
    expected_target_binding = restore_stage._profile_binding_for_new_root(target)
    assert rebound["profile_binding"] == expected_target_binding
    assert facts["target_profile_binding"] == expected_target_binding


def test_v8_restore_requires_exact_authority_and_cut_receipt_before_preflight(
    tmp_path, monkeypatch
):
    owner = restore_stage._restore_attempt_history
    monkeypatch.setattr(
        owner.runtime_paths,
        "user_data_dir",
        lambda: tmp_path / "application-data",
    )

    def unexpected_preflight(*_args, **_kwargs):
        raise AssertionError("bad authority inputs must reject before path preflight")

    monkeypatch.setattr(restore_stage, "_preflight_paths", unexpected_preflight)

    with pytest.raises(restore_stage.ProfileRestoreStageError) as raised:
        restore_stage.restore_profile_backup_to_stage(
            target_profile_id="controlled@1",
            bundle_dir=tmp_path / "missing-bundle",
            destination_profile_root=tmp_path / "stopped-profile",
            cut_receipt=object(),
        )

    assert raised.value.code == "PROFILE_RESTORE_AUTHORITY_REQUIRED"
    snapshot = owner.export_backup_snapshot(target_profile_id="controlled@1")
    verified = owner.verify_backup_snapshot(
        snapshot, expected_profile_id="controlled@1"
    )
    assert [event["event_type"] for event in snapshot["events"]] == [
        "STARTED", "TERMINAL",
    ]
    assert snapshot["events"][-1]["outcome"] == "REJECTED"
    assert snapshot["events"][-1]["reason_code"] == "RESTORE_AUTHORITY_REJECTED"
    assert verified["status"] == "PASS"


def test_staged_v3_marker_checks_exact_destination_without_weakening_published_root(
    tmp_path,
):
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutRestoreFence,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    destination = tmp_path / "restored-profile"
    destination.mkdir()
    profile = _profile_body(destination)
    destination.rmdir()
    target_binding = restore_stage._profile_binding_for_new_root(destination)
    stage = tmp_path / ".restored-profile.restore-stage-controlled"
    stage.mkdir()
    profile_raw = json.dumps(profile, sort_keys=True, separators=(",", ":")).encode()
    (stage / "paper-profile.json").write_bytes(profile_raw)
    assert profile["profile_binding"] == target_binding
    rebind_facts = {
        "source_manifest_sha256": "a" * 64,
        "source_profile_manifest_sha256": "b" * 64,
        "restored_profile_manifest_sha256": hashlib.sha256(profile_raw).hexdigest(),
        "source_profile_binding": "c" * 64,
        "target_profile_binding": target_binding,
        "profile_id": profile["profile_id"],
        "account_id": profile["account_id"],
    }
    marker_raw = restore_stage._write_pending_v3(
        stage,
        restore_grant_id=_GRANT_ID,
        source_manifest_sha256="a" * 64,
        rebind_facts=rebind_facts,
    )
    lease = ProfileLease.acquire(tmp_path)
    fence = ProfileCutRestoreFence(
        authority=object(),
        lease=lease,
        secret_store=object(),
        state=object(),
        receipt=object(),
        revalidation=object(),
        bundle_dir=tmp_path,
    )
    try:
        assert restore_stage._verify_staged_restore_pending_marker(
            stage_root=stage,
            destination_root=destination,
            restore_fence=fence,
        ) == "PENDING"
        assert restore_stage.verify_restore_pending_marker(stage) == "INVALID"

        wrong_destination = tmp_path / "other-profile"
        assert restore_stage._verify_staged_restore_pending_marker(
            stage_root=stage,
            destination_root=wrong_destination,
            restore_fence=fence,
        ) == "INVALID"

        marker = json.loads(marker_raw)
        marker["target_profile_binding"] = (
            ("0" if target_binding[0] != "0" else "1") + target_binding[1:]
        )
        _write_marker(stage, marker)
        assert restore_stage._verify_staged_restore_pending_marker(
            stage_root=stage,
            destination_root=destination,
            restore_fence=fence,
        ) == "INVALID"

        (stage / "restore_pending.json").write_bytes(marker_raw)
        stage.rename(destination)
        assert restore_stage.verify_restore_pending_marker(destination) == "PENDING"
    finally:
        fence._close()
        lease.close()


def test_v8_owner_capture_does_not_create_sidecars_and_reads_active_wal(tmp_path):
    import sqlite3

    from aq_next.persistence.profile_backup import _capture_profile_backup_v8_owner_row
    from aq_next.persistence.profile_lease import ProfileLease

    def capture(database: Path, lease: ProfileLease) -> dict[str, object]:
        with lease.snapshot_barrier() as cut:
            return _capture_profile_backup_v8_owner_row(
                owner_id="ControlledOwner",
                schema_id="CONTROLLED-OWNER/1",
                schema_version=1,
                owned_path=database.name,
                expected_account_id="controlled-account",
                profile_lease=lease,
                snapshot_cut=cut,
                validator=lambda _db, _account_id: {"result": "PASS"},
            )

    no_sidecar_db = tmp_path / "no-sidecar-owner.sqlite3"
    db = sqlite3.connect(no_sidecar_db)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("CREATE TABLE owner_rows (value TEXT NOT NULL)")
    db.execute("INSERT INTO owner_rows VALUES ('checkpointed')")
    db.commit()
    db.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    db.close()
    assert not Path(str(no_sidecar_db) + "-wal").exists()
    assert not Path(str(no_sidecar_db) + "-shm").exists()

    active_wal_db = tmp_path / "active-wal-owner.sqlite3"
    writer = sqlite3.connect(active_wal_db)
    writer.execute("PRAGMA journal_mode=WAL")
    writer.execute("CREATE TABLE owner_rows (value TEXT NOT NULL)")
    writer.execute("INSERT INTO owner_rows VALUES ('committed-in-wal')")
    writer.commit()
    assert Path(str(active_wal_db) + "-wal").stat().st_size > 0
    assert Path(str(active_wal_db) + "-shm").exists()

    lease = ProfileLease.acquire(tmp_path)
    try:
        no_sidecar_row = capture(no_sidecar_db, lease)
        assert no_sidecar_row["validation_result"] == "PASS"
        assert not Path(str(no_sidecar_db) + "-wal").exists()
        assert not Path(str(no_sidecar_db) + "-shm").exists()

        active_wal_row = capture(active_wal_db, lease)
        assert active_wal_row["validation_result"] == "PASS"
        assert active_wal_row["head_sha256"] != no_sidecar_row["head_sha256"]
    finally:
        writer.close()
        lease.close()


def test_v8_risk_lock_capture_and_cold_recompute_keep_shared_absence(tmp_path):
    import json
    import sqlite3

    from aq_next.execution.risk_lock_store import RiskLockStore
    from aq_next.persistence.profile_backup import _v8_source_root_identity
    from aq_next.persistence.profile_lease import ProfileLease

    fixture = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")
    policy_sql = json.loads(fixture.read_text(encoding="utf-8"))["groups"]["Policy"]
    database = tmp_path / "paper-risk.sqlite3"
    db = sqlite3.connect(database)
    try:
        for statement in policy_sql:
            db.executescript(statement)
    finally:
        db.close()

    lease = ProfileLease.acquire(tmp_path)
    store = object.__new__(RiskLockStore)
    store.path = database
    store._profile_lease = lease
    try:
        with lease.snapshot_barrier() as cut:
            projection = store.capture_profile_backup_v8_owner_semantic_projection(
                expected_account_id="controlled-account",
                target_snapshot_cut=cut,
            )
            row = projection["owner_row"]
            assert row["owner_id"] == "RiskLockStore"
            assert row["owned_paths"] == ["paper-risk.sqlite3"]
            assert row["disposition"] == "NOT_INITIALIZED"
            assert row["validation_result"] == "PASS"
            assert projection["absence_kind"] == "SHARED_NAMESPACE_ABSENT"

            cold = RiskLockStore.recompute_profile_backup_v8_owner_semantic_projection(
                cold_owned_path=database,
                expected_account_id="controlled-account",
                source_root_identity=_v8_source_root_identity(lease),
                profile_lease_generation=cut.generation,
            )
            assert cold["owner_row"] == row
            assert cold["absence_kind"] == "SHARED_NAMESPACE_ABSENT"
            assert cold["semantic_payload"] == projection["semantic_payload"]
    finally:
        lease.close()


@pytest.mark.parametrize(
    "shared_owner",
    ["RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger"],
)
def test_v8_cut_evidence_accepts_only_optional_shared_namespace_absence(shared_owner):
    from aq_next.persistence.profile_backup import (
        _PROFILE_BACKUP_V8_OWNER_IDS,
        _PROFILE_BACKUP_V8_OWNER_PATHS,
        _v8_owner_evidence_from_records,
    )

    optional = {
        "RiskLockStore", "RiskEventStream", "DailyNavSnapshotStore",
        "RoundQuotaLedger",
    }
    owner_rows = []
    for owner_id in sorted(_PROFILE_BACKUP_V8_OWNER_IDS):
        owned_path = _PROFILE_BACKUP_V8_OWNER_PATHS[owner_id]
        if owner_id == shared_owner:
            row = {
                "owner_id": owner_id,
                "schema_id": "CONTROLLED/1",
                "schema_version": 1,
                "owned_paths": ["paper-risk.sqlite3"],
                "disposition": "NOT_INITIALIZED",
                "head_sha256": "a" * 64,
                "validation_result": "PASS",
            }
        elif owner_id == "RiskPolicyStore" or owner_id in optional:
            row = {
                "owner_id": owner_id,
                "schema_id": "CONTROLLED/1",
                "schema_version": 1,
                "owned_paths": [owned_path],
                "disposition": "INITIALIZED",
                "head_sha256": "b" * 64,
                "validation_result": "PASS",
            }
        else:
            row = {
                "owner_id": owner_id,
                "schema_id": "CONTROLLED/1",
                "schema_version": 1,
                "owned_paths": [],
                "disposition": "NOT_INITIALIZED",
                "head_sha256": "c" * 64,
                "validation_result": "PASS",
            }
        owner_rows.append(row)

    evidence, issues = _v8_owner_evidence_from_records(
        [{"relative_path": "paper-risk.sqlite3"}],
        owner_rows=owner_rows,
    )
    assert issues == ()
    assert evidence is not None
    row = next(item for item in evidence if item.owner_id == shared_owner)
    assert row.owned_paths == ("paper-risk.sqlite3",)
    assert row.disposition == "NOT_INITIALIZED"


def test_v8_cut_evidence_does_not_confuse_policy_or_file_absence_with_shared_absence():
    from aq_next.persistence.profile_backup import (
        _PROFILE_BACKUP_V8_OWNER_IDS,
        _PROFILE_BACKUP_V8_OWNER_PATHS,
        _v8_owner_evidence_from_records,
    )

    def rows_for_shared_absence(
        owner_id: str, *, file_present: bool = True,
    ) -> list[dict[str, object]]:
        rows = []
        for current in sorted(_PROFILE_BACKUP_V8_OWNER_IDS):
            owned_path = _PROFILE_BACKUP_V8_OWNER_PATHS[current]
            shared_absent = current == owner_id
            if file_present and current in {
                "RiskPolicyStore", "RiskLockStore", "RiskEventStream",
                "DailyNavSnapshotStore", "RoundQuotaLedger",
            } and not shared_absent:
                initialized = True
            else:
                initialized = False
            if shared_absent:
                owned_paths = ["paper-risk.sqlite3"]
            elif initialized:
                owned_paths = [owned_path]
            else:
                owned_paths = []
            rows.append({
                "owner_id": current,
                "schema_id": "CONTROLLED/1",
                "schema_version": 1,
                "owned_paths": owned_paths,
                "disposition": "INITIALIZED" if initialized else "NOT_INITIALIZED",
                "head_sha256": "d" * 64,
                "validation_result": "PASS",
            })
        return rows

    policy_evidence, policy_issues = _v8_owner_evidence_from_records(
        [{"relative_path": "paper-risk.sqlite3"}],
        owner_rows=rows_for_shared_absence("RiskPolicyStore"),
    )
    assert policy_evidence is None
    assert "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID" in policy_issues

    missing_file_evidence, missing_file_issues = _v8_owner_evidence_from_records(
        [],
        owner_rows=rows_for_shared_absence("RiskLockStore", file_present=False),
    )
    assert missing_file_evidence is None
    assert "PROFILE_BACKUP_OWNER_CUT_EVIDENCE_INVALID" in missing_file_issues

