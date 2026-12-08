from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from aq_next.execution import daily_nav_snapshot, risk_event_stream, risk_policy_store, round_quota_ledger
from aq_next.execution import risk_lock_store
from aq_next.persistence import profile_backup
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_session_backup_v2 import _session_db
from test_profile_backup import _write_profile
from test_profile_backup_owner_dispatch_v2 import _backup_connection, _controlled_profile, _manifest, _target_record

FIXTURE = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")
RISK_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"


def _closed_risk_db(path: Path) -> None:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    db = sqlite3.connect(":memory:")
    try:
        for group in ("RiskLockCore", "Policy", "EventCurrent", "NavCurrent"):
            for statement in fixture["groups"][group]:
                db.executescript(statement)
        output = sqlite3.connect(path)
        try:
            db.backup(output)
        finally:
            output.close()
    finally:
        db.close()


def _owner_result(*, row_result: str = "NOT_RUN"):
    return {
        "validator_id": "RiskLockStore.backup/2",
        "result": "UNVERIFIED",
        "detail_code": "TEST_OWNER_GATE",
        "facts": {
            "schema": {
                "validator_id": "SQLiteOwnerSchema/1", "schema_id": RISK_SCHEMA_ID,
                "result": "PASS", "detail_code": "SQLITE_SCHEMA_MATCH", "facts": {},
            },
            "row_facts": {"result": row_result, "detail_code": "TEST_ROW_GATE", "facts": {}},
            "database_scope_result": "UNVERIFIED",
            "database_scope_detail_code": "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED",
        },
    }


def _full_owner(*, row_result: str = "PASS"):
    value = _owner_result(row_result=row_result)
    value["result"] = "UNVERIFIED" if row_result == "PASS" else "UNVERIFIED"
    value["detail_code"] = "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
    return value


def test_v3_public_capture_cold_dispatch_and_v2_session_compatibility(tmp_path):
    root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=False)
    try:
        _backup_connection(_session_db(frozen=False), root / "paper-session.sqlite3")
        _closed_risk_db(root / "paper-risk.sqlite3")
        receipt = profile_backup.capture_profile_backup_v3(
            profile_lease=lease, destination_parent=destination
        )
        bundle, body = _manifest(receipt)
        assert set(body) == {
            "schema", "status", "backup_id", "captured_at_utc", "inventory_contract_id",
            "source", "cut", "objects", "references", "excluded", "unclassified", "issues",
        }
        assert body["schema"] == profile_backup.MANIFEST_SCHEMA_V3
        assert body["status"] == "INCOMPLETE" and receipt.status == "INCOMPLETE"
        session = _target_record(body, "paper-session.sqlite3")
        risk = _target_record(body, "paper-risk.sqlite3")
        assert session["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/2"
        assert risk["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/3"
        assert set(risk["facts"]) == {
            "sqlite_quick_check", "owner_validation", "peer_namespace_validation",
            "peer_owner_results", "database_scope_result", "database_scope_detail_code",
        }
        assert risk["facts"]["peer_namespace_validation"]["result"] == "PASS"
        assert risk["facts"]["database_scope_result"] == "PASS"
        assert risk["facts"]["database_scope_detail_code"] == "SQLITE_SCHEMA_MATCH"
        owner = risk["facts"]["owner_validation"]
        assert owner["validator_id"] == "RiskLockStore.backup/2"
        assert owner["facts"]["schema"]["result"] == "PASS"
        assert owner["facts"]["row_facts"]["result"] == "PASS"
        assert owner["facts"]["database_scope_result"] == "UNVERIFIED"
        assert [entry["owner_id"] for entry in risk["facts"]["peer_owner_results"]] == [
            "RiskPolicyStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger",
        ]
        assert risk["result"] == "FAIL"
        assert risk["facts"]["peer_owner_results"][1]["validation"]["detail_code"] == "PROFILE_BACKUP_RISK_EVENT_HEAD_INVALID"

        cold_risk = profile_backup._cold_object_validators(
            "paper-risk.sqlite3", bundle / "paper-risk.sqlite3",
            next(item for item in body["objects"] if item["relative_path"] == "paper-risk.sqlite3"),
            {}, body["source"], profile_backup._Deadline(5.0), profile_backup.MANIFEST_SCHEMA_V3,
        )
        assert cold_risk == [risk]
        cold = profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=receipt.manifest_sha256)
        assert cold.status == "FAIL"
        assert cold.restore_eligible is False
        assert "PROFILE_BACKUP_MANIFEST_INVALID" not in cold.issues
        assert "PROFILE_BACKUP_VALIDATION_PROFILEBACKUPERROR" not in cold.issues
    finally:
        lease.close()


def test_v3_quick_check_nonpass_stops_before_namespace_owner_and_peers(tmp_path, monkeypatch):
    class Cursor:
        def fetchmany(self, size):
            assert size == 2
            return [("broken",)]
    class Connection:
        def execute(self, statement):
            assert statement in {"BEGIN", "PRAGMA quick_check"}
            return Cursor()
        def close(self):
            pass
    monkeypatch.setattr(profile_backup, "_readonly_database", lambda *_args, **_kwargs: Connection())
    monkeypatch.setattr("aq_next.persistence.sqlite_schema.verify_registered_owner_schema",
                        lambda *_args: pytest.fail("namespace ran after quick_check failed"))
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2",
                        lambda *_args: pytest.fail("owner rows ran after quick_check failed"))
    record, state = profile_backup._validate_sqlite_owner_dispatch_v3(
        "paper-risk.sqlite3", tmp_path / "unused.sqlite3", profile_backup._Deadline(2.0)
    )
    assert state is None
    assert record["result"] == "FAIL"
    assert record["detail_code"] == "PROFILE_BACKUP_SQLITE_QUICK_CHECK_FAILED"
    assert record["facts"]["owner_validation"] is None
    assert record["facts"]["peer_namespace_validation"] is None
    assert record["facts"]["peer_owner_results"] == []
    assert record["facts"]["database_scope_result"] == "UNVERIFIED"
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v3_global_namespace_nonpass_stops_risklock_and_all_peers(tmp_path, monkeypatch):
    path = tmp_path / "malformed.sqlite3"
    db = sqlite3.connect(path)
    try:
        db.execute("CREATE TABLE unrelated (id INTEGER)")
    finally:
        db.close()
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2",
                        lambda *_args: pytest.fail("RiskLock ran after namespace did not PASS"))
    for module in (risk_policy_store, risk_event_stream, daily_nav_snapshot, round_quota_ledger):
        monkeypatch.setattr(module, "verify_profile_backup_connection",
                            lambda *_args: pytest.fail("peer row helper ran after namespace did not PASS"))
    record, state = profile_backup._validate_sqlite_owner_dispatch_v3(
        "paper-risk.sqlite3", path, profile_backup._Deadline(3.0)
    )
    assert state is None
    assert record["result"] == "FAIL"
    assert record["facts"]["peer_namespace_validation"]["detail_code"] == "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
    assert record["facts"]["owner_validation"] is None
    assert record["facts"]["peer_owner_results"] == []
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v3_nested_risklock_row_gate_stops_all_peer_calls(tmp_path, monkeypatch):
    path = tmp_path / "closed.sqlite3"
    _closed_risk_db(path)
    owner = _owner_result(row_result="NOT_RUN")
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2", lambda _db: owner)
    for module in (risk_policy_store, risk_event_stream, daily_nav_snapshot, round_quota_ledger):
        monkeypatch.setattr(module, "verify_profile_backup_connection",
                            lambda *_args: pytest.fail("peer ran before nested RiskLock row gate passed"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v3(
        "paper-risk.sqlite3", path, profile_backup._Deadline(3.0)
    )
    assert record["result"] == "UNVERIFIED"
    assert record["facts"]["owner_validation"] == owner
    assert record["facts"]["peer_owner_results"] == []
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v3_unknown_peer_exception_is_normalized_and_stops_later_peers(tmp_path, monkeypatch):
    path = tmp_path / "closed.sqlite3"
    _closed_risk_db(path)
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection",
                        lambda _db: (_ for _ in ()).throw(RuntimeError("unclassified")))
    monkeypatch.setattr(risk_event_stream, "verify_profile_backup_connection",
                        lambda *_args: pytest.fail("later peer ran after unknown prior error"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v3(
        "paper-risk.sqlite3", path, profile_backup._Deadline(3.0)
    )
    peers = record["facts"]["peer_owner_results"]
    assert len(peers) == 1
    assert peers[0]["owner_id"] == "RiskPolicyStore"
    assert peers[0]["validation"] == {
        "validator_id": "RiskPolicyStore.read+recent_audit/1",
        "result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }
    assert record["result"] == "UNVERIFIED"
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v3_peer_shapes_preserve_only_known_original_policy_and_projection_records():
    policy_pass = {
        "validator_id": "RiskPolicyStore.read+recent_audit/1",
        "result": "PASS",
        "facts": {"account_count": 2, "audit_count": 3},
    }
    assert profile_backup._v3_peer_record_shape("RiskPolicyStore", policy_pass)
    assert not profile_backup._v3_peer_record_shape(
        "RiskPolicyStore", {**policy_pass, "detail_code": None}
    )
    assert not profile_backup._v3_peer_record_shape(
        "RiskEventStream",
        {"validator_id": "RiskEventStream._view+_cache_head/1", "result": "PASS",
         "detail_code": None, "facts": {}},
    )

    valid_unverified = (
        ("RiskPolicyStore", {
            "validator_id": "RiskPolicyStore.read+recent_audit/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
            "facts": {"account_count": 0, "audit_count": 0},
        }),
        ("RiskEventStream", {
            "validator_id": "RiskEventStream._view+_cache_head/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION",
            "facts": {"event_count": 1, "generation": 1, "head": 1,
                      "row_projection_result": "UNVERIFIED"},
        }),
        ("DailyNavSnapshotStore", {
            "validator_id": "DailyNavSnapshotStore.readonly_rows/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_NAV_SCHEMA_NOT_EXACT",
            "facts": {"snapshot_count": 1, "recovery_count": 0,
                      "high_water_mark_count": 1, "row_validation_result": "PASS"},
        }),
        ("RoundQuotaLedger", {
            "validator_id": "RoundQuotaLedger.readonly_projection/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_QUOTA_SCHEMA_NOT_EXACT",
            "facts": {"round_count": 1, "reservation_count": 0,
                      "row_projection_result": "PASS"},
        }),
    )
    for owner_id, value in valid_unverified:
        assert profile_backup._v3_peer_record_shape(owner_id, value)

    policy_bad_bool_count = {
        "validator_id": "RiskPolicyStore.read+recent_audit/1", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_LAZY_STORE_UNPROVEN",
        "facts": {"account_count": True, "audit_count": 0},
    }
    assert not profile_backup._v3_peer_record_shape("RiskPolicyStore", policy_bad_bool_count)
    event_bad_projection = {
        "validator_id": "RiskEventStream._view+_cache_head/1", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION",
        "facts": {"event_count": 1, "generation": 1, "head": 1,
                  "row_projection_result": "PASS"},
    }
    assert not profile_backup._v3_peer_record_shape("RiskEventStream", event_bad_projection)


def test_v3_malformed_raw_peer_result_is_normalized_and_stops_later_reads(tmp_path, monkeypatch):
    path = tmp_path / "closed.sqlite3"
    _closed_risk_db(path)
    malformed_policy = {
        "validator_id": "RiskPolicyStore.read+recent_audit/1",
        "result": "PASS",
        "detail_code": None,
        "facts": {"account_count": 1, "audit_count": 0},
    }
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection", lambda _db: malformed_policy)
    monkeypatch.setattr(risk_event_stream, "verify_profile_backup_connection",
                        lambda *_args: pytest.fail("malformed raw peer result must end the observed prefix"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v3(
        "paper-risk.sqlite3", path, profile_backup._Deadline(3.0)
    )
    peers = record["facts"]["peer_owner_results"]
    assert peers == [{"owner_id": "RiskPolicyStore", "validation": {
        "validator_id": "RiskPolicyStore.read+recent_audit/1",
        "result": "UNVERIFIED", "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }}]
    assert record["result"] == "UNVERIFIED"
    assert profile_backup._v3_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v2_manifest_body_disguised_as_v3_is_rejected_before_risk_database_open(tmp_path, monkeypatch):
    _root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=True)
    try:
        receipt = profile_backup.capture_profile_backup_v2(
            profile_lease=lease, destination_parent=destination
        )
        bundle, body = _manifest(receipt)
        risk = _target_record(body, "paper-risk.sqlite3")
        assert risk["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/2"
        body["schema"] = profile_backup.MANIFEST_SCHEMA_V3
        expected = profile_backup._sha256_bytes(profile_backup._canonical(body) + b"\n")
        (bundle / "manifest.json").write_bytes(profile_backup._canonical(body) + b"\n")

        opened: list[str] = []
        original = profile_backup._readonly_database

        def track_open(path, deadline):
            opened.append(Path(path).name)
            return original(path, deadline)

        monkeypatch.setattr(profile_backup, "_readonly_database", track_open)
        with pytest.raises(profile_backup.ProfileBackupError) as error:
            profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=expected)
        assert error.value.code == "PROFILE_BACKUP_MANIFEST_INVALID"
        assert "paper-risk.sqlite3" not in opened
    finally:
        lease.close()
