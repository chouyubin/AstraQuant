from __future__ import annotations

import copy
import json
import sqlite3
from pathlib import Path

import pytest

from aq_next.execution import daily_nav_snapshot, risk_event_stream, risk_policy_store, round_quota_ledger
from aq_next.execution import risk_lock_store
from aq_next.persistence import profile_backup
from test_profile_backup_owner_dispatch_v2 import _controlled_profile, _manifest, _target_record


FIXTURE = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")
RISK_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
STAMP = "2026-10-05T01:02:03+00:00"


def _closed_risk_db(path: Path, *, legacy_event: bool = False) -> None:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    db = sqlite3.connect(":memory:")
    try:
        for group in ("RiskLockCore", "Policy", "EventCurrent", "NavCurrent", "QuotaCurrent"):
            for statement in fixture["groups"][group]:
                db.executescript(statement)
        if legacy_event:
            db.execute(
                "INSERT INTO risk_events(ts_utc,trading_day,type,severity,payload_json,source,created_at,account_id,"
                "time_basis,references_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (STAMP, "2026-10-05", "ERROR_RECOVERABLE", "WARN", '{"component":"test"}',
                 "fixture", STAMP, "account", "LEGACY_TIME_UNCLASSIFIED", "{}"),
            )
        db.execute("INSERT INTO event_projection_meta(id,generation,last_id) VALUES(1,'generation-1',?)",
                   (1 if legacy_event else 0,))
        db.commit()
        output = sqlite3.connect(path)
        try:
            db.backup(output)
        finally:
            output.close()
    finally:
        db.close()


def test_v4_dispatch_gates_on_namespace_and_risklock_before_new_owner_rows(tmp_path, monkeypatch):
    path = tmp_path / "risk.sqlite3"
    _closed_risk_db(path)
    calls: list[str] = []
    original_namespace = __import__("aq_next.persistence.sqlite_schema", fromlist=["verify_registered_owner_schema"]).verify_registered_owner_schema
    original_lock = risk_lock_store.verify_profile_backup_connection_v2
    original_policy = risk_policy_store.verify_profile_backup_connection
    original_event = risk_event_stream.verify_profile_backup_connection_v2
    original_nav = daily_nav_snapshot.verify_profile_backup_connection_v2
    original_quota = round_quota_ledger.verify_profile_backup_connection_v2

    def namespace(db, schema_id):
        calls.append(f"namespace:{schema_id}")
        return original_namespace(db, schema_id)

    def lock(db):
        calls.append("risklock")
        return original_lock(db)

    def policy(db):
        calls.append("policy")
        return original_policy(db)

    def event(db, **kwargs):
        calls.append("event")
        return original_event(db, **kwargs)

    def nav(db, **kwargs):
        calls.append("nav")
        return original_nav(db, **kwargs)

    def quota(db, **kwargs):
        calls.append("quota")
        return original_quota(db, **kwargs)

    monkeypatch.setattr("aq_next.persistence.sqlite_schema.verify_registered_owner_schema", namespace)
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2", lock)
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection", policy)
    monkeypatch.setattr(risk_event_stream, "verify_profile_backup_connection_v2", event)
    monkeypatch.setattr(daily_nav_snapshot, "verify_profile_backup_connection_v2", nav)
    monkeypatch.setattr(round_quota_ledger, "verify_profile_backup_connection_v2", quota)

    record, state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert state is None
    # RiskLock /2 independently preserves its nested namespace result.
    assert calls == [
        f"namespace:{RISK_SCHEMA_ID}",
        "risklock",
        "namespace:AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1",
        "policy", "event", "nav", "quota",
    ]
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")
    assert record["result"] == "PASS"
    assert record["facts"]["database_scope_result"] == "PASS"
    assert record["facts"]["owner_validation"]["facts"]["database_scope_result"] == "UNVERIFIED"
    assert [entry["validation"]["validator_id"] for entry in record["facts"]["peer_owner_results"]] == [
        "RiskPolicyStore.read+recent_audit/1", "RiskEventStream.backup_rows/2",
        "DailyNavSnapshotStore.readonly_rows/2", "RoundQuotaLedger.readonly_projection/2",
    ]


def test_v4_namespace_failure_stops_before_risklock_and_peer_reads(tmp_path, monkeypatch):
    path = tmp_path / "risk-with-extra-table.sqlite3"
    _closed_risk_db(path)
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE unexpected_for_test(id INTEGER)")
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2",
                        lambda *_args: pytest.fail("RiskLock rows ran after namespace failure"))
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection",
                        lambda *_args: pytest.fail("peer rows ran after namespace failure"))
    record, state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert state is None
    assert record["facts"]["peer_namespace_validation"]["result"] == "FAIL"
    assert record["facts"]["owner_validation"] is None
    assert record["facts"]["peer_owner_results"] == []
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v4_opaque_risklock_stops_peers_without_synthetic_schema_pass(tmp_path, monkeypatch):
    path = tmp_path / "risk.sqlite3"
    _closed_risk_db(path)
    monkeypatch.setattr(risk_lock_store, "verify_profile_backup_connection_v2",
                        lambda *_args: (_ for _ in ()).throw(RuntimeError("untrusted detail")))
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection",
                        lambda *_args: pytest.fail("peer rows ran after opaque RiskLock result"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert record["result"] == "UNVERIFIED"
    assert record["detail_code"] == "PROFILE_BACKUP_OBJECT_UNVERIFIED"
    assert record["facts"]["peer_namespace_validation"]["result"] == "PASS"
    assert record["facts"]["owner_validation"] == {
        "validator_id": "RiskLockStore.backup/2", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }
    assert record["facts"]["peer_owner_results"] == []
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v4_parser_rejects_malformed_counts_extra_keys_and_peer_reordering(tmp_path):
    path = tmp_path / "risk.sqlite3"
    _closed_risk_db(path)
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")
    malformed = []
    for bad_value in (True, -1):
        changed = copy.deepcopy(record)
        changed["facts"]["peer_owner_results"][1]["validation"]["facts"]["row_counts"]["risk_events"] = bad_value
        malformed.append(changed)
    changed = copy.deepcopy(record)
    changed["facts"]["peer_owner_results"][1]["validation"]["facts"]["row_counts"]["unexpected"] = 0
    malformed.append(changed)
    changed = copy.deepcopy(record)
    changed["facts"]["unexpected"] = None
    malformed.append(changed)
    changed = copy.deepcopy(record)
    changed["facts"]["peer_owner_results"][0], changed["facts"]["peer_owner_results"][1] = (
        changed["facts"]["peer_owner_results"][1], changed["facts"]["peer_owner_results"][0],
    )
    malformed.append(changed)
    for candidate in malformed:
        assert not profile_backup._v4_dispatch_record_shape(candidate, "paper-risk.sqlite3")


def test_v4_known_unverified_event_continues_through_nav_and_quota(tmp_path):
    path = tmp_path / "risk-legacy.sqlite3"
    _closed_risk_db(path, legacy_event=True)
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")
    assert record["result"] == "UNVERIFIED"
    peers = record["facts"]["peer_owner_results"]
    assert [item["owner_id"] for item in peers] == [
        "RiskPolicyStore", "RiskEventStream", "DailyNavSnapshotStore", "RoundQuotaLedger",
    ]
    assert peers[1]["validation"]["detail_code"] == "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION"
    assert peers[1]["validation"]["facts"]["row_validation_result"] == "UNVERIFIED"


def test_v4_known_event_failure_stops_at_ordered_prefix(tmp_path, monkeypatch):
    path = tmp_path / "risk-bad-event.sqlite3"
    _closed_risk_db(path)
    with sqlite3.connect(path) as db:
        db.execute(
            "INSERT INTO risk_events(ts_utc,trading_day,type,severity,payload_json,source,created_at,account_id,"
            "time_basis,references_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
            (STAMP, "2026-10-05", "UNKNOWN_EVENT_TYPE", "WARN", "{}", "fixture", STAMP,
             "account", "PROCESS_RECORD", "{}"),
        )
        db.execute("UPDATE event_projection_meta SET last_id=1 WHERE id=1")
    monkeypatch.setattr(daily_nav_snapshot, "verify_profile_backup_connection_v2",
                        lambda *_args, **_kwargs: pytest.fail("NAV rows ran after known Event failure"))
    monkeypatch.setattr(round_quota_ledger, "verify_profile_backup_connection_v2",
                        lambda *_args, **_kwargs: pytest.fail("Quota rows ran after known Event failure"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    peers = record["facts"]["peer_owner_results"]
    assert [item["owner_id"] for item in peers] == ["RiskPolicyStore", "RiskEventStream"]
    assert peers[1]["validation"]["result"] == "FAIL"
    assert peers[1]["validation"]["detail_code"] == "PROFILE_BACKUP_RISK_EVENT_ROW_INVALID"
    assert record["result"] == "FAIL"
    assert record["detail_code"] == "PROFILE_BACKUP_RISK_VALIDATION_FAILED"
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")


def test_v4_opaque_reader_stops_prefix_and_v3_dispatch_is_not_relabelled(tmp_path, monkeypatch):
    path = tmp_path / "risk.sqlite3"
    _closed_risk_db(path)
    monkeypatch.setattr(risk_policy_store, "verify_profile_backup_connection",
                        lambda _db: (_ for _ in ()).throw(RuntimeError("private detail")))
    monkeypatch.setattr(risk_event_stream, "verify_profile_backup_connection_v2",
                        lambda *_args, **_kwargs: pytest.fail("event reader ran after opaque policy result"))
    record, _state = profile_backup._validate_sqlite_owner_dispatch_v4(
        "paper-risk.sqlite3", path, profile_backup._Deadline(5.0),
    )
    assert record["facts"]["peer_owner_results"] == [{
        "owner_id": "RiskPolicyStore", "validation": {
            "validator_id": "RiskPolicyStore.read+recent_audit/1", "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
        },
    }]
    assert record["result"] == "UNVERIFIED"
    assert profile_backup._v4_dispatch_record_shape(record, "paper-risk.sqlite3")

    monkeypatch.undo()
    root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=False)
    try:
        _closed_risk_db(root / "paper-risk.sqlite3")
        receipt = profile_backup.capture_profile_backup_v3(
            profile_lease=lease, destination_parent=destination,
        )
        bundle, body = _manifest(receipt)
        risk = _target_record(body, "paper-risk.sqlite3")
        assert body["schema"] == profile_backup.MANIFEST_SCHEMA_V3
        assert risk["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/3"
        assert risk["facts"]["peer_owner_results"][1]["validation"]["validator_id"] == "RiskEventStream._view+_cache_head/1"
        assert profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=receipt.manifest_sha256).status == "INCOMPLETE"
    finally:
        lease.close()


def test_v4_public_capture_and_cold_reverification_preserve_nested_records(tmp_path):
    root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=False)
    try:
        _closed_risk_db(root / "paper-risk.sqlite3")
        receipt = profile_backup.capture_profile_backup_v4(
            profile_lease=lease, destination_parent=destination,
        )
        bundle, body = _manifest(receipt)
        assert set(body) == {
            "schema", "status", "backup_id", "captured_at_utc", "inventory_contract_id",
            "source", "cut", "objects", "references", "excluded", "unclassified", "issues",
        }
        assert body["schema"] == profile_backup.MANIFEST_SCHEMA_V4
        risk = _target_record(body, "paper-risk.sqlite3")
        assert risk["validator_id"] == "ProfileBackup.sqlite_owner_dispatch/4"
        cold = profile_backup._cold_object_validators(
            "paper-risk.sqlite3", bundle / "paper-risk.sqlite3",
            next(item for item in body["objects"] if item["relative_path"] == "paper-risk.sqlite3"),
            {}, body["source"], profile_backup._Deadline(5.0), profile_backup.MANIFEST_SCHEMA_V4,
        )
        assert cold == [risk]
        verified = profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=receipt.manifest_sha256)
        assert verified.status == "INCOMPLETE"
        assert verified.restore_eligible is False
        assert "PROFILE_BACKUP_MANIFEST_INVALID" not in verified.issues

        risk["facts"]["peer_owner_results"][1]["validation"]["facts"]["row_counts"]["risk_events"] = 1
        assert profile_backup._v4_dispatch_record_shape(risk, "paper-risk.sqlite3")
        raw = profile_backup._canonical(body) + b"\n"
        (bundle / "manifest.json").write_bytes(raw)
        altered_sha = profile_backup._sha256_bytes(raw)
        replayed = profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=altered_sha)
        assert replayed.status == "FAIL"
        assert "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED" in replayed.issues
    finally:
        lease.close()


def test_v4_dispatch_parser_rejects_v3_body_before_opening_risk_database(tmp_path, monkeypatch):
    root, lease, destination = _controlled_profile(tmp_path, with_owner_databases=False)
    try:
        _closed_risk_db(root / "paper-risk.sqlite3")
        receipt = profile_backup.capture_profile_backup_v3(
            profile_lease=lease, destination_parent=destination,
        )
        bundle, body = _manifest(receipt)
        body["schema"] = profile_backup.MANIFEST_SCHEMA_V4
        raw = profile_backup._canonical(body) + b"\n"
        (bundle / "manifest.json").write_bytes(raw)
        expected = profile_backup._sha256_bytes(raw)
        opened: list[str] = []
        original = profile_backup._readonly_database

        def opened_path(path, deadline):
            opened.append(Path(path).name)
            return original(path, deadline)

        monkeypatch.setattr(profile_backup, "_readonly_database", opened_path)
        with pytest.raises(profile_backup.ProfileBackupError) as error:
            profile_backup.verify_profile_backup(bundle, expected_manifest_sha256=expected)
        assert error.value.code == "PROFILE_BACKUP_MANIFEST_INVALID"
        assert "paper-risk.sqlite3" not in opened
    finally:
        lease.close()
