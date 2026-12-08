from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from aq_next.persistence.sqlite_schema import verify_registered_owner_schema


V1_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
V8_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-OWNER-NAMESPACES/V8"
FIXTURE = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")


def _groups() -> dict[str, list[str]]:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["groups"]


def _database(*, groups: tuple[str, ...] = ()) -> sqlite3.Connection:
    source = _groups()
    db = sqlite3.connect(":memory:", isolation_level=None)
    for group in groups:
        for sql in source[group]:
            db.executescript(sql)
    return db


def _frozen(db: sqlite3.Connection) -> sqlite3.Connection:
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def _objects(db: sqlite3.Connection) -> list[tuple[str, str, str, str | None]]:
    return [tuple(row) for row in db.execute(
        "SELECT type,name,tbl_name,sql FROM main.sqlite_master ORDER BY type,name"
    )]


def test_v8_policy_only_is_exact_and_reports_shared_namespace_absences():
    db = _database(groups=("Policy",))
    try:
        before = _objects(db)
        result = verify_registered_owner_schema(_frozen(db), V8_SCHEMA_ID)
        assert _objects(db) == before
        assert set(result) == {"validator_id", "schema_id", "result", "detail_code", "facts"}
        assert result["validator_id"] == "SQLiteOwnerSchema/2"
        assert result["schema_id"] == V8_SCHEMA_ID
        assert result["result"] == "PASS"
        assert result["detail_code"] == "SQLITE_SCHEMA_MATCH"
        assert result["facts"]["owner_scope"] == "CLOSED_V8_OWNER_NAMESPACE_SET"
        assert result["facts"]["database_scope_result"] == "PASS"
        assert result["facts"]["database_scope_detail_code"] == "SQLITE_SCHEMA_MATCH"
        assert result["facts"]["owner_namespace_states"] == {
            "RiskLockStore": "SHARED_NAMESPACE_ABSENT",
            "RiskPolicyStore": "PRESENT",
            "RiskEventStream": "SHARED_NAMESPACE_ABSENT",
            "DailyNavSnapshotStore": "SHARED_NAMESPACE_ABSENT",
            "RoundQuotaLedger": "SHARED_NAMESPACE_ABSENT",
        }
    finally:
        db.close()


def test_v1_still_rejects_policy_only_namespace():
    db = _frozen(_database(groups=("Policy",)))
    try:
        result = verify_registered_owner_schema(db, V1_SCHEMA_ID)
        assert result["validator_id"] == "SQLiteOwnerSchema/1"
        assert result["schema_id"] == V1_SCHEMA_ID
        assert result["result"] == "FAIL"
        assert result["detail_code"] == "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
        assert set(result["facts"]) == {
            "sqlite_version", "schema_objects_checked", "unexpected_owned_objects",
            "unclassified_objects", "owner_scope", "database_scope_result",
            "database_scope_detail_code",
        }
    finally:
        db.close()


def test_v8_exact_present_namespaces_and_optional_safe15_and_quota():
    db = _frozen(_database(groups=(
        "RiskLockCore", "Policy", "EventCurrent", "NavCurrent", "Safe15", "QuotaCurrent",
    )))
    try:
        result = verify_registered_owner_schema(db, V8_SCHEMA_ID)
        assert result["result"] == "PASS"
        assert result["facts"]["owner_namespace_states"] == {
            "RiskLockStore": "PRESENT",
            "RiskPolicyStore": "PRESENT",
            "RiskEventStream": "PRESENT",
            "DailyNavSnapshotStore": "PRESENT",
            "RoundQuotaLedger": "PRESENT",
        }
        assert db.in_transaction and db.execute("PRAGMA query_only").fetchone()[0] == 1
    finally:
        db.close()


def test_v8_absent_policy_is_not_a_legitimate_empty_database():
    db = _frozen(_database())
    try:
        result = verify_registered_owner_schema(db, V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        assert result["detail_code"] == "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
        assert result["facts"]["owner_namespace_states"]["RiskPolicyStore"] == "SHARED_NAMESPACE_ABSENT"
    finally:
        db.close()


def test_v8_partial_owner_namespace_is_fail_not_absence():
    source = _groups()
    db = sqlite3.connect(":memory:", isolation_level=None)
    try:
        db.executescript(source["Policy"][0])
        db.executescript(source["EventCurrent"][0])
        result = verify_registered_owner_schema(_frozen(db), V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        assert result["facts"]["owner_namespace_states"]["RiskEventStream"] == "PRESENT"
        assert result["detail_code"] in {
            "SQLITE_SCHEMA_OBJECT_SET_MISMATCH",
            "SQLITE_SCHEMA_COLUMN_MISMATCH",
            "SQLITE_SCHEMA_INDEX_SET_MISMATCH",
        }
    finally:
        db.close()


@pytest.mark.parametrize("drift", ["table", "trigger", "column"])
def test_v8_rejects_unknown_or_drifted_policy_objects(drift: str):
    source = _groups()
    db = sqlite3.connect(":memory:", isolation_level=None)
    try:
        policy = source["Policy"][0]
        if drift == "column":
            needle = "risk_policy_version INTEGER NOT NULL,"
            assert needle in policy
            policy = policy.replace(needle, needle + " extra_column TEXT,")
        db.executescript(policy)
        if drift == "table":
            db.execute("CREATE TABLE unknown_owner_object(id INTEGER)")
        elif drift == "trigger":
            db.executescript(
                "CREATE TRIGGER unknown_policy_guard BEFORE UPDATE ON risk_policy_store "
                "BEGIN SELECT 1; END"
            )
        result = verify_registered_owner_schema(_frozen(db), V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        if drift == "trigger":
            assert result["detail_code"] == "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH"
        elif drift == "column":
            assert result["detail_code"] in {
                "SQLITE_SCHEMA_DDL_MISMATCH",
                "SQLITE_SCHEMA_COLUMN_MISMATCH",
            }
        else:
            assert result["detail_code"] == "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
    finally:
        db.close()


def test_v8_safe15_namespace_cannot_exist_without_risk_lock_core():
    db = _frozen(_database(groups=("Policy", "Safe15")))
    try:
        result = verify_registered_owner_schema(db, V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        assert result["facts"]["owner_namespace_states"]["RiskLockStore"] == "PRESENT"
        assert result["detail_code"] == "SQLITE_SCHEMA_OBJECT_SET_MISMATCH"
    finally:
        db.close()


def test_v8_preserves_query_only_and_snapshot_preconditions():
    writable = _database(groups=("Policy",))
    try:
        result = verify_registered_owner_schema(writable, V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        assert result["detail_code"] == "SQLITE_SCHEMA_QUERY_ONLY_REQUIRED"
    finally:
        writable.close()

    readonly = _database(groups=("Policy",))
    try:
        readonly.execute("PRAGMA query_only=ON")
        result = verify_registered_owner_schema(readonly, V8_SCHEMA_ID)
        assert result["result"] == "FAIL"
        assert result["detail_code"] == "SQLITE_SCHEMA_SNAPSHOT_REQUIRED"
    finally:
        readonly.close()
