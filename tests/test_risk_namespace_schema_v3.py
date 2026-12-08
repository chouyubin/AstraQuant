from __future__ import annotations

import json
import sqlite3
from pathlib import Path

import pytest

from aq_next.persistence.sqlite_schema import verify_registered_owner_schema

SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
FIXTURE = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")


def _groups():
    return json.loads(FIXTURE.read_text(encoding="utf-8"))["groups"]


def _database(*, safe=False, quota=False, event="EventCurrent", nav="NavCurrent", truncate_safe=False, truncate_quota=False):
    source = _groups()
    db = sqlite3.connect(":memory:", isolation_level=None)
    selected = ["RiskLockCore", "Policy", event, nav]
    if safe:
        selected.append("Safe15")
    if quota:
        selected.append("QuotaCurrent")
    for group in selected:
        statements = source[group]
        if group == "Safe15" and truncate_safe:
            statements = statements[:1]
        if group == "QuotaCurrent" and truncate_quota:
            statements = statements[:1]
        for sql in statements:
            db.executescript(sql)
    return db


def _frozen(db):
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def test_current_namespace_result_is_closed_and_exact():
    db = _frozen(_database(safe=True, quota=True))
    try:
        value = verify_registered_owner_schema(db, SCHEMA_ID)
        assert set(value) == {"validator_id", "schema_id", "result", "detail_code", "facts"}
        assert value["validator_id"] == "SQLiteOwnerSchema/1"
        assert value["schema_id"] == SCHEMA_ID
        assert value["result"] == "PASS"
        assert value["detail_code"] == "SQLITE_SCHEMA_MATCH"
        assert set(value["facts"]) == {
            "sqlite_version", "schema_objects_checked", "unexpected_owned_objects",
            "unclassified_objects", "owner_scope", "database_scope_result",
            "database_scope_detail_code",
        }
        assert value["facts"]["owner_scope"] == "CLOSED"
        assert value["facts"]["database_scope_result"] == "PASS"
        assert value["facts"]["database_scope_detail_code"] == "SQLITE_SCHEMA_MATCH"
        assert len(value["facts"]["schema_objects_checked"]) == 41
        assert db.in_transaction and db.execute("PRAGMA query_only").fetchone()[0] == 1
    finally:
        db.close()


@pytest.mark.parametrize(("safe", "quota", "truncate_safe", "truncate_quota"), [
    (True, False, True, False),
    (False, True, False, True),
])
def test_partial_optional_group_is_fail_not_absence(safe, quota, truncate_safe, truncate_quota):
    db = _frozen(_database(safe=safe, quota=quota, truncate_safe=truncate_safe, truncate_quota=truncate_quota))
    try:
        value = verify_registered_owner_schema(db, SCHEMA_ID)
        assert value["result"] == "FAIL"
        assert value["detail_code"] in {
            "SQLITE_SCHEMA_OBJECT_SET_MISMATCH", "SQLITE_SCHEMA_AUTOINDEX_MISMATCH",
            "SQLITE_SCHEMA_INDEX_SET_MISMATCH", "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH",
        }
    finally:
        db.close()


def test_query_only_and_snapshot_preconditions_are_fail_closed():
    writable = _database()
    try:
        value = verify_registered_owner_schema(writable, SCHEMA_ID)
        assert value["result"] == "FAIL"
        assert value["detail_code"] == "SQLITE_SCHEMA_QUERY_ONLY_REQUIRED"
    finally:
        writable.close()
    readonly = sqlite3.connect(":memory:", isolation_level=None)
    try:
        readonly.execute("PRAGMA query_only=ON")
        value = verify_registered_owner_schema(readonly, SCHEMA_ID)
        assert value["result"] == "FAIL"
        assert value["detail_code"] == "SQLITE_SCHEMA_SNAPSHOT_REQUIRED"
    finally:
        readonly.close()


def test_object_inventory_limit_is_bounded_and_unknown():
    db = sqlite3.connect(":memory:", isolation_level=None)
    try:
        for index in range(130):
            db.execute(f'CREATE TABLE "extra_{index:03d}" (id INTEGER)')
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        value = verify_registered_owner_schema(db, SCHEMA_ID)
        assert value["result"] == "UNVERIFIED"
        assert value["detail_code"] == "SQLITE_SCHEMA_LIMIT_EXCEEDED"
        assert value["facts"]["database_scope_result"] == "UNVERIFIED"
    finally:
        db.close()
