from __future__ import annotations

import sqlite3

import pytest

from aq_next.execution import risk_lock_store
from aq_next.persistence import sqlite_schema


RISK_CORE_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"


def _risk_db(*, safe15: bool = False, frozen: bool = True, invalid_row: bool = False, mutate=None):
    db = sqlite3.connect(":memory:", isolation_level=None)
    definition = sqlite_schema._FROZEN_DESCRIPTORS[RISK_CORE_SCHEMA_ID]
    variant = definition["variants"][1 if safe15 else 0]
    priority = {"table": 0, "index": 1, "trigger": 2}
    for item in sorted(variant["objects"], key=lambda row: (priority.get(row["type"], 9), row["name"])):
        if item["sql"] is None or item["name"] == "sqlite_sequence":
            continue
        sql = mutate(item["type"], item["name"], item["sql"]) if mutate else item["sql"]
        db.execute(sql)
    if invalid_row:
        db.execute("PRAGMA ignore_check_constraints=ON")
        db.execute(
            "INSERT INTO risk_lock(lock_id,rule,mode,risk_policy_version,trading_day,triggered_at,recovery,status) "
            "VALUES('lock-invalid','R1','RESEARCH_ONLY',1,'2026-09-14','2026-09-14T09:30:00+08:00',"
            "'NEXT_TRADING_DAY_RECHECK','INVALID')"
        )
        db.execute("PRAGMA ignore_check_constraints=OFF")
    if frozen:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
    return db


def test_risk_lock_v2_distinguishes_component_facts_from_shared_database_scope():
    db = _risk_db()
    before = (db.total_changes, db.in_transaction, db.execute("PRAGMA query_only").fetchone()[0])
    statements = []
    db.set_trace_callback(statements.append)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sqlite3, "connect", lambda *_args, **_kwargs: pytest.fail("validator opened a database path"))
        patch.setattr(risk_lock_store.RiskLockStore, "__init__", lambda *_args, **_kwargs: pytest.fail("validator constructed a store"))
        result = risk_lock_store.verify_profile_backup_connection_v2(db)
    db.set_trace_callback(None)
    assert set(result) == {"validator_id", "result", "detail_code", "facts"}
    assert result["validator_id"] == "RiskLockStore.backup/2"
    assert (result["result"], result["detail_code"]) == (
        "UNVERIFIED", "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED",
    )
    assert result["facts"]["schema"]["result"] == "PASS"
    assert result["facts"]["row_facts"]["result"] == "PASS"
    assert result["facts"]["row_facts"]["detail_code"] == "SQLITE_SCHEMA_MATCH"
    assert result["facts"]["database_scope_result"] == "UNVERIFIED"
    assert result["facts"]["database_scope_detail_code"] == "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
    assert (db.total_changes, db.in_transaction, db.execute("PRAGMA query_only").fetchone()[0]) == before
    assert statements
    assert not any(statement.lstrip().upper().startswith(("CREATE ", "DROP ", "ALTER ", "INSERT ", "UPDATE ", "DELETE ", "BEGIN", "COMMIT", "ROLLBACK")) for statement in statements)

    legacy = risk_lock_store.verify_profile_backup_connection(db)
    assert legacy["result"] == "PASS"
    assert risk_lock_store.verify_profile_backup_connection_v2(db)["facts"]["row_facts"]["result"] == "PASS"
    db.close()


def test_risk_lock_v2_recognizes_only_complete_safe15_addition():
    db = _risk_db(safe15=True)
    result = risk_lock_store.verify_profile_backup_connection_v2(db)
    assert result["facts"]["schema"]["result"] == "PASS"
    assert result["facts"]["row_facts"]["result"] == "PASS"
    assert result["result"] == "UNVERIFIED"
    db.close()

    db = _risk_db(invalid_row=True)
    result = risk_lock_store.verify_profile_backup_connection_v2(db)
    assert result["facts"]["schema"]["result"] == "PASS"
    assert (result["result"], result["detail_code"]) == (
        "FAIL", "SQLITE_SCHEMA_OWNER_FACTS_INVALID",
    )
    assert result["facts"]["row_facts"]["result"] == "FAIL"
    db.close()


def test_risk_lock_v2_never_invokes_legacy_row_reader_after_schema_failure():
    def alter_trigger_literal(_kind, name, sql):
        if name == "trg_risk_lock_events_no_update":
            return sql.replace("SOURCE_FACTS_APPEND_ONLY", "source_facts_append_only")
        return sql

    db = _risk_db(mutate=alter_trigger_literal)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(risk_lock_store, "verify_profile_backup_connection", lambda _db: pytest.fail("row parser ran before schema passed"))
        result = risk_lock_store.verify_profile_backup_connection_v2(db)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_DDL_MISMATCH")
    assert result["facts"]["row_facts"]["result"] == "NOT_RUN"
    assert result["facts"]["row_facts"]["detail_code"] == "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_FAILED"
    db.close()
