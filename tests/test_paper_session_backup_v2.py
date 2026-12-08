from __future__ import annotations

import sqlite3

import pytest

from aq_next import paper_session
from aq_next.persistence import sqlite_schema


SESSION_SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1"


def _session_db(*, frozen: bool = True, metadata_valid: bool = True, malformed_json: bool = False, mutate=None):
    db = sqlite3.connect(":memory:", isolation_level=None)
    variant = sqlite_schema._FROZEN_DESCRIPTORS[SESSION_SCHEMA_ID]["variants"][0]
    priority = {"table": 0, "index": 1, "trigger": 2}
    for item in sorted(variant["objects"], key=lambda row: (priority.get(row["type"], 9), row["name"])):
        if item["sql"] is None:
            continue
        sql = mutate(item["type"], item["name"], item["sql"]) if mutate else item["sql"]
        db.execute(sql)
        if item["type"] == "table" and item["name"] == "metadata":
            metadata_id = 2 if "CHECK(id=2)" in sql else 1

    meta = {
        "schema": paper_session.PaperSessionStore.SCHEMA,
        "session_id": "paper-controlled-schema-test",
        "profile_binding": "a" * 64,
        "account_id": "controlled-account",
        "mode": "PAPER",
        "strategy_version": "strategy-test",
        "configuration_digest": "b" * 64,
        "ledger_binding_hash": "c" * 64,
        "initial_ledger_version": 0,
        "initial_ledger_state_hash": "d" * 64,
        "jobs_file": "paper-jobs.sqlite3",
        "jobs_binding_token": "e" * 32,
        "broker_capability": False,
        "live_capability": False,
    }
    meta["binding_hash"] = paper_session._digest(meta)
    if not metadata_valid:
        meta["binding_hash"] = "f" * 64
    body = "{malformed" if malformed_json else paper_session._canonical(meta)
    db.execute("INSERT INTO metadata(id,body) VALUES(?,?)", (metadata_id, body))
    if frozen:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
    return db


def test_session_v2_requires_exact_schema_then_reuses_original_readonly_chain_parser():
    db = _session_db()
    before = (db.total_changes, db.in_transaction, db.execute("PRAGMA query_only").fetchone()[0])
    statements = []
    db.set_trace_callback(statements.append)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sqlite3, "connect", lambda *_args, **_kwargs: pytest.fail("validator opened a database path"))
        patch.setattr(paper_session.PaperSessionStore, "__init__", lambda *_args, **_kwargs: pytest.fail("validator constructed a store"))
        result = paper_session.verify_profile_backup_connection_v2(db)
    db.set_trace_callback(None)
    assert set(result) == {"validator_id", "result", "detail_code", "facts"}
    assert result["validator_id"] == "PaperSessionStore.backup/2"
    assert result["result"] == "PASS"
    assert result["detail_code"] == "SQLITE_SCHEMA_MATCH"
    assert set(result["facts"]) == {
        "schema", "row_facts", "database_scope_result", "database_scope_detail_code",
    }
    assert result["facts"]["schema"]["result"] == "PASS"
    assert result["facts"]["row_facts"]["result"] == "PASS"
    assert result["facts"]["row_facts"]["facts"]["session_id"] == "paper-controlled-schema-test"
    assert result["facts"]["database_scope_result"] == "PASS"
    assert (db.total_changes, db.in_transaction, db.execute("PRAGMA query_only").fetchone()[0]) == before
    assert statements
    assert not any(statement.lstrip().upper().startswith(("CREATE ", "DROP ", "ALTER ", "INSERT ", "UPDATE ", "DELETE ", "BEGIN", "COMMIT", "ROLLBACK")) for statement in statements)

    legacy = paper_session.verify_profile_backup_connection(db)
    assert legacy["result"] == "UNVERIFIED"
    assert legacy["facts"]["row_chain_result"] == "PASS"
    assert paper_session.verify_profile_backup_connection_v2(db)["facts"]["row_facts"]["result"] == "PASS"
    db.close()


def test_session_v2_gates_row_parser_on_schema_failure_and_reports_bad_rows():
    def weaken_check(_kind, name, sql):
        if name == "metadata":
            return sql.replace("CHECK(id=1)", "CHECK(id=2)")
        return sql

    db = _session_db(mutate=weaken_check)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(paper_session.PaperSessionStore, "_verify_db", staticmethod(lambda _db: pytest.fail("row parser ran before schema passed")))
        result = paper_session.verify_profile_backup_connection_v2(db)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_DDL_MISMATCH")
    assert result["facts"]["row_facts"]["result"] == "NOT_RUN"
    assert result["facts"]["row_facts"]["detail_code"] == "OWNER_ROW_FACTS_NOT_RUN_SCHEMA_FAILED"
    db.close()

    db = _session_db(metadata_valid=False)
    result = paper_session.verify_profile_backup_connection_v2(db)
    assert result["facts"]["schema"]["result"] == "PASS"
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_OWNER_FACTS_INVALID")
    assert result["facts"]["row_facts"]["result"] == "FAIL"
    db.close()

    db = _session_db(malformed_json=True)
    result = paper_session.verify_profile_backup_connection_v2(db)
    assert result["facts"]["schema"]["result"] == "PASS"
    assert (result["result"], result["detail_code"]) == ("UNVERIFIED", "SQLITE_SCHEMA_READ_FAILED")
    assert result["facts"]["row_facts"]["result"] == "UNVERIFIED"
    db.close()
