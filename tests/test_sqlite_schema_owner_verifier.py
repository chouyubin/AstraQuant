from __future__ import annotations

import sqlite3

import pytest

from aq_next.persistence import sqlite_schema


SESSION_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-SESSION/1"
RISK_CORE_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/CORE/1"
RISK_SAFE15_ID = "AQN-SQLITE-OWNER-SCHEMA/RISK-LOCK/SAFE15-ADDITIVE/1"


def _build_db(schema_id: str, *, safe15: bool = False, frozen: bool = True, mutate=None, omit=()):
    connection = sqlite3.connect(":memory:", isolation_level=None)
    definition = sqlite_schema._FROZEN_DESCRIPTORS[schema_id]
    variant = definition["variants"][-1] if safe15 else definition["variants"][0]
    priority = {"table": 0, "index": 1, "trigger": 2, "view": 3}
    objects = sorted(variant["objects"], key=lambda item: (priority.get(item["type"], 9), item["name"]))
    for item in objects:
        if item["name"] in omit:
            continue
        if item["sql"] is None or item["name"] == "sqlite_sequence":
            continue
        statement = mutate(item["type"], item["name"], item["sql"]) if mutate else item["sql"]
        connection.execute(statement)
    if frozen:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")
    return connection


def test_frozen_session_risk_core_and_safe15_descriptors_match_without_mutation():
    cases = [
        (SESSION_ID, False),
        (RISK_CORE_ID, False),
        (RISK_CORE_ID, True),
        (RISK_SAFE15_ID, True),
    ]
    for schema_id, safe15 in cases:
        db = _build_db(schema_id, safe15=safe15)
        changes_before = db.total_changes
        query_only_before = db.execute("PRAGMA query_only").fetchone()[0]
        transaction_before = db.in_transaction
        result = sqlite_schema.verify_registered_owner_schema(db, schema_id)
        assert result["validator_id"] == "SQLiteOwnerSchema/1"
        assert result["result"] == "PASS"
        assert result["detail_code"] == "SQLITE_SCHEMA_MATCH"
        assert set(result) == {"validator_id", "schema_id", "result", "detail_code", "facts"}
        assert result["facts"]["sqlite_version"] == sqlite3.sqlite_version
        assert result["facts"]["schema_objects_checked"]
        assert result["facts"]["unexpected_owned_objects"] == []
        assert db.total_changes == changes_before
        assert db.execute("PRAGMA query_only").fetchone()[0] == query_only_before == 1
        assert db.in_transaction is transaction_before is True
        if schema_id == SESSION_ID:
            assert result["facts"]["owner_scope"] == "CLOSED"
            assert result["facts"]["database_scope_result"] == "PASS"
        else:
            assert result["facts"]["owner_scope"] == "COMPONENT_ONLY"
            assert result["facts"]["database_scope_result"] == "UNVERIFIED"
            assert result["facts"]["database_scope_detail_code"] == "SQLITE_SCHEMA_SHARED_PEER_NAMESPACE_UNVERIFIED"
        db.close()


def test_scope_unknown_peer_and_incomplete_safe15_are_not_overclaimed():
    db = _build_db(RISK_CORE_ID, frozen=False)
    db.execute("CREATE TABLE risk_peer_rows(id INTEGER PRIMARY KEY, note TEXT)")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_CORE_ID)
    assert result["result"] == "PASS"
    assert result["facts"]["database_scope_result"] == "UNVERIFIED"
    assert {item["name"] for item in result["facts"]["unclassified_objects"]} == {"risk_peer_rows"}
    db.close()

    db = _build_db(RISK_CORE_ID, frozen=False)
    safe_variant = sqlite_schema._FROZEN_DESCRIPTORS[RISK_CORE_ID]["variants"][1]
    one_safe_table = next(
        item for item in safe_variant["objects"]
        if item["type"] == "table" and item["name"] == "risk_lock_safety_contracts"
    )
    db.execute(one_safe_table["sql"])
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_CORE_ID)
    assert result["result"] == "FAIL"
    assert result["detail_code"] in {
        "SQLITE_SCHEMA_OBJECT_SET_MISMATCH",
        "SQLITE_SCHEMA_INDEX_SET_MISMATCH",
        "SQLITE_SCHEMA_AUTOINDEX_MISMATCH",
        "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH",
    }
    db.close()


def test_opaque_sql_tokens_and_extra_owned_objects_fail_closed():
    def keyword_and_spacing(_kind, _name, sql):
        if sql and sql.startswith("CREATE TABLE metadata"):
            return sql.replace("CREATE TABLE", "create   table", 1)
        return sql

    db = _build_db(SESSION_ID, mutate=keyword_and_spacing)
    assert sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)["result"] == "PASS"
    db.close()

    def quoted_name(_kind, name, sql):
        if name == "metadata" and sql:
            return sql.replace("CREATE TABLE metadata", 'CREATE TABLE "metadata"', 1)
        return sql

    db = _build_db(SESSION_ID, mutate=quoted_name)
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_DDL_MISMATCH")
    db.close()

    def literal_change(_kind, name, sql):
        if name == "trg_risk_lock_events_no_update" and sql:
            return sql.replace("'SOURCE_FACTS_APPEND_ONLY'", "'SOURCE_FACTS APPEND_ONLY'", 1)
        return sql

    db = _build_db(RISK_CORE_ID, mutate=literal_change)
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_CORE_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_DDL_MISMATCH")
    db.close()

    def missing_handles_pk(_kind, name, sql):
        if name == "handles" and sql:
            return sql.replace("key TEXT PRIMARY KEY", "key TEXT", 1)
        return sql

    db = _build_db(SESSION_ID, mutate=missing_handles_pk)
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert result["result"] == "FAIL"
    assert result["detail_code"] in {
        "SQLITE_SCHEMA_AUTOINDEX_MISMATCH", "SQLITE_SCHEMA_DDL_MISMATCH",
    }
    db.close()

    def add_unique_constraint(_kind, name, sql):
        if name == "handles" and sql:
            return sql.replace("binding_hash TEXT NOT NULL)", "binding_hash TEXT NOT NULL, UNIQUE(kind))", 1)
        return sql

    db = _build_db(SESSION_ID, mutate=add_unique_constraint)
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_AUTOINDEX_MISMATCH")
    db.close()

    db = _build_db(SESSION_ID, frozen=False)
    db.execute("CREATE INDEX extra_handles_kind ON handles(kind)")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_INDEX_SET_MISMATCH")
    db.close()


def test_exact_object_set_and_implicit_sequence_are_closed():
    db = _build_db(SESSION_ID, frozen=False)
    db.execute("CREATE VIEW unexpected_view AS SELECT id,body FROM metadata")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_OBJECT_SET_MISMATCH")
    db.close()

    db = _build_db(SESSION_ID, frozen=False)
    db.execute("CREATE TRIGGER unexpected_handle_trigger AFTER INSERT ON handles BEGIN SELECT 1; END")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH")
    db.close()

    db = _build_db(RISK_CORE_ID, frozen=False, omit=("trg_risk_lock_events_no_delete",))
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_CORE_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_TRIGGER_SET_MISMATCH")
    db.close()

    def remove_autoincrement(_kind, name, sql):
        if name == "risk_lock_events" and sql:
            return sql.replace("PRIMARY KEY AUTOINCREMENT", "PRIMARY KEY")
        return sql

    db = _build_db(RISK_CORE_ID, frozen=False, mutate=remove_autoincrement)
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_CORE_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_SEQUENCE_MISMATCH")
    db.close()


@pytest.mark.parametrize("name,old,new", [
    (
        "risk_lock_safety_contracts",
        "REFERENCES risk_lock(lock_id)",
        "REFERENCES risk_lock(lock_id) ON DELETE CASCADE",
    ),
    (
        "risk_lock_safety_observations",
        "PRIMARY KEY(lock_id,ordinal)",
        "PRIMARY KEY(ordinal,lock_id)",
    ),
    (
        "risk_lock_events",
        "UNIQUE(lock_id,phase)",
        "UNIQUE(phase,lock_id)",
    ),
])
def test_safe15_foreign_key_primary_key_and_unique_are_exact(name, old, new):
    def mutate(_kind, object_name, sql):
        if object_name == name and sql:
            return sql.replace(old, new, 1)
        return sql

    db = _build_db(RISK_SAFE15_ID, safe15=True, mutate=mutate)
    result = sqlite_schema.verify_registered_owner_schema(db, RISK_SAFE15_ID)
    assert result["result"] == "FAIL"
    db.close()


def test_preconditions_unknown_ids_engine_and_schema_bounds():
    db = _build_db(SESSION_ID, frozen=False)
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_QUERY_ONLY_REQUIRED")
    db.execute("PRAGMA query_only=ON")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("FAIL", "SQLITE_SCHEMA_SNAPSHOT_REQUIRED")
    db.execute("BEGIN")
    assert sqlite_schema.verify_registered_owner_schema(db, "unknown/schema")["detail_code"] == "SQLITE_SCHEMA_ID_UNSUPPORTED"
    assert sqlite_schema.verify_registered_owner_schema(object(), SESSION_ID)["detail_code"] == "SQLITE_SCHEMA_INPUT_INVALID"
    db.close()

    db = _build_db(SESSION_ID)
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(sqlite_schema, "_SUPPORTED_SQLITE_VERSIONS", frozenset())
        result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("UNVERIFIED", "SQLITE_SCHEMA_VERSION_UNSUPPORTED")
    db.close()

    db = sqlite3.connect(":memory:", isolation_level=None)
    for index in range(129):
        db.execute(f'CREATE TABLE "extra_{index}"(id INTEGER)')
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED")
    db.close()

    db = sqlite3.connect(":memory:", isolation_level=None)
    oversized = "x" * 65_500
    db.execute(f"CREATE TABLE oversized(id INTEGER, note TEXT CHECK(note <> '{oversized}'))")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED")
    db.close()

    db = sqlite3.connect(":memory:", isolation_level=None)
    db.execute('CREATE TABLE "' + ("x" * 256) + '"(id INTEGER)')
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    result = sqlite_schema.verify_registered_owner_schema(db, SESSION_ID)
    assert (result["result"], result["detail_code"]) == ("UNVERIFIED", "SQLITE_SCHEMA_LIMIT_EXCEEDED")
    db.close()
