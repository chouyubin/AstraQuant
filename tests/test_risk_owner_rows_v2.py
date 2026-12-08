from __future__ import annotations

import json
import hashlib
import sqlite3
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import pytest

from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.execution import daily_nav_snapshot, risk_event_stream, round_quota_ledger
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, canonical

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


FIXTURE = Path(__file__).with_name("root_risk_namespace_ddl_fixture_01.json")
SCHEMA_ID = "AQN-SQLITE-OWNER-SCHEMA/PAPER-RISK-CLOSED-NAMESPACE/1"
STAMP = "2026-10-05T01:02:03+00:00"


def _db(group: str) -> sqlite3.Connection:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    db = sqlite3.connect(":memory:")
    for statement in fixture["groups"][group]:
        db.executescript(statement)
    return db


def _readonly(db: sqlite3.Connection) -> None:
    db.commit()
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")


def _valid_event_db() -> sqlite3.Connection:
    db = _db("EventCurrent")
    db.execute("INSERT INTO event_projection_meta(id,generation,last_id) VALUES(1,'generation-1',0)")
    return db


def _row_result(validation: dict) -> dict:
    assert set(validation) == {"validator_id", "result", "detail_code", "facts"}
    assert set(validation["facts"]) == {
        "schema_id", "row_counts", "row_validation_result", "anchor_result", "anchor_codes",
    }
    assert validation["facts"]["schema_id"] == SCHEMA_ID
    return validation


def test_event_empty_current_store_passes_and_restores_row_factory():
    db = _valid_event_db()
    old_factory = lambda _cursor, row: tuple(row)
    db.row_factory = old_factory
    _readonly(db)
    result = _row_result(risk_event_stream.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert result["result"] == "PASS"
    assert result["detail_code"] is None
    assert result["facts"]["row_counts"] == {
        "risk_events": 0, "event_projection_meta": 1, "event_projection_cursors": 0,
        "legacy_projection_rows": 0, "legacy_time_basis_rows": 0,
    }
    assert result["facts"]["anchor_result"] == "PASS"
    assert db.row_factory is old_factory
    with pytest.raises(sqlite3.OperationalError):
        db.execute("INSERT INTO event_projection_meta VALUES(2,'x',0)")
    db.close()


def test_event_legacy_rows_are_unverified_but_later_known_bad_row_fails():
    db = _valid_event_db()
    payload = '{"component":"test"}'
    db.execute(
        "INSERT INTO risk_events(ts_utc,trading_day,type,severity,round_key,task_key,symbol,payload_json,"
        "source,source_seq,digest,created_at,account_id,time_basis,occurred_at,references_json,projection_hash) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (STAMP, "2026-10-05", "ERROR_RECOVERABLE", "WARN", None, None, None, payload,
         "fixture", None, None, STAMP, "account", "LEGACY_TIME_UNCLASSIFIED", None, "{}", None),
    )
    db.execute("UPDATE event_projection_meta SET last_id=1 WHERE id=1")
    _readonly(db)
    result = _row_result(risk_event_stream.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert result["result"] == "UNVERIFIED"
    assert result["detail_code"] == "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION"
    assert result["facts"]["row_validation_result"] == "UNVERIFIED"
    assert result["facts"]["anchor_result"] == "UNVERIFIED"
    assert result["facts"]["anchor_codes"] == [
        "PROFILE_BACKUP_EVENT_REFERENCE_UNVERIFIED", "PROFILE_BACKUP_LEGACY_EVENT_PROJECTION",
    ]
    db.close()

    bad = _valid_event_db()
    bad.execute(
        "INSERT INTO risk_events(ts_utc,trading_day,type,severity,payload_json,source,created_at,account_id,"
        "time_basis,references_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (STAMP, "2026-10-05", "ERROR_RECOVERABLE", "WARN", "{}", "fixture", STAMP,
         "account", "LEGACY_TIME_UNCLASSIFIED", "{}"),
    )
    bad.execute(
        "INSERT INTO risk_events(ts_utc,trading_day,type,severity,payload_json,source,created_at,account_id,"
        "time_basis,references_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (STAMP, "2026-10-05", "NOT_A_TYPE", "INFO", "{}", "fixture", STAMP, "account",
         "PROCESS_RECORD", "{}"),
    )
    bad.execute("UPDATE event_projection_meta SET last_id=2 WHERE id=1")
    _readonly(bad)
    failed = risk_event_stream.verify_profile_backup_connection_v2(
        bad, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_RISK_EVENT_ROW_INVALID", "facts": {},
    }
    bad.close()


def test_event_rehashed_foreign_reference_and_invalid_cursor_fail():
    bad_reference = _valid_event_db()
    references_json = risk_event_stream._canonical({"foreign_reference": "controlled"})
    identity = (
        "2026-10-05", "ERROR_RECOVERABLE", "WARN", None, None, None,
        "{\"component\":\"test\"}", None, "account", "PROCESS_RECORD", None, references_json,
    )
    projection_hash = risk_event_stream._cache_hash(identity, STAMP, STAMP)
    bad_reference.execute(
        "INSERT INTO risk_events(ts_utc,trading_day,type,severity,round_key,task_key,symbol,payload_json,"
        "source,source_seq,digest,created_at,account_id,time_basis,occurred_at,references_json,projection_hash) "
        "VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (STAMP, "2026-10-05", "ERROR_RECOVERABLE", "WARN", None, None, None,
         "{\"component\":\"test\"}", "fixture", None, None, STAMP, "account",
         "PROCESS_RECORD", None, references_json, projection_hash),
    )
    bad_reference.execute("UPDATE event_projection_meta SET last_id=1 WHERE id=1")
    _readonly(bad_reference)
    failed = risk_event_stream.verify_profile_backup_connection_v2(
        bad_reference, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_RISK_EVENT_PAYLOAD_INVALID", "facts": {},
    }
    bad_reference.close()

    bad_cursor = _valid_event_db()
    bad_cursor.execute("INSERT INTO event_projection_cursors(source,seq,digest) VALUES('fixture',-1,NULL)")
    _readonly(bad_cursor)
    failed = risk_event_stream.verify_profile_backup_connection_v2(
        bad_cursor, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_RISK_EVENT_CURSOR_INVALID", "facts": {},
    }
    bad_cursor.close()


def test_event_deadline_and_unbounded_text_are_unknown_not_fail():
    db = _valid_event_db()
    _readonly(db)
    result = risk_event_stream.verify_profile_backup_connection_v2(db, deadline_monotonic=0.0)
    assert result == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }
    db.close()

    oversized = _valid_event_db()
    oversized.execute(
        "INSERT INTO risk_events(ts_utc,trading_day,type,severity,payload_json,source,created_at,account_id,"
        "time_basis,references_json) VALUES(?,?,?,?,?,?,?,?,?,?)",
        (STAMP, "2026-10-05", "ERROR_RECOVERABLE", "WARN", "{}", "x" * (1024 * 1024 + 1),
         STAMP, "account", "PROCESS_RECORD", "{}"),
    )
    oversized.execute("UPDATE event_projection_meta SET last_id=1 WHERE id=1")
    _readonly(oversized)
    result = risk_event_stream.verify_profile_backup_connection_v2(
        oversized, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert result == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }
    oversized.close()


def test_all_new_owner_helpers_require_caller_readonly_transaction():
    cases = (
        (_valid_event_db(), risk_event_stream.verify_profile_backup_connection_v2,
         "RiskEventStream.backup_rows/2"),
        (_db("NavCurrent"), daily_nav_snapshot.verify_profile_backup_connection_v2,
         "DailyNavSnapshotStore.readonly_rows/2"),
        (_quota_db(), round_quota_ledger.verify_profile_backup_connection_v2,
         "RoundQuotaLedger.readonly_projection/2"),
    )
    for db, helper, validator_id in cases:
        db.commit()
        db.execute("PRAGMA query_only=ON")
        result = helper(db, deadline_monotonic=__import__("time").monotonic() + 2.0)
        assert result == {
            "validator_id": validator_id, "result": "UNVERIFIED",
            "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
        }
        db.close()

    writable = _valid_event_db()
    writable.commit()
    writable.execute("BEGIN")
    result = risk_event_stream.verify_profile_backup_connection_v2(
        writable, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert result == {
        "validator_id": "RiskEventStream.backup_rows/2", "result": "UNVERIFIED",
        "detail_code": "PROFILE_BACKUP_OBJECT_UNVERIFIED", "facts": {},
    }
    writable.rollback()
    writable.close()


def test_nav_recovery_pair_and_empty_watermark_key_keep_source_rules():
    db = _db("NavCurrent")
    db.execute(
        "INSERT INTO daily_nav_snapshot(trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        ("2026-10-05", "", "", "", "INCOMPLETE", None, "RECOVERY_DERIVED", STAMP, None),
    )
    db.execute(
        "INSERT INTO nav_snapshot_recovery(trading_day,reason,created_at) VALUES(?,?,?)",
        ("2026-10-05", "MISSING_SNAPSHOT_BACKFILLED", STAMP),
    )
    db.execute("INSERT INTO high_water_mark(account_key,value,updated_at) VALUES('', '-1.25', ?)", (STAMP,))
    _readonly(db)
    result = _row_result(daily_nav_snapshot.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert result["result"] == "UNVERIFIED"
    assert result["facts"]["row_validation_result"] == "PASS"
    assert result["facts"]["anchor_codes"] == [
        "PROFILE_BACKUP_NAV_ACCOUNT_REFERENCE_UNVERIFIED", "PROFILE_BACKUP_NAV_SOURCE_ANCHOR_UNVERIFIED",
    ]
    db.close()

    orphan = _db("NavCurrent")
    orphan.execute(
        "INSERT INTO nav_snapshot_recovery(trading_day,reason,created_at) VALUES(?,?,?)",
        ("2026-10-05", "MISSING_SNAPSHOT_BACKFILLED", STAMP),
    )
    _readonly(orphan)
    failed = daily_nav_snapshot.verify_profile_backup_connection_v2(
        orphan, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed["result"] == "FAIL"
    assert failed["detail_code"] == "PROFILE_BACKUP_NAV_RECOVERY_INVALID"
    assert failed["facts"] == {}
    orphan.close()

    mismatched_time = _db("NavCurrent")
    mismatched_time.execute(
        "INSERT INTO daily_nav_snapshot(trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        ("2026-10-05", "", "", "", "INCOMPLETE", None, "RECOVERY_DERIVED", STAMP, None),
    )
    mismatched_time.execute(
        "INSERT INTO nav_snapshot_recovery(trading_day,reason,created_at) VALUES(?,?,?)",
        ("2026-10-05", "MISSING_SNAPSHOT_BACKFILLED", "2026-10-05T01:02:04+00:00"),
    )
    _readonly(mismatched_time)
    failed = daily_nav_snapshot.verify_profile_backup_connection_v2(
        mismatched_time, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed["result"] == "FAIL"
    assert failed["detail_code"] == "PROFILE_BACKUP_NAV_RECOVERY_INVALID"
    mismatched_time.close()


def _qualified_nav_row(db: sqlite3.Connection, tmp_path: Path, *, nav_delta: str = "0.00") -> None:
    day = "2026-10-05"
    lower = datetime.fromisoformat(day + "T15:01:00+08:00")
    reading = ClockReading(lower, lower, "CONTROLLED_TEST_CLOCK")
    ledger = PaperLedgerStore(tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'), policies={}, calendars={}, clock=lambda: reading)
    ledger.initialize("controlled-nav", "1000.00", origin="PAPER_DEFAULT")
    snapshot = ledger.snapshot()
    valuation = {
        "schema": "AQN-PAPER-VALUATION-MARKS/1", "account_id": snapshot["account_id"],
        "ledger_version": snapshot["version"], "target_date": day,
        "clock_origin": reading.origin, "provider_id": "CONTROLLED_TEST_RAW",
        "instrument_ids": [], "marks": [], "valuation_purpose": "CLOSING_NAV",
    }
    valuation["digest"] = hashlib.sha256(canonical(valuation).encode()).hexdigest()
    inputs = RiskOrderContext.capture(snapshot, reading, policy_version=1, valuation=valuation)
    facts = inputs.facts()
    nav = Decimal(facts["nav"]["nav"]) + Decimal(nav_delta)
    cash = Decimal(snapshot["cash"])
    observation = {
        "schema": "AQN-PAPER-RISK-OBSERVATION/1", "digest": inputs.digest, "inputs": inputs.body,
    }
    db.execute(
        "INSERT INTO daily_nav_snapshot(trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        (day, format(nav, ".2f"), format(cash, ".2f"), format(nav - cash, ".2f"), "INDICATIVE",
         valuation["digest"], "QUALIFIED_LEDGER_VALUATION", reading.upper.astimezone(timezone.utc).isoformat(),
         canonical(observation)),
    )


def test_nav_qualified_observation_is_recomputed_and_amount_tamper_fails(tmp_path):
    db = _db("NavCurrent")
    _qualified_nav_row(db, tmp_path)
    _readonly(db)
    result = _row_result(daily_nav_snapshot.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert result["result"] == "UNVERIFIED"
    assert result["facts"]["row_validation_result"] == "PASS"
    assert result["facts"]["row_counts"]["daily_nav_snapshot"] == 1
    assert result["facts"]["anchor_codes"] == ["PROFILE_BACKUP_NAV_ACCOUNT_REFERENCE_UNVERIFIED"]
    db.close()

    tampered = _db("NavCurrent")
    _qualified_nav_row(tampered, tmp_path / "tampered", nav_delta="0.01")
    _readonly(tampered)
    failed = daily_nav_snapshot.verify_profile_backup_connection_v2(
        tampered, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed == {
        "validator_id": "DailyNavSnapshotStore.readonly_rows/2", "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_NAV_OBSERVATION_INVALID", "facts": {},
    }
    tampered.close()


def test_nav_unavailable_and_forged_qualified_observation_fail():
    db = _db("NavCurrent")
    db.execute(
        "INSERT INTO daily_nav_snapshot(trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        ("2026-10-05", "1", "1", "0", "UNAVAILABLE", None, "PORTFOLIO_VIEW", STAMP, None),
    )
    _readonly(db)
    assert daily_nav_snapshot.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )["detail_code"] == "PROFILE_BACKUP_NAV_ROW_INVALID"
    db.close()

    forged = _db("NavCurrent")
    inputs = "{}"
    digest = __import__("hashlib").sha256(inputs.encode()).hexdigest()
    observation = json.dumps({"schema": "AQN-PAPER-RISK-OBSERVATION/1", "digest": digest, "inputs": inputs}, separators=(",", ":"))
    forged.execute(
        "INSERT INTO daily_nav_snapshot(trading_day,nav,cash,market_value,status,marks_digest,source,created_at,observation) "
        "VALUES(?,?,?,?,?,?,?,?,?)",
        ("2026-10-05", "1", "1", "0", "INDICATIVE", None,
         "QUALIFIED_LEDGER_VALUATION", STAMP, observation),
    )
    _readonly(forged)
    result = daily_nav_snapshot.verify_profile_backup_connection_v2(
        forged, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert result["result"] == "FAIL"
    assert result["detail_code"] == "PROFILE_BACKUP_NAV_OBSERVATION_INVALID"
    forged.close()


def _quota_db() -> sqlite3.Connection:
    fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))
    db = sqlite3.connect(":memory:")
    for statement in fixture["groups"]["QuotaCurrent"]:
        db.executescript(statement)
    return db


def test_quota_full_state_projection_zero_quantity_and_anchor_limits():
    db = _quota_db()
    db.execute(
        "INSERT INTO round_quota VALUES(?,?,?,?,?,?,?,?,?)",
        ("r1", "not-calendar-qualified", 1, 100, 50, 150, 3, "105", STAMP),
    )
    rows = (
        ("b1", "r1", "600000.SH", "BUY", 100, "100", "ACTIVE"),
        ("s1", "r1", "600000.SH", "SELL", 50, "0", "SETTLED"),
        ("b2", "r1", "600000.SH", "BUY", 10, "100", "RELEASED"),
        ("b0", "r1", "", "BUY", 0, "5", "UNKNOWN"),
    )
    for key, round_key, symbol, side, qty, amount, state in rows:
        db.execute(
            "INSERT INTO round_quota_reservation VALUES(?,?,?,?,?,?,?,?,?)",
            (key, round_key, symbol, side, qty, amount, state, STAMP, STAMP),
        )
    _readonly(db)
    result = _row_result(round_quota_ledger.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert result["result"] == "UNVERIFIED"
    assert result["facts"]["row_validation_result"] == "PASS"
    assert result["facts"]["row_counts"] == {
        "round_quota": 1, "round_quota_reservation": 4, "active_reservation_rows": 1,
        "settled_reservation_rows": 1, "unknown_reservation_rows": 1,
        "released_reservation_rows": 1, "zero_quantity_rows": 1, "blank_symbol_rows": 1,
    }
    assert result["facts"]["anchor_codes"] == [
        "PROFILE_BACKUP_QUOTA_DAY_ANCHOR_UNVERIFIED",
        "PROFILE_BACKUP_QUOTA_LEDGER_REFERENCE_UNVERIFIED",
        "PROFILE_BACKUP_QUOTA_SYMBOL_ANCHOR_UNVERIFIED",
    ]
    db.close()


def test_quota_projection_tamper_and_physical_absence_are_distinct():
    db = _quota_db()
    db.execute("INSERT INTO round_quota VALUES(?,?,?,?,?,?,?,?,?)",
               ("r1", "2026-10-05", 1, 1, 0, 1, 1, "1", STAMP))
    db.execute("INSERT INTO round_quota_reservation VALUES(?,?,?,?,?,?,?,?,?)",
               ("q1", "r1", "600000.SH", "BUY", 1, "1", "ACTIVE", STAMP, STAMP))
    db.execute("UPDATE round_quota SET orders_used=0 WHERE round_key='r1'")
    _readonly(db)
    failed = round_quota_ledger.verify_profile_backup_connection_v2(
        db, deadline_monotonic=__import__("time").monotonic() + 2.0,
    )
    assert failed == {
        "validator_id": "RoundQuotaLedger.readonly_projection/2", "result": "FAIL",
        "detail_code": "PROFILE_BACKUP_QUOTA_COUNTER_PROJECTION_INVALID", "facts": {},
    }
    db.close()

    absent = sqlite3.connect(":memory:")
    _readonly(absent)
    lazy = _row_result(round_quota_ledger.verify_profile_backup_connection_v2(
        absent, deadline_monotonic=__import__("time").monotonic() + 2.0,
    ))
    assert lazy["result"] == "UNVERIFIED"
    assert lazy["detail_code"] == "PROFILE_BACKUP_LAZY_STORE_UNPROVEN"
    assert lazy["facts"]["row_validation_result"] == "NOT_RUN"
    assert lazy["facts"]["anchor_result"] == "NOT_RUN"
    assert not any(lazy["facts"]["row_counts"].values())
    absent.close()
