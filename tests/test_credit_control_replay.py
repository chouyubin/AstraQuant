"""Adversarial replay tests for reducing-only PAPER_CREDIT controls."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
import hashlib
import json
import sqlite3

import pytest

from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from test_credit_ledger_short import _db_rows, _store, _terms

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


def _rewrite_current(path, change):
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        change(state)
        raw = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (raw,))
        seq, body, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(body)
        event["state_hash"] = hashlib.sha256(raw.encode()).hexdigest()
        event_raw = canonical(event)
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
            event_raw, hashlib.sha256((previous + event_raw).encode()).hexdigest(), seq,
        ))


def _rewrite_audit_chain(path, change):
    with sqlite3.connect(path) as db:
        rows = db.execute("SELECT seq,body FROM audit ORDER BY seq").fetchall()
        events = [(seq, json.loads(body)) for seq, body in rows]
        change(db, events)
        previous = "0" * 64
        for seq, event in events:
            raw = canonical(event)
            digest = hashlib.sha256((previous + raw).encode()).hexdigest()
            db.execute("UPDATE audit SET body=?,previous=?,digest=? WHERE seq=?",
                       (raw, previous, digest, seq))
            previous = digest


def test_existing_state1_genesis_reopens_without_migration(tmp_path):
    store, path = _store(tmp_path)
    before = _db_rows(path)
    state = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert state["state_schema"] == "AQN-PAPER-CREDIT-STATE/1"
    assert state["version"] == 0
    assert state["new_enabled"] is False
    assert state["tail_enabled"] is True
    assert _db_rows(path) == before


def test_pause_stop_and_revoke_tail_replay_exact_history(tmp_path):
    store, path = _store(tmp_path)
    pause = store.control("pause", 0, "pause")
    stop = store.control("stop", 1, "stop")
    revoke = store.control("revoke", 2, "revoke_tail")
    assert pause == {"action": "pause", "new_enabled": False,
                     "tail_enabled": True, "version": 1}
    assert stop["version"] == 2
    assert revoke == {"action": "revoke_tail", "new_enabled": False,
                      "tail_enabled": False, "version": 3}
    reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert reopened["version"] == 3
    assert reopened["new_enabled"] is False
    assert reopened["tail_enabled"] is False
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM audit").fetchone()[0] == 4
        assert db.execute("SELECT count(*) FROM commands").fetchone()[0] == 4
        assert [json.loads(row[0])["action"] for row in db.execute(
            "SELECT body FROM audit ORDER BY seq"
        )] == ["INITIALIZE_CREDIT", "CREDIT_CONTROL", "CREDIT_CONTROL", "CREDIT_CONTROL"]


def test_control_idempotency_conflict_and_concurrent_version_are_fail_closed(tmp_path):
    store, path = _store(tmp_path)
    receipt = store.control("same", 0, "pause")
    assert store.control("same", 0, "pause") == receipt
    with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
        store.control("same", 0, "stop")
    before = _db_rows(path)
    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(store.control, key, 1, "stop") for key in ("a", "b")]
    outcomes = []
    for future in futures:
        try:
            outcomes.append(future.result()["version"])
        except LedgerError as exc:
            outcomes.append(exc.code)
    assert sorted(outcomes, key=str) == [2, "VERSION_CONFLICT"]
    assert _db_rows(path) != before
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["version"] == 2


@pytest.mark.parametrize("action", ["resume", "restore_tail", "unknown", "", None, []])
def test_escalating_or_unknown_credit_controls_never_write(tmp_path, action):
    store, path = _store(tmp_path)
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        store.control("denied", 0, action)
    assert _db_rows(path) == before


def test_order_paths_remain_locked_after_reducing_controls(tmp_path):
    store, path = _store(tmp_path)
    store.control("pause", 0, "pause")
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        store.accept("accept", 1, _terms())
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        store.confirm("confirm", 1, "forged", {"kind": "NO_EVENT"})
    assert _db_rows(path) == before


def test_lost_control_receipt_replays_without_duplicate_event(tmp_path):
    store, path = _store(tmp_path)

    def lost_receipt(stage):
        if stage == "after_commit":
            raise RuntimeError("controlled lost receipt")

    crashing = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}, fault=lost_receipt)
    with pytest.raises(RuntimeError, match="lost receipt"):
        crashing.control("pause-lost", 0, "pause")
    reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    assert reopened.control("pause-lost", 0, "pause")["version"] == 1
    with sqlite3.connect(path) as db:
        assert db.execute("SELECT count(*) FROM audit").fetchone()[0] == 2
        assert db.execute("SELECT count(*) FROM commands").fetchone()[0] == 2


@pytest.mark.parametrize("change", [
    lambda state: state.update({"new_enabled": True}),
    lambda state: state.update({"tail_enabled": True}),
    lambda state: state.update({"cash": "100001.00", "realized_pnl": "1.00"}),
    lambda state: state["orders"].update({"forged": {"state": "FILLED"}}),
    lambda state: state.update({"pending_commit": {"key": "forged", "before_state": {}}}),
])
def test_current_projection_tampering_is_rejected_without_recovery_write(tmp_path, change):
    store, path = _store(tmp_path)
    store.control("revoke", 0, "revoke_tail")
    _rewrite_current(path, change)
    before = _db_rows(path)
    reopened = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    with pytest.raises(LedgerError):
        reopened.snapshot()
    with pytest.raises(LedgerError):
        reopened.recover_pending_durability()
    assert _db_rows(path) == before


def test_forged_control_receipt_is_rejected_by_replay(tmp_path):
    store, path = _store(tmp_path)
    store.control("pause", 0, "pause")

    def forge(db, events):
        event = events[-1][1]
        result = json.loads(event["details"]["command"]["result"])
        result["new_enabled"] = True
        forged = canonical(result)
        event["details"]["command"]["result"] = forged
        db.execute("UPDATE commands SET result=? WHERE key='pause'", (forged,))

    _rewrite_audit_chain(path, forge)
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_CONTROL_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == before


@pytest.mark.parametrize("action", [[], {}])
def test_non_string_control_action_is_rejected_as_ledger_error(tmp_path, action):
    store, path = _store(tmp_path)
    store.control("pause", 0, "pause")
    _rewrite_audit_chain(path, lambda db, events: events[-1][1]["details"].update(
        {"action": action}
    ))
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_CONTROL_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == before


@pytest.mark.parametrize("tamper", ["unknown_action", "extra_command", "policy_swap"])
def test_unknown_event_extra_command_and_cross_policy_are_rejected(tmp_path, tamper):
    store, path = _store(tmp_path)
    store.control("pause", 0, "pause")
    if tamper == "unknown_action":
        _rewrite_audit_chain(path, lambda db, events: events[-1][1].update(
            {"action": "CREDIT_UNKNOWN"}
        ))
    elif tamper == "extra_command":
        with sqlite3.connect(path) as db:
            db.execute("INSERT INTO commands VALUES(?,?,?)", ("extra", "{}", "{}"))
    else:
        _rewrite_current(path, lambda state: state["policy_binding"].update(
            {"policy_digest": "0" * 64}
        ))
    before = _db_rows(path)
    with pytest.raises(LedgerError):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == before


def test_cash_control_receipt_and_state_format_are_unchanged(tmp_path):
    path = tmp_path / "cash.sqlite3"
    cash = PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={})
    cash.initialize("cash", "1000.00", origin="SYNTHETIC")
    receipt = cash.control("pause", 0, "pause")
    assert receipt == {"action": "pause", "new_enabled": False,
                       "tail_enabled": True, "version": 1}
    assert set(cash.snapshot()) >= {"cash", "orders", "lots", "policy_bindings"}
