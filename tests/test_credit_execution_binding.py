"""Replay and fail-closed tests for immutable credit execution bindings."""
from __future__ import annotations

import hashlib
import json
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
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


def _execution_policy(policy_id="CONTROLLED-CREDIT-EXECUTION@1"):
    return paper_default_policy_from_config(
        policy_id=policy_id,
        known_at="2026-09-22T10:00:00+08:00",
        instruments=("600000.SH",),
    )


def _bound_store(tmp_path, *, policy=None, days=("2026-09-23", "2026-09-24"), fault=None):
    _, path = _store(tmp_path)
    selected = policy or _execution_policy()
    return PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path),
        policies={selected.policy_id: selected},
        calendars={"CREDIT-CALENDAR": days},
        fault=fault,
    ), path, selected, days


def _rewrite_state_and_last_audit(path, change):
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        change(state)
        state_raw = canonical(state)
        db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
        seq, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(raw)
        event["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
        event_raw = canonical(event)
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
            event_raw, hashlib.sha256((previous + event_raw).encode()).hexdigest(), seq,
        ))


def _rewrite_binding_history(path, change):
    with sqlite3.connect(path) as db:
        state = json.loads(db.execute("SELECT body FROM state WHERE id=1").fetchone()[0])
        seq, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(raw)
        assert event["action"] == "CREDIT_EXECUTION_BIND"
        command = event["details"]["command"]
        request = json.loads(command["body"])
        receipt = json.loads(command["result"])
        change(state, request, receipt)
        payload = request["payload"]
        for field in (
            "policy_id", "policy_digest", "calendar_id", "calendar_digest",
            "credit_policy_digest",
        ):
            event["details"][field] = payload[field]
        state_raw = canonical(state)
        command["body"] = canonical(request)
        command["result"] = canonical(receipt)
        event["state_hash"] = hashlib.sha256(state_raw.encode()).hexdigest()
        event_raw = canonical(event)
        digest = hashlib.sha256((previous + event_raw).encode()).hexdigest()
        db.execute("UPDATE state SET body=? WHERE id=1", (state_raw,))
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (event_raw, digest, seq))
        db.execute("UPDATE commands SET body=?,result=? WHERE key=?", (
            command["body"], command["result"], command["key"],
        ))


def _rewrite_last_audit_event(path, change):
    with sqlite3.connect(path) as db:
        seq, raw, previous = db.execute(
            "SELECT seq,body,previous FROM audit ORDER BY seq DESC LIMIT 1"
        ).fetchone()
        event = json.loads(raw)
        change(event)
        event_raw = canonical(event)
        db.execute("UPDATE audit SET body=?,digest=? WHERE seq=?", (
            event_raw, hashlib.sha256((previous + event_raw).encode()).hexdigest(), seq,
        ))


def test_credit_execution_binding_is_single_immutable_and_replayable(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    before = store.snapshot()
    receipt = store.bind_credit_execution_policy(
        "bind-credit-execution", before["version"], policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    assert receipt["status"] == "BOUND"
    assert receipt["version"] == 1
    after = store.snapshot()
    assert after["new_enabled"] is False
    assert after["tail_enabled"] is True
    assert after["policy_bindings"] == {policy.policy_id: canonical(policy.manifest())}
    assert after["calendar_bindings"] == {"CREDIT-CALENDAR": list(days)}
    assert after["orders"] == {} and after["lots"] == [] and after["debts"] == []

    reopened = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path), policies={policy.policy_id: policy}, calendars={"CREDIT-CALENDAR": days}
    )
    assert reopened.snapshot() == after
    assert reopened.bind_credit_execution_policy(
        "bind-credit-execution", before["version"], policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    ) == receipt
    rows = _db_rows(path)
    assert reopened.bind_credit_execution_policy(
        "same-binding-noop", after["version"], policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    ) == receipt
    assert _db_rows(path) == rows


def test_credit_execution_binding_rejects_rebind_and_writer_configuration_change(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-once", 0, policy=policy, calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    before = _db_rows(path)

    other_policy = _execution_policy("CONTROLLED-OTHER-EXECUTION@1")
    other_writer = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path),
        policies={other_policy.policy_id: other_policy},
        calendars={"CREDIT-CALENDAR": days},
    )
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_ALREADY_BOUND"):
        other_writer.bind_credit_execution_policy(
            "rebind-policy", 1, policy=other_policy,
            calendar_id="CREDIT-CALENDAR", calendar_days=days,
        )
    changed_days = ("2026-09-23", "2026-09-25")
    changed_writer = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path), policies={policy.policy_id: policy},
        calendars={"CREDIT-CALENDAR": changed_days},
    )
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_ALREADY_BOUND"):
        changed_writer.bind_credit_execution_policy(
            "rebind-calendar", 1, policy=policy,
            calendar_id="CREDIT-CALENDAR", calendar_days=changed_days,
        )
    assert _db_rows(path) == before
    assert changed_writer.snapshot()["calendar_bindings"] == {
        "CREDIT-CALENDAR": list(days),
    }


def test_credit_execution_binding_rejects_unregistered_policy_before_write(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    equivalent_but_unregistered = _execution_policy(policy.policy_id)
    before = _db_rows(path)
    with pytest.raises(LedgerError, match="POLICY_NOT_REGISTERED"):
        store.bind_credit_execution_policy(
            "unregistered-policy", 0, policy=equivalent_but_unregistered,
            calendar_id="CREDIT-CALENDAR", calendar_days=days,
        )
    assert _db_rows(path) == before


def test_credit_execution_binding_failure_after_audit_write_rolls_back(tmp_path):
    class FailAfterCommand:
        armed = False

        def __call__(self, point):
            if self.armed and point == "after_command":
                raise RuntimeError("controlled crash before commit")

    fault = FailAfterCommand()
    store, path, policy, days = _bound_store(tmp_path, fault=fault)
    before = _db_rows(path)
    fault.armed = True
    with pytest.raises(RuntimeError, match="controlled crash"):
        store.bind_credit_execution_policy(
            "bind-crash", 0, policy=policy,
            calendar_id="CREDIT-CALENDAR", calendar_days=days,
        )
    assert _db_rows(path) == before
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["version"] == 0


def test_credit_execution_binding_lost_receipt_is_recovered_idempotently(tmp_path):
    class FailAfterCommit:
        armed = False

        def __call__(self, point):
            if self.armed and point == "after_commit":
                raise RuntimeError("controlled lost receipt")

    fault = FailAfterCommit()
    store, path, policy, days = _bound_store(tmp_path, fault=fault)
    fault.armed = True
    with pytest.raises(RuntimeError, match="lost receipt"):
        store.bind_credit_execution_policy(
            "bind-lost-receipt", 0, policy=policy,
            calendar_id="CREDIT-CALENDAR", calendar_days=days,
        )
    reopened = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path), policies={policy.policy_id: policy}, calendars={"CREDIT-CALENDAR": days}
    )
    state = reopened.snapshot()
    receipt = reopened.bind_credit_execution_policy(
        "bind-lost-receipt", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    assert receipt["version"] == 1
    assert state["version"] == 1
    assert reopened.snapshot() == state


def test_concurrent_credit_execution_binds_commit_at_most_one_version(tmp_path):
    policy = _execution_policy()
    store, path, policy, days = _bound_store(tmp_path, policy=policy)
    barrier = Barrier(2)

    def bind(key):
        barrier.wait(timeout=5)
        try:
            result = store.bind_credit_execution_policy(
                key, 0, policy=policy,
                calendar_id="CREDIT-CALENDAR", calendar_days=days,
            )
            return result["status"]
        except LedgerError as exc:
            return exc.code

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = sorted(pool.map(bind, ("parallel-bind-a", "parallel-bind-b")))
    assert results == ["BOUND", "VERSION_CONFLICT"]
    assert PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()["version"] == 1


def test_credit_execution_binding_and_later_control_replay_in_order(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-before-pause", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    paused = store.control("pause-after-bind", 1, "pause")
    assert paused["version"] == 2
    reopened = PaperLedgerStore(
        path, profile_lease=_lease_support.for_path(path), policies={}, calendars={"CREDIT-CALENDAR": days}
    )
    state = reopened.snapshot()
    assert state["version"] == 2
    assert state["new_enabled"] is False
    assert state["policy_bindings"] == {policy.policy_id: canonical(policy.manifest())}
    assert state["calendar_bindings"] == {"CREDIT-CALENDAR": list(days)}


def test_coherent_state_hash_rewrite_cannot_rebind_execution_calendar(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-for-tamper-test", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    _rewrite_state_and_last_audit(
        path,
        lambda state: state["calendar_bindings"].update({
            "CREDIT-CALENDAR": ["2026-09-23", "2026-09-25"],
        }),
    )
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_BIND_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


def test_replay_rejects_unknown_outer_command_fields_after_coherent_rewrite(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-outer-field-test", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    _rewrite_binding_history(
        path,
        lambda state, request, receipt: request.update({"unexpected_outer": True}),
    )
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_BIND_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


def test_replay_rejects_noncanonical_dates_after_coherent_rewrite(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-noncanonical-calendar", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    compact_days = ["20260923", "20260924"]
    compact_digest = hashlib.sha256(canonical(compact_days).encode()).hexdigest()

    def compact_calendar(state, request, receipt):
        state["calendar_bindings"]["CREDIT-CALENDAR"] = compact_days
        request["payload"]["calendar_days"] = compact_days
        request["payload"]["calendar_digest"] = compact_digest
        receipt["calendar_digest"] = compact_digest

    _rewrite_binding_history(path, compact_calendar)
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_BIND_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


@pytest.mark.parametrize("manifest_change", ["minimal", "unknown", "type_drift"])
def test_replay_rejects_incomplete_unknown_or_type_drifted_policy_manifest(
    tmp_path, manifest_change
):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        f"bind-manifest-{manifest_change}", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )

    def tamper(state, request, receipt):
        payload = request["payload"]
        manifest = json.loads(canonical(payload["policy_manifest"]))
        if manifest_change == "minimal":
            manifest = {"policy_id": payload["policy_id"], "origin": "PAPER_DEFAULT"}
        elif manifest_change == "unknown":
            manifest["unexpected"] = "unversioned"
        else:
            manifest["rules"][0]["buy_step"] = 100.0
        raw = canonical(manifest)
        digest = hashlib.sha256(raw.encode()).hexdigest()
        payload["policy_manifest"] = manifest
        payload["policy_digest"] = digest
        state["policy_bindings"][payload["policy_id"]] = raw
        receipt["policy_digest"] = digest

    _rewrite_binding_history(path, tamper)
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_EXECUTION_BIND_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


@pytest.mark.parametrize("version", [True, 1.0])
def test_replay_rejects_non_integer_credit_audit_versions(tmp_path, version):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        f"bind-event-version-{version}", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    _rewrite_last_audit_event(path, lambda event: event.update({"version": version}))
    forged_rows = _db_rows(path)
    with pytest.raises(LedgerError, match="CREDIT_CONTROL_REPLAY_INVALID"):
        PaperLedgerStore(path, profile_lease=_lease_support.for_path(path), policies={}, calendars={}).snapshot()
    assert _db_rows(path) == forged_rows


def test_binding_keeps_all_credit_order_methods_closed(tmp_path):
    store, path, policy, days = _bound_store(tmp_path)
    store.bind_credit_execution_policy(
        "bind-before-lock-check", 0, policy=policy,
        calendar_id="CREDIT-CALENDAR", calendar_days=days,
    )
    before = _db_rows(path)
    assert store.snapshot()["new_enabled"] is False
    with pytest.raises(LedgerError, match="CREDIT_TRADING_NOT_CONNECTED"):
        store.accept("credit-order-still-disabled", 1, _terms())
    assert _db_rows(path) == before
