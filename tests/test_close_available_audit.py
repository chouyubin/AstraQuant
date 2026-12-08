"""Independent CLOSE_AVAILABLE audit; exclusively pytest tmp_path profiles."""
from datetime import datetime
import json
import sqlite3
from threading import RLock
from types import SimpleNamespace

import pytest

from test_close_available import (
    CALENDAR, SYMBOL, TARGET, _close as _confirmed_close, _close_control_owners,
    _confirm_request, _lot, _preview_request, _refused_preview,
    _runtime_bundle,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_session import PaperSessionError, PaperSessionStore
from aq_next.paper_application import PaperApplication, _AutomaticPermitGate
from aq_next.persistence.ledger import INTRADAY_MARKET_EVENT_TIMING, PaperLedgerStore
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from aq_next.runtime_activity import RuntimeActivity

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
        _close_control_owners()
        _lease_support.clear()
def _register_as_issued(application):
    """把合成单元对象登记为 factory-issued（镜像工厂登记路径；断言强度不变）。"""
    import weakref as _weakref
    from aq_next.paper_application import _ISSUED_APPLICATIONS
    _ISSUED_APPLICATIONS[id(application)] = _weakref.ref(application)



def _close(runtime, key="audit-close"):
    confirmed = _confirmed_close(
        runtime, key, policy_id="paper@close/1", calendar_id="calendar@close/1",
    )
    assert confirmed["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
    assert confirmed["operation"] == "CLOSE_AVAILABLE"
    return confirmed["operation_receipt"]


def _reopen(bundle):
    profile, lease, clock, policy, snapshots, _ledger, _runtime = bundle
    store = PaperSessionStore.open(profile, profile_lease=lease, configuration_digest="0" * 64)
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'), policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR}, clock=clock,
    )
    return ApplicationRuntime(
        profile_dir=profile, snapshot_store=snapshots, budget_client=object(),
        ledger=ledger, coordinator=PaperCoordinator(ledger, profile / "paper-jobs.sqlite3", profile_lease=ledger.profile_lease, price_resolver=lambda *_: "9.05"),
        strategy_version="CLOSE-TEST@1", research_clock=lambda: datetime.fromisoformat(clock.value),
        session_store=store,
    )


def _fill(bundle, order_id):
    _profile, _lease, clock, policy, _snapshots, ledger, runtime = bundle
    order = ledger.snapshot()["orders"][order_id]
    clock.value = f"{TARGET}T10:01:00+08:00"
    evidence = {
        "origin": "OBSERVED_FREE", "execution_mode": "PAPER_SIMULATION",
        "instrument_id": SYMBOL, "target_date": TARGET,
        "price_basis": "RAW", "policy_id": policy.policy_id,
        "available_at": f"{TARGET}T10:00:30+08:00", "kind": "EVENT", "price": "9.05",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE", "fee_resolution": "DETERMINED",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE", "simulation_quantity": order["terms"]["quantity"],
        "source_volume": order["terms"]["quantity"],
        "source_provider": "ISOLATED_TEST_ONLY", "source_quote_hash": "a" * 64,
        "source_quote_time": f"{TARGET}T10:00:15+08:00",
        "occurred_at": f"{TARGET}T10:00:15+08:00", "event_reference": "audit-fill:" + order_id,
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "execution_policy_digest": order["execution_policy_digest"],
    }
    assert runtime.confirm("audit-fill:" + order_id, order_id, evidence)["state"] == "FILLED"


@pytest.mark.parametrize("filled", [False, True])
def test_cross_day_replay_keeps_committed_receipts(tmp_path, filled):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, clock, _, _, ledger, runtime = bundle
    try:
        first = _close(runtime)
        order_id = first["items"][0]["receipts"][0]["order_id"]
        if filled:
            _fill(bundle, order_id)
        clock.value = "2026-09-23T10:00:00+08:00"
        replay = _close(_reopen(bundle))
        assert len(ledger.snapshot()["orders"]) == 1
        assert replay["items"][0]["accepted_receipt_quantity"] == 100, replay
        assert replay["items"][0]["filled_quantity"] == (100 if filled else 0)
        assert replay["items"][0]["receipts"][0]["order_id"] == order_id
    finally:
        lease.close()


def test_restart_recovers_child_committed_before_session_receipt(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 200)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        original = runtime._session_store.record_control
        def fail_record(**kwargs):
            if kwargs["action"] == "MANUAL_ORDER":
                raise OSError("audit: power loss before session receipt")
            return original(**kwargs)
        monkeypatch.setattr(runtime._session_store, "record_control", fail_record)
        first = _close(runtime)
        assert first["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        assert len(ledger.snapshot()["orders"]) == 1
        recovered = _reopen(bundle)
        result = _close(recovered)
        assert result["items"][0]["accepted_receipt_quantity"] == 200
        assert len(ledger.snapshot()["orders"]) == 2
    finally:
        lease.close()


def test_filled_same_day_replay_does_not_call_successful_fill_a_lot_conflict(tmp_path):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        first = _close(runtime)
        _fill(bundle, first["items"][0]["receipts"][0]["order_id"])
        replay = _close(_reopen(bundle))
        assert replay["items"][0]["filled_quantity"] == 100
        assert replay["items"][0]["residual_reasons"] == [], replay
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


@pytest.mark.parametrize("action", ["pause", "stop"])
def test_user_disable_stays_disabled_across_restart(tmp_path, action):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        getattr(runtime, action)("audit-disable")
        disabled = _reopen(bundle)
        shown = _refused_preview(disabled, "audit-close")
        assert shown["error_code"] == "CLOSE_AVAILABLE_PAUSED", shown
        assert shown["reason"] == "CLOSE_AVAILABLE_PAUSED", shown
        assert shown["confirmable"] is False
        assert ledger.snapshot()["new_enabled"] is False
        assert ledger.snapshot()["orders"] == {}
    finally:
        lease.close()


def test_same_day_idempotency_ignores_quote_failure_after_acceptance(tmp_path):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        first = _close(runtime)
        runtime._coordinator._coordinator._price_resolver = lambda *_: (_ for _ in ()).throw(RuntimeError("offline"))
        replay = _close(runtime)
        assert replay["items"][0]["receipts"] == first["items"][0]["receipts"]
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_retry_finishes_original_remainder_after_first_child_filled(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 200)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        original = runtime.submit_manual_order
        calls = 0
        def fail_second(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise ApplicationRuntimeError("AUDIT_SECOND_CHILD_FAILED", "isolated fixture")
            return original(**kwargs)
        monkeypatch.setattr(runtime, "submit_manual_order", fail_second)
        first = _close(runtime)
        assert first["items"][0]["accepted_receipt_quantity"] == 100
        _fill(bundle, first["items"][0]["receipts"][0]["order_id"])
        monkeypatch.setattr(runtime, "submit_manual_order", original)
        replay = _close(_reopen(bundle))
        assert replay["items"][0]["accepted_receipt_quantity"] == 200, replay
        assert replay["items"][0]["filled_quantity"] == 100
        assert replay["items"][0]["pending_fill_quantity"] == 100
        assert len(ledger.snapshot()["orders"]) == 2
        # A further reload/retry must remain idempotent even though the first
        # child's legitimate CONFIRM separates the two ACCEPT versions.
        final_replay = _close(_reopen(bundle))
        assert final_replay["items"][0]["receipts"] == replay["items"][0]["receipts"]
    finally:
        lease.close()


def test_session_anchor_write_failure_is_repairable_by_same_batch(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        store = runtime._session_store
        original = store._update_jobs_anchor
        calls = 0
        def fail_second(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("audit: transient anchor write failure")
            return original(*args)
        monkeypatch.setattr(store, "_update_jobs_anchor", fail_second)
        first = _close(runtime)
        assert first["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        assert len(ledger.snapshot()["orders"]) == 1
        replay = _close(runtime)
        assert replay["items"][0]["accepted_receipt_quantity"] == 100, replay
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_plan_failure_submits_nothing(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        def fail_plan(**kwargs):
            raise OSError("audit: no durable plan")
        monkeypatch.setattr(runtime._session_store, "record_close_available_plan", fail_plan)
        with pytest.raises(OSError, match="audit: no durable plan"):
            _close(runtime)
        assert ledger.snapshot()["orders"] == {}
    finally:
        lease.close()


@pytest.mark.parametrize("price", [None, "NaN", "Infinity", "-1", "0", "999999"])
def test_invalid_quote_never_creates_order(tmp_path, price):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-lot", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        runtime._coordinator._coordinator._price_resolver = lambda *_: price
        shown = _refused_preview(runtime, "audit-close")
        assert shown["reason"] == "CLOSE_AVAILABLE_NO_SELLABLE_CHILDREN", shown
        assert shown["impact"]["planned_quantity"] == 0, shown
        assert all(item["planned_quantity"] == 0 for item in shown["impact"]["items"]), shown
        assert ledger.snapshot()["orders"] == {}
    finally:
        lease.close()


def test_new_buy_does_not_expand_persisted_batch(tmp_path):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        original = _close(runtime)
        bought = runtime.submit_manual_order(
            command_key="audit-later-buy", instrument_id=SYMBOL, side="BUY", quantity=100,
            limit_price="9.05", policy_id="paper@close/1", calendar_id="calendar@close/1",
        )
        _fill(bundle, bought["order_id"])
        replay = _close(_reopen(bundle))
        assert replay["items"][0]["accepted_receipt_quantity"] == 100
        assert replay["items"][0]["receipts"] == original["items"][0]["receipts"]
        assert replay["items"][0]["current_position_quantity"] == 200
        assert len(ledger.snapshot()["orders"]) == 2
    finally:
        lease.close()


def test_persisted_plan_quantity_tampering_fails_closed(tmp_path):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        _close(runtime)
        with sqlite3.connect(runtime._session_store.path) as db:
            key = "close-available-plan:audit-close"
            body = json.loads(db.execute("SELECT body FROM handles WHERE key=?", (key,)).fetchone()[0])
            body["plan"]["items"][0]["children"][0]["quantity"] = 10000
            db.execute("UPDATE handles SET body=? WHERE key=?", (json.dumps(body), key))
        with pytest.raises(PaperSessionError):
            _close(runtime)
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_cross_day_partial_replay_preserves_receipt_without_submitting_remainder(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 200)])
    _, lease, clock, _, _, ledger, runtime = bundle
    try:
        original = runtime.submit_manual_order
        calls = 0
        def fail_second(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise ApplicationRuntimeError("AUDIT_SECOND_CHILD_FAILED", "isolated fixture")
            return original(**kwargs)
        monkeypatch.setattr(runtime, "submit_manual_order", fail_second)
        first = _close(runtime)
        assert first["items"][0]["accepted_receipt_quantity"] == 100
        clock.value = "2026-09-23T10:00:00+08:00"
        recovered = _reopen(bundle)
        replay = _close(recovered)
        assert len(ledger.snapshot()["orders"]) == 1
        assert replay["items"][0]["accepted_receipt_quantity"] == 100, replay
        assert replay["items"][0]["residual_quantity"] == 100
        assert "STALE_PLAN" in replay["items"][0]["residual_reasons"]
    finally:
        lease.close()


def test_missing_child_handle_before_later_anchored_batch_still_recovers(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 200)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        original = runtime._session_store.record_control
        calls = 0
        def fail_first(**kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError("audit: lost first child receipt")
            return original(**kwargs)
        monkeypatch.setattr(runtime._session_store, "record_control", fail_first)
        first = _close(runtime, "audit-unknown-first")
        assert first["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        second = _close(runtime, "audit-next-intent")
        assert second["items"][0]["accepted_receipt_quantity"] == 100
        assert len(ledger.snapshot()["orders"]) == 2
        recovered = _reopen(bundle)
        assert len(recovered.read_ledger()["orders"]) == 2
    finally:
        lease.close()


def test_session_anchor_write_failure_survives_restart(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        original = runtime._session_store._update_jobs_anchor
        calls = 0
        def fail_second(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("audit: power loss after session before jobs anchor")
            return original(*args)
        monkeypatch.setattr(runtime._session_store, "_update_jobs_anchor", fail_second)
        first = _close(runtime)
        assert first["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        recovered = _reopen(bundle)
        assert _close(recovered)["items"][0]["accepted_receipt_quantity"] == 100
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_cross_day_unknown_child_result_still_reports_committed_receipt(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, clock, _, _, ledger, runtime = bundle
    try:
        original = runtime._session_store.record_control
        def fail_record(**kwargs):
            raise OSError("audit: missing child receipt")
        monkeypatch.setattr(runtime._session_store, "record_control", fail_record)
        first = _close(runtime)
        assert first["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        monkeypatch.setattr(runtime._session_store, "record_control", original)
        clock.value = "2026-09-23T10:00:00+08:00"
        replay = _close(runtime)
        assert replay["items"][0]["accepted_receipt_quantity"] == 100, replay
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()


def test_recovery_does_not_anchor_unexplained_mutation_before_exact_child(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, _, _, _, ledger, runtime = bundle
    try:
        def prevent_submission(**kwargs):
            raise ApplicationRuntimeError("AUDIT_BEFORE_CHILD", "isolated fixture")
        monkeypatch.setattr(runtime, "submit_manual_order", prevent_submission)
        _close(runtime)
        plan = runtime._session_store.load_close_available_plan("audit-close")
        child = plan["items"][0]["children"][0]
        # A valid ledger chain alone does not explain advancement from the
        # independently persisted session anchor. Do not bless this gap merely
        # because its final event happens to be an exact planned child.
        ledger.control("audit-unanchored-control", ledger.snapshot()["version"], "resume")
        runtime._coordinator._coordinator.submit_manual_order(
            command_key=child["command_key"], instrument_id=SYMBOL, side="SELL",
            quantity=child["quantity"], limit_price=child["limit_price"],
            target_date=plan["target_date"], policy_id=plan["policy_id"], calendar_id=plan["calendar_id"],
        )
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED"):
            _reopen(bundle)
    finally:
        lease.close()


def test_application_retry_reaches_exact_repair_before_readiness_status(tmp_path, monkeypatch):
    bundle = _runtime_bundle(tmp_path, lots=[_lot("audit-original", 100)])
    _, lease, _, policy, _, ledger, runtime = bundle
    app = object.__new__(PaperApplication)
    _register_as_issued(app)
    app._intervention_gate = _AutomaticPermitGate()
    app._lock, app._closed, app._runtime = RLock(), False, runtime
    # A bare __new__ fixture still has to carry the exact issued Lease and
    # profile root the Runtime's own PaperSessionStore holds: write admission
    # resolves through session.operation_guard() and rejects anything else.
    app._profile_dir = runtime._profile_dir
    app._profile_lease = runtime._session_store._profile_lease
    app._activity = RuntimeActivity()
    app._spec = SimpleNamespace(policy=policy, calendar_id="calendar@close/1")
    # Real status begins with runtime.status before resource/readiness checks;
    # isolate that actual trust gate without model or provider dependencies.
    def status():
        runtime.status()
        return {"status": "READY", "reasons": []}
    app.status = status
    try:
        shown = app.preview_manual_order(
            request=_preview_request(runtime, "audit-close"),
        )
        assert shown["confirmable"] is True, shown
        confirm_request = _confirm_request(shown, "audit-close")
        original = runtime._session_store._update_jobs_anchor
        calls = 0
        def fail_second(*args):
            nonlocal calls
            calls += 1
            if calls == 2:
                raise OSError("audit: transient cross-db anchor failure")
            return original(*args)
        monkeypatch.setattr(runtime._session_store, "_update_jobs_anchor", fail_second)
        first = app.confirm_manual_order_preview(request=confirm_request)
        assert first["operation_receipt"]["items"][0]["residual_reasons"] == ["CLOSE_AVAILABLE_RESULT_UNKNOWN"]
        replay = app.confirm_manual_order_preview(request=confirm_request)
        assert replay["operation_receipt"]["items"][0]["accepted_receipt_quantity"] == 100
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        lease.close()
