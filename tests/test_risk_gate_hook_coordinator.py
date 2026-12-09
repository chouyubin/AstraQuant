"""T07a: every durable coordinator command passes the optional risk gate.

Each entry point (AUTO research intent, MANUAL order, REPLACE, CANCEL) must
call the gate exactly once after its plan has taken shape and before the
durable ledger write, raise the gate's code as a LedgerError on refusal
without creating any ledger command, and pass the command through untouched
when allowed.  risk_gate=None keeps the legacy behaviour; the broad
regression net for that case already lives in test_coordinator.py.
"""

from __future__ import annotations

from copy import deepcopy
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.execution.round_quota_ledger import RoundQuotaAdmission
from aq_next.paper_application import _PolicyBoundGate
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_close_available import CALENDAR, SYMBOL, TARGET, _Clock, _policy
from test_coordinator import intent, submit
from test_finite_policy_integration import setup
from test_transaction_ledger import make, terms


@pytest.fixture
def profile_lease(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        yield lease


class ScriptedGate:
    """Fake gate: records every evaluate() call, replays a fixed decision."""

    def __init__(self, decision=None):
        self.calls = []
        self.decision = {"allowed": True} if decision is None else decision

    def evaluate(self, order_request, *args, **kwargs):
        self.calls.append(order_request)
        return dict(self.decision)


def gated(store, tmp_path, decision=None):
    gate = ScriptedGate(decision)
    return PaperCoordinator(
        store, tmp_path / "jobs.sqlite", profile_lease=store.profile_lease,
        risk_gate=gate,
    ), gate


def manual_env(tmp_path, *, profile_lease):
    """PAPER_DEFAULT ledger + default policy, mirroring test_close_available."""
    policy = _policy()
    ledger = PaperLedgerStore(
        tmp_path / "manual.sqlite3", policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR}, profile_lease=profile_lease, clock=_Clock(),
    )
    ledger.initialize("manual-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("manual-resume", ledger.snapshot()["version"], "resume")
    return ledger, policy


def manual_order(c, policy, key):
    return c.submit_manual_order(
        command_key=key, instrument_id=SYMBOL, side="BUY", quantity=100,
        limit_price="9.05", target_date=TARGET, policy_id=policy.policy_id,
        calendar_id="calendar@close/1",
    )


def manual_symbol_order(c, policy, key, instrument_id):
    return c.submit_manual_order(
        command_key=key, instrument_id=instrument_id, side="BUY", quantity=100,
        limit_price="9.05", target_date=TARGET, policy_id=policy.policy_id,
        calendar_id="calendar@close/1",
    )


class _TradingCalendar:
    def is_trading_day(self, day):
        return day in CALENDAR


def _holdings_env(tmp_path, *, profile_lease, limit=1, gate_type=_PolicyBoundGate):
    symbols = (SYMBOL, "CN.SH.600001", "CN.SH.600002")
    policy = paper_default_policy_from_config(
        policy_id="paper@holdings/1", known_at="2026-09-21T00:00:00+08:00",
        instruments=symbols, max_position_lots=10,
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR}, profile_lease=profile_lease, clock=_Clock(),
    )
    ledger.initialize("holdings-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("holdings-resume", ledger.snapshot()["version"], "resume")

    risk_path = tmp_path / "paper-risk.sqlite3"
    policy_store = RiskPolicyStore(risk_path, profile_lease=profile_lease)
    patch = {"rules": {"max_holdings": {"enabled": True, "limit": limit}}}
    preview = policy_store.preview_next_round("holdings-account", 1, patch)
    approval = policy_store.confirm_next_round(
        "holdings-account", 1, patch, approval_id="approval-holdings",
        candidate_digest=preview["candidate_digest"], confirmation="USER_INTENT",
    )
    assert approval["status"] == "PENDING"
    assert "max_holdings" not in policy_store.read("holdings-account")["policy"]["rules"]
    applied = policy_store.apply_pending_for_round(
        "holdings-account", "holdings-round-2",
        confirmation_cutoff_at="2030-01-01T00:00:00+00:00",
    )
    assert applied["status"] == "APPLIED"

    locks = RiskLockStore(
        risk_path, profile_lease=profile_lease,
        clock=lambda: "2026-09-22T10:00:00+08:00",
    )
    bound_gate = gate_type(
        PaperRiskGate(calendar=_TradingCalendar()), policy_store, "holdings-account",
        ledger=ledger, round_resolver=lambda _reading: "holdings-round-2", locks=locks,
    )
    ledger.require_risk_admission = True
    ledger.require_current_risk_policy = True
    ledger.risk_admission_validator = bound_gate.validate_admission
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=profile_lease, risk_gate=bound_gate,
    )
    coordinator.risk_gate_required = True
    return ledger, policy, policy_store, locks, bound_gate, coordinator


def test_auto_intent_is_gated_once_before_accept(tmp_path, profile_lease):
    ledger, _, _ = setup(tmp_path, profile_lease=profile_lease)
    before = ledger.snapshot()["version"]
    c, gate = gated(ledger, tmp_path)
    submit(c, intent())
    assert len(gate.calls) == 1
    request = gate.calls[0]
    assert {"instrument_id", "side", "quantity", "limit_price",
            "round_key", "source"} <= set(request)
    assert request["source"] == "AUTO"
    assert request["instrument_id"] == "SYN-A"
    assert request["side"] == "BUY"
    assert request["quantity"] == 100
    assert request["round_key"] == intent().task_id
    assert len(ledger.snapshot()["orders"]) == 1
    assert ledger.snapshot()["version"] > before


def test_auto_intent_rejection_creates_no_ledger_command(tmp_path, profile_lease):
    ledger, _, _ = setup(tmp_path, profile_lease=profile_lease)
    before = ledger.snapshot()
    c, gate = gated(ledger, tmp_path, {"allowed": False, "code": "TEST_DENY"})
    with pytest.raises(LedgerError, match="TEST_DENY"):
        submit(c, intent())
    assert [r["source"] for r in gate.calls] == ["AUTO"]
    after = ledger.snapshot()
    assert after["orders"] == before["orders"] == {}
    assert after["version"] == before["version"]


def test_manual_order_is_gated_once_before_accept(tmp_path, profile_lease):
    ledger, policy = manual_env(tmp_path, profile_lease=profile_lease)
    c, gate = gated(ledger, tmp_path)
    accepted = manual_order(c, policy, "manual-1")
    assert [r["source"] for r in gate.calls] == ["MANUAL"]
    assert gate.calls[0]["instrument_id"] == SYMBOL
    assert gate.calls[0]["side"] == "BUY"
    assert gate.calls[0]["quantity"] == 100
    assert ledger.snapshot()["orders"][accepted["order_id"]]["terms"]["quantity"] == 100


def test_manual_order_rejection_creates_no_ledger_command(tmp_path, profile_lease):
    ledger, policy = manual_env(tmp_path, profile_lease=profile_lease)
    before = ledger.snapshot()
    c, gate = gated(ledger, tmp_path, {"allowed": False, "code": "TEST_DENY"})
    with pytest.raises(LedgerError, match="TEST_DENY"):
        manual_order(c, policy, "manual-1")
    assert [r["source"] for r in gate.calls] == ["MANUAL"]
    after = ledger.snapshot()
    assert after["orders"] == before["orders"] == {}
    assert after["version"] == before["version"]


def test_cancel_is_gated_once_with_stored_order_fields(tmp_path, profile_lease):
    store, _ = make(tmp_path, profile_lease=profile_lease)
    accepted = store.accept("buy", 1, terms())
    c, gate = gated(store, tmp_path)
    c.cancel_order("cancel-allow", accepted["order_id"])
    assert [r["source"] for r in gate.calls] == ["CANCEL"]
    request = gate.calls[0]
    assert request["instrument_id"] == "CN.SH.TEST"
    assert request["side"] == "BUY"
    assert request["quantity"] == 100
    assert store.snapshot()["orders"][accepted["order_id"]]["state"] == "CANCELLED"


def test_cancel_rejection_creates_no_ledger_command(tmp_path, profile_lease):
    store, _ = make(tmp_path, profile_lease=profile_lease)
    accepted = store.accept("buy", 1, terms())
    before_order = store.snapshot()["orders"][accepted["order_id"]]
    c, gate = gated(store, tmp_path, {"allowed": False, "code": "TEST_DENY"})
    with pytest.raises(LedgerError, match="TEST_DENY"):
        c.cancel_order("cancel-deny", accepted["order_id"])
    assert [r["source"] for r in gate.calls] == ["CANCEL"]
    after = store.snapshot()
    assert after["orders"][accepted["order_id"]] == before_order
    assert before_order["reserved_cash"] != "0.00"  # reservation untouched


def test_replace_is_gated_once_with_replacement_terms(tmp_path, profile_lease):
    store, _ = make(tmp_path, profile_lease=profile_lease)
    accepted = store.accept("buy", 1, terms())
    c, gate = gated(store, tmp_path)
    c.replace_order("replace-allow", accepted["order_id"], terms(quantity=50))
    assert [r["source"] for r in gate.calls] == ["REPLACE"]
    request = gate.calls[0]
    assert request["instrument_id"] == "CN.SH.TEST"
    assert request["side"] == "BUY"
    assert request["quantity"] == 50
    assert request["limit_price"] == "10.20"
    quantities = sorted(o["terms"]["quantity"] for o in store.snapshot()["orders"].values())
    assert quantities == [50, 100]  # replacement is a new order


def test_replace_rejection_creates_no_ledger_command(tmp_path, profile_lease):
    store, _ = make(tmp_path, profile_lease=profile_lease)
    accepted = store.accept("buy", 1, terms())
    before = store.snapshot()
    c, gate = gated(store, tmp_path, {"allowed": False, "code": "TEST_DENY"})
    with pytest.raises(LedgerError, match="TEST_DENY"):
        c.replace_order("replace-deny", accepted["order_id"], terms(quantity=50))
    assert [r["source"] for r in gate.calls] == ["REPLACE"]
    after = store.snapshot()
    assert after["orders"] == before["orders"]
    assert after["version"] == before["version"]


def test_risk_gate_none_keeps_legacy_behaviour(tmp_path, profile_lease):
    ledger, _, _ = setup(tmp_path, profile_lease=profile_lease)
    c = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite", profile_lease=ledger.profile_lease,
    )
    assert c.risk_gate is None
    order = submit(c, intent())
    assert ledger.snapshot()["orders"][order["order_id"]]["terms"]["quantity"] == 100
    assert submit(c, intent()) == order  # idempotent retry intact


def test_max_holdings_next_round_coordinator_gate_cold_read_and_cancel_release(tmp_path, profile_lease):
    ledger, policy, policy_store, locks, _bound_gate, coordinator = _holdings_env(
        tmp_path, profile_lease=profile_lease, limit=1,
    )
    assert policy_store.read("holdings-account")["risk_policy_version"] == 2
    first = manual_symbol_order(coordinator, policy, "holdings-a1", SYMBOL)
    baseline = ledger.snapshot()
    baseline_order = baseline["orders"][first["order_id"]]
    baseline_inputs = RiskOrderContext.capture(
        baseline, _Clock()(), request={
            "terms": baseline_order["terms"], "expected_version": baseline["version"],
            "round_key": "holdings-round-2",
        }, policy_version=2,
    )
    assert "holding_instrument_ids" not in baseline_inputs.facts()

    # A partial fill and its canceled remainder still occupy exactly one slot
    # because the positive lot survives after the order becomes terminal.
    partial = deepcopy(ledger.snapshot())
    partial["lots"] = [{
        "instrument_id": SYMBOL, "quantity": 40, "sellable_date": TARGET,
        "cost": "362.00", "order_id": "holdings-partial-lot",
    }]
    partial_order = partial["orders"][first["order_id"]]
    partial_order["state"] = "PARTIALLY_FILLED"
    partial_order["fill_progress"] = {
        "filled_quantity": 40, "remaining_quantity": 60, "cancelled_quantity": 0,
    }

    def captured_ids(snapshot):
        order = snapshot["orders"][first["order_id"]]
        inputs = RiskOrderContext.capture(
            snapshot, _Clock()(), request={
                "terms": order["terms"], "expected_version": snapshot["version"],
                "round_key": "holdings-round-2",
            }, policy_version=2, include_holdings=True,
        )
        return inputs.facts()["holding_instrument_ids"]

    assert captured_ids(partial) == [SYMBOL]  # lot + unfinished order deduplicate
    incomplete = deepcopy(partial)
    incomplete["orders"][first["order_id"]]["accepted_at"] = None
    with pytest.raises(ValueError, match="DATA_STALE"):
        captured_ids(incomplete)
    cancelled_remainder = deepcopy(partial)
    cancelled_order = cancelled_remainder["orders"][first["order_id"]]
    cancelled_order["state"] = "CANCELLED"
    cancelled_order["reserved_cash"] = "0.00"
    cancelled_order["fill_progress"].update(remaining_quantity=0, cancelled_quantity=60)
    assert captured_ids(cancelled_remainder) == [SYMBOL]
    fully_exited = deepcopy(cancelled_remainder)
    fully_exited["lots"] = []
    assert captured_ids(fully_exited) == []

    second = manual_symbol_order(coordinator, policy, "holdings-a2", SYMBOL)
    assert second["order_id"] != first["order_id"]  # same code add does not use another slot
    with pytest.raises(LedgerError, match="POSITION_LIMIT_EXCEEDED"):
        manual_symbol_order(coordinator, policy, "holdings-b-blocked", "CN.SH.600001")

    # A new set of owners reconstructs the policy and ledger from their durable
    # stores; the accepted A orders still occupy the sole slot after cold read.
    cold_policy_store = RiskPolicyStore(policy_store.path, profile_lease=profile_lease)
    cold_ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR}, profile_lease=profile_lease, clock=_Clock(),
    )
    cold_locks = RiskLockStore(
        tmp_path / "paper-risk.sqlite3", profile_lease=profile_lease,
        clock=lambda: "2026-09-22T10:00:00+08:00",
    )
    cold_gate = _PolicyBoundGate(
        PaperRiskGate(calendar=_TradingCalendar()), cold_policy_store, "holdings-account",
        ledger=cold_ledger, round_resolver=lambda _reading: "holdings-round-2", locks=cold_locks,
    )
    cold_ledger.require_risk_admission = True
    cold_ledger.require_current_risk_policy = True
    cold_ledger.risk_admission_validator = cold_gate.validate_admission
    cold_coordinator = PaperCoordinator(
        cold_ledger, tmp_path / "cold-jobs.sqlite3", profile_lease=profile_lease, risk_gate=cold_gate,
    )
    cold_coordinator.risk_gate_required = True
    assert cold_policy_store.read("holdings-account")["policy"]["rules"]["max_holdings"] == {
        "enabled": True, "limit": 1,
    }
    with pytest.raises(LedgerError, match="POSITION_LIMIT_EXCEEDED"):
        manual_symbol_order(cold_coordinator, policy, "holdings-b-cold-blocked", "CN.SH.600001")

    coordinator.cancel_order("holdings-cancel-a1", first["order_id"])
    coordinator.cancel_order("holdings-cancel-a2", second["order_id"])
    accepted_b = manual_symbol_order(coordinator, policy, "holdings-b-after-cancel", "CN.SH.600001")
    assert ledger.snapshot()["orders"][accepted_b["order_id"]]["state"] == "ACCEPTED"


def test_max_holdings_same_slot_concurrency_commits_at_most_one_new_symbol(tmp_path, profile_lease):
    barrier = Barrier(2)
    ledger, policy, _store, _locks, bound_gate, coordinator = _holdings_env(
        tmp_path, profile_lease=profile_lease, limit=1,
    )
    plans = [
        coordinator._manual_plan(
            instrument_id=symbol, side="BUY", quantity=100, limit_price="9.05",
            policy_id=policy.policy_id, calendar_id="calendar@close/1", target_date=TARGET,
        )
        for symbol in ("CN.SH.600001", "CN.SH.600002")
    ]
    assert plans[0]["expected_version"] == plans[1]["expected_version"] == ledger.snapshot()["version"]

    def submit(plan, command_key):
        terms = plan["terms"]
        context = {
            "terms": terms, "expected_version": plan["expected_version"],
            "exclude_order_id": None, "valuation": None, "phase_valuation": None,
            "conclusion_at": None,
        }
        try:
            decision = coordinator._enforce_risk_gate(
                "MANUAL", terms["instrument_id"], terms["side"], terms["quantity"],
                terms.get("limit_price"), round_key="holdings-round-2", context=context,
            )
            barrier.wait(timeout=10)
            admission = RoundQuotaAdmission.from_payload(decision["risk_admission"])
            bound_gate.bind_admission_inputs(admission, decision["risk_inputs"], "MANUAL")
            receipt = ledger.accept(
                "coordinator-gated-" + command_key, plan["expected_version"],
                OrderTerms(**terms), risk_admission=admission,
            )
            return ("ACCEPTED", receipt)
        except LedgerError as exc:
            return (exc.code, None)

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(submit, plans[0], "holdings-race-b"),
            pool.submit(submit, plans[1], "holdings-race-c"),
        ]
        outcomes = [future.result(timeout=20) for future in futures]
    assert sum(status == "ACCEPTED" for status, _ in outcomes) == 1
    snapshot = ledger.snapshot()
    assert len(snapshot["orders"]) == 1
    assert {order["terms"]["instrument_id"] for order in snapshot["orders"].values()} in (
        {"CN.SH.600001"}, {"CN.SH.600002"},
    )


@pytest.mark.parametrize("source_failure, code", [
    ("changed", "RISK_LOCK_ACTIVE"),
    ("unknown", "RISK_GATE_NOT_READY"),
    ("policy_unknown", "RISK_GATE_NOT_READY"),
])
def test_formal_commit_uses_current_lock_cut_without_blocking_cancel(
    tmp_path, profile_lease, monkeypatch, source_failure, code,
):
    ledger, policy, store, locks, gate, coordinator = _holdings_env(
        tmp_path, profile_lease=profile_lease,
    )
    pending = manual_order(coordinator, policy, "pending-before-risk-change")
    previous = ledger.snapshot()
    bind = gate.bind_admission_inputs

    def drift_after_bind(*args):
        bind(*args)
        if source_failure == "changed":
            locks.trigger(rule="R1", trading_day=TARGET, mode="REDUCE_ONLY", risk_policy_version=2)
        elif source_failure == "unknown":
            monkeypatch.setattr(locks, "active", lambda: None)
        else:
            read = store.read
            monkeypatch.setattr(store, "read", lambda account: dict(read(account), risk_policy_version=True))

    monkeypatch.setattr(gate, "bind_admission_inputs", drift_after_bind)
    with pytest.raises(LedgerError) as failure:
        manual_order(coordinator, policy, "pending-after-risk-change")
    assert failure.value.code == code
    assert ledger.snapshot() == previous

    coordinator.cancel_order("cancel-with-risk-state-changed", pending["order_id"])
    assert ledger.snapshot()["orders"][pending["order_id"]]["state"] == "CANCELLED"
