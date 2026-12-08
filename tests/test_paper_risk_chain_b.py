"""Actual policy producer -> bound gate -> Coordinator -> Ledger (CONTROLLED)."""
from dataclasses import replace
from datetime import datetime
import hashlib
from types import SimpleNamespace

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.execution.risk_lock_store import RiskLockStore
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate, _UnavailableRiskGate, PaperApplication
from aq_next.persistence.ledger import LedgerError, canonical
from test_coordinator import intent, submit
from test_finite_policy_integration import setup
from test_ledger_round_quota import accept
from test_risk_gate_hook_coordinator import manual_env, manual_order
from test_transaction_ledger import make, terms, evidence


def bind(isolated_profile_lease_factory, ledger, tmp_path, *, active_round="persistent-task-1", calendar=None):
    path = tmp_path / "risk.sqlite3"
    lease = ledger.profile_lease
    if isolated_profile_lease_factory(tmp_path) is not lease:
        raise AssertionError("risk stores must share the Ledger's exact ProfileLease")
    policies = RiskPolicyStore(path, profile_lease=lease)
    locks = RiskLockStore(path, profile_lease=lease)
    snapshots = DailyNavSnapshotStore(path, profile_lease=lease)
    gate = PaperRiskGate(calendar=calendar,
                         lock_checker=lambda rule: any(row["rule"] == rule for row in locks.active()))
    bound = _PolicyBoundGate(gate, policies, ledger.snapshot()["account_id"], ledger=ledger,
                             round_resolver=lambda _: active_round, snapshots=snapshots, locks=locks)
    coordinator = PaperCoordinator(
        ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease,
        risk_gate=bound,
    )
    coordinator.risk_gate_required = True
    ledger.require_risk_admission = True
    return coordinator, policies, locks, snapshots


def save(policies, ledger, rules=None, mode=None):
    patch = {}
    if rules is not None:
        patch["rules"] = rules
    if mode is not None:
        patch["mode"] = mode
    account = ledger.snapshot()["account_id"]
    return policies.save(account, policies.read(account)["risk_policy_version"], patch, confirmation="USER_INTENT")


def test_auto_round_and_real_caps_reach_atomic_ledger(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, _, _ = setup(tmp_path, profile_lease=lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    save(policies, ledger, rules={"round_max_buy_qty": 100, "round_max_orders": 1})
    value = intent()
    result = submit(c, value)
    order = ledger.snapshot()["orders"][result["order_id"]]
    assert order["risk_admission"]["round_key"] == value.task_id
    assert order["risk_admission"]["risk_policy_version"] == 2
    assert ledger.quota_view(value.task_id)["orders_used"] == 1
    assert submit(c, value) == result
    assert c.reconcile_intent(value, target_date="2026-09-15", policy_id="finite@1", calendar_id="calendar@1") == result


def test_manual_shares_round_caps_and_replays_after_policy_lock(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    save(policies, ledger, rules={"round_max_buy_qty": 100, "round_max_orders": 1})
    result = manual_order(c, policy, "first")
    assert ledger.quota_view("persistent-task-1")["orders_used"] == 1
    with pytest.raises(LedgerError, match="QUOTA_EXCEEDED"):
        manual_order(c, policy, "second")
    save(policies, ledger, mode="RESEARCH_ONLY")
    assert manual_order(c, policy, "first") == result
    assert c.reconcile_manual_order("first")["receipt"] == result
    c.cancel_order("cancel", result["order_id"])
    assert ledger.quota_view("persistent-task-1")["orders_used"] == 1
    assert ledger.quota_view("persistent-task-1")["bought_qty"] == 0


def test_manual_without_active_round_refuses_without_daily_bucket(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, _, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path, active_round=None)
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="RISK_ROUND_NOT_READY"):
        manual_order(c, policy, "no-round")
    assert ledger.snapshot() == before


def test_unreadable_policy_and_missing_hub_never_authorize(isolated_profile_lease_factory, tmp_path, monkeypatch):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    monkeypatch.setattr(policies, "read", lambda _: (_ for _ in ()).throw(OSError("unreadable")))
    with pytest.raises(LedgerError, match="RISK_GATE_NOT_READY"):
        manual_order(c, policy, "failed-policy")
    c.risk_gate = _UnavailableRiskGate()
    with pytest.raises(LedgerError, match="RISK_GATE_NOT_READY"):
        manual_order(c, policy, "failed-hub")
    assert ledger.snapshot()["orders"] == {}


def test_real_threshold_produces_durable_lock_not_only_consumer(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, policies, locks, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    save(policies, ledger, rules={"net_worth_floor": {"enabled": True, "threshold": "100000"}})
    with pytest.raises(LedgerError, match="RISK_LOCK_ACTIVE"):
        manual_order(c, policy, "floor")
    assert ledger.snapshot()["orders"] == {}
    active = locks.active()
    assert len(active) == 1 and active[0]["rule"] == "R1"
    assert active[0]["metric_value"] == "100000.00"
    assert RiskLockStore(locks.path, profile_lease=ledger.profile_lease).active() == active


def test_precommit_policy_change_after_interrupted_admission_refuses(isolated_profile_lease_factory, tmp_path, monkeypatch):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    original = ledger.accept
    monkeypatch.setattr(ledger, "accept", lambda *args, **kwargs: (_ for _ in ()).throw(RuntimeError("BEFORE_ACCEPT")))
    with pytest.raises(RuntimeError):
        manual_order(c, policy, "interrupted")
    monkeypatch.setattr(ledger, "accept", original)
    save(policies, ledger, rules={"round_max_orders": 2})
    with pytest.raises(LedgerError, match="RISK_POLICY_VERSION_CONFLICT"):
        manual_order(c, policy, "interrupted")
    assert ledger.snapshot()["orders"] == {}


def test_unattributed_old_order_is_not_treated_as_zero_quota(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = make(tmp_path, profile_lease=lease)
    old = ledger.accept("legacy", 1, terms())
    c, _, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    t = terms(quantity=10)
    with pytest.raises(LedgerError, match="QUOTA_HISTORY_UNATTRIBUTED"):
        c._prepare_risk_admission("new", 2, t.persisted(), source="AUTO", round_key="new-task")
    c.cancel_order("legacy-cancel", old["order_id"])
    assert ledger.snapshot()["orders"][old["order_id"]]["state"] == "CANCELLED"


def test_snapshot_quantity_market_value_t1_and_freshness_are_bound(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, clock = make(tmp_path, profile_lease=lease)
    t = terms(instrument_id="CN.SH.600000")
    first, _ = accept(ledger, t=t)
    clock.value = "2026-09-15T16:01:00+08:00"
    ledger.confirm("fill", 2, first["order_id"], evidence(t))
    state, reading = ledger.snapshot(), clock()
    v = dict(schema="AQN-PAPER-VALUATION-MARKS/1", account_id=state["account_id"], ledger_version=3,
             target_date=t.target_date, clock_origin=reading.origin, provider_id="SYNTHETIC_TEST",
             instrument_ids=[t.instrument_id],
             marks=[dict(instrument_id=t.instrument_id, price="10.00", price_basis="RAW", provider_id="SYNTHETIC_TEST",
                         raw_row_digest="a"*64, event_time="2026-09-15T16:00:00+08:00")])
    v["digest"] = hashlib.sha256(canonical(v).encode()).hexdigest()
    inputs = RiskOrderContext.capture(state, reading, request=dict(terms=t.persisted(), expected_version=3,
                                                                round_key="persistent-task-1"), policy_version=1, valuation=v)
    facts = inputs.facts()
    assert facts["position"] == dict(qty=100, held_qty=100, sellable=0, market_value="1000.00")
    assert facts["nav"] == dict(nav="1995.00", cash="995.00", market_value="1000.00")
    worker = inputs.gate(PaperRiskGate(), {"max_quote_age_s": 59})
    assert worker.freshness_provider("quote") is False
    assert inputs.gate(PaperRiskGate(), {"max_quote_age_s": 60}).freshness_provider("quote") is True
    facts["position"]["qty"] = 0
    assert inputs.facts()["position"]["qty"] == 100


def test_cash_floor_includes_policy_fee_reservation(isolated_profile_lease_factory, tmp_path):
    lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    save(policies, ledger, rules={"min_cash": "99095"})
    with pytest.raises(LedgerError, match="CASH_FLOOR_LIMIT"):
        manual_order(c, policy, "fee-floor")
    assert ledger.snapshot()["orders"] == {}
