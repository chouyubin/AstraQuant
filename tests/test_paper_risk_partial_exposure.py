"""Partial Ledger fills must contribute to risk exposure exactly once."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.persistence.ledger import LedgerError
from test_paper_partial_coordinator_v6 import (
    ALIAS, DAY_1, DAY_2, SYMBOL, _fill, _isolated_test_lease, _manual, _open, _policy,
    _reopen, _valuation_resolver,
)


def _partial_buy(tmp_path):
    opened = _open(tmp_path, policy=_policy(cap=1000))
    policy, ledger, coordinator, clock, *_ = opened
    receipt = _manual(coordinator, key="risk-partial-buy", quantity=301)
    filled = _fill(coordinator, ledger, clock, policy, receipt["order_id"],
                   volume=2000, price="10.00", index=1)
    assert filled["state"] == "PARTIALLY_FILLED"
    return opened, receipt["order_id"]


def _capture(state, clock, valuation, *, exclude_order_id=None,
             instrument=SYMBOL, side="BUY", day=DAY_1):
    request = dict(
        terms=dict(instrument_id=instrument, side=side, quantity=200,
                   limit_price="10.00", target_date=day),
        expected_version=state["version"], round_key="risk-partial-next-round",
    )
    if exclude_order_id is not None:
        request["exclude_order_id"] = exclude_order_id
    return RiskOrderContext.capture(state, clock(), request=request,
                                   policy_version=1, valuation=valuation, include_holdings=True)


def test_partial_buy_fill_is_not_counted_again_as_pending_risk_exposure(tmp_path):
    opened, order_id = _partial_buy(tmp_path)
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = opened
    state = ledger.snapshot()
    marks = _valuation_resolver(ledger, clock)((SYMBOL,), DAY_1)
    inputs = _capture(state, clock, marks)
    facts = inputs.facts()
    assert facts["position"] == dict(qty=301, held_qty=200, sellable=0,
                                   market_value="3010.00")
    assert facts["nav"]["market_value"] == "3010.00"
    assert facts["holding_instrument_ids"] == [ALIAS]
    canonical_marks = _valuation_resolver(ledger, clock)((ALIAS,), DAY_1)
    assert _capture(state, clock, canonical_marks, instrument=ALIAS).facts()["position"] == facts["position"]

    gate = PaperRiskGate(clock=lambda: clock().lower)
    request = dict(source="AUTO", side="BUY", instrument_id=SYMBOL,
                   quantity=200, limit_price="10.00", round_key="risk-partial-next-round")
    context = dict(mode="NORMAL", rules={"max_position_basis": "LOTS", "max_position_lots": 6,
                                        "max_holdings": {"enabled": True, "limit": 1}},
                   risk_inputs=inputs)
    assert gate.evaluate(request, context)["allowed"] is True
    assert gate.evaluate({**request, "quantity": 300}, context)["allowed"] is False

    _, reopened, _ = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert _capture(reopened.snapshot(), clock, marks).facts() == facts
    replacing = _capture(state, clock, marks, exclude_order_id=order_id).facts()
    assert replacing["position"]["qty"] == 200
    assert replacing["nav"]["market_value"] == "2000.00"
    assert ledger.snapshot() == state


def test_partial_sell_alias_uses_remaining_lot_reservations_and_keeps_unknown_nav(tmp_path):
    policy, ledger, coordinator, clock, *_ = _open(tmp_path, policy=_policy(cap=1000))
    buy = _manual(coordinator, key="risk-sell-seed", quantity=301)
    _fill(coordinator, ledger, clock, policy, buy["order_id"],
          volume=3010, price="10.00", index=1)
    clock.set(f"{DAY_2}T10:00:00+08:00")
    sell = _manual(coordinator, key="risk-partial-sell", instrument=ALIAS,
                   side="SELL", quantity=301, day=DAY_2)
    _fill(coordinator, ledger, clock, policy, sell["order_id"],
          volume=1000, price="10.00", index=1, day=DAY_2)
    state = ledger.snapshot()
    # No marks: quantity-only reduction remains observable, and NAV stays unknown.
    inputs = _capture(state, clock, None, side="SELL", day=DAY_2)
    assert inputs.facts()["position"] == dict(qty=201, held_qty=201,
                                            sellable=0, market_value=None)
    assert inputs.facts()["nav"]["nav"] is None
    replacement = _capture(state, clock, None, exclude_order_id=sell["order_id"],
                           instrument=ALIAS, side="SELL", day=DAY_2)
    assert replacement.facts()["position"]["sellable"] == 201
    request = dict(source="REPLACE", side="SELL", instrument_id=ALIAS,
                   quantity=201, limit_price="10.00", round_key="risk-partial-next-round")
    assert PaperRiskGate().evaluate(request, dict(mode="REDUCE_ONLY", rules={},
                                                risk_inputs=replacement))["allowed"] is True
    assert ledger.snapshot() == state


@pytest.mark.parametrize("progress", [None, {},
    {"filled_quantity": 200, "remaining_quantity": 102, "cancelled_quantity": 0},
    {"filled_quantity": 200, "remaining_quantity": True, "cancelled_quantity": 100},
    {"filled_quantity": 301, "remaining_quantity": 0, "cancelled_quantity": 0},
])
def test_partial_buy_unknown_remainder_cannot_be_used_for_risk_exposure(tmp_path, progress):
    opened, order_id = _partial_buy(tmp_path)
    _, ledger, _, clock, *_ = opened
    state = deepcopy(ledger.snapshot())
    state["orders"][order_id]["fill_progress"] = progress
    marks = _valuation_resolver(ledger, clock)((SYMBOL,), DAY_1)
    with pytest.raises(ValueError, match="DATA_STALE"):
        _capture(state, clock, marks)


def test_sell_skips_buy_only_valuation_but_nav_rules_and_buy_still_fail_closed(tmp_path):
    policy, ledger, coordinator, clock, *_ = _open(tmp_path, policy=_policy(cap=1000))
    policies = RiskPolicyStore(tmp_path / "partial-risk-policy.sqlite3", profile_lease=ledger.profile_lease)
    account = ledger.snapshot()["account_id"]
    coordinator.risk_gate = _PolicyBoundGate(
        PaperRiskGate(), policies, account, ledger=ledger,
        round_resolver=lambda reading: "partial-risk-round-" + reading.lower.date().isoformat(),
    )
    coordinator.risk_gate_required = True
    ledger.require_risk_admission = True
    buy = _manual(coordinator, key="risk-valuation-seed", quantity=601)
    _fill(coordinator, ledger, clock, policy, buy["order_id"],
          volume=6010, price="10.00", index=1)
    clock.set(f"{DAY_2}T10:00:00+08:00")
    policies.save(account, policies.read(account)["risk_policy_version"],
                  {"rules": {"max_position_basis": "PCT", "max_position_pct": "0.50",
                             "max_total_position_pct": "0.80"}}, confirmation="USER_INTENT")
    sold = _manual(coordinator, key="risk-sell-without-buy-valuation", instrument=ALIAS,
                   side="SELL", quantity=200, day=DAY_2)
    assert sold["state"] == "ACCEPTED"
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="DATA_STALE"):
        _manual(coordinator, key="risk-buy-needs-valuation", quantity=200, day=DAY_2)
    policies.save(account, policies.read(account)["risk_policy_version"],
                  {"rules": {"net_worth_floor": {"enabled": True, "threshold": "1000"}}},
                  confirmation="USER_INTENT")
    with pytest.raises(LedgerError, match="DATA_STALE"):
        _manual(coordinator, key="risk-sell-needs-nav", side="SELL", quantity=200, day=DAY_2)
    assert ledger.snapshot() == before


def test_legacy_valuation_predicate_and_internal_typeerror_are_not_downgraded(tmp_path):
    _, ledger, coordinator, _, *_ = _open(tmp_path)
    terms = dict(instrument_id=SYMBOL, side="SELL", target_date=DAY_1)
    coordinator.risk_gate = SimpleNamespace(valuation_required=lambda: False)
    assert coordinator._risk_valuation("legacy-risk-gate", terms, ledger.snapshot()["version"]) is None

    def broken(*, side=None):
        raise TypeError("internal gate failure")

    coordinator.risk_gate = SimpleNamespace(valuation_required=broken)
    with pytest.raises(TypeError, match="internal gate failure"):
        coordinator._risk_valuation("broken-risk-gate", terms, ledger.snapshot()["version"])
