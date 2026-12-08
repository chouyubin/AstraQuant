from dataclasses import replace
from decimal import Decimal

import pytest

from aq_next.core import (Charge, FeeLine, FeeParameter, FeeProfile, FeeScope, FeeUniverse,
                          Fixed, GrossRate, Parameter, Round, Rounding, Scale, Sum)
from aq_next.execution.finite_policy import SimulationRule, SyntheticFinitePolicy
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_transaction_ledger import VirtualClock


@pytest.fixture
def profile_lease(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        yield lease


def profile(side, expression, parameters=()):
    scope = FeeScope(("SYNTHETIC",), ("SYNTHETIC_EQUITY",), side, "CNY", "SYNTHETIC_ONLY")
    universe = FeeUniverse(scope, "2026-09-15", "2026-09-18", ("TOTAL",), ("total",))
    return FeeProfile("fee-" + side + "@1", scope, "2026-09-15", "2026-09-18", "2026-09-14T18:00:00+08:00",
                      ("TOTAL",), universe, (FeeLine("total", "TOTAL", Charge(("TOTAL",), expression, Rounding("0.01", "EXACT"))),),
                      parameters, Rounding("0.01", "EXACT"))


def setup(tmp_path, *, profile_lease, buy=None, sell=None, lower="10.00", upper="10.20", cash="2000.00", step=100):
    buy = buy or profile("BUY", Parameter("fee"), (FeeParameter("fee", ("6.00", "8.00")),))
    sell = sell or profile("SELL", Fixed("6.00"))
    policy = SyntheticFinitePolicy("finite@1", buy, sell, (SimulationRule("SYN-A", lower, upper, step),),
                                   "2026-09-14T18:00:00+08:00", "1.00")
    clock = VirtualClock()
    store = PaperLedgerStore(tmp_path / "finite.sqlite", policies={policy.policy_id: policy},
                           calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
                           profile_lease=profile_lease, clock=clock)
    store.initialize("finite-paper", cash, origin="SYNTHETIC")
    store.control("start", 0, "resume")
    t = OrderTerms("SYN-A", "BUY", step, "2026-09-15", "2026-09-14T18:01:00+08:00", "2026-09-14T18:00:00+08:00",
                   policy.policy_id, "calendar@1", "B-synthetic@1", upper)
    return store, clock, t


def event(t, price, **more):
    return dict(origin="SYNTHETIC", instrument_id=t.instrument_id, target_date=t.target_date, price_basis="RAW",
                policy_id=t.policy_id, available_at=t.target_date+"T16:00:00+08:00", kind="EVENT", price=price,
                definition="FIRST_COMPETITIVE_TRADE_OF_TARGET_DAY", fee_resolution="DETERMINED", **more)


def test_a_42_pair_bound_becomes_atomic_reservation_and_fill(tmp_path, profile_lease):
    store, clock, t = setup(tmp_path, profile_lease=profile_lease)
    accepted = store.accept("A-buy", 1, t)
    assert store.snapshot()["available_cash"] == "972.00"
    assert store.snapshot()["orders"][accepted["order_id"]]["reserved_cash"] == "1028.00"
    clock.value = "2026-09-15T16:01:00+08:00"
    result = store.confirm("A-fill", 2, accepted["order_id"], event(t, "10.00", fee_parameters={"fee": "6.00"}))
    assert result["state"] == "FILLED"
    assert store.snapshot()["cash"] == "994.00"
    assert store.snapshot()["lots"][0]["sellable_date"] == "2026-09-16"


def test_d_nonmonotonic_sell_fee_reserves_actual_worst_gap(tmp_path, profile_lease):
    sell = profile("SELL", Sum((Fixed("2.00"), Scale("2", Round(GrossRate("0.01"), Rounding("0.01", "CEILING"))))))
    store, clock, t = setup(tmp_path, profile_lease=profile_lease, buy=profile("BUY", Fixed("0.00")), sell=sell, lower="1.00", upper="1.02", cash="3.00", step=1)
    buy = store.accept("D-seed", 1, t)
    clock.value = "2026-09-15T16:01:00+08:00"
    store.confirm("D-seed-fill", 2, buy["order_id"], event(t, "1.00"))
    sell_t = replace(t, side="SELL", target_date="2026-09-16", limit_price="1.00")
    order = store.accept("D-sell", 3, sell_t)
    assert store.snapshot()["orders"][order["order_id"]]["reserved_cash"] == "1.03"
    assert store.snapshot()["available_cash"] == "0.97"
    clock.value = "2026-09-16T16:01:00+08:00"
    store.confirm("D-fill", 4, order["order_id"], event(sell_t, "1.01"))
    assert store.snapshot()["cash"] == "0.97"
    assert sum(l["quantity"] for l in store.snapshot()["lots"]) == 0


def test_synthetic_event_cannot_be_promoted_by_self_report(tmp_path, profile_lease):
    store, clock, t = setup(tmp_path, profile_lease=profile_lease)
    order = store.accept("buy", 1, t)
    clock.value = "2026-09-15T16:01:00+08:00"
    forged = event(t, "10.00", fee_parameters={"fee": "6.00"}); forged["origin"] = "OBSERVED"
    with pytest.raises(LedgerError, match="EVENT_BINDING_INVALID"):
        store.confirm("forged", 2, order["order_id"], forged)
    assert store.snapshot()["available_cash"] == "972.00"


def test_risk_quantity_and_budget_fail_before_acceptance(tmp_path, profile_lease):
    store, _, t = setup(tmp_path, profile_lease=profile_lease)
    with pytest.raises(ValueError): store.accept("bad-lot", 1, replace(t, quantity=101))
    with pytest.raises(ValueError): store.accept("bad-budget", 1, replace(t, quantity=300))
    assert store.snapshot()["orders"] == {}


def test_price_outside_bound_rule_domain_cannot_fill(tmp_path, profile_lease):
    store, clock, t = setup(tmp_path, profile_lease=profile_lease)
    order = store.accept("buy", 1, t)
    clock.value = "2026-09-15T16:01:00+08:00"
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PRICE_OUTSIDE_BOUND_RULE_DOMAIN"):
        store.confirm("invalid-price", 2, order["order_id"], event(t, "9.00", fee_parameters={"fee": "6.00"}))
    assert store.snapshot() == before
