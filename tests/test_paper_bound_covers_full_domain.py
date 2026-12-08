"""The resource bound must cover the *whole* price domain the ledger allows.

Three sets, kept separate on purpose:

``D``
    the prices the ledger will accept at confirmation time.  ``ledger.confirm``
    enforces exactly one price rule --
    ``price_ok = price <= limit if BUY else price >= limit`` -- so
    ``D = {p : p <= limit}`` for a buy and ``D = {p : p >= limit}`` for a sell,
    intersected with the rule's own ``[lower, upper]`` range.
``C``
    the prices the bound algorithm actually enumerates.  The audit fix narrowed
    this to the single worst point, because enumerating the whole range made the
    grid exceed ``max_pairs`` and refused every realistic order.
``R``
    the resource upper bound the ledger reserves against at acceptance.

``C`` is now a strict subset of ``D``.  That is only sound if ``max over D`` is
attained at the point ``C`` keeps; otherwise ``R`` under-reserves and an order
the ledger accepts can cost more than the account set aside.  The production
fill path does guard the second case -- ``spend > reserved_cash`` produces
``NO_FILL`` rather than an over-spend -- so an under-reservation would be a
missed fill and not a corrupted balance.  It would still be a defect.

These tests do not assume the endpoint property.  They enumerate a grid, and
they separately assert the monotonicity that makes the endpoint the maximum
over the whole of ``D``.  The fee at each price comes from ``policy.fee``, whose
rates are pinned to their statutory basis in ``test_paper_fee_schedule.py``;
what is independently recomputed here is the *maximum*, which is the thing
under test.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    ClockReading,
    LedgerError,
    OrderTerms,
    PaperLedgerStore,
)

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

KNOWN_AT = "2026-09-18T00:00:00+08:00"
TARGET = "2026-09-21"
SYMBOL = "CN.SH.600000"
QUANTITY = 100
# A cent under the commission minimum, so the fee is a flat 5.00 plus the
# transfer fee rather than a rate -- this is what makes a small complete grid
# possible in the first place.
PENNY_LIMIT = "0.30"


class _Clock:
    value = "2026-09-21T10:00:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def _policy(symbol: str = SYMBOL):
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=KNOWN_AT, instruments=(symbol,)
    )


def _terms(policy, side: str, limit: str, quantity: int = QUANTITY) -> OrderTerms:
    return OrderTerms(
        SYMBOL, side, quantity, TARGET, f"{TARGET}T10:00:00+08:00",
        f"{TARGET}T15:00:00+08:00", policy.policy_id, "cal", "B@1", limit,
        f"{TARGET}T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _lot(quantity: int = QUANTITY) -> dict:
    return {
        "instrument_id": SYMBOL, "quantity": quantity, "cost": "1000.00",
        "sellable_date": TARGET, "order_id": "O-1",
    }


def _account(*, lots=(), cash="1000000.00", initial_cash=None) -> dict:
    return {
        "origin": "PAPER_DEFAULT",
        "account_id": "paper-account-domain",
        "cash": cash,
        "available_cash": cash,
        "initial_cash": initial_cash or cash,
        "version": 2,
        "_read_at": f"{TARGET}T10:00:00+08:00",
        "lots": list(lots),
        "orders": {},
        "policy_bindings": {},
        "calendar_bindings": {},
    }


def _evidence(price: str, policy_id: str = "PAPER_DEFAULT_POLICY") -> dict:
    return {
        "origin": "OBSERVED_FREE", "instrument_id": SYMBOL, "target_date": TARGET,
        "price_basis": "RAW", "policy_id": policy_id,
        "available_at": f"{TARGET}T10:01:00+08:00",
        "kind": "EVENT", "price": price, "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED", "liquidity_basis": "TRADE", "executable_quantity": QUANTITY,
        "occurred_at": f"{TARGET}T10:00:00+08:00", "event_reference": f"probe:{price}",
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING, "execution_policy_digest": "digest",
    }


def _spend(policy, side: str, price: str, quantity: int = QUANTITY) -> Decimal:
    """What the ledger would actually take for a fill at ``price``.

    Mirrors ``ledger.confirm``: ``gross + fee`` for a buy, and
    ``max(0, fee - gross)`` for a sell.
    """
    value = Decimal(price)
    gross = value * quantity
    fee = Decimal(
        policy.fee(
            _terms(policy, side, price, quantity), value, _evidence(price, policy.policy_id)
        )
    )
    return gross + fee if side == "BUY" else max(Decimal(0), fee - gross)


def _grid(limits: list[str]) -> list[str]:
    return [f"{value:.2f}" for value in limits]


def _prices_from(low: str, high: str) -> list[str]:
    """Every cent from ``low`` up to ``high`` inclusive."""
    return _grid([Decimal(low) + Decimal("0.01") * step
                  for step in range(int((Decimal(high) - Decimal(low)) * 100) + 1)])


def _window_below(limit: str, width: str = "0.30") -> list[str]:
    """A window ending at ``limit``, never starting below the rule's 0.01."""
    low = max(Decimal("0.01"), Decimal(limit) - Decimal(width))
    return _prices_from(f"{low:.2f}", limit)


# --- 1. a complete small grid, enumerated ----------------------------------


def test_the_buy_bound_equals_the_complete_maximum_over_a_small_grid() -> None:
    """Limit 0.30 makes D = {0.01 ... 0.30} small enough to enumerate whole."""
    policy = _policy()
    limit = PENNY_LIMIT
    domain = _prices_from("0.01", limit)
    assert len(domain) == 30, "the grid under test must be the complete domain"

    bound = policy.resources(_terms(policy, "BUY", limit), _account()).cash
    independent = max(_spend(policy, "BUY", price) for price in domain)

    assert bound == independent, (
        f"the bound {bound} does not cover the worst price in D ({independent})"
    )


def test_the_buy_spend_is_non_decreasing_in_price() -> None:
    """This is what makes the endpoint the maximum over all of D.

    Enumerated rather than assumed: if spend fell as the price rose, the
    maximum could sit away from the limit and the single-point domain would
    under-reserve.
    """
    policy = _policy()
    domain = _prices_from("0.01", "1.00")
    spends = [_spend(policy, "BUY", price) for price in domain]

    for earlier, later, low, high in zip(spends, spends[1:], domain, domain[1:]):
        assert later >= earlier, f"spend fell from {low} to {high}"


def test_the_sell_gap_is_non_increasing_in_price() -> None:
    """The mirror argument for a sell, whose worst price is the *lowest* in D."""
    policy = _policy()
    domain = _prices_from("0.01", "2.00")
    gaps = [_spend(policy, "SELL", price) for price in domain]

    for earlier, later, low, high in zip(gaps, gaps[1:], domain, domain[1:]):
        assert later <= earlier, f"the sell gap rose from {low} to {high}"


# --- 2. the bound equals the maximum at realistic limits --------------------


@pytest.mark.parametrize("limit", ["0.30", "9.95", "10.00", "100.00", "1000.00"])
def test_the_buy_bound_equals_the_maximum_over_the_domain_window(limit: str) -> None:
    policy = _policy()
    # A window ending at the limit: the maximum is at the limit, so a window
    # that reaches it and extends below is what has to agree.
    domain = _window_below(limit)

    bound = policy.resources(_terms(policy, "BUY", limit), _account()).cash
    independent = max(_spend(policy, "BUY", price) for price in domain)

    assert bound == independent
    assert bound == _spend(policy, "BUY", limit), "the maximum is not at the limit"


@pytest.mark.parametrize("limit", ["0.01", "9.95", "10.00", "10.50", "1000.00"])
def test_the_sell_bound_equals_the_maximum_over_the_domain_window(limit: str) -> None:
    policy = _policy()
    domain = _prices_from(limit, f"{Decimal(limit) + Decimal('1.00'):.2f}")

    bound = policy.resources(
        _terms(policy, "SELL", limit), _account(lots=[_lot()])
    ).cash
    independent = max(_spend(policy, "SELL", price) for price in domain)

    assert bound == independent


def test_the_sell_bound_is_not_always_zero() -> None:
    """A sell can require cash: when the fees exceed the proceeds.

    At 0.01 the gross is 1.00 but the commission minimum alone is 5.00, so the
    gap is positive.  A bound that was hard-coded to zero for every sell would
    fail here.
    """
    policy = _policy()

    bound = policy.resources(
        _terms(policy, "SELL", "0.01"), _account(lots=[_lot()])
    ).cash

    assert bound > Decimal("0.00")
    assert bound == _spend(policy, "SELL", "0.01")


# --- 3. a sell never needs cash that it does not have -----------------------


def test_a_sell_is_never_charged_cash_when_the_bound_is_zero() -> None:
    """An empty account can still close a position."""
    policy = _policy()

    resources = policy.resources(
        _terms(policy, "SELL", "9.95"), _account(lots=[_lot()], cash="0.00")
    )

    assert resources.cash == Decimal("0.00")
    assert resources.shares == QUANTITY


# --- 4. the bound is exact, so a cent less is refused -----------------------


def test_the_bound_is_exact_and_a_hundredth_less_is_refused() -> None:
    """R for 100 shares at 10.00 is 1005.01: 1000.00 of gross plus 5.01 of fees.

    The cash risk limit is 20% of initial cash, so 5025.05 puts the ceiling
    exactly on the bound and 5025.04 puts it one hundredth below.  The guard
    that fires first is the risk fraction, not ``INSUFFICIENT_CASH`` -- the
    fraction is always the tighter of the two for a fresh account.
    """
    policy = _policy()
    terms = _terms(policy, "BUY", "10.00")
    exact = policy.resources(terms, _account(cash="5025.05", initial_cash="5025.05"))

    assert exact.cash == Decimal("1005.01")

    with pytest.raises(LedgerError) as failure:
        policy.resources(terms, _account(cash="5025.04", initial_cash="5025.04"))

    assert failure.value.code == "ORDER_CASH_RISK_LIMIT"


# --- 5. the product path: accept at the limit, then confirm -----------------


def _bound_ledger(tmp_path, cash: str):
    clock = _Clock()
    policy = paper_default_policy_from_config(
        policy_id="paper@1", known_at=KNOWN_AT, instruments=(SYMBOL,)
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"calendar@1": (TARGET, "2026-09-22")},
        clock=clock,
    )
    ledger.initialize("paper-account-domain", cash, origin="PAPER_DEFAULT")
    receipt = ledger.bind_execution_policy(
        "bind", ledger.snapshot()["version"],
        policy=policy, calendar_id="calendar@1", calendar_days=(TARGET, "2026-09-22"),
    )
    ledger.control("resume", receipt["version"], "resume")
    return ledger, clock, policy, PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)


def _submit(coordinator, limit: str):
    return coordinator.submit_manual_order(
        command_key="manual-buy", instrument_id=SYMBOL, side="BUY",
        quantity=QUANTITY, limit_price=limit, target_date=TARGET,
        policy_id="paper@1", calendar_id="calendar@1",
    )


def _event(ledger, order_id: str, price: str) -> dict:
    order = ledger.snapshot()["orders"][order_id]
    value = _evidence(price)
    value.update(
        instrument_id=SYMBOL, policy_id="paper@1",
        execution_policy_digest=order["execution_policy_digest"],
        occurred_at=f"{TARGET}T10:01:00+08:00",
        available_at=f"{TARGET}T10:01:30+08:00",
        event_reference=f"eastmoney:{SYMBOL}:{price}",
    )
    return value


def test_a_fill_better_than_the_limit_is_taken_and_stays_inside_the_bound(tmp_path) -> None:
    """D contains every price at or better than the limit, not just the limit."""
    ledger, clock, policy, coordinator = _bound_ledger(tmp_path, "5025.05")
    accepted = _submit(coordinator, "10.00")
    reserved = Decimal(ledger.snapshot()["orders"][accepted["order_id"]]["reserved_cash"])
    clock.value = f"{TARGET}T10:02:00+08:00"

    filled = coordinator.confirm("fill-better", accepted["order_id"], _event(ledger, accepted["order_id"], "9.90"))

    assert filled["state"] == "FILLED"
    spent = _spend(policy, "BUY", "9.90")
    assert spent < reserved, "the better price must cost less than the reservation"
    assert ledger.snapshot()["cash"] == str(Decimal("5025.05") - spent)


def test_a_fill_worse_than_the_limit_is_not_taken(tmp_path) -> None:
    """The other side of D: a price above the limit is outside the domain.

    The ledger reports ``NO_FILL`` rather than raising, so this asserts the
    state and that no cash moved.
    """
    ledger, clock, policy, coordinator = _bound_ledger(tmp_path, "5025.05")
    accepted = _submit(coordinator, "10.00")
    before = ledger.snapshot()
    clock.value = f"{TARGET}T10:02:00+08:00"

    result = coordinator.confirm(
        "fill-worse", accepted["order_id"], _event(ledger, accepted["order_id"], "10.01")
    )

    assert result["state"] == "NO_FILL"
    assert result["result"]["reason"] == "PRICE_OR_RESOURCE_BOUND_EXCEEDED"
    assert result["result"]["price"] == "10.01"
    assert ledger.snapshot()["cash"] == before["cash"]
    assert not ledger.snapshot()["lots"]


def test_a_fill_at_the_limit_spends_exactly_the_bound(tmp_path) -> None:
    """The bound is attained, not merely an over-estimate."""
    ledger, clock, policy, coordinator = _bound_ledger(tmp_path, "5025.05")
    accepted = _submit(coordinator, "10.00")
    reserved = Decimal(ledger.snapshot()["orders"][accepted["order_id"]]["reserved_cash"])
    clock.value = f"{TARGET}T10:02:00+08:00"

    filled = coordinator.confirm(
        "fill-at-limit", accepted["order_id"], _event(ledger, accepted["order_id"], "10.00")
    )

    assert filled["state"] == "FILLED"
    assert reserved == _spend(policy, "BUY", "10.00")
    assert ledger.snapshot()["cash"] == str(Decimal("5025.05") - reserved)
