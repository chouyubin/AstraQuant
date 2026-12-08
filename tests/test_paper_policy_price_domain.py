"""The execution price domain must be bounded, on both sides.

Regression guard for a P0 defect found by the expert audit: the price domain
was built as the whole rule range on one side of the limit --

    BUY   [0.01, limit]          -> about limit*100 grid points
    SELL  [limit, 100000.00]     -> about (100000 - limit)*100 grid points

-- while ``compute_resource_bound`` enumerates the grid and refuses when it
exceeds ``max_pairs`` (100000).  So every realistic sell failed with
``COMPUTATION_LIMIT`` -> ``PAPER_DEFAULT_RESOURCE_BOUND_FAILED`` and an account
could never be closed, and any buy above roughly 1000.99 failed the same way
(including 600519.SH, the example in this project's own README).

The bound is a maximum over the domain, so only the worst attainable price has
to be covered, and a fill can only ever be at or better than the limit.  These
tests pin both the fix and the property that matters most: for a request that
already worked, the computed bound must not move.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import LedgerError, OrderTerms


KNOWN_AT = "2026-09-18T00:00:00+08:00"
TARGET = "2026-09-21"


def _account(*, lots=(), cash="1000000.00"):
    return {
        "origin": "PAPER_DEFAULT",
        "account_id": "paper-account-domain-probe",
        "cash": cash,
        "available_cash": cash,
        "initial_cash": cash,
        "version": 2,
        # The policy reads its clock binding off the snapshot.
        "_read_at": "2026-09-21T10:00:00+08:00",
        "lots": list(lots),
        "orders": {},
        "policy_bindings": {},
        "calendar_bindings": {},
    }


def _policy(symbol: str):
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=KNOWN_AT, instruments=(symbol,)
    )


def _terms(policy, symbol: str, side: str, quantity: int, limit: str) -> OrderTerms:
    return OrderTerms(
        symbol, side, quantity, TARGET, "2026-09-18T10:00:00+08:00",
        "2026-09-21T15:00:00+08:00", policy.policy_id, "cal", "B@1", limit,
        "2026-09-21T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _lot(symbol: str, quantity: int = 100) -> dict:
    return {
        "instrument_id": symbol, "quantity": quantity, "cost": "1000.30",
        "sellable_date": TARGET, "order_id": "O-1",
    }


# --- 1. selling must be possible at realistic prices ------------------------


@pytest.mark.parametrize("limit", ["9.95", "10.00", "10.50", "100.00", "1000.00", "1507.50"])
def test_a_sell_at_a_realistic_limit_is_accepted(limit: str) -> None:
    """This is the P0: before the fix every one of these failed."""
    policy = _policy("600000.SH")

    resources = policy.resources(
        _terms(policy, "600000.SH", "SELL", 100, limit),
        _account(lots=[_lot("600000.SH")]),
    )

    assert resources.shares == 100
    # A sell releases cash; it never requires any.
    assert resources.cash == Decimal("0.00")


def test_selling_the_whole_position_is_accepted() -> None:
    """EXIT is a sell of the full sellable quantity, not a special case."""
    policy = _policy("600000.SH")

    resources = policy.resources(
        _terms(policy, "600000.SH", "SELL", 100, "9.95"),
        _account(lots=[_lot("600000.SH", 100)]),
    )

    assert resources.shares == 100


# --- 2. buying a high-priced stock must be possible -------------------------


@pytest.mark.parametrize("limit", ["1000.00", "1001.00", "1507.50"])
def test_a_buy_above_the_old_ceiling_is_accepted(limit: str) -> None:
    """600519.SH is around 1500; the README uses it as the example symbol.

    Not raised past the cash risk limit on purpose: 100 shares at 2500 would be
    250,000 against a 20% fraction of the 1,000,000 account, and refusing that
    is the risk limit working, not the defect under test.
    """
    policy = _policy("600519.SH")

    resources = policy.resources(
        _terms(policy, "600519.SH", "BUY", 100, limit), _account()
    )

    assert resources.shares == 0
    assert resources.cash > Decimal(limit) * 100


def test_the_cash_risk_limit_still_bites_above_the_configured_fraction() -> None:
    """Bounding the price domain must not have removed the cash limit."""
    policy = _policy("600519.SH")

    with pytest.raises(LedgerError) as failure:
        policy.resources(
            _terms(policy, "600519.SH", "BUY", 100, "2500.00"), _account()
        )
    assert failure.value.code == "ORDER_CASH_RISK_LIMIT"


# --- 3. the bound must not move for requests that already worked ------------


@pytest.mark.parametrize(
    "limit,expected",
    [
        # The 5.00 commission minimum binds at 9.95 and 100.00 (0.30 and 3.00
        # of commission respectively), so those two move when it is charged;
        # 1000.00 pays 30.00 of commission and is untouched.
        ("9.95", "1000.01"),
        ("100.00", "10005.10"),
        ("1000.00", "100031.00"),
    ],
)
def test_the_bound_is_unchanged_for_a_buy_that_already_worked(limit: str, expected: str) -> None:
    """The strongest check: narrowing the domain must not change the bound.

    These three limits were accepted before the fix, so their cash requirement
    is a known value.  The domain was narrowed from ``[0.01, limit]`` to the
    single worst point; because the bound is a maximum over the domain and the
    maximum sits at ``limit``, the value must be identical.

    The expected values were re-derived by hand after the commission minimum
    was added: at 9.95 the commission is floored from 0.2985 to 5.00, and the
    transfer fee is 0.00995 rounded up to 0.01.
    """
    policy = _policy("600000.SH")

    resources = policy.resources(
        _terms(policy, "600000.SH", "BUY", 100, limit), _account()
    )

    assert resources.cash == Decimal(expected)


# --- 4. the guard is still a guard ------------------------------------------


def test_an_order_larger_than_the_position_limit_is_still_refused() -> None:
    """Bounding the price domain must not have removed the risk limits."""
    policy = _policy("600000.SH")

    with pytest.raises(LedgerError) as failure:
        policy.resources(
            _terms(policy, "600000.SH", "BUY", 200, "10.00"), _account()
        )
    assert failure.value.code == "POSITION_RISK_LIMIT"


def test_a_sell_without_a_sellable_lot_is_still_refused() -> None:
    """The price domain change must not have widened what may be sold.

    The policy refuses at its own layer (the explicit ``INSUFFICIENT_SELLABLE``
    check lives in the coordinator, which is a separate guard).  What matters
    here is that an unsellable lot is refused rather than priced.
    """
    policy = _policy("600000.SH")

    with pytest.raises(LedgerError):
        policy.resources(
            _terms(policy, "600000.SH", "SELL", 100, "9.95"),
            _account(lots=[_lot("600000.SH", 100) | {"sellable_date": "2026-12-31"}]),
        )
