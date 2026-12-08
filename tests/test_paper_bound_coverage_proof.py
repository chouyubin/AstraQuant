"""The single-point bound must *prove* it covers the domain, not assume it.

``paper_default_policy`` evaluates one price per request -- the limit -- because
enumerating the accepted range made every realistic sell fail with
``COMPUTATION_LIMIT``.  That is only sound if the evaluated price is the worst
price in the domain confirmation actually accepts:

    D   the prices ``ledger.confirm`` takes: ``p <= limit`` for a BUY,
        ``p >= limit`` for a SELL, inside the rule's ``[lower, upper]`` band.
    C   the prices the bound evaluates.  Here: ``{limit}``.
    R   the reservation, which must bound the worst outcome over all of ``D``.

The previous fix carried that argument as a comment.  ``core.covering`` now
derives it from the fee profile and the engine refuses an unverifiable claim
with ``BOUND_COVERAGE_UNPROVEN``, so this file tests three things:

1. the honest case -- the certificate names ``D`` and ``C``, and the monotonicity
   that makes ``C`` sufficient is re-derived rather than trusted;
2. the dishonest case -- a claim that does not hold is *refused*, including when
   the fee expression is made non-monotone on purpose;
3. the end-to-end consequences -- a better price fills, a worse price does not,
   and a sell whose fees exceed its proceeds really does reserve the gap.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from aq_next.core import (
    Charge,
    FeeLine,
    FeeProfile,
    FeeScope,
    FeeUniverse,
    Fixed,
    GrossRate,
    MonotoneCoverageClaim,
    Rounding,
    Scale,
    compute_resource_bound,
    verify_resource_bound,
)
from aq_next.core.covering import CoverageUnproven, check_coverage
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


class _Clock:
    value = f"{TARGET}T10:00:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def _policy(symbol: str = SYMBOL):
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=KNOWN_AT, instruments=(symbol,)
    )


def _terms(policy, side: str, limit: str, quantity: int = QUANTITY, target_date: str = TARGET) -> OrderTerms:
    return OrderTerms(
        SYMBOL, side, quantity, target_date, f"{target_date}T10:00:00+08:00",
        f"{target_date}T15:00:00+08:00", policy.policy_id, "cal", "B@1", limit,
        f"{target_date}T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _lot(quantity: int = QUANTITY) -> dict:
    return {
        "instrument_id": SYMBOL, "quantity": quantity, "cost": "1000.00",
        "sellable_date": TARGET, "order_id": "O-1",
    }


def _account(*, lots=(), cash="1000000.00", initial_cash=None) -> dict:
    return {
        "origin": "PAPER_DEFAULT",
        "account_id": "paper-account-coverage",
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


# --- 1. the certificate names D and C, and the cover is re-derived -----------


def test_the_certificate_records_the_covered_domain_and_the_evaluated_point() -> None:
    policy = _policy()
    request, profile, context = policy._inputs(_terms(policy, "BUY", "10.00"), _account())

    result = compute_resource_bound(request, profile, context)
    coverage = result.certificate.coverage

    assert coverage is not None
    # D is the whole accepted range below the limit, not just the limit.
    assert coverage.covered_lower == "0.01"
    assert coverage.covered_upper == "10.00"
    # C is the single worst price, and it is the end of D the direction implies.
    assert coverage.evaluated_prices == ("10.00",)
    assert coverage.attained_at == "10.00"
    assert coverage.direction == "NON_DECREASING"
    assert coverage.basis == "OBJECTIVE_NON_DECREASING_IN_PRICE"
    assert result.cash_required == Decimal("1005.01")


def test_the_sell_certificate_uses_the_low_end_of_the_domain() -> None:
    policy = _policy()
    request, profile, context = policy._inputs(
        _terms(policy, "SELL", "10.00"), _account(lots=[_lot()])
    )

    coverage = compute_resource_bound(request, profile, context).certificate.coverage

    assert coverage.direction == "NON_INCREASING"
    assert coverage.covered_lower == "10.00"
    assert coverage.covered_upper == "100000.00"
    assert coverage.attained_at == "10.00"


def test_the_verification_report_says_how_the_domain_was_covered() -> None:
    """A one-price evaluation must not report itself as a plain full enumeration."""
    policy = _policy()
    request, profile, context = policy._inputs(_terms(policy, "BUY", "10.00"), _account())
    candidate = compute_resource_bound(request, profile, context)

    report = verify_resource_bound(request, profile, context, candidate)

    assert report.status == "MATCHED"
    assert report.checked_scope == "FULL_DOMAIN_BY_COVERAGE_PROOF[OBJECTIVE_NON_DECREASING_IN_PRICE]"


# --- 2. an unverifiable claim is refused, never trusted ----------------------


def _profile_with_expression(expression, *, rounding: Rounding | None = None) -> FeeProfile:
    scope = FeeScope(("CN",), ("A_SHARE_EQUITY",), "SELL", "CNY", "PAPER_DEFAULT_ONLY")
    return FeeProfile(
        "probe-sell",
        scope,
        "2022-04-29",
        None,
        KNOWN_AT,
        ("commission",),
        FeeUniverse(scope, "2022-04-29", None, ("commission",), ("commission:minimum", "commission:maximum")),
        (FeeLine("commission", "commission", Charge(("commission",), expression, rounding or Rounding("0.01", "CEILING"))),),
        (),
        Rounding("0.01", "EXACT"),
    )


def test_a_fee_that_grows_faster_than_the_gross_is_refused() -> None:
    """A 200% rate would make ``fee - gross`` rise with the price."""
    profile = _profile_with_expression(GrossRate("2.0"))

    with pytest.raises(CoverageUnproven) as failure:
        check_coverage(
            claim=MonotoneCoverageClaim("10.00", "100000.00", "NON_INCREASING"),
            profile=profile,
            side="SELL",
            quantity=QUANTITY,
            evaluated=(Decimal("10.00"),),
        )

    assert failure.value.code == "BOUND_COVERAGE_UNPROVEN"


def test_a_rounding_quantum_wider_than_the_price_step_is_refused() -> None:
    """The headroom check is quantitative, and it can fail.

    A whole-yuan CEILING on a one-share sell can gain 1.00 of fee over a price
    step that only adds 0.01 of gross, so the endpoint is not provably the worst
    price and the bound must refuse rather than guess.
    """
    profile = _profile_with_expression(GrossRate("0.0003"), rounding=Rounding("1", "CEILING"))

    with pytest.raises(CoverageUnproven) as failure:
        check_coverage(
            claim=MonotoneCoverageClaim("10.00", "100000.00", "NON_INCREASING"),
            profile=profile,
            side="SELL",
            quantity=1,
            evaluated=(Decimal("10.00"),),
        )

    assert failure.value.code == "BOUND_COVERAGE_UNPROVEN"


def test_a_claim_that_does_not_evaluate_the_worst_end_is_refused() -> None:
    """C must contain the end of D that the direction names."""
    policy = _policy()
    request, profile, context = policy._inputs(_terms(policy, "BUY", "10.00"), _account())

    with pytest.raises(CoverageUnproven) as failure:
        check_coverage(
            claim=MonotoneCoverageClaim("0.01", "10.00", "NON_DECREASING"),
            profile=profile,
            side="BUY",
            quantity=QUANTITY,
            evaluated=(Decimal("5.00"),),
        )

    assert failure.value.code == "BOUND_COVERAGE_UNPROVEN"


def test_a_claim_with_the_wrong_direction_is_refused() -> None:
    policy = _policy()
    _, profile, _ = policy._inputs(_terms(policy, "BUY", "10.00"), _account())

    with pytest.raises(CoverageUnproven):
        check_coverage(
            claim=MonotoneCoverageClaim("0.01", "10.00", "NON_INCREASING"),
            profile=profile,
            side="BUY",
            quantity=QUANTITY,
            evaluated=(Decimal("10.00"),),
        )


def test_a_narrow_rounding_headroom_still_admits_the_shipped_profile() -> None:
    """The cent grid must be wide enough for the shipped rates at the minimum lot.

    This is the quantitative part of the SELL argument: over one price step the
    gross gains ``quantity * 0.01`` and the fee can gain at most the rounding
    headroom plus its own rate.  At the shipped 100-share lot there is ample
    room; the check exists so a future rate change cannot quietly eat it.
    """
    policy = _policy()
    _, profile, _ = policy._inputs(_terms(policy, "SELL", "10.00"), _account(lots=[_lot()]))

    basis = check_coverage(
        claim=MonotoneCoverageClaim("10.00", "100000.00", "NON_INCREASING"),
        profile=profile,
        side="SELL",
        quantity=QUANTITY,
        evaluated=(Decimal("10.00"),),
    )

    assert basis == "OBJECTIVE_NON_INCREASING_IN_PRICE"


# --- 3. the product path: better price fills, worse price does not ----------


CALENDAR_DAYS = (TARGET, "2026-09-22", "2026-09-23")
SELL_DAY = "2026-09-22"


def _ledger(tmp_path, cash: str):
    clock = _Clock()
    policy = paper_default_policy_from_config(
        policy_id="paper@1", known_at=KNOWN_AT, instruments=(SYMBOL,)
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"calendar@1": CALENDAR_DAYS},
        clock=clock,
    )
    ledger.initialize("paper-account-coverage", cash, origin="PAPER_DEFAULT")
    receipt = ledger.bind_execution_policy(
        "bind", ledger.snapshot()["version"],
        policy=policy, calendar_id="calendar@1", calendar_days=CALENDAR_DAYS,
    )
    ledger.control("resume", receipt["version"], "resume")
    return ledger, clock, policy, PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)


def _submit(coordinator, side: str, limit: str, *, target_date: str = TARGET, quantity: int = QUANTITY):
    return coordinator.submit_manual_order(
        command_key=f"manual-{side}-{limit}-{target_date}", instrument_id=SYMBOL, side=side,
        quantity=quantity, limit_price=limit, target_date=target_date,
        policy_id="paper@1", calendar_id="calendar@1",
    )


def _event(ledger, order_id: str, price: str, *, target_date: str = TARGET) -> dict:
    order = ledger.snapshot()["orders"][order_id]
    value = _evidence(price)
    value.update(
        instrument_id=SYMBOL, policy_id="paper@1", target_date=target_date,
        execution_policy_digest=order["execution_policy_digest"],
        occurred_at=f"{target_date}T10:01:00+08:00",
        available_at=f"{target_date}T10:01:30+08:00",
        event_reference=f"eastmoney:{SYMBOL}:{target_date}:{price}",
    )
    return value


@pytest.mark.parametrize("price,expected", [("10.00", "FILLED"), ("9.90", "FILLED"), ("10.10", "NO_FILL")])
def test_a_buy_fills_at_or_below_its_limit_only(tmp_path, price: str, expected: str) -> None:
    ledger, clock, policy, coordinator = _ledger(tmp_path, "5025.05")
    accepted = _submit(coordinator, "BUY", "10.00")
    clock.value = f"{TARGET}T10:02:00+08:00"

    result = coordinator.confirm("fill", accepted["order_id"], _event(ledger, accepted["order_id"], price))

    assert result["state"] == expected, f"limit 10.00 BUY at {price} must be {expected}"


def _with_a_sellable_lot(tmp_path, cash: str):
    """Buy on the first day, so the lot is sellable on the next one."""
    ledger, clock, policy, coordinator = _ledger(tmp_path, cash)
    seeded = _submit(coordinator, "BUY", "9.00")
    clock.value = f"{TARGET}T10:02:00+08:00"
    filled = coordinator.confirm("seed-fill", seeded["order_id"], _event(ledger, seeded["order_id"], "9.00"))
    assert filled["state"] == "FILLED"
    clock.value = f"{SELL_DAY}T10:00:00+08:00"
    return ledger, clock, policy, coordinator


@pytest.mark.parametrize("price,expected", [("10.00", "FILLED"), ("10.10", "FILLED"), ("9.90", "NO_FILL")])
def test_a_sell_fills_at_or_above_its_limit_only(tmp_path, price: str, expected: str) -> None:
    """The mirror of the buy rule: for a sell, "better" means a higher price."""
    ledger, clock, policy, coordinator = _with_a_sellable_lot(tmp_path, "10000.00")

    accepted = _submit(coordinator, "SELL", "10.00", target_date=SELL_DAY)
    clock.value = f"{SELL_DAY}T10:02:00+08:00"
    result = coordinator.confirm(
        "sell", accepted["order_id"], _event(ledger, accepted["order_id"], price, target_date=SELL_DAY)
    )

    assert result["state"] == expected, f"limit 10.00 SELL at {price} must be {expected}"


def test_a_sell_whose_fees_exceed_its_proceeds_reserves_the_gap(tmp_path) -> None:
    """A zero-cash sell is not free: 100 shares at 0.01 raise 1.00 but cost 5.02.

    The gap is 4.02.  A bound hard-coded to zero for every sell would report no
    cash requirement at all and let the account go negative.
    """
    ledger, clock, policy, coordinator = _with_a_sellable_lot(tmp_path, "10000.00")
    account = {**ledger.snapshot(), "_read_at": f"{SELL_DAY}T10:00:00+08:00"}

    gap = policy.resources(_terms(policy, "SELL", "0.01", target_date=SELL_DAY), account).cash

    assert gap == Decimal("4.02")
    assert gap > 0, "a sell whose fees exceed its proceeds must reserve the difference"


def test_a_sell_is_still_free_when_its_proceeds_cover_the_fees(tmp_path) -> None:
    ledger, clock, policy, coordinator = _with_a_sellable_lot(tmp_path, "10000.00")
    account = {**ledger.snapshot(), "_read_at": f"{SELL_DAY}T10:00:00+08:00"}

    assert policy.resources(_terms(policy, "SELL", "10.00", target_date=SELL_DAY), account).cash == Decimal("0.00")
