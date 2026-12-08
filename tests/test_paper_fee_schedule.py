"""The versioned simulation fee schedule, pinned to its official basis.

The schedule is a *simulation assumption*, not a live broker quote, but the
rates inside it are the currently-effective statutory ones and must not drift
back to remembered values.  Three things were wrong before this test existed:

* stamp duty was charged at 1 per mille.  MOF/STA Announcement 2023 No.39
  halved it to 0.5 per mille with effect from 2023-08-28, and that announcement
  is still in force -- so the *stamp duty line* was exactly double what it
  should be.  That is a statement about one component, not about the total: on
  a 1000.00 gross the old sell total was 1.30 (0.30 commission + 1.00 duty) and
  the correct total is 5.51 (5.00 floored commission + 0.01 transfer + 0.50
  duty), which is not double anything.  Reading "2x" as a total-fee claim is
  the confusion this note exists to prevent.
* the transfer fee (ChinaClear, 0.01 per mille, both sides, since 2022-04-29)
  was missing entirely -- so both sides were undercharged.
* the 5.00 commission minimum was missing -- so small orders were undercharged
  by far more than the duty error: 0.30 instead of 5.00 on the commission line
  alone.
* there was no commission minimum, and there was no versioning at all: one
  pair of rates was applied to every trade date, so a sell dated 2023-06-01
  was charged the post-2023 stamp duty.

The assertions are on the fee the policy actually computes for a known gross,
so a rate change has to be deliberate and has to update this file.
"""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal

import pytest

from aq_next.execution.fee_schedule import (
    CN_A_SHARE_PAPER_FEE_SCHEDULE,
    fee_schedule_document,
    select_fee_schedule_version,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import LedgerError, OrderTerms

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

# A trade dated after the last certified change.
CURRENT_DATE = "2026-09-21"
# Inside 2022-04-29 .. 2023-08-27, i.e. before the stamp duty was halved.
BEFORE_THE_HALVING = "2023-06-01"
# Before the transfer fee was cut to 0.01 per mille.
BEFORE_THE_SCHEDULE = "2021-06-01"

# gross 1000.00 -> commission floored to 5.00, transfer 0.00995 -> 0.01
EXPECTED_BUY_FEE = "5.01"
# the same two, plus 0.50 of stamp duty at 0.5 per mille
EXPECTED_SELL_FEE = "5.51"
# the same two, plus 1.00 of stamp duty at 1 per mille
EXPECTED_SELL_FEE_BEFORE_THE_HALVING = "6.01"

# gross 20000.00 -> commission 6.00, which is *above* the minimum, so the rate
# is what is being measured rather than the floor.
LARGE_GROSS = "20000.00"
EXPECTED_BUY_FEE_LARGE = "6.20"   # 6.00 commission + 0.20 transfer
EXPECTED_SELL_FEE_LARGE = "16.20"  # the same, plus 10.00 stamp duty


class _MutableClock:
    """A test clock whose reading can be advanced between confirmations."""

    def __init__(self, value: str) -> None:
        self.value = value

    def __call__(self):
        from aq_next.persistence.ledger import ClockReading

        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def _policy():
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=KNOWN_AT, instruments=("600000.SH",)
    )


def _terms(side: str, day: str = CURRENT_DATE, quantity: int = 100) -> OrderTerms:
    return OrderTerms(
        "600000.SH", side, quantity, day, f"{day}T10:00:00+08:00",
        f"{day}T15:00:00+08:00", "PAPER_DEFAULT_POLICY", "cal", "B@1", "10.00",
        f"{day}T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _evidence(day: str = CURRENT_DATE, price: str = "10.00") -> dict:
    return {
        "origin": "OBSERVED_FREE", "instrument_id": "600000.SH", "target_date": day,
        "price_basis": "RAW", "policy_id": "PAPER_DEFAULT_POLICY",
        "available_at": f"{day}T10:01:00+08:00",
        "kind": "EVENT", "price": price, "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED", "liquidity_basis": "TRADE", "executable_quantity": 100,
        "occurred_at": f"{day}T10:00:00+08:00", "event_reference": "eastmoney:600000:1",
        "timing_policy_id": "INTRADAY_QUALIFIED_MARKET_EVENT@1", "execution_policy_digest": "digest",
    }


def _fee(side: str, price: str = "10.00", day: str = CURRENT_DATE) -> str:
    return _policy().fee(_terms(side, day), Decimal(price), _evidence(day, price))


# --- 1. the current rates ---------------------------------------------------


def test_the_buy_fee_is_the_commission_minimum_plus_the_transfer_fee() -> None:
    assert _fee("BUY") == EXPECTED_BUY_FEE


def test_the_sell_fee_adds_stamp_duty_at_the_current_rate() -> None:
    """0.5 per mille, not 1: charging 1 made this 6.01 instead of 5.51."""
    assert _fee("SELL") == EXPECTED_SELL_FEE


# --- 2. the minimum is on the commission line, not on the total -------------


def test_the_commission_minimum_does_not_floor_the_whole_total() -> None:
    """A total-level floor would produce 5.00 on both sides; the real answer
    keeps the transfer fee and the stamp duty outside the minimum.

    gross 1000.00 -> commission 0.30 is below the 5.00 minimum, so the
    commission becomes 5.00 and the other charges are added on top:
    BUY 5.00 + 0.01 = 5.01, SELL 5.00 + 0.01 + 0.50 = 5.51.
    """
    buy, sell = _fee("BUY"), _fee("SELL")

    assert buy == EXPECTED_BUY_FEE, "the commission minimum was not applied"
    assert sell == EXPECTED_SELL_FEE, "the commission minimum was not applied"
    assert buy != "5.00", "the minimum is flooring the total instead of the commission"
    assert sell != "5.00", "the minimum is flooring the total instead of the commission"


def test_the_minimum_stops_binding_once_the_rate_is_larger() -> None:
    """At gross 20000.00 the rate gives 6.00 of commission, above the floor."""
    buy = _fee("BUY", price="200.00")

    assert buy == EXPECTED_BUY_FEE_LARGE
    assert Decimal(buy) > Decimal("5.00"), "the floor is still overriding the rate"


# --- 3. the version in force is chosen by the trade date --------------------


def test_a_sell_before_the_2023_halving_is_charged_the_older_stamp_duty() -> None:
    """The whole point of versioning: history must not be repriced.

    财政部 税务总局公告 2023 年第 39 号 took effect on 2023-08-28.  A sell dated
    2023-06-01 was charged 1 per mille then, so it is charged 1 per mille here.
    """
    early = _fee("SELL", day=BEFORE_THE_HALVING)
    current = _fee("SELL")

    assert early == EXPECTED_SELL_FEE_BEFORE_THE_HALVING
    assert current == EXPECTED_SELL_FEE
    assert early != current, "both dates are being charged the same stamp duty"


def test_the_buy_side_is_unaffected_by_the_stamp_duty_change() -> None:
    """Only the sell side pays stamp duty, so the halving must not move a buy."""
    assert _fee("BUY", day=BEFORE_THE_HALVING) == _fee("BUY")


def test_a_trade_date_before_the_schedule_is_refused_rather_than_guessed() -> None:
    """Before 2022-04-29 the transfer fee basis is not certified here."""
    with pytest.raises(LedgerError) as failure:
        _fee("BUY", day=BEFORE_THE_SCHEDULE)

    assert failure.value.code == "PAPER_DEFAULT_FEE_VERSION_NOT_CERTIFIED"


def test_the_versions_tile_the_calendar_without_overlap_or_gap() -> None:
    ordered = sorted(CN_A_SHARE_PAPER_FEE_SCHEDULE, key=lambda version: version.effective_from)

    assert ordered[0].effective_from == "2022-04-29"
    for earlier, later in zip(ordered, ordered[1:]):
        assert earlier.effective_until_exclusive == later.effective_from
    assert ordered[-1].effective_until_exclusive is None


def test_a_date_selects_the_version_that_covers_it() -> None:
    assert select_fee_schedule_version("2022-04-29").version == "2022-04-29"
    assert select_fee_schedule_version("2023-08-27").version == "2022-04-29"
    assert select_fee_schedule_version("2023-08-28").version == "2023-08-28"
    assert select_fee_schedule_version("2099-01-01").version == "2023-08-28"


# --- 4. the transfer fee is real and charged on both sides ------------------


def test_the_transfer_fee_is_charged_on_both_sides() -> None:
    """At gross 20000.00 the commission is 6.00, so the 0.20 of transfer fee
    is what separates the answer from commission alone."""
    policy = _policy()
    commission_only = Decimal("6.00")

    buy = Decimal(_fee("BUY", price="200.00"))
    sell = Decimal(_fee("SELL", price="200.00"))

    assert buy == commission_only + Decimal("0.20")
    assert sell == commission_only + Decimal("0.20") + Decimal("10.00")


# --- 5. no far-future sentinel stands in for an open-ended claim ------------


def test_no_version_claims_a_far_future_end_date() -> None:
    """``None`` means "no announced end date", not "valid until 2099"."""
    document = fee_schedule_document()

    for version in document["versions"]:
        until = version["effective_until_exclusive"]
        assert until is None or until < "2099-01-01", (
            f"version {version['version']} uses {until} as an open-ended sentinel"
        )
    assert document["versions"][-1]["effective_until_exclusive"] is None


def test_every_rate_carries_its_source_and_whether_it_is_an_assumption() -> None:
    """A number without provenance cannot be checked against the law."""
    document = fee_schedule_document()

    for version in document["versions"]:
        for term in version["terms"]:
            assert term["source_id"], f"{term['economic_fee_id']} has no source key"
            assert term["source"], f"{term['economic_fee_id']} has no citation text"
            assert term["source_id"].isascii(), (
                "the bound source key must be ASCII: the digest rule and the "
                "ledger's canonicaliser disagree on non-ASCII manifest values"
            )
            assert term["published_at"], f"{term['economic_fee_id']} has no published date"
            assert type(term["assumption"]) is bool
            assert term["basis"] == "GROSS_NOTIONAL_QUANTITY_X_PRICE"
    # The commission is the one negotiated term, so it is the one flagged.
    commission = document["versions"][-1]["terms"][0]
    assert commission["economic_fee_id"] == "commission"
    assert commission["assumption"] is True
    assert commission["minimum"] == "5.00"
    for term in document["versions"][-1]["terms"][1:]:
        assert term["assumption"] is False, (
            f"{term['economic_fee_id']} is statutory and must not be marked assumed"
        )


# --- 6. the components behind the total reach the ledger --------------------


def test_the_breakdown_names_each_component_separately() -> None:
    """A TOTAL is a display convenience; the parts are the fee semantics.

    This is what makes the 5.00 minimum explicable: it floored the commission
    line, and the transfer fee sits outside it rather than being absorbed.
    """
    total, lines = _policy().fee_breakdown(
        _terms("BUY"), Decimal("10.00"), _evidence()
    )

    assert dict(lines) == {"commission": "5.00", "transfer_fee": "0.01"}
    assert total == Decimal(EXPECTED_BUY_FEE)
    assert sum(Decimal(value) for _, value in lines) == total


def test_the_sell_breakdown_carries_the_stamp_duty_as_its_own_line() -> None:
    total, lines = _policy().fee_breakdown(
        _terms("SELL"), Decimal("10.00"), _evidence()
    )

    assert dict(lines) == {"commission": "5.00", "transfer_fee": "0.01", "stamp_duty": "0.50"}
    assert total == Decimal(EXPECTED_SELL_FEE)


def test_the_breakdown_is_selected_by_the_trade_date_like_the_total() -> None:
    """The historical version must be visible in the parts, not only the sum."""
    total, lines = _policy().fee_breakdown(
        _terms("SELL", day=BEFORE_THE_HALVING), Decimal("10.00"), _evidence(BEFORE_THE_HALVING)
    )

    assert dict(lines)["stamp_duty"] == "1.00"
    assert total == Decimal(EXPECTED_SELL_FEE_BEFORE_THE_HALVING)


def test_a_filled_order_records_the_breakdown_beside_the_total(tmp_path) -> None:
    """End to end: the ledger keeps the named parts, not just one number."""
    from datetime import datetime

    from aq_next.execution.coordinator import PaperCoordinator
    from aq_next.persistence.ledger import (
        INTRADAY_MARKET_EVENT_TIMING,
        ClockReading,
        PaperLedgerStore,
    )

    day = "2026-09-21"
    clock = _MutableClock(f"{day}T10:00:00+08:00")
    policy = paper_default_policy_from_config(
        policy_id="paper@1", known_at=KNOWN_AT, instruments=("600000.SH",)
    )
    ledger = PaperLedgerStore(
        tmp_path / "paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"calendar@1": (day, "2026-09-22")},
        clock=clock,
    )
    ledger.initialize("fee-breakdown-account", "100000.00", origin="PAPER_DEFAULT")
    receipt = ledger.bind_execution_policy(
        "bind", ledger.snapshot()["version"],
        policy=policy, calendar_id="calendar@1", calendar_days=(day, "2026-09-22"),
    )
    ledger.control("resume", receipt["version"], "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=ledger.profile_lease)
    accepted = coordinator.submit_manual_order(
        command_key="manual", instrument_id="600000.SH", side="BUY", quantity=100,
        limit_price="10.00", target_date=day, policy_id="paper@1", calendar_id="calendar@1",
    )
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    event = {
        "origin": "OBSERVED_FREE", "instrument_id": "600000.SH", "target_date": day,
        "price_basis": "RAW", "policy_id": "paper@1",
        "available_at": f"{day}T10:01:30+08:00",
        "kind": "EVENT", "price": "10.00", "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED", "liquidity_basis": "TRADE", "executable_quantity": 100,
        "occurred_at": f"{day}T10:01:00+08:00", "event_reference": "eastmoney:600000:10.00",
        "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
        "execution_policy_digest": order["execution_policy_digest"],
    }
    clock.value = f"{day}T10:02:00+08:00"

    filled = coordinator.confirm("fill", accepted["order_id"], event)

    assert filled["state"] == "FILLED"
    assert filled["result"]["fees"] == "5.01"
    assert filled["result"]["fee_lines"] == {"commission": "5.00", "transfer_fee": "0.01"}
