"""Order quantities must be a legal lot for the instrument's board.

The paper policy used one uniform lot for every instrument -- ``buy_step = 100``
with a 100-share per-order cap.  That is right for the Shanghai and Shenzhen
main boards and for ChiNext, and wrong for the STAR market, whose minimum single
order is **200 shares** (SSE Trading Rules 6.1.7).  A STAR order of 100 shares
is not something an exchange accepts, so the simulation could propose and
"fill" an order that could never have been placed.

Two things are asserted here that are easy to lose:

* the STAR market gets its 200-share minimum, and a smaller order is refused
  rather than rounded;
* **every other board is untouched.**  The lot is part of the policy manifest, so
  changing it changes the account's binding digest.  Confining the change to the
  boards whose rule actually differs keeps every main-board configuration --
  including the ones this project documents as examples -- byte-identical, so no
  existing account is disturbed by a fix aimed at a board it does not use.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.execution.lot_rules import (
    BSE,
    CHINEXT,
    SH_MAIN,
    STAR,
    SZ_MAIN,
    board_lot_for,
    instrument_code,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import LedgerError, OrderTerms

KNOWN_AT = "2026-09-18T00:00:00+08:00"
TARGET = "2026-09-21"


def _policy(symbol: str):
    return paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY", known_at=KNOWN_AT, instruments=(symbol,)
    )


def _terms(symbol: str, side: str, quantity: int, limit: str = "10.00") -> OrderTerms:
    return OrderTerms(
        symbol, side, quantity, TARGET, f"{TARGET}T10:00:00+08:00",
        f"{TARGET}T15:00:00+08:00", "PAPER_DEFAULT_POLICY", "cal", "B@1", limit,
        f"{TARGET}T15:00:00+08:00", "timing", None, None, "alloc",
    )


def _account(cash: str = "1000000.00") -> dict:
    return {
        "origin": "PAPER_DEFAULT", "account_id": "paper-account-lot", "cash": cash,
        "available_cash": cash, "initial_cash": cash, "version": 2,
        "_read_at": f"{TARGET}T10:00:00+08:00", "lots": [], "orders": {},
        "policy_bindings": {}, "calendar_bindings": {},
    }


# --- 1. the board table -----------------------------------------------------


@pytest.mark.parametrize(
    "instrument,board,minimum",
    [
        ("600000.SH", "SH_MAIN", 100), ("601398.SH", "SH_MAIN", 100),
        ("603259.SH", "SH_MAIN", 100), ("605499.SH", "SH_MAIN", 100),
        ("000001.SZ", "SZ_MAIN", 100), ("002594.SZ", "SZ_MAIN", 100),
        ("300750.SZ", "CHINEXT", 100), ("301029.SZ", "CHINEXT", 100),
        ("688001.SH", "STAR", 200), ("688981.SH", "STAR", 200),
        ("689009.SH", "STAR", 200),
        ("430047.BJ", "BSE", 100), ("830799.BJ", "BSE", 100), ("871981.BJ", "BSE", 100),
    ],
)
def test_each_board_is_identified_with_its_minimum(instrument, board, minimum) -> None:
    lot = board_lot_for(instrument)

    assert lot.board == board
    assert lot.min_quantity == minimum
    assert lot.source, "every lot must cite where it comes from"


def test_both_identifier_forms_resolve_to_the_same_board() -> None:
    """Configuration uses ``600000.SH``; market data uses ``CN.SH.600000``."""
    for short, canonical in (
        ("600000.SH", "CN.SH.600000"), ("000001.SZ", "CN.SZ.000001"),
        ("688001.SH", "CN.SH.688001"),
    ):
        assert board_lot_for(short) == board_lot_for(canonical)


def test_the_lot_table_matches_the_rules_it_cites() -> None:
    """Restate the table, so a silent edit to a lot has to edit this too."""
    assert (SH_MAIN.min_quantity, SH_MAIN.step) == (100, 100)
    assert (SZ_MAIN.min_quantity, SZ_MAIN.step) == (100, 100)
    assert (CHINEXT.min_quantity, CHINEXT.step) == (100, 100)
    assert (STAR.min_quantity, STAR.step) == (200, 1)
    assert (BSE.min_quantity, BSE.step) == (100, 1)


def test_the_code_is_read_from_either_form() -> None:
    assert instrument_code("600000.SH") == "600000"
    assert instrument_code("CN.SH.600000") == "600000"
    assert instrument_code("cn.sh.688001") == "688001"


@pytest.mark.parametrize("bad", ["SYN-A", "60000", "6000000", "", None, 600000, "CN.SH.680001"])
def test_an_unrecognised_code_fails_closed(bad) -> None:
    """Guessing a lot is worse than refusing: the wrong lot is an illegal order.

    ``CN.SH.680001`` is deliberately here: it begins with 68 but is not a STAR
    prefix, so it must not be swept into the STAR lot by a loose match.
    """
    with pytest.raises(LedgerError) as failure:
        board_lot_for(bad)

    assert failure.value.code == "INSTRUMENT_BOARD_UNKNOWN"


def test_an_unrecognised_instrument_cannot_build_a_policy() -> None:
    with pytest.raises(LedgerError) as failure:
        _policy("SYN-A")

    assert failure.value.code == "INSTRUMENT_BOARD_UNKNOWN"


# --- 2. the STAR market gets its own minimum -------------------------------


def test_the_star_market_rule_is_two_hundred_shares() -> None:
    rule = _policy("688001.SH").rule_for_instrument("688001.SH")

    assert rule.buy_step == 200
    assert rule.max_quantity == 200
    assert rule.max_position == 200


def test_a_star_order_below_the_minimum_is_refused_not_rounded() -> None:
    """Rounding 100 up to 200 would place an order the model did not ask for."""
    policy = _policy("688001.SH")

    with pytest.raises(LedgerError) as failure:
        policy.resources(_terms("688001.SH", "BUY", 100), _account())

    assert failure.value.code == "PAPER_DEFAULT_RESOURCE_BOUND_FAILED"


def test_a_star_order_at_the_minimum_is_bounded() -> None:
    """200 shares at 10.00 is 2000.00 of gross plus 5.02 of fees."""
    policy = _policy("688001.SH")

    resources = policy.resources(_terms("688001.SH", "BUY", 200), _account())

    assert resources.cash == Decimal("2005.02")
    assert resources.shares == 0


# --- 3. every other board is untouched -------------------------------------


@pytest.mark.parametrize("symbol", ["600000.SH", "CN.SH.600000", "000001.SZ", "300750.SZ", "430047.BJ"])
def test_the_other_boards_keep_the_hundred_share_lot(symbol: str) -> None:
    """Including Beijing, whose 1-share increment the policy does not need.

    The policy pins its per-order cap to the board minimum, so the only quantity
    it can produce *is* the minimum -- 100 shares for Beijing, which is legal.
    """
    rule = _policy(symbol).rule_for_instrument(symbol)

    assert (rule.buy_step, rule.max_quantity, rule.max_position) == (100, 100, 100)


def test_a_main_board_rule_is_byte_identical_to_what_it_was() -> None:
    """The scoping claim, stated as the thing that actually matters.

    The rule enters the policy manifest, so changing it would change every
    main-board account's binding digest.  The literal below is the rule the
    hand-written digest baseline carries (``test_binding_digest_contract``), so
    this equality is what makes "no existing account is disturbed" true rather
    than merely intended.
    """
    rule = _policy("CN.SH.600000").rule_for_instrument("CN.SH.600000")

    assert {
        "buy_step": rule.buy_step,
        "instrument_id": rule.instrument_id,
        "lower": rule.lower,
        "max_position": rule.max_position,
        "max_quantity": rule.max_quantity,
        "upper": rule.upper,
    } == {
        "buy_step": 100,
        "instrument_id": "CN.SH.600000",
        "lower": "0.01",
        "max_position": 100,
        "max_quantity": 100,
        "upper": "100000.00",
    }


def test_a_star_configuration_does_change_the_identity() -> None:
    """The other half of the scoping claim: where the rule differs, so does the
    binding, because the account really does execute differently."""
    from aq_next.paper_profile import policy_binding_digest

    main = _policy("600000.SH").manifest()
    star = _policy("688001.SH").manifest()

    assert policy_binding_digest(main) != policy_binding_digest(star)
