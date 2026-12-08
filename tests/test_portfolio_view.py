from copy import deepcopy
from datetime import datetime
from decimal import Decimal
from decimal import localcontext

import pytest

from aq_next.portfolio_view import indicative_portfolio
from aq_next.market_terminal import MarketTerminal
from test_credit_ledger_short import (
    _accept_short_command, _apply_full_short_return, _integrated_store, _store,
)
from test_credit_reducer import _command, _event
from test_market_terminal import FakeProvider

AT = datetime.fromisoformat("2026-09-22T16:00:00+08:00")
CREDIT_NOW = datetime.fromisoformat("2026-09-24T11:01:00+08:00")


def _ledger():
    return {"version": 13, "cash": "5000.00", "available_cash": "2000.00",
            "lots": [{"instrument_id": "CN.SH.600000", "quantity": 100, "cost": "905.00"},
                     {"instrument_id": "CN.SH.600000", "quantity": 100, "cost": "955.00"}]}


def _marks():
    return {"CN.SH.600000": {"instrument_id": "CN.SH.600000", "price": "10.12",
                             "as_of": "2026-09-22T15:00:00+08:00", "provider": "controlled",
                             "cache_age_seconds": 10, "display_only": True, "execution_evidence": False}}


def test_full_estimate_groups_lots_and_does_not_deduct_reserved_cash_twice():
    ledger, marks = _ledger(), _marks()
    before = deepcopy((ledger, marks))
    with localcontext() as context:
        context.prec = 3
        result = indicative_portfolio(ledger, marks, now=AT)
    assert result["net_asset_estimate"] == "7024.00"
    assert result["market_value_estimate"] == "2024.00"
    assert result["unrealized_pnl_estimate"] == "164.00"
    assert result["positions"][0]["quantity"] == 200
    assert result["ledger_version"] == 13
    assert result["display_only"] is True and result["execution_authority"] is False
    assert (ledger, marks) == before


def _clock_status(lower="2026-09-22T10:00:00+08:00", upper="2026-09-22T10:00:01+08:00"):
    return {"trusted": True, "provider": "CONTROLLED_CLOCK",
            "reading": {"lower": lower, "upper": upper, "origin": "CONTROLLED_CLOCK"}}


def test_cash_projection_has_per_lot_details_and_t1_reservations():
    ledger = _ledger()
    ledger["lots"][0].update(order_id="buy1", sellable_date="2026-09-22")
    ledger["lots"][1].update(order_id="buy2", sellable_date="2026-09-23")
    ledger["orders"] = {"sell": {"state": "ACCEPTED", "terms": {"side": "SELL"},
                                 "lot_allocations": [{"lot_id": "buy1", "quantity": 40}]}}
    before = deepcopy(ledger)
    view = indicative_portfolio(ledger, _marks(), now=AT, clock_status=_clock_status())
    position = view["positions"][0]
    assert position["quantity"] == 200 and position["cost"] == "1860.00"
    assert position["available_quantity"] == 60 and position["reserved_quantity"] == 40
    assert [(lot["lot_id"], lot["cost"], lot["available_quantity"]) for lot in position["lots"]] == [
        ("buy1", "905.00", 60), ("buy2", "955.00", 0)]
    assert view["availability"]["origin"] == "CONTROLLED_CLOCK"
    assert ledger == before


@pytest.mark.parametrize("mutation", ["untrusted", "missing", "provider", "naive", "reversed", "rollback", "overreserved", "missing_lot", "recovery"])
def test_display_availability_never_substitutes_host_time_or_hides_bad_reservations(mutation):
    ledger = _ledger()
    for index, lot in enumerate(ledger["lots"]):
        lot.update(order_id=f"buy{index}", sellable_date="2026-09-22")
    ledger["orders"] = {}
    clock = _clock_status()
    if mutation == "untrusted": clock["trusted"] = False
    if mutation == "missing": clock.pop("reading")
    if mutation == "provider": clock["provider"] = "FOREIGN_CLOCK"
    if mutation == "naive": clock["reading"]["lower"] = "2026-09-22T10:00:00"
    if mutation == "reversed": clock["reading"]["upper"] = "2026-09-22T09:59:59+08:00"
    if mutation == "rollback": ledger["last_clock_lower"] = "2026-09-22T11:00:00+08:00"
    if mutation == "recovery": ledger["hard_lock"] = True
    if mutation in {"overreserved", "missing_lot"}:
        ledger["orders"] = {"sell": {"state": "ACCEPTED", "terms": {"side": "SELL"},
            "lot_allocations": [{"lot_id": "buy0" if mutation == "overreserved" else "absent", "quantity": 101}]}}
    view = indicative_portfolio(ledger, _marks(), now=AT, clock_status=clock)
    assert view["availability"]["status"] == "UNAVAILABLE"
    assert all(position["available_quantity"] is None for position in view["positions"])


def test_paid_fees_exclude_trial_fees_and_refuse_partial_unknown_totals():
    ledger = _ledger()
    ledger["orders"] = {
        "fill": {"state": "FILLED", "result": {"fees": "5.00"}},
        "no_fill": {"state": "NO_FILL", "result": {"fees": "99.00"}},
        "cancel": {"state": "CANCELLED", "result": {"fees": "88.00"}},
    }
    view = indicative_portfolio(ledger, _marks(), now=AT)
    assert view["paid_fees"] == {"status": "COMPLETE", "total": "5.00", "filled_order_count": 1}
    ledger["orders"]["missing"] = {"state": "FILLED", "result": {"fees": None}}
    view = indicative_portfolio(ledger, _marks(), now=AT)
    assert view["paid_fees"]["status"] == "INCOMPLETE" and view["paid_fees"]["total"] is None


def test_missing_one_mark_never_yields_partial_account_total_or_zero_pnl():
    ledger = _ledger()
    ledger["lots"].append({"instrument_id": "CN.SZ.000001", "quantity": 100, "cost": "500.00"})
    result = indicative_portfolio(ledger, _marks(), now=AT)
    assert result["status"] == "INCOMPLETE"
    assert result["net_asset_estimate"] is result["unrealized_pnl_estimate"] is None
    assert result["missing_instruments"] == ["CN.SZ.000001"]
    assert result["positions"][0]["market_value_estimate"] == "2024.00"


@pytest.mark.parametrize("field,value", [
    ("instrument_id", "CN.SZ.000001"), ("price", "NaN"), ("price", "0"),
    ("price", "1e99999"), ("price", "-2"), ("cache_age_seconds", 301),
    ("cache_age_seconds", float("nan")), ("cache_age_seconds", True),
    ("as_of", "2026-09-23"), ("as_of", "2026-09-22T17:00:00+08:00"),
    ("as_of", "2026-09-22T10:00:00"), ("display_only", False), ("execution_evidence", True),
])
def test_invalid_stale_or_future_marks_remain_unknown(field, value):
    marks = _marks()
    marks["CN.SH.600000"][field] = value
    result = indicative_portfolio(_ledger(), marks, now=AT)
    assert result["status"] == "INCOMPLETE"
    assert result["net_asset_estimate"] is None


def test_empty_portfolio_has_cash_value_and_unreadable_portfolio_stays_unknown():
    ledger = _ledger()
    ledger["lots"] = []
    assert indicative_portfolio(ledger, {}, now=AT)["net_asset_estimate"] == "5000.00"
    assert indicative_portfolio(ledger, {}, now=AT)["unrealized_pnl_estimate"] == "0.00"
    del ledger["lots"]
    assert indicative_portfolio(ledger, {}, now=AT)["status"] == "UNAVAILABLE"


def test_credit_genesis_shows_only_validated_empty_account_cash(tmp_path):
    store, _path = _store(tmp_path)
    ledger = store.snapshot()
    before = deepcopy(ledger)
    result = indicative_portfolio(ledger, {}, now=AT)
    assert result["status"] == "INDICATIVE"
    assert result["net_asset_estimate"] == "100000.00"
    assert result["credit"]["cash_balance"] == "100000.00"
    assert result["credit"]["free_cash"] == "100000.00"
    assert result["credit"]["open_short_debt_count"] == 0
    assert result["credit"]["reducer_status"] == "NOT_BOUND"
    assert result["display_only"] is True and result["execution_authority"] is False
    assert ledger == before


def test_credit_short_view_uses_replayed_cash_collateral_interest_and_display_mark(tmp_path):
    store, _path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(binding, "2026-09-23", price="10.00", row="short-fill"),
        ),
    )
    ledger = store.snapshot()
    before = deepcopy(ledger)
    marks = {"CN.SH.600000": {
        "instrument_id": "CN.SH.600000", "price": "9.00",
        "as_of": "2026-09-24T11:00:00+08:00", "provider": "controlled",
        "cache_age_seconds": 10, "display_only": True, "execution_evidence": False,
    }}
    result = indicative_portfolio(
        ledger, marks, now=datetime.fromisoformat("2026-09-24T11:01:00+08:00"),
    )
    credit = result["credit"]
    assert result["status"] == "INDICATIVE"
    assert credit["reducer_status"] == "CONNECTED_READ_ONLY"
    assert credit["cash_balance"] == ledger["credit_short_state"]["cash_balance"]
    assert Decimal(credit["free_cash"]) < Decimal(credit["cash_balance"])
    assert credit["restricted_proceeds"] == "1000.00"
    assert credit["margin_locked"] == "1000.00"
    assert credit["open_short_debt_count"] == 1
    assert credit["open_short_liability_estimate"] == "900.00"
    assert credit["unposted_interest_estimate"] == "0.28"
    assert Decimal(result["net_asset_estimate"]) == (
        Decimal(credit["cash_balance"]) - Decimal("900.00") - Decimal("0.28")
    )
    assert result["positions"][0]["side"] == "SHORT"
    assert result["positions"][0]["unrealized_pnl_estimate"] is not None
    assert result["display_only"] is True and result["execution_authority"] is False
    assert ledger == before


def test_credit_short_view_keeps_equity_unknown_without_marks_and_rejects_tampered_cash(tmp_path):
    store, _path, binding = _integrated_store(tmp_path)
    store.apply_credit_short_command(
        "accept-short", 1, _accept_short_command(binding, version=0),
    )
    store.apply_credit_short_command(
        "execute-short", 2,
        _command(
            "EXECUTE_SHORT", "execute-short", 1, order_id="short-1",
            event_record=_event(binding, "2026-09-23", price="10.00", row="short-fill"),
        ),
    )
    ledger = store.snapshot()
    missing = indicative_portfolio(ledger, {}, now=CREDIT_NOW)
    assert missing["status"] == "INCOMPLETE"
    assert missing["credit"]["cash_balance"] is not None
    assert missing["net_asset_estimate"] is None
    assert missing["missing_instruments"] == ["CN.SH.600000"]

    tampered = deepcopy(ledger)
    tampered["credit_short_state"]["cash_balance"] = "999999.00"
    invalid = indicative_portfolio(tampered, _marks(), now=CREDIT_NOW)
    assert invalid["status"] == "UNAVAILABLE"
    assert invalid["unavailable_reason"] == "CREDIT_LEDGER_INVALID"
    assert invalid["net_asset_estimate"] is None


def test_credit_closed_short_view_reconciles_realized_pnl_without_a_mark(tmp_path):
    store, _path, _binding = _integrated_store(tmp_path)
    _apply_full_short_return(store, _binding)
    ledger = store.snapshot()
    result = indicative_portfolio(ledger, {}, now=AT)
    assert result["status"] == "INDICATIVE"
    assert result["credit"]["open_short_debt_count"] == 0
    assert Decimal(result["credit"]["realized_pnl_estimate"]) == (
        Decimal(result["credit"]["cash_balance"]) - Decimal("100000.00")
    )
    assert result["net_asset_estimate"] == result["credit"]["cash_balance"]


def test_reading_marks_does_not_fetch_or_refresh_cache_and_returns_detached_objects():
    seconds = [1.0]
    provider = FakeProvider()
    terminal = MarketTerminal(provider, clock=lambda: seconds[0])
    assert terminal.cached_marks() == {}
    terminal.read("600519.SH")
    seconds[0] = 10
    marks = terminal.cached_marks()
    assert marks["CN.SH.600519"]["cache_age_seconds"] == 9
    marks["CN.SH.600519"]["price"] = "1.00"
    assert terminal.cached_marks()["CN.SH.600519"]["price"] == "1215.00"
    assert provider.daily_calls == 1


def test_zero_quantity_audit_lots_are_empty_but_residual_cost_is_invalid():
    ledger = _ledger()
    ledger["lots"] = [{"instrument_id": "CN.SH.600000", "quantity": 0, "cost": "0.00"}]
    before = deepcopy(ledger)
    result = indicative_portfolio(ledger, {}, now=AT)
    assert result["status"] == "INDICATIVE"
    assert result["net_asset_estimate"] == ledger["cash"]
    assert result["unrealized_pnl_estimate"] == "0.00"
    assert result["positions"] == []
    assert result["ledger_version"] == ledger["version"]
    assert ledger == before

    ledger["lots"].extend(_ledger()["lots"])
    assert indicative_portfolio(ledger, _marks(), now=AT)["net_asset_estimate"] == "7024.00"
    for cost in ("1.00", "NaN", "-1.00", None):
        ledger["lots"][0]["cost"] = cost
        invalid = indicative_portfolio(ledger, _marks(), now=AT)
        assert invalid["status"] == "UNAVAILABLE"
        assert invalid["net_asset_estimate"] is None


@pytest.mark.parametrize("quantity", [-1, True, 0.0, "0", 2**53])
def test_invalid_lot_quantities_remain_unavailable(quantity):
    ledger = _ledger()
    ledger["lots"][0].update(quantity=quantity, cost="0.00")
    assert indicative_portfolio(ledger, _marks(), now=AT)["status"] == "UNAVAILABLE"


def test_display_cache_is_bounded_under_distinct_requests():
    terminal = MarketTerminal(FakeProvider(), clock=lambda: 1)
    for limit in range(20, 100):
        terminal.read("600519.SH", limit=limit)
    assert len(terminal._cache) == 64
    assert len(terminal.cached_marks()) == 1
