from datetime import datetime, timedelta
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore, estimate_ashare_fees
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote


_SHANGHAI = ZoneInfo("Asia/Shanghai")
_SYMBOL = "002023.SZ"


def _moment(day, hour, minute=0, second=0):
    return datetime(2026, 12, day, hour, minute, second, tzinfo=_SHANGHAI)


def _quote(at, observation_id, *, ask="8.00", bid="7.99", quantity=100):
    return SandboxExecutionQuote(
        _SYMBOL, "TEST_ORDER_BOOK", at, at.date(), "CONTINUOUS_AM" if at.hour < 12 else "CONTINUOUS_PM",
        observation_id,
        bid=SandboxExecutionLevel(Decimal(bid), quantity),
        ask=SandboxExecutionLevel(Decimal(ask), quantity),
    )


def _order(key, *, side="BUY", quantity=100, limit="8.50"):
    return {"symbol": _SYMBOL, "side": side, "quantity": quantity, "limit_price": limit, "command_key": key}


@pytest.fixture
def sandbox(tmp_path, monkeypatch):
    clock = {"now": _moment(4, 9, 35)}
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", lambda: clock["now"].isoformat())
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", lambda: clock["now"].date().isoformat())
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="10000")
    return store, clock


@pytest.mark.parametrize("damaged", ["{", '{"schema":"AQN-LOCAL-SANDBOX-PAPER/1","account_id":"sandbox-default"}'])
def test_ledger_damage_is_explicit_and_preserves_original_bytes(sandbox, damaged):
    store, _ = sandbox
    store.path.write_text(damaged, encoding="utf-8")
    before = store.path.read_bytes()
    with pytest.raises(LocalSandboxError) as failure:
        store.enable(initial_cash="9000")
    assert failure.value.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED"
    assert store.path.read_bytes() == before


def test_order_command_survives_more_than_128_orders_and_reopen(sandbox):
    store, _ = sandbox
    original = _order("original", limit="1")
    first = store.submit_order(original)
    for index in range(130):
        accepted = store.submit_order(_order(f"later-{index}", limit="1"))
        store.cancel_order(accepted["order"]["order_id"])
    reopened = LocalSandboxStore(store.profile_root)
    replay = reopened.submit_order({**original, "limit_price": "1.00", "quantity": "100"})
    assert replay["cached"] is True
    assert replay["order"]["order_id"] == first["order"]["order_id"]
    assert replay["sandbox"]["pending_order_count"] == 1
    assert reopened.pending_order_symbols() == [_SYMBOL]
    with pytest.raises(LocalSandboxError) as failure:
        reopened.submit_order({**original, "quantity": 200})
    assert failure.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"
    with pytest.raises(LocalSandboxError) as failure:
        reopened.submit_order({**original, "execution_mode": "PENDING_LIMIT"})
    assert failure.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"


def test_legacy_order_command_matches_known_terms_and_reads_current_receipt(sandbox):
    store, _ = sandbox
    request = _order("legacy")
    accepted = store.submit_order(request)
    raw = json.loads(store.path.read_text(encoding="utf-8"))
    raw.pop("order_command_index")
    raw["command_receipts"]["legacy"] = {key: accepted[key] for key in ("status", "order", "fill")}
    raw["orders"][0].pop("target_trade_date")
    store.path.write_text(json.dumps(raw), encoding="utf-8")
    store.cancel_order(accepted["order"]["order_id"])
    replay = LocalSandboxStore(store.profile_root).submit_order(request)
    assert replay["cached"] is True and replay["status"] == "CANCELLED"
    with pytest.raises(LocalSandboxError) as failure:
        store.submit_order({**request, "limit_price": "8.51"})
    assert failure.value.code == "SANDBOX_ORDER_COMMAND_CONFLICT"


def test_only_fresh_post_acceptance_liquidity_matches_and_reopen_preserves_consumption(sandbox):
    store, clock = sandbox
    clock["now"] = _moment(4, 9, 40)
    same_time = _quote(clock["now"], "before-acceptance", quantity=400)
    payload = {**_order("order-1", quantity=300), "reference_price": "8.10", "execution_quote": {"forged": True}}
    preview = store.preview_order(payload)
    assert preview["expected_state"] == "PENDING" and preview["expected_fill_price"] is None
    accepted = store.submit_order(payload)
    order_id = accepted["order"]["order_id"]
    assert accepted["order"]["pending_reason"] == "QUOTE_UNAVAILABLE"
    assert not store.update_price_and_match(symbol=_SYMBOL, price="7.80", quote_source="TEST")["matched_orders"]
    assert not store.update_price_and_match(symbol=_SYMBOL, execution_quote=same_time)["matched_orders"]

    clock["now"] = _moment(4, 9, 40, 1)
    first_quote = _quote(clock["now"], "post-acceptance", quantity=200)
    first = store.update_price_and_match(symbol=_SYMBOL, execution_quote=first_quote)
    assert first["matched_orders"][0]["quantity"] == 200
    assert first["sandbox"]["reserved_cash"] == "850.00"
    receipt = store.order_receipt(order_id)
    assert receipt["status"] == "PENDING"
    assert receipt["order"]["filled_quantity"] == 200 and receipt["order"]["remaining_quantity"] == 100
    assert receipt["fill"]["execution_quote"]["observation_id"] == "post-acceptance"

    reopened = LocalSandboxStore(store.profile_root)
    assert not reopened.update_price_and_match(symbol=_SYMBOL, execution_quote=first_quote)["matched_orders"]
    changed_depth = _quote(clock["now"], "post-acceptance", quantity=300)
    assert not reopened.update_price_and_match(symbol=_SYMBOL, execution_quote=changed_depth)["matched_orders"]
    clock["now"] = _moment(4, 9, 40, 2)
    final = reopened.update_price_and_match(
        symbol=_SYMBOL, execution_quote=_quote(clock["now"], "new-liquidity", ask="8.10"),
    )
    receipt = reopened.order_receipt(order_id)
    assert receipt["status"] == "FILLED" and receipt["filled_notional"] == "2410.00"
    expected_fee = estimate_ashare_fees("BUY", Decimal("2410.00"))["total"]
    assert Decimal(receipt["filled_fees"]) == expected_fee
    assert sum(Decimal(fill["fees"]["total"]) for fill in receipt["fills"]) == expected_fee
    assert final["sandbox"]["reserved_cash"] == "0.00"
    assert Decimal(final["sandbox"]["available_cash"]) == Decimal("10000.00") - Decimal("2410.00") - expected_fee
    assert final["sandbox"]["positions"][0]["available_quantity"] == 0


def test_fresh_book_from_before_acceptance_cannot_fill_a_new_order(sandbox):
    store, clock = sandbox
    clock["now"] = _moment(4, 9, 40, 1).replace(microsecond=220_000)
    before = _quote(clock["now"] - timedelta(milliseconds=100), "fresh-before-acceptance")
    accepted = store.submit_order(_order("pre-acceptance"), execution_quote=before)
    assert accepted["status"] == "PENDING"
    assert accepted["order"]["pending_reason"] == "WAITING_NEXT_OBSERVATION"
    assert not store.update_price_and_match(symbol=_SYMBOL, execution_quote=before)["matched_orders"]
    clock["now"] += timedelta(milliseconds=50)
    later = store.update_price_and_match(symbol=_SYMBOL, execution_quote=_quote(clock["now"], "after-acceptance"))
    assert len(later["matched_orders"]) == 1


def test_buy_matches_higher_price_then_earliest_at_same_price_and_never_reuses_book(sandbox):
    store, clock = sandbox
    lower = store.submit_order(_order("lower", limit="8.10"))["order"]["order_id"]
    clock["now"] += timedelta(seconds=1)
    higher_first = store.submit_order(_order("higher-first"))["order"]["order_id"]
    higher_second = store.submit_order(_order("higher-second"))["order"]["order_id"]
    clock["now"] += timedelta(seconds=1)
    quote = _quote(clock["now"], "buy-priority", quantity=150)

    match = store.update_price_and_match(symbol=_SYMBOL, execution_quote=quote)
    assert [(fill["order_id"], fill["quantity"]) for fill in match["matched_orders"]] == [
        (higher_first, 100), (higher_second, 50),
    ]
    assert store.order_receipt(lower)["fills"] == []
    evidence = match["matched_orders"][1]["execution_quote"]
    assert evidence["available_quantity"] == 150 and evidence["fill_basis"] == "SANDBOX_VISIBLE_BOOK"
    assert evidence["exchange_queue_position"] is None

    reopened = LocalSandboxStore(store.profile_root)
    assert not reopened.update_price_and_match(symbol=_SYMBOL, execution_quote=quote)["matched_orders"]
    clock["now"] += timedelta(seconds=1)
    second_match = reopened.update_price_and_match(
        symbol=_SYMBOL, execution_quote=_quote(clock["now"], "buy-priority-next", quantity=150),
    )
    assert [(fill["order_id"], fill["quantity"]) for fill in second_match["matched_orders"]] == [
        (higher_second, 50), (lower, 100),
    ]
    assert all(reopened.order_receipt(order_id)["status"] == "FILLED"
               for order_id in (lower, higher_first, higher_second))


def test_sell_submission_uses_price_time_priority_and_can_cancel_odd_remaining_shares(sandbox):
    store, clock = sandbox
    seed = store.submit_order(_order("seed", quantity=400), execution_quote=_quote(clock["now"], "sell-seed", quantity=400))
    assert seed["status"] == "FILLED"
    clock["now"] = _moment(7, 9, 40)
    higher = store.submit_order(_order("sell-older-higher", side="SELL", limit="8.20"))["order"]["order_id"]
    clock["now"] += timedelta(seconds=1)
    first = store.submit_order(_order("sell-earlier-lower", side="SELL", limit="7.90"))["order"]["order_id"]
    clock["now"] += timedelta(seconds=1)
    quote = _quote(clock["now"], "sell-priority", bid="8.30", ask="8.31", quantity=175)
    request = _order("sell-newer-lower", side="SELL", limit="7.90")
    preview = store.preview_order(request, execution_quote=quote)
    assert preview["expected_state"] == "PENDING" and preview["expected_fill_quantity"] == 75
    assert store.order_receipt(first)["fills"] == []

    submitted = store.submit_order(request, execution_quote=quote)
    second = submitted["order"]["order_id"]
    assert [(fill["order_id"], fill["quantity"]) for fill in submitted["sandbox"]["fills"][-2:]] == [
        (first, 100), (second, 75),
    ]
    assert store.order_receipt(higher)["fills"] == []
    assert submitted["order"]["remaining_quantity"] == 25
    position = submitted["sandbox"]["positions"][0]
    assert (position["quantity"], position["available_quantity"], position["reserved_quantity"]) == (225, 100, 125)

    cancelled = store.cancel_order(second)
    position = cancelled["sandbox"]["positions"][0]
    assert (position["quantity"], position["available_quantity"], position["reserved_quantity"]) == (225, 125, 100)
    assert cancelled["order"]["filled_quantity"] == 75 and cancelled["order"]["remaining_quantity"] == 25
    assert not store.update_price_and_match(symbol=_SYMBOL, execution_quote=quote)["matched_orders"]


def test_buy_submission_needs_board_lot_but_fills_exact_odd_shares_and_unfreezes_remainder(sandbox):
    store, clock = sandbox
    with pytest.raises(LocalSandboxError) as failure:
        store.submit_order(_order("invalid-buy", quantity=37))
    assert failure.value.code == "SANDBOX_LOT_SIZE_REQUIRED"

    order = store.submit_order(_order("lot-buy"))["order"]
    clock["now"] += timedelta(seconds=1)
    result = store.update_price_and_match(symbol=_SYMBOL, execution_quote=_quote(clock["now"], "odd-depth", quantity=37))
    assert result["matched_orders"][0]["quantity"] == 37
    assert result["sandbox"]["reserved_cash"] == "535.51"

    cancelled = store.cancel_order(order["order_id"])
    assert cancelled["order"]["remaining_quantity"] == 63
    assert cancelled["sandbox"]["reserved_cash"] == "0.00"
    assert cancelled["sandbox"]["available_cash"] == "9699.00"
    assert cancelled["sandbox"]["positions"][0]["t1_locked_quantity"] == 37


def test_day_expiry_releases_only_unfilled_remainders_and_keeps_after_close_reservation(sandbox):
    store, clock = sandbox
    seed = store.submit_order(_order("seed", quantity=300), execution_quote=_quote(clock["now"], "seed", quantity=300))
    assert seed["status"] == "FILLED"

    clock["now"] = _moment(7, 9, 40)
    sell = store.submit_order(_order("sell", side="SELL", quantity=300, limit="7.50"))
    buy = store.submit_order(_order("buy", quantity=200, limit="7"))
    assert sell["order"]["target_trade_date"] == "2026-12-07"
    assert sell["sandbox"]["positions"][0]["reserved_quantity"] == 300
    assert buy["sandbox"]["reserved_cash"] == "1405.01"

    clock["now"] = _moment(7, 9, 41)
    result = store.update_price_and_match(symbol=_SYMBOL, execution_quote=_quote(clock["now"], "sell-partial"))
    assert [fill["side"] for fill in result["matched_orders"]] == ["SELL"]
    assert result["sandbox"]["positions"][0]["reserved_quantity"] == 200

    clock["now"] = _moment(7, 15)
    after_close = store.status()
    assert after_close["reserved_cash"] == "0.00"
    assert after_close["positions"][0]["quantity"] == after_close["positions"][0]["available_quantity"] == 200
    sell_recovered = LocalSandboxStore(store.profile_root).order_receipt(sell["order"]["order_id"])
    assert sell_recovered["status"] == "EXPIRED" and len(sell_recovered["fills"]) == 1
    assert sell_recovered["order"]["remaining_quantity"] == 200

    next_sell = store.submit_order(
        _order("after-close", side="SELL", quantity=200, limit="7.50"),
        execution_quote=_quote(clock["now"], "closed", quantity=200),
    )
    assert next_sell["order"]["pending_reason"] == "MARKET_CLOSED"
    assert next_sell["order"]["target_trade_date"] == "2026-12-08"
    clock["now"] = _moment(8, 8)
    assert store.status()["pending_order_count"] == 1
    clock["now"] = _moment(8, 9, 40)
    result = store.update_price_and_match(symbol=_SYMBOL, execution_quote=_quote(clock["now"], "next-day", quantity=200))
    assert len(result["matched_orders"]) == 1 and result["sandbox"]["positions"] == []


def test_closing_auction_reserves_next_session_and_prior_day_order_expires_at_close(sandbox):
    store, clock = sandbox
    clock["now"] = _moment(4, 14, 56, 59)
    prior = store.submit_order(_order("last-continuous-second"))["order"]
    assert prior["target_trade_date"] == "2026-12-04"

    clock["now"] = _moment(4, 14, 57)
    reservation = store.submit_order(_order("closing-auction"))["order"]
    assert reservation["state"] == "PENDING" and reservation["pending_reason"] == "MARKET_CLOSED"
    assert reservation["target_trade_date"] == "2026-12-07"
    assert store.order_receipt(prior["order_id"])["status"] == "PENDING"

    clock["now"] = _moment(4, 15)
    settled = store.status()
    assert [order["state"] for order in settled["orders"]] == ["EXPIRED", "PENDING"]
    assert settled["reserved_cash"] == reservation["reserved_cash"]


@pytest.mark.parametrize(("accepted_at", "target"), [(_moment(4, 11, 45), "2026-12-04"), (_moment(5, 10), "2026-12-07")])
def test_lunch_and_weekend_orders_have_verified_target_dates(sandbox, accepted_at, target):
    store, clock = sandbox
    clock["now"] = accepted_at
    order = store.submit_order(_order("reservation"), execution_quote=_quote(accepted_at, "off-session"))
    assert order["status"] == "PENDING"
    assert order["order"]["pending_reason"] == "MARKET_CLOSED"
    assert order["order"]["target_trade_date"] == target
