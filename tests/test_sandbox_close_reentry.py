from __future__ import annotations

from datetime import timedelta
from decimal import Decimal

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, _allows_auto_execution
from sandbox_book_fixture import BOOK_SESSION, fill_at_book
from test_local_sandbox_paper import _freeze_sandbox_clock


def _enabled_pair(tmp_path, account, *, t_plus_one=True):
    sandbox = LocalSandboxStore(tmp_path, account, default_initial_cash="100000.00")
    sandbox.enable(t_plus_one=t_plus_one)
    team = SandboxMultiAgentStore(tmp_path, account)
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    return sandbox, team


@pytest.fixture
def session_clock(monkeypatch):
    return _freeze_sandbox_clock(monkeypatch, BOOK_SESSION)


def _buy(sandbox, symbol, clock):
    fill_at_book(sandbox, {
        "command_key": "seed-buy", "symbol": symbol, "side": "BUY", "quantity": 100,
        "limit_price": "8.00", "reference_price": "8.00",
    }, price="8.00", at=clock["now"])
    clock["now"] += timedelta(seconds=2)


def _fill_close(sandbox, order, clock):
    clock["now"] += timedelta(seconds=1)
    moment = clock["now"]
    quote = SandboxExecutionQuote(
        order["symbol"], "TEST_ORDER_BOOK", moment, moment.date(), "CONTINUOUS_AM", "close-" + order["order_id"],
        bid=SandboxExecutionLevel(Decimal("8.00"), 100),
    )
    matched = sandbox.update_price_and_match(symbol=order["symbol"], execution_quote=quote, now_dt=moment)
    assert [row["order_id"] for row in matched["matched_orders"]] == [order["order_id"]]
    assert sandbox.order_receipt(order["order_id"])["status"] == "FILLED"
    assert sandbox.status()["positions"] == []


def test_plain_close_does_not_change_single_stock_automatic_permission(tmp_path, session_clock):
    sandbox, team = _enabled_pair(tmp_path, "acct-plain-close", t_plus_one=False)
    symbol = "600519.SH"
    _buy(sandbox, symbol, session_clock)
    team.add_watchlist_items([{"symbol": symbol}])
    payload = {
        "command_key": "plain-close", "symbol": symbol,
        "limit_price": "8.00", "reference_price": "8.00", "expected_available_quantity": 100,
    }

    result = team.close_position_with_stop_option(sandbox, payload)

    assert result["order"]["state"] == "PENDING" and result["fill"] is None
    assert sandbox.status()["positions"][0]["reserved_quantity"] == 100
    _fill_close(sandbox, result["order"], session_clock)
    assert "auto_reentry" not in result
    assert team.status()["watchlist_items"][0]["auto_trade_enabled"] is True
    assert _allows_auto_execution(team.status(), symbol, "SCHEDULED_PATROL") is True


def test_selected_close_disables_auto_reentry_without_cancelling_pending_orders(tmp_path, session_clock):
    sandbox, team = _enabled_pair(tmp_path, "acct-stop-reentry", t_plus_one=False)
    symbol = "600519.SH"
    _buy(sandbox, symbol, session_clock)
    pending = sandbox.submit_order({
        "command_key": "existing-pending-buy", "symbol": symbol, "side": "BUY", "quantity": 100,
        "limit_price": "7.50", "reference_price": "8.00", "execution_mode": "PENDING_LIMIT",
    })
    team.add_watchlist_items([{"symbol": symbol}])
    payload = {
        "command_key": "close-and-stop", "symbol": symbol,
        "limit_price": "8.00", "reference_price": "8.00",
        "pause_auto_reentry": True, "expected_available_quantity": 100,
    }

    result = team.close_position_with_stop_option(sandbox, payload)

    assert result["order"]["state"] == "PENDING" and result["fill"] is None
    assert result["auto_reentry"]["status"] == "DISABLED"
    assert result["auto_reentry"]["auto_trade_enabled"] is False
    assert [row["order_id"] for row in result["pending_orders_retained"]] == [pending["order"]["order_id"]]
    pending_replay = team.close_position_with_stop_option(sandbox, payload)
    assert pending_replay["order"]["order_id"] == result["order"]["order_id"]
    assert [row["order_id"] for row in pending_replay["pending_orders_retained"]] == [pending["order"]["order_id"]]
    _fill_close(sandbox, result["order"], session_clock)
    assert next(row for row in sandbox.status()["orders"] if row["order_id"] == pending["order"]["order_id"])["state"] == "PENDING"
    assert _allows_auto_execution(team.status(), symbol, "SCHEDULED_PATROL") is False
    with pytest.raises(LocalSandboxError) as exc:
        team.submit_auto_order_if_allowed(
            sandbox, {"command_key": "blocked-reopen", "symbol": symbol, "side": "BUY", "quantity": 100,
                      "limit_price": "8.00", "reference_price": "8.00"},
            symbol=symbol, trigger="SCHEDULED_PATROL",
        )
    assert exc.value.code == "SANDBOX_AUTO_EXECUTION_PAUSED"

    replay = team.close_position_with_stop_option(sandbox, payload)
    assert replay["order"]["order_id"] == result["order"]["order_id"]
    assert replay["status"] == "FILLED"
    assert len(sandbox.status()["orders"]) == 3

    team.update_watchlist_item(symbol, auto_trade_enabled=True)
    retry_after_user_change = team.close_position_with_stop_option(sandbox, payload)
    assert retry_after_user_change["auto_reentry"]["status"] == "SUPERSEDED"
    assert team.status()["watchlist_items"][0]["auto_trade_enabled"] is True
    assert len(sandbox.status()["orders"]) == 3


def test_t1_or_changed_quantity_failure_leaves_permission_unchanged(tmp_path, session_clock):
    sandbox, team = _enabled_pair(tmp_path, "acct-close-failure", t_plus_one=True)
    symbol = "600519.SH"
    _buy(sandbox, symbol, session_clock)
    team.add_watchlist_items([{"symbol": symbol}])
    payload = {
        "command_key": "close-t1-failure", "symbol": symbol,
        "limit_price": "8.00", "reference_price": "8.00",
        "pause_auto_reentry": True, "expected_available_quantity": 0,
    }

    with pytest.raises(LocalSandboxError) as exc:
        team.close_position_with_stop_option(sandbox, payload)
    assert exc.value.code == "SANDBOX_T1_LOCKED"
    assert team.status()["watchlist_items"][0]["auto_trade_enabled"] is True
    assert team.status()["close_stop_pending_symbols"] == []
    assert len(sandbox.status()["orders"]) == 1

    sandbox.advance_day()
    changed = {**payload, "command_key": "close-stale-quantity", "expected_available_quantity": 0}
    with pytest.raises(LocalSandboxError) as exc:
        team.close_position_with_stop_option(sandbox, changed)
    assert exc.value.code == "SANDBOX_CLOSE_QUANTITY_CHANGED"
    assert team.status()["watchlist_items"][0]["auto_trade_enabled"] is True
    assert len(sandbox.status()["orders"]) == 1


def test_close_stop_pending_intent_serializes_automatic_buy_and_failure_clears_it(tmp_path):
    sandbox, team = _enabled_pair(tmp_path, "acct-close-intent", t_plus_one=False)
    symbol = "600519.SH"
    team.add_watchlist_items([{"symbol": symbol}])
    team.begin_close_stop(symbol, "in-flight-close")
    assert symbol in team.status()["close_stop_pending_symbols"]
    with pytest.raises(LocalSandboxError) as exc:
        team.submit_auto_order_if_allowed(
            sandbox, {"command_key": "racing-buy", "symbol": symbol, "side": "BUY", "quantity": 100,
                      "limit_price": "8.00", "reference_price": "8.00"},
            symbol=symbol, trigger="SCHEDULED_PATROL",
        )
    assert exc.value.code == "SANDBOX_AUTO_EXECUTION_PAUSED"
    team.abort_close_stop(symbol, "in-flight-close")
    assert team.status()["close_stop_pending_symbols"] == []
    assert team.status()["watchlist_items"][0]["auto_trade_enabled"] is True
    assert sandbox.status()["orders"] == []
