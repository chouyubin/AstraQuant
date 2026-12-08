from datetime import timedelta
from decimal import Decimal

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_observation_cycle
from sandbox_book_fixture import BOOK_SESSION, fill_at_book


_SYMBOL = "002023.SZ"


@pytest.fixture
def trailing_sandbox(tmp_path, monkeypatch):
    clock = [BOOK_SESSION]
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", lambda: clock[0].isoformat())
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", lambda: clock[0].date().isoformat())
    monkeypatch.setattr("aq_next.sandbox_multi_agent._now_dt", lambda: clock[0])
    sandbox = LocalSandboxStore(tmp_path, "trailing-test")
    sandbox.enable(initial_cash="100000", t_plus_one=False)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    team.update_config({"autopilot": {
        "enabled": True, "execution_mode": "FULL_AUTO", "take_profit_pct": 25,
        "price_alert_pct": 20,
    }})
    _fill_position(sandbox, clock[0], "BUY", "initial-open")
    return sandbox, team, clock


def _fill_position(sandbox, at, side, command_key):
    return fill_at_book(sandbox, {
        "command_key": command_key, "symbol": _SYMBOL, "side": side,
        "quantity": 100, "limit_price": "10.00", "reference_price": "10.00",
    }, price="10.00", at=at)


def _observation(at, price, *, bid=None, floor=None, book_time=None):
    payload = {"quote": {"last": price, "as_of": at.isoformat(), "limit_down_price": floor}}
    if bid is not None:
        book_time = book_time or at
        payload.update({
            "data": {"origin": "TEST_ORDER_BOOK", "execution_evidence": True, "sandbox_execution_authorized": True},
            "execution_quote": {
                "kind": "ORDER_BOOK", "quantity_unit": "SHARE", "price_unit": "CNY", "adjustment_mode": "RAW",
                "symbol": _SYMBOL, "source": "TEST_ORDER_BOOK", "trade_date": book_time.date().isoformat(),
                "as_of": book_time.isoformat(), "session": "CONTINUOUS_AM",
                "observation_id": book_time.isoformat(), "bid": {"price": bid, "available_quantity": 100},
            },
        })
    return payload


def _trailing_cycle(sandbox, team, at, payload):
    def fail_if_model_called(*_args):
        pytest.fail("A direct exit must not call a model")

    return run_observation_cycle(
        sandbox_store=sandbox, team_store=team, now_dt=at,
        quote_fetcher=lambda _symbol: payload, llm_invoker=fail_if_model_called, allow_network_quotes=False,
    )


def test_trailing_high_survives_reopen_and_exact_pullback_clears_it(trailing_sandbox):
    sandbox, team, clock = trailing_sandbox
    team.upsert_symbol_strategy(_SYMBOL, {"status": "ACTIVE", "trailing_stop_pct": "5", "trailing_activation_pct": "7"})

    clock[0] += timedelta(minutes=1)
    not_activated = _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "10.50"))
    assert not_activated["multi_agent"]["highest_observed_price"] == {_SYMBOL: "10.50"}
    clock[0] += timedelta(minutes=1)
    assert not _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "9.97"))["triggered_runs"]
    clock[0] += timedelta(minutes=1)
    _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "11.00"))

    reopened_team = SandboxMultiAgentStore(team.profile_root, team.account_id)
    assert reopened_team.trailing_highs(sandbox) == {_SYMBOL: "11.00"}
    clock[0] += timedelta(minutes=1)
    earlier = _trailing_cycle(sandbox, reopened_team, clock[0], _observation(clock[0] - timedelta(minutes=2), "10.45"))
    assert earlier["triggered_runs"] == []
    clock[0] += timedelta(minutes=1)
    result = _trailing_cycle(sandbox, reopened_team, clock[0], _observation(clock[0], "10.45", bid="10.45"))
    run, = result["triggered_runs"]
    assert run["trigger"] == "DIRECT_TRAILING_STOP" and run["auto_executed"]
    assert run["decision"]["suggested_price"] == "10.45"
    assert result["sandbox"]["positions"] == []
    assert reopened_team.trailing_highs(sandbox) == {}


def test_trailing_high_does_not_cross_same_day_flat_and_reentry(trailing_sandbox):
    sandbox, team, clock = trailing_sandbox
    team.update_config({"autopilot": {"trailing_stop_pct": 5}})
    clock[0] += timedelta(minutes=1)
    assert _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "11.00"))[
        "multi_agent"]["highest_observed_price"] == {_SYMBOL: "11.00"}
    _fill_position(sandbox, clock[0] + timedelta(seconds=5), "SELL", "manual-close")
    assert team.trailing_highs(sandbox) == {}
    _fill_position(sandbox, clock[0] + timedelta(seconds=10), "BUY", "same-day-open")
    assert team.trailing_highs(sandbox) == {}
    clock[0] += timedelta(minutes=1)
    result = _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "10.40", bid="10.40"))
    assert result["triggered_runs"] == []
    assert result["multi_agent"]["highest_observed_price"] == {_SYMBOL: "10.40"}


@pytest.mark.parametrize(("bid", "floor", "stale_bid", "limit"), [
    ("9.25", None, False, "9.13"),
    ("9.25", "9.20", False, "9.20"),
    ("9.25", None, True, "9.28"),
    (None, None, False, "9.28"),
])
def test_direct_exit_slippage_uses_qualified_bid_and_daily_floor(trailing_sandbox, bid, floor, stale_bid, limit):
    sandbox, team, clock = trailing_sandbox
    team.update_config({"autopilot": {"execution_mode": "SEMI_AUTO", "exit_slippage_bps": 125}})
    clock[0] += timedelta(minutes=1)
    book_time = clock[0] - timedelta(seconds=75) if stale_bid else clock[0]
    result = _trailing_cycle(sandbox, team, clock[0], _observation(clock[0], "9.40", bid=bid, floor=floor, book_time=book_time))
    run, = result["triggered_runs"]
    assert run["trigger"] == "DIRECT_STOP_LOSS"
    assert run["decision"]["suggested_price"] == run["risk_check"]["limit_price"] == limit
    assert run["proposal_status"] == "PENDING"
    assert ("受跌停价保护" in run["decision"]["rationale"]) == (floor is not None)


def test_fast_poll_interval_validates_explicit_seconds_and_supports_legacy_minutes(tmp_path):
    team = SandboxMultiAgentStore(tmp_path)
    assert team.status()["autopilot"]["poll_interval_seconds"] == 900
    team.update_config({"autopilot": {"poll_interval_seconds": 10}})
    reopened = SandboxMultiAgentStore(tmp_path)
    assert reopened.status()["autopilot"]["poll_interval_seconds"] == 10
    with pytest.raises(LocalSandboxError) as rejected:
        reopened.update_config({"autopilot": {"poll_interval_seconds": 9}})
    assert rejected.value.code == "SANDBOX_AUTOPILOT_CONFIG_INVALID"
    assert reopened.status()["autopilot"]["poll_interval_seconds"] == 10
    reopened.update_config({"autopilot": {"poll_interval_minutes": 5}})
    assert reopened.status()["autopilot"]["poll_interval_seconds"] == 300


def _size(**changes):
    from aq_next.execution.position_sizing import calculate_risk_position_size

    params = dict(net_assets="100000", available_cash="100000", symbol=_SYMBOL,
                  buy_price="10", stop_loss_price="9", risk_pct="1",
                  max_position_pct="100", trade_date=BOOK_SESSION.date().isoformat())
    return calculate_risk_position_size(**{**params, **changes})


@pytest.mark.parametrize("symbol,step,minimum,quantity", [
    (_SYMBOL, 100, 100, 200), ("688001.SH", 1, 200, 201), ("688001.SH", 1, 200, 0),
], ids=["main", "star-increment", "star-below-minimum"])
def test_risk_lots_and_fee_inclusive_cash(symbol, step, minimum, quantity):
    cash = "2005" if quantity == 0 else "2020"
    result = _size(symbol=symbol, available_cash=cash, take_profit_price="12")
    assert (result["buy_step"], result["buy_minimum"]) == (step, minimum)
    assert result["final_quantity"] == quantity
    assert result["estimated_total_cost"] <= Decimal(cash)
    assert result["estimated_stop_loss"] <= result["risk_budget"]
    assert "CASH_LIMIT" in result["constraints"]
    if quantity:
        assert result["estimated_total_cost"] > quantity * Decimal("10")
        assert 0 < result["reward_risk_ratio"] < 2
    else:
        assert "BELOW_MINIMUM_LOT" in result["constraints"]


@pytest.mark.parametrize("stop", ["10", "11"])
def test_risk_stop_must_be_below_entry(stop):
    with pytest.raises(ValueError, match="POSITION_SIZING_STOP_NOT_BELOW_BUY"):
        _size(stop_loss_price=stop)


def test_risk_sizing_zero_available_cash_returns_zero_shares():
    result = _size(available_cash="0.00")
    assert result["cash_quantity"] == 0
    assert result["final_quantity"] == 0
    assert "CASH_LIMIT" in result["constraints"]
    assert "BELOW_MINIMUM_LOT" in result["constraints"]
    with pytest.raises(ValueError, match="POSITION_SIZING_AVAILABLE_CASH_INVALID"):
        _size(available_cash="-1")


def test_pre_post_briefs_read_existing_fills_and_locked_shares(tmp_path, monkeypatch):
    from test_local_sandbox_paper import _freeze_sandbox_clock
    from aq_next.sandbox_dispatch_actions import pre_market_brief, post_close_brief

    sandbox = LocalSandboxStore(tmp_path, "t1")
    _freeze_sandbox_clock(monkeypatch, BOOK_SESSION)
    sandbox.enable(initial_cash="100000")
    team = SandboxMultiAgentStore(tmp_path, "t1")
    _fill_position(sandbox, BOOK_SESSION, "BUY", "brief-open")
    before = sandbox.path.read_bytes()
    moment = BOOK_SESSION + timedelta(minutes=1)
    pre = pre_market_brief(sandbox, team, now_dt=moment)["pre_market_brief"]
    post = post_close_brief(sandbox, team, now_dt=moment)["post_close_brief"]
    assert pre["positions"][0]["t1_locked_quantity"] == 100
    assert pre["positions"][0]["available_quantity"] == 0
    assert post["fill_count"] == 1 and post["buy_amount"] == "1000.00"
    assert Decimal(post["total_fees"]) > 0 and post["realized_pnl"] == "0.00"
    assert post["t1_unlocks"][0]["unlock_quantity"] == 100
    assert sandbox.path.read_bytes() == before


def test_offline_sizing_and_briefs_from_desktop(trailing_sandbox):
    from test_local_sandbox_paper import _console_chat

    sandbox, team, clock = trailing_sandbox
    before = sandbox.path.read_bytes()
    for message, key in [("盘前自检", "pre_market_brief"), ("今日交易复盘", "post_close_brief")]:
        result = _console_chat((sandbox, team), message)
        assert result["read_only"] and key in result
    result = _console_chat((sandbox, team), "按止损 7.2 元、最大亏 1% 算最多买多少海特高新",
                           quote_fetcher=lambda _: _observation(clock[0], "7.80"))
    assert result["position_sizing"]["final_quantity"] > 0
    assert "参考买价" in result["summary"]
    missing = _console_chat((sandbox, team), "测算 002023.SZ 7.8 买 7.2 止损仓位")
    assert missing["error_code"] == "POSITION_SIZING_INPUT_MISSING" and "百分比" in missing["summary"]
    assert sandbox.path.read_bytes() == before


def test_model_plan_runs_risk_measurement_as_local_query(trailing_sandbox):
    import json
    from test_local_sandbox_paper import _console_chat
    from test_sandbox_session_dispatcher import _query_plan

    sandbox, team, _ = trailing_sandbox
    before = sandbox.path.read_bytes()
    plan = _query_plan()
    plan["steps"][0].update(op="risk_position_size", params={
        "symbols": [_SYMBOL], "buy_price": "7.8", "stop_loss_price": "7.2", "risk_pct": "1",
    })
    result = _console_chat((sandbox, team), "请评估 002023.SZ 入场价7.8元、止损价7.2元、最大亏1%的风险额度",
                           llm_invoker=lambda *_: {"content": json.dumps(plan)})
    assert result["position_sizing"]["final_quantity"] > 0, result
    assert sandbox.path.read_bytes() == before


def test_seconds_patrol_chat_receipt_restores_fast_interval(trailing_sandbox):
    from test_local_sandbox_paper import _console_chat
    from aq_next.sandbox_chat_actions import undo_sandbox_action

    sandbox, team, _ = trailing_sandbox
    receipt = _console_chat((sandbox, team), "把巡检间隔改为10秒")
    assert receipt["undoable"] and team.status()["autopilot"]["poll_interval_seconds"] == 10
    change = _console_chat((sandbox, team), "把巡检间隔改为1分钟")
    assert team.status()["autopilot"]["poll_interval_seconds"] == 60
    undo_sandbox_action(team, change["receipt_id"])
    assert team.status()["autopilot"]["poll_interval_seconds"] == 10
