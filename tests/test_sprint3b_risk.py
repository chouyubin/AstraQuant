from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from aq_next import local_sandbox_paper, market_terminal, sandbox_execution_quote, sandbox_multi_agent as team
from aq_next.data.pingan_skill_client import PingAnSkillClient
from aq_next.local_sandbox_paper import LocalSandboxStore
from sandbox_book_fixture import fill_at_book


SHANGHAI = ZoneInfo("Asia/Shanghai")
SESSION = datetime(2026, 12, 4, 10, 30, tzinfo=SHANGHAI)
PRIOR_SESSION = SESSION - timedelta(days=1)
SYMBOL = "002023.SZ"


@pytest.fixture
def sandbox_team(tmp_path, monkeypatch):
    clock = {"now": PRIOR_SESSION}
    monkeypatch.setattr(team, "_now_dt", lambda: clock["now"])
    monkeypatch.setattr(local_sandbox_paper, "_now_iso", lambda: clock["now"].isoformat())
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: clock["now"].date().isoformat())
    sandbox = LocalSandboxStore(tmp_path, "sprint3b-risk")
    sandbox.enable(initial_cash="100000.00")
    config = team.SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    config.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO",
                                      "drawdown_circuit_pct": 5, "exit_slippage_bps": 500}})
    return sandbox, config, clock


def seed_holding(sandbox):
    fill_at_book(sandbox, {"symbol": SYMBOL, "side": "BUY", "quantity": 100,
                           "limit_price": "8.00"}, at=PRIOR_SESSION, price="8.00")


def test_cumulative_circuit_persists_across_days_excluding_cash_flows(sandbox_team):
    sandbox, config, _ = sandbox_team
    config.evaluate_circuit("2026-12-02", "100000")
    config = team.SandboxMultiAgentStore(sandbox.profile_root, sandbox.account_id)
    assert config.evaluate_circuit("2026-12-03", "98000")["cumulative_drawdown_pct"] == 2
    assert not config.evaluate_circuit("2026-12-03", "118000", net_cash_flows="20000")["tripped"]
    result = config.evaluate_circuit("2026-12-04", "114000", net_cash_flows="20000")
    assert result["tripped"] and result["drawdown_pct"] == 0 and result["cumulative_drawdown_pct"] == 6
    state = config.status()
    assert not team._allows_auto_execution(state, SYMBOL, "ENTRY_ZONE_HIT", side="BUY")
    assert team._allows_auto_execution(state, SYMBOL, "DIRECT_TRAILING_STOP", side="SELL")
    assert not team._allows_auto_execution(state, SYMBOL, "SCHEDULED_PATROL", side="SELL")
    assert not team._allows_auto_execution(state, SYMBOL, "DIRECT_STOP_LOSS", side="BUY")
    assert not team._allows_auto_execution(state, SYMBOL, "DIRECT_TRAILING_STOP", False, side="SELL")
    config.reset_circuit("2026-12-04", "114000", net_cash_flows="20000")
    assert config.evaluate_circuit("2026-12-04", "114000", net_cash_flows="20000")["cumulative_drawdown_pct"] == 0


@pytest.mark.parametrize("fresh_tick", [True, False])
def test_tripped_circuit_protective_exit_uses_real_bid_and_later_public_tick_in_same_cycle(
        sandbox_team, monkeypatch, fresh_tick):
    sandbox, config, clock = sandbox_team
    seed_holding(sandbox)
    config.evaluate_circuit("2026-12-03", "115000")
    clock["now"] = SESSION
    polls = []

    def public_book(provider, ticker):
        assert provider == "TENCENT" and ticker == "sz002023"
        polls.append(ticker)
        if len(polls) > 1 and fresh_tick:
            clock["now"] += timedelta(seconds=1)
        fields = [""] * 31
        fields[2], fields[9], fields[10] = "002023", "7.21" if len(polls) == 1 or not fresh_tick else "7.20", "1"
        fields[19], fields[20], fields[30] = "7.22", "1", clock["now"].strftime("%Y%m%d%H%M%S")
        return f'v_{ticker}="{"~".join(fields)}";'

    monkeypatch.setattr(sandbox_execution_quote, "_fetch_public_book", public_book)
    result = team.run_observation_cycle(
        sandbox_store=sandbox, team_store=config,
        quote_fetcher=lambda _: {"last_price": "7.25", "prev_close": "8.00", "as_of": SESSION.isoformat()},
        llm_invoker=lambda *_: pytest.fail("deterministic hard exit called a model"),
    )
    assert len(polls) == 2
    assert result["multi_agent"]["autopilot"]["circuit_tripped_at"]
    run, = result["triggered_runs"]
    assert run["trigger"] == "DIRECT_STOP_LOSS" and run["decision"]["suggested_price"] == "7.20"
    assert "合格买一价 ¥7.21" in run["decision"]["rationale"]
    assert run["auto_executed"] is fresh_tick
    receipt = sandbox.order_receipt(run["execution_receipt"]["order_id"], now_dt=clock["now"])
    assert receipt["status"] == ("FILLED" if fresh_tick else "PENDING")
    if fresh_tick:
        assert receipt["fill"]["fill_price"] == "7.20"
        assert receipt["fill"]["quote_tier"] == "PUBLIC_L1_PRACTICE"
        assert not receipt["broker_enabled"] and not receipt["live_enabled"]
    else:
        assert receipt["fills"] == []


def test_current_day_high_is_used_for_an_overnight_holding(sandbox_team):
    sandbox, config, clock = sandbox_team
    seed_holding(sandbox)
    config.update_config({"autopilot": {"trailing_stop_pct": 5, "take_profit_pct": 40}})
    clock["now"] = SESSION
    result = team.run_observation_cycle(
        sandbox_store=sandbox, team_store=config, now_dt=SESSION, allow_network_quotes=False,
        quote_fetcher=lambda _: {"last_price": "8.40", "day_high": "9.20", "as_of": SESSION.isoformat()},
    )
    run, = result["triggered_runs"]
    assert run["trigger"] == "DIRECT_TRAILING_STOP"
    assert "高点 ¥9.20" in run["decision"]["rationale"]


@pytest.mark.parametrize("symbol,name,as_of,down,up", [
    ("600519.SH", "贵州茅台", "2026-12-04T10:30:00+08:00", "9.04", "11.04"),
    ("600519.SH", "*ST测试", "2026-07-03T10:30:00+08:00", "9.54", "10.54"),
    ("600519.SH", "*ST测试", "2026-07-06T10:30:00+08:00", "9.04", "11.04"),
    ("688001.SH", "测试", "2026-12-04T10:30:00+08:00", "8.03", "12.05"),
    ("300001.SZ", "测试", "2026-12-04T10:30:00+08:00", "8.03", "12.05"),
    ("830799.BJ", "测试", "2026-12-04T10:30:00+08:00", "7.03", "13.05"),
])
def test_limits_follow_session_board_and_rounding(symbol, name, as_of, down, up):
    market = team.fetch_market_context(
        symbol, allow_network=False, quote_fetcher=lambda _: {"last_price": "10.05", "prev_close": "10.04",
                                                             "name": name, "as_of": as_of},
    )
    assert (market["limit_down_price"], market["limit_up_price"]) == (down, up)


@pytest.mark.parametrize("cash,quantity,approved", [
    ("805.01", 100, 100), ("805.00", 100, 0), ("100025.99", 10000, 9900), ("100026.00", 10000, 10000),
])
def test_buy_fee_reserve_matches_ledger_schedule(cash, quantity, approved):
    price = "8.00" if quantity == 100 else "10.00"
    result = team.evaluate_autopilot_risk(
        decision={"action": "BUY", "symbol": SYMBOL, "suggested_price": price, "suggested_quantity": quantity,
                  "confidence": 0.9},
        sandbox={"active": True, "total_equity": "500000", "available_cash": cash, "positions": []},
        team_state={"autopilot": {"max_single_order_amount": 200000, "max_position_pct": 90}}, now_dt=SESSION,
    )
    assert result["approved_quantity"] == approved


def test_pending_buy_reserves_remaining_same_symbol_position_room():
    result = team.evaluate_autopilot_risk(
        decision={"action": "BUY", "symbol": SYMBOL, "suggested_price": "10", "suggested_quantity": 400,
                  "confidence": 0.9},
        sandbox={"active": True, "total_equity": "10000", "available_cash": "8000",
                 "positions": [{"symbol": SYMBOL, "market_value": "1000"}],
                 "orders": [{"state": "PENDING", "side": "BUY", "symbol": symbol, "limit_price": "10",
                             "quantity": 300, "filled_quantity": 200} for symbol in (SYMBOL, "603992.SH")]},
        team_state={"autopilot": {"max_position_pct": 40}}, now_dt=SESSION,
    )
    assert result["approved_quantity"] == 200


def test_terminal_instance_is_reused_and_supports_reset_and_injection(monkeypatch):
    initialized = []

    class Terminal:
        def __init__(self):
            initialized.append(self)

        def read(self, symbol, *, interval, limit):
            return {"quote": {"last": "8.00", "as_of": SESSION.isoformat()}}

    monkeypatch.setattr(market_terminal, "MarketTerminal", Terminal)
    team._reset_sandbox_market_terminal()
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(team.fetch_market_context, [SYMBOL] * 8))
    assert all(row["last_price"] == "8.00" for row in results)
    assert len(initialized) == 1
    injected = Terminal()
    assert team.fetch_market_context(SYMBOL, market_terminal=injected)["last_price"] == "8.00"
    assert len(initialized) == 2
    team._reset_sandbox_market_terminal()
    team.fetch_market_context(SYMBOL)
    assert len(initialized) == 3


def test_pingan_quote_projections_keep_market_time_but_not_execution_evidence():
    def transport(_url, _headers, _payload, _timeout):
        return 200, {"code": 0, "data": {"items": [
            {"code": "SZ002023", "price": 8, "quoteTime": "2026-12-04 10:30:00", "bid1": 8},
            {"code": "SH603992", "price": 8, "as_of": "2026-12-04T10:29:00+08:00"},
        ]}}

    client = PingAnSkillClient(transport=transport, api_key="unit-test-sprint3b-risk")
    result = client.query_quotes([SYMBOL, "603992.SH"], bypass_cache=True)
    assert [row["as_of"] for row in result["items"]] == [SESSION.isoformat(), "2026-12-04T10:29:00+08:00"]
    assert "bid1" not in result["items"][0]
    assert result["authority"] == "RESEARCH_INPUT_ONLY" and not result["execution_evidence"]
