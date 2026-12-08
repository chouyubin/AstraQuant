from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from aq_next.execution.ashare_market_rules import board_daily_price_band
from aq_next.execution.lot_rules import quantity_rule_for
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_execution_quote import _public_quote, read_execution_quote


TZ = ZoneInfo("Asia/Shanghai")


def moment(hour, minute, second=0):
    return datetime(2026, 12, 4, hour, minute, second, tzinfo=TZ)


def book(at, symbol, *, bids=(), asks=(), observation="snapshot", session="CONTINUOUS_AM", **details):
    def levels(rows):
        return [{"price": price, "available_quantity": quantity} for price, quantity in rows]

    return read_execution_quote({
        "data": {"execution_evidence": True, "sandbox_execution_authorized": True},
        "execution_quote": {
            "kind": "ORDER_BOOK", "quantity_unit": "SHARE", "price_unit": "CNY", "adjustment_mode": "RAW",
            "symbol": symbol, "source": "TEST_BOOK", "as_of": at.isoformat(), "trade_date": at.date().isoformat(),
            "session": session, "observation_id": observation,
            "bids": levels(bids), "asks": levels(asks), **details,
        },
    })


@pytest.fixture
def quant_store(tmp_path, monkeypatch):
    monkeypatch.setattr("aq_next.local_sandbox_paper._now_iso", lambda: moment(9, 30).isoformat())
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", lambda: "2026-12-04")
    store = LocalSandboxStore(tmp_path)
    store.enable()
    return store


@pytest.mark.parametrize("symbol,minimum,step,maximum", [
    ("600519.SH", 100, 100, 1_000_000), ("300750.SZ", 100, 100, 300_000),
    ("688001.SH", 200, 1, 100_000), ("689009.SH", 200, 1, 100_000),
    ("430047.BJ", 100, 1, 1_000_000), ("920001.BJ", 100, 1, 1_000_000),
    ("830799.BJ", 100, 1, 1_000_000), ("159915.SZ", 100, 100, 1_000_000),
])
def test_board_lot_current_and_history(symbol, minimum, step, maximum):
    for day in ("2026-06-12", "2026-12-04"):
        rule = quantity_rule_for(symbol, day, sandbox=True)
        assert (rule.buy_minimum, rule.buy_step, rule.maximum) == (minimum, step, maximum)


def test_sandbox_lot_and_odd_lot_sell_through_ledger(quant_store):
    at = moment(10, 1)
    symbol = "688001.SH"
    quote = book(at, symbol, asks=(("10.00", 35),))
    first = quant_store.submit_order({"symbol": symbol, "side": "BUY", "quantity": 201, "limit_price": "10"},
                                     execution_quote=quote, now_dt=at)
    assert first["order"]["filled_quantity"] == 35
    quant_store.cancel_order(first["order"]["order_id"], now_dt=at)
    with pytest.raises(LocalSandboxError, match="单笔委托"):
        quant_store.submit_order({"symbol": symbol, "side": "BUY", "quantity": 100_001, "limit_price": "10"}, now_dt=at)
    quant_store.advance_day(now_dt=at)
    with pytest.raises(LocalSandboxError) as failure:
        quant_store.submit_order({"symbol": symbol, "side": "SELL", "quantity": 34, "limit_price": "10"}, now_dt=at)
    assert failure.value.code == "SANDBOX_LOT_SIZE_REQUIRED"
    assert quant_store.submit_order({"symbol": symbol, "side": "SELL", "quantity": 35, "limit_price": "10"}, now_dt=at)["status"] == "PENDING"


def test_etf_tick_commission_and_t0(quant_store):
    at = moment(10, 1)
    symbol = "513100.SH"
    terms = {"symbol": symbol, "quantity": 100, "limit_price": "1.201"}
    buy = quant_store.submit_order({**terms, "side": "BUY", "t_plus_zero": True},
                                   execution_quote=book(at, symbol, asks=(("1.201", 100),)), now_dt=at)
    assert buy["fill"]["fill_price"] == "1.201"
    assert buy["sandbox"]["positions"][0]["available_quantity"] == 100
    sell = quant_store.submit_order({**terms, "side": "SELL"}, execution_quote=book(at, symbol, bids=(("1.201", 100),)),
                                    now_dt=at)
    assert sell["fill"]["fees"] == {"commission": "5.00", "transfer_fee": "0.00", "stamp_duty": "0.00", "total": "5.00"}
    with pytest.raises(LocalSandboxError) as failure:
        quant_store.submit_order({**terms, "side": "BUY", "limit_price": "1.2011"}, now_dt=at)
    assert failure.value.code == "SANDBOX_PRICE_TICK_INVALID"
    with pytest.raises(LocalSandboxError) as failure:
        quant_store.submit_order({**terms, "symbol": "600000.SH", "side": "BUY", "limit_price": "1.20",
                                  "t_plus_zero": True}, now_dt=at)
    assert failure.value.code == "SANDBOX_T_PLUS_ZERO_INVALID"


@pytest.mark.parametrize("day,lower,upper", [("2026-07-03", "9.50", "10.50"), ("2026-07-06", "9.00", "11.00")])
@pytest.mark.parametrize("status", ["ST", "DELISTING_RISK"])
def test_main_board_risk_warning_band_is_dated(day, lower, upper, status):
    band = board_daily_price_band(Decimal("10.00"), "SH_MAIN", day, status)
    assert (band.minimum, band.maximum) == (Decimal(lower), Decimal(upper))


def test_submissions_validate_daily_band_and_price_cage(quant_store):
    at = moment(10, 1)
    symbol = "600000.SH"
    quote = book(at, symbol, asks=(("10.00", 100),), prev_close="10.00")
    terms = {"symbol": symbol, "quantity": 100, "side": "BUY"}
    for price, code in [("11.01", "SANDBOX_DAILY_PRICE_BAND"), ("10.21", "SANDBOX_CONTINUOUS_PRICE_CAGE")]:
        with pytest.raises(LocalSandboxError) as failure:
            quant_store.submit_order({**terms, "limit_price": price}, execution_quote=quote, now_dt=at)
        assert failure.value.code == code


def test_five_level_vwap_replay_and_partial_cancellation(quant_store):
    at = moment(10, 1)
    symbol = "600000.SH"
    request = {"symbol": symbol, "quantity": 400, "side": "BUY", "limit_price": "10.15", "command_key": "depth"}
    asks = (("10.00", 30), ("10.01", 40), ("10.02", 50), ("10.03", 60), ("10.04", 70))
    quote = book(at, symbol, asks=asks)
    preview = quant_store.preview_order(request, execution_quote=quote, now_dt=at)
    assert preview["expected_fill_quantity"] == 250
    accepted = quant_store.submit_order(request, now_dt=at - timedelta(seconds=1))
    matching = quant_store.update_price_and_match(symbol=symbol, execution_quote=quote, now_dt=at)
    assert len(matching["matched_orders"]) == 1
    filled = quant_store.order_receipt(accepted["order"]["order_id"], now_dt=at)
    assert filled["fill"]["notional"] == "2506.00"
    assert filled["fill"]["fill_price"] == "10.02"
    assert len(filled["fill"]["execution_quote"]["levels"]) == 5
    reopened = LocalSandboxStore(quant_store.profile_root)
    assert reopened.submit_order(request, execution_quote=quote, now_dt=at)["cached"]
    retry = reopened.update_price_and_match(symbol=symbol, execution_quote=quote, now_dt=at + timedelta(seconds=1))
    assert retry["matched_orders"] == []
    assert retry["sandbox"]["orders"][0]["pending_reason"] == "INSUFFICIENT_QUOTE_LIQUIDITY"
    cancel = reopened.cancel_order(filled["order"]["order_id"], now_dt=at)
    assert cancel["status"] == "PARTIAL_CANCELLED"
    assert reopened.status(now_dt=at)["reserved_cash"] == "0.00"


def test_locked_book_is_distinct_from_missing_quote(quant_store):
    at = moment(10, 1)
    terms = {"symbol": "600000.SH", "quantity": 100, "side": "BUY", "limit_price": "11.00"}
    order = quant_store.submit_order(terms, now_dt=at)["order"]
    assert order["pending_reason"] == "QUOTE_UNAVAILABLE"
    at += timedelta(seconds=1)
    quote = book(at, terms["symbol"], bids=(("11.00", 10_000),), prev_close="10", day_high="11", day_low="11")
    result = quant_store.update_price_and_match(symbol=terms["symbol"], execution_quote=quote, now_dt=at)
    assert result["sandbox"]["orders"][0]["pending_reason"] == "LIMIT_UP_LOCKED"


@pytest.mark.parametrize("start,clear,session", [
    ((9, 20), (9, 25), "OPENING_AUCTION"), ((14, 57), (15, 0), "CLOSING_AUCTION"),
])
def test_cancel_window_and_independent_auction_match(quant_store, start, clear, session):
    at = moment(*start)
    order = quant_store.submit_order({"symbol": "600000.SH", "quantity": 100, "side": "BUY", "limit_price": "10"},
                                     now_dt=at)["order"]
    with pytest.raises(LocalSandboxError) as failure:
        quant_store.cancel_order(order["order_id"], now_dt=at)
    assert failure.value.code == "SANDBOX_CANCELLATION_WINDOW_LOCKED"
    at = moment(*clear)
    quote = book(at, order["symbol"], session=session, auction_match={"price": "9.90", "available_quantity": 100})
    result = quant_store.update_price_and_match(symbol=order["symbol"], execution_quote=quote, now_dt=at)
    assert result["matched_orders"][0]["execution_quote"]["fill_basis"] == "SANDBOX_CALL_AUCTION"
    assert result["matched_orders"][0]["fill_price"] == "9.90"


@pytest.mark.parametrize("provider", ["TENCENT", "SINA"])
def test_public_books_parse_five_level_units_and_reference_fields(provider):
    at = moment(10, 1)
    ticker = "sh600000"
    fields = ["0"] * 50
    if provider == "TENCENT":
        fields[2], fields[4], fields[30] = "600000", "10.00", at.strftime("%Y%m%d%H%M%S")
        fields[33:35], fields[47:49] = ["10.30", "9.80"], ["11.00", "9.00"]
        for i in range(5):
            fields[9 + 2*i:11 + 2*i] = [f"{Decimal('9.99') - Decimal('0.01')*i:.2f}", str(i+1)]
            fields[19 + 2*i:21 + 2*i] = [f"{Decimal('10.01') + Decimal('0.01')*i:.2f}", str(i+1)]
        wire = f'v_{ticker}="{"~".join(fields)}";'
    else:
        fields[2], fields[4], fields[5] = "10.00", "10.30", "9.80"
        fields[30:32] = [at.strftime("%Y-%m-%d"), at.strftime("%H:%M:%S")]
        for i in range(5):
            fields[10 + 2*i:12 + 2*i] = [str(100*(i+1)), f"{Decimal('9.99') - Decimal('0.01')*i:.2f}"]
            fields[20 + 2*i:22 + 2*i] = [str(100*(i+1)), f"{Decimal('10.01') + Decimal('0.01')*i:.2f}"]
        wire = f'var hq_str_{ticker}="{",".join(fields)}";'
    quote = _public_quote(provider, "600000.SH", ticker, wire)
    assert [level.available_quantity for level in quote.asks] == [100, 200, 300, 400, 500]
    assert [level.available_quantity for level in quote.bids] == [100, 200, 300, 400, 500]
    assert (quote.prev_close, quote.day_high, quote.day_low) == (Decimal("10"), Decimal("10.30"), Decimal("9.80"))
    if provider == "TENCENT":
        assert (quote.limit_up_price, quote.limit_down_price) == (Decimal("11"), Decimal("9"))


def test_corporate_action_replay_preserves_equity_nav_and_stop_basis(quant_store):
    from aq_next.sandbox_analytics import analytics, equity

    at = moment(10, 0)
    symbol = "600000.SH"
    quant_store.submit_order({"symbol": symbol, "side": "BUY", "quantity": 100, "limit_price": "10"},
                             execution_quote=book(at, symbol, asks=(("10", 100),)), now_dt=at)
    day = quant_store.advance_day(now_dt=at)["sandbox_day"]
    prior = quant_store.analytics_state()
    instrument = {"symbol": symbol, "ex_date": day, "action_id": "DIV-1",
                  "cash_per_share": "0.10", "bonus_per_share": 1}
    receipt = quant_store.apply_corporate_action(instrument)
    current = LocalSandboxStore(quant_store.profile_root).analytics_state()
    assert receipt["added_quantity"] == 100 and receipt["cash_credit"] == "10.00"
    assert equity(current) == equity(prior)
    pos = current["positions"][symbol]
    assert pos["quantity"] == pos["available_quantity"] == 200
    assert Decimal(pos["last_price"]) == Decimal("4.95") and Decimal(pos["avg_cost"]) < 5
    assert analytics(current)["curve"][-1]["nav"] == analytics(prior)["curve"][-1]["nav"]
    assert quant_store.apply_corporate_action(instrument)["cached"]
    with pytest.raises(LocalSandboxError, match="SANDBOX_CORPORATE_ACTION_CONFLICT"):
        quant_store.apply_corporate_action({**instrument, "cash_per_share": 1})


def test_cash_flows_change_units_only_and_insufficient_statistics_are_null(quant_store):
    from aq_next.sandbox_analytics import analytics
    prior = quant_store.analytics_state()["nav_history"]
    for action in ("deposit", "withdraw"):
        quant_store.adjust_cash({"action": action, "amount": "1000", "command_key": "NAV-" + action})
        result = analytics(quant_store.analytics_state())
        assert Decimal(result["curve"][-1]["nav"]) == Decimal(prior["last_nav"])
        assert result["metrics"]["sharpe"] is None and result["benchmark_unavailable"]


def test_attribution_round_trips_drawdown_benchmark_and_export():
    from aq_next.sandbox_analytics import analytics, export_report, csv_cell
    state = {"cash": "1000", "reserved_cash": "0", "positions": {}, "total_fees": "8", "realized_pnl":"5",
             "nav_history": {"days": {f"2026-12-0{i}": {"nav": n, "equity": str(Decimal(n)*1000)}
                                      for i,n in enumerate(("1","1.1","0.99","1.12"),1)}},
             "fills": [{"symbol":"600000.SH", "side":side, "quantity":100, "notional":"1000","realized_pnl":pnl}
                       for side,pnl in (("BUY","0"),("SELL","10"),("BUY","0"),("SELL","-5"))]}
    result = analytics(state, benchmark_prices={"2026-12-01":100,"2026-12-04":104})
    m = result["metrics"]
    assert m["win_rate"] == .5 and m["profit_factor"] == 2 and m["sharpe"] > 0
    assert m["max_drawdown"] == pytest.approx(.1) and m["recovery_days"] == 1
    assert m["alpha"] == pytest.approx(.08) and m["fee_erosion"] == pytest.approx(8/13)
    assert result["curve"][1]["benchmark_nav"] is None
    assert "2026-12-03" in export_report(result,"csv")["content"]
    assert "| sharpe |" in export_report(result,"markdown")["content"]
    assert csv_cell(" =HYPERLINK(1)") == "' =HYPERLINK(1)"


def test_decimal_indicators_warmup_and_atr_position_sizing():
    from aq_next.sandbox_analytics import atr, boll, ema, macd, rsi
    from aq_next.execution.position_sizing import calculate_atr_position_size
    bars = [{"high":"11","low":"9","close":"10"}]*40
    prices = [Decimal(10)]*40
    assert ema(prices,12)[10:12] == [None,Decimal(10)]
    assert macd(prices)["histogram"][-1] == 0 and rsi(prices)[14] == 50
    assert boll(prices)[19]["upper"] == 10 and atr(bars)[13] == 2
    sizing = calculate_atr_position_size(bars=bars,buy_price="10",net_assets="100000",available_cash="100000",
                                         symbol="600000.SH", risk_pct="1",max_position_pct="20",trade_date="2026-12-04")
    assert sizing


def test_qfq_mode_requires_evidenced_adjustment(monkeypatch):
    from datetime import date
    from types import SimpleNamespace
    from aq_next.market_terminal import MarketTerminal
    day = "2026-12-04"
    raw = {"instrument_id":"CN.SH.600000","symbol":"600000.SH","data":{"provider":"TEST"},
           "bars":[{"time":day, "close":"10"}]}
    row = SimpleNamespace(instrument_id=raw["instrument_id"], trade_date=date.fromisoformat(day),
                          open=5, high=5, low=5, close=5, volume=100, source="TEST", adjustment="AKSHARE_TX_QFQ")
    terminal = MarketTerminal(SimpleNamespace(provider_id="TEST", fetch_daily=lambda *a, **kw:[row]))
    monkeypatch.setattr(terminal,"read",lambda *a, **kw: raw)
    result = terminal.read_daily_history("600000.SH", adjustment="qfq")
    assert result["adjustment_status"] == "QFQ" and Decimal(result["bars"][0]["close"]) == 5
    row.adjustment = "RAW"
    assert terminal.read_daily_history("600000.SH", adjustment="qfq")["adjustment_status"] == "RAW_FALLBACK"



def test_pingan_quota_persists_attempts_and_rolls_on_shanghai_day(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    import json

    from aq_next.data import pingan_skill_client as pingan
    from aq_next.data.source_settings import DataSourceSettings
    from aq_next.persistence.profile_lease import ProfileLease

    clock = {"now": moment(23, 59, 40)}
    monkeypatch.setattr(pingan, "_quota_now", lambda: clock["now"])

    def respond(url, headers, payload, timeout):
        if headers.get("X-Skill-ID") == "news-search":
            return 429, {"error_code": "DAILY_QUOTA_EXCEEDED"}
        return 200, {"code": 0, "data": {"items": [], "not_found": []}}

    credential = "quota-fixture-credential"
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        settings.save({"provider_id": "PINGAN_SKILL", "credentials": {"api_key": credential}})
        client = pingan.PingAnSkillClient(source_settings=settings, transport=respond)
        with ThreadPoolExecutor(max_workers=4) as executor:
            calls = list(executor.map(lambda _: client.query_quotes("600000.SH", bypass_cache=True), range(8)))
        assert len(calls) == 8
        client.query_quotes("600000.SH")
        with pytest.raises(pingan.PingAnSkillError):
            client.search_news("market")
        with pytest.raises(pingan.PingAnSkillError):
            client.query_quotes("600000.SH", bypass_cache=True)
        assert client.quota_summary() == {
            "date": "2026-12-04", "calls_by_skill": {"news-search": 1, "market-query": 8},
            "total_calls": 9, "cooldown_until": "2026-12-05T00:00:00+08:00",
            "cooldown_active": True, "storage_status": "PROFILE",
        }
    with ProfileLease.acquire(tmp_path) as lease:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        reopened = pingan.PingAnSkillClient(source_settings=settings)
        raw = reopened.quota_summary()
        assert raw["total_calls"] == 9
        assert credential not in json.dumps(raw)
        assert sorted(path.name for path in tmp_path.iterdir()) == [".aq-next-profile.lock", "data-sources.dpapi"]
        clock["now"] += timedelta(minutes=1)
        assert reopened.quota_summary()["total_calls"] == 0
        assert reopened.quota_summary()["cooldown_active"] is False



@pytest.mark.parametrize("basis", ["strategy", "trailing_high", "price_rule"])
def test_corporate_action_preserves_pre_ex_price_controls_until_operator_rebases(quant_store, basis, monkeypatch):
    from aq_next import sandbox_multi_agent
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    at = moment(10, 0)
    symbol = "600000.SH"
    buy = quant_store.submit_order({"symbol": symbol, "side": "BUY", "quantity": 100, "limit_price": "10"},
                                   execution_quote=book(at, symbol, asks=(("10", 100),)), now_dt=at)
    ex_date = quant_store.advance_day(now_dt=at)["sandbox_day"]
    action = {"symbol": symbol, "ex_date": ex_date, "action_id": "DIV-PRICE-BASIS", "bonus_per_share": 1}
    team = SandboxMultiAgentStore(quant_store.profile_root, quant_store.account_id)
    if basis == "strategy":
        team.upsert_symbol_strategy(symbol, {"status": "ACTIVE", "stop_loss_price": "9.50"})
    elif basis == "trailing_high":
        with team._lock:
            state = team._load_unlocked()
            state["trailing_highs"][symbol] = {"opening_fill_id": buy["fill"]["fill_id"],
                                              "highest_observed_price": "10.50", "as_of": at.isoformat()}
            team._save_unlocked(state)
    else:
        class FrozenClock(datetime):
            @classmethod
            def now(cls, tz=None):
                return at.astimezone(tz)

        monkeypatch.setattr(sandbox_multi_agent, "datetime", FrozenClock)
        team.create_price_rule({
            "symbol": symbol, "action": "SELL", "condition": "AT_OR_BELOW", "threshold": "9.50",
            "quantity": 100, "max_triggers": 1, "command_key": "pre-ex", "session_id": "sprint4a",
            "valid_from": ex_date, "valid_until": ex_date,
        })
    before = quant_store.path.read_bytes(), team.file_path.read_bytes()
    with pytest.raises(LocalSandboxError) as failure:
        quant_store.apply_corporate_action(action)
    assert failure.value.code == "SANDBOX_CORPORATE_ACTION_REBASE_REQUIRED"
    assert (quant_store.path.read_bytes(), team.file_path.read_bytes()) == before
    if basis == "strategy":
        team.delete_symbol_strategy(symbol)
        receipt = quant_store.apply_corporate_action(action)
        assert receipt["added_quantity"] == 100 and not receipt["live_enabled"]
