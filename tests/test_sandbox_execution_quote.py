from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import json
from threading import Event
from zoneinfo import ZoneInfo

import pytest

from aq_next import local_sandbox_paper, sandbox_multi_agent
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_calendar import adjacent_trading_day
from aq_next.sandbox_execution_quote import exchange_session_open, qualify_execution_quote, read_execution_quote
from aq_next.sandbox_execution_quote import PRACTICE_MODE, STRICT_MODE, select_execution_quote
from aq_next.sandbox_multi_agent import (
    SandboxAutopilotWorker, SandboxMultiAgentStore, evaluate_autopilot_risk, parse_synthesizer_decision,
    run_observation_cycle, _stage_decision_proposal,
)


SH = ZoneInfo("Asia/Shanghai")
OPEN = datetime(2026, 12, 4, 10, tzinfo=SH)
SYMBOL = "002023.SZ"


def _order_book(moment=OPEN, *, symbol=SYMBOL):
    return {
        "data": {"execution_evidence": True, "sandbox_execution_authorized": True},
        "quote": {"last": "8.00", "as_of": moment.isoformat()},
        "execution_quote": {
            "kind": "ORDER_BOOK", "quantity_unit": "SHARE", "price_unit": "CNY", "adjustment_mode": "RAW",
            "symbol": symbol, "source": "TEST_SANDBOX_BOOK", "as_of": moment.isoformat(),
            "trade_date": moment.date().isoformat(), "session": "CONTINUOUS_AM", "observation_id": "snapshot-1",
            "bid": {"price": "7.99", "available_quantity": 100},
            "ask": {"price": "8.01", "available_quantity": 100},
        },
    }


def _public_wire(provider, moment, *, ticker="sz002023"):
    fields = ["0"] * 33
    if provider == "TENCENT":
        fields[2] = ticker[2:]
        fields[9:11], fields[19:21] = ["7.99", "2"], ["8.01", "1"]
        fields[30] = moment.strftime("%Y%m%d%H%M%S")
        return f'v_{ticker}="{"~".join(fields)}";'
    fields[10:12], fields[20:22] = ["200", "7.99"], ["100", "8.01"]
    fields[30:32] = [moment.strftime("%Y-%m-%d"), moment.strftime("%H:%M:%S")]
    return f'var hq_str_{ticker}="{",".join(fields)}";'


def test_execution_channel_priority_and_entitlements(tmp_path):
    calls = []

    def select(local, commercial, *, mode=PRACTICE_MODE, network=True, moment=OPEN):
        calls.clear()
        return select_execution_quote(
            tmp_path, SYMBOL, now=moment, mode=mode, allow_network=network,
            bridge_fetcher=lambda _: calls.append("D") or local,
            commercial_fetcher=lambda _: calls.append("C") or commercial,
            public_fetcher=lambda provider, _: calls.append(provider) or _public_wire(provider, moment),
        )

    assert select(_order_book(), _order_book()).quote_tier == "LOCAL_BRIDGE" and calls == ["D"]
    stale = _order_book(OPEN - timedelta(minutes=2))
    assert select(stale, _order_book(), mode=STRICT_MODE).quote_tier == "COMMERCIAL_API" and calls == ["D", "C"]
    denied = _order_book()
    denied["data"]["sandbox_execution_authorized"] = False
    result = select(None, denied)
    assert result.practice_public_l1 and result.source == "PUBLIC_L1_PRACTICE_TENCENT"
    assert result.bid.available_quantity == 200 and result.ask.available_quantity == 100
    assert calls == ["D", "C", "TENCENT"]
    assert select(None, denied, mode=STRICT_MODE) is None and calls == ["D", "C"]
    assert select(None, None, network=False) is None and calls == ["D"]
    assert select(None, None, moment=OPEN.replace(hour=12)) is None and not calls


def test_public_practice_fallback_fills_once_and_discloses_tier(tmp_path, monkeypatch):
    from aq_next import sandbox_execution_quote
    from aq_next.workbench import Workbench

    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: OPEN.date().isoformat())
    moment = OPEN + timedelta(seconds=1)
    polls = []

    def fetch(provider, ticker):
        polls.append((provider, ticker))
        return (_public_wire(provider, OPEN - timedelta(minutes=5)) if provider == "TENCENT"
                else _public_wire(provider, moment))

    monkeypatch.setattr(sandbox_execution_quote, "_fetch_public_book", fetch)
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    sandbox.submit_order({"symbol": SYMBOL, "side": "BUY", "quantity": 200, "limit_price": "8.10"}, now_dt=OPEN)

    def poll(at):
        return run_observation_cycle(sandbox_store=sandbox, team_store=team, now_dt=at, pending_only=True)

    assert poll(OPEN)["sandbox"]["fills"] == []  # source timestamp is after the poll
    sandbox_state = poll(moment)["sandbox"]
    fill, = sandbox_state["fills"]
    assert (fill["quantity"], fill["fill_price"], fill["quote_source"]) == (100, "8.01", "PUBLIC_L1_PRACTICE_SINA")
    assert fill["quote_tier"] == "PUBLIC_L1_PRACTICE" and fill["execution_quote"]["practice_public_l1"]
    assert "非交易所撮合" in fill["execution_note"]
    snapshot = Workbench._project_sandbox_quote_channels(sandbox_state, team.status())
    assert snapshot["execution_quote_mode"] == PRACTICE_MODE and snapshot["last_execution_channel"] == fill["quote_tier"]
    assert snapshot["orders"][0]["last_execution_channel"] == fill["quote_tier"]
    assert len(poll(moment)["sandbox"]["fills"]) == 1
    assert polls[-2:] == [("TENCENT", "sz002023"), ("SINA", "sz002023")]
    team.update_config({"execution_quote_mode": STRICT_MODE})
    polls.clear()
    assert len(poll(moment)["sandbox"]["fills"]) == 1 and not polls
    assert SandboxMultiAgentStore(tmp_path, sandbox.account_id).status()["execution_quote_mode"] == STRICT_MODE


def test_strict_switch_during_public_fetch_blocks_fill(tmp_path, monkeypatch):
    from aq_next import sandbox_execution_quote

    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: OPEN.date().isoformat())
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    sandbox.submit_order({"symbol": SYMBOL, "side": "BUY", "quantity": 100, "limit_price": "8.10"}, now_dt=OPEN)
    moment = OPEN + timedelta(seconds=1)
    requested = []

    def change_mode_before_response(provider, ticker):
        requested.append(provider)
        team.update_config({"execution_quote_mode": STRICT_MODE})
        return _public_wire(provider, moment, ticker=ticker)

    monkeypatch.setattr(sandbox_execution_quote, "_fetch_public_book", change_mode_before_response)
    result = run_observation_cycle(sandbox_store=sandbox, team_store=team, pending_only=True, now_dt=moment)
    assert requested == ["TENCENT"]
    assert result["sandbox"]["fills"] == [] and result["sandbox"]["pending_order_count"] == 1
    assert result["multi_agent"]["last_execution_channels"][SYMBOL]["channel"] == "NONE"


def test_bid_ask_is_side_specific_and_must_be_fresh_verified_continuous_session():
    quote = read_execution_quote(_order_book())
    assert quote is not None

    def side(order_side, limit, *, current=OPEN, quote=quote):
        return qualify_execution_quote(quote, symbol=SYMBOL, side=order_side, limit_price=Decimal(limit), now=current)

    assert side("BUY", "8.02").price == Decimal("8.01")
    assert side("SELL", "7.98").price == Decimal("7.99")
    assert side("BUY", "8.00") is None and side("SELL", "8.00") is None
    assert side("BUY", "8.02", current=OPEN - timedelta(seconds=1)) is None
    assert side("BUY", "8.02", current=OPEN + timedelta(seconds=61)) is None
    assert side("BUY", "8.02", quote=replace(quote, trade_date=(OPEN - timedelta(days=1)).date())) is None
    assert side("BUY", "8.02", quote=replace(quote, symbol="601899.SH")) is None
    assert side("BUY", "8.02", quote=replace(quote, ask=None)) is None
    assert side("BUY", "8.02", quote=replace(quote, session="CONTINUOUS_PM")) is None
    assert not exchange_session_open(OPEN.replace(hour=9, minute=25))
    assert not exchange_session_open(OPEN.replace(hour=11, minute=30))
    assert not exchange_session_open(OPEN.replace(hour=14, minute=57))
    assert not exchange_session_open(OPEN.replace(day=5))
    assert not exchange_session_open(OPEN.replace(month=10, day=2))
    assert not exchange_session_open(OPEN.replace(year=2027))


@pytest.mark.parametrize("metadata", [
    {"display_only": True}, {"execution_authority": False}, {"sandbox_execution_authorized": False},
])
def test_display_or_unapproved_adapters_cannot_supply_evidence(metadata):
    packet = _order_book()
    packet["data"].update(metadata)
    assert read_execution_quote(packet) is None


def test_timestamp_and_side_specific_share_liquidity_are_required():
    packet = _order_book()
    packet["execution_quote"]["as_of"] = OPEN.date().isoformat()
    assert read_execution_quote(packet) is None
    packet = _order_book()
    packet["execution_quote"]["ask"] = {"price": "8.01", "volume": 100000}
    assert read_execution_quote(packet) is None
    packet = _order_book()
    packet["execution_quote"]["quantity_unit"] = "LOT"
    assert read_execution_quote(packet) is None


def test_unwatched_manual_order_does_not_fill_from_reference_or_cumulative_volume(tmp_path, monkeypatch):
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: OPEN.date().isoformat())
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    receipt = sandbox.submit_order({"symbol": SYMBOL, "side": "BUY", "quantity": 100,
                                    "limit_price": "8.10", "reference_price": "8.00"}, now_dt=OPEN)
    assert receipt["status"] == "PENDING"
    result = run_observation_cycle(
        sandbox_store=sandbox, team_store=team, pending_only=True, allow_network_quotes=False,
        now_dt=OPEN + timedelta(seconds=1),
        quote_fetcher=lambda _: {"quote": {"last": "8.00", "volume": 1_000_000, "as_of": OPEN.isoformat()}},
    )
    assert not team.status()["watchlist_items"] and not team.status()["autopilot"]["enabled"]
    assert result["observed"][0]["matching_status"] == "NO_QUALIFIED_COUNTERPARTY_QUOTE"
    assert result["sandbox"]["fills"] == [] and result["sandbox"]["pending_order_symbols"] == [SYMBOL]


def test_pending_worker_can_fill_while_strategy_is_waiting(tmp_path, monkeypatch):
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: OPEN.date().isoformat())
    poll_time = OPEN + timedelta(seconds=1)
    monkeypatch.setattr(sandbox_multi_agent, "_now_dt", lambda: poll_time)
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    team.update_config({"autopilot": {"enabled": True}})

    strategy_started, release_strategy, booked = Event(), Event(), Event()
    original_match = sandbox.update_price_and_match

    def capture_match(**kwargs):
        result = original_match(**kwargs)
        if result["matched_orders"]:
            booked.set()
        return result

    def wait_for_strategy(*_):
        strategy_started.set()
        release_strategy.wait(timeout=8)

    monkeypatch.setattr(sandbox, "update_price_and_match", capture_match)
    worker = SandboxAutopilotWorker(
        profile_root=tmp_path, account_id=sandbox.account_id,
        context_factory=lambda: (None, None, sandbox, team, []),
        execution_quote_fetcher=lambda symbol: _order_book(poll_time, symbol=symbol),
    )
    monkeypatch.setattr(worker, "_run_strategy", wait_for_strategy)
    try:
        worker.start()
        assert strategy_started.wait(timeout=5)
        sandbox.submit_order({"symbol": SYMBOL, "side": "BUY", "quantity": 100, "limit_price": "8.10"}, now_dt=OPEN)
        worker.start()
        assert booked.wait(timeout=5)
        snapshot = sandbox.status(now_dt=poll_time)
        assert snapshot["pending_order_count"] == 0
        assert snapshot["fills"][0]["fill_price"] == "8.01"
        assert snapshot["fills"][0]["execution_quote"]["observation_id"] == "snapshot-1"
    finally:
        release_strategy.set()
        worker.stop()


def test_worker_wakeup_survives_stop_while_previous_poll_is_exiting(tmp_path):
    entered, release, restarted = Event(), Event(), Event()

    def context_factory():
        if not entered.is_set():
            entered.set()
            release.wait(timeout=8)
        else:
            restarted.set()
        return None

    worker = SandboxAutopilotWorker(profile_root=tmp_path, account_id="worker-race", context_factory=context_factory)
    try:
        worker.start()
        assert entered.wait(timeout=5)
        worker.stop(timeout=0)
        worker.start()
        release.set()
        assert restarted.wait(timeout=5)
        assert worker.running
    finally:
        release.set()
        worker.stop()


@pytest.mark.parametrize("qualified", [False, True])
def test_automatic_order_passes_source_evidence_and_reports_actual_status(tmp_path, monkeypatch, qualified):
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: OPEN.date().isoformat())
    sandbox = LocalSandboxStore(tmp_path)
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    sandbox.enable()
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    decision = {"action": "BUY", "symbol": SYMBOL, "suggested_quantity": 100, "suggested_price": "8.10"}
    risk = evaluate_autopilot_risk(decision=decision, sandbox=sandbox.status(now_dt=OPEN), team_state=team.status(),
                                  bypass_confidence=True, now_dt=OPEN)
    market = {"last_price": "8.00", "source": "FIXTURE_LAST_PRINT"}
    if qualified:
        market["execution_quote"] = read_execution_quote(_order_book())
    proposal, result = _stage_decision_proposal(
        sandbox, team, run_id="controlled-book", trigger="SCHEDULED_PATROL", decision=decision,
        market=market, risk_check=risk, should_auto_execute=True, execution_quote=market.get("execution_quote"), now_dt=OPEN,
    )
    if qualified:
        assert proposal["status"] == "AUTO_EXECUTED" and result["status"] == "FILLED"
        assert result["fill"]["quote_source"] == "TEST_SANDBOX_BOOK" and result["fill"]["fill_price"] == "8.01"
    else:
        assert proposal["status"] == "AUTO_SUBMITTED" and result["status"] == "PENDING"
        assert result["fill"] is None and result["order"]["pending_reason"] == "QUOTE_UNAVAILABLE"


@pytest.mark.parametrize("symbol, quantity, action", [
    ("INVALID", 100, "BUY"), ("601899.SH", 100, "ADD"),
    (SYMBOL, 99, "BUY"), (SYMBOL, None, "ADD"), (SYMBOL, 100.5, "BUY"),
    (SYMBOL, 50, "REDUCE"), (SYMBOL, None, "EXIT"),
])
def test_automatic_risk_rejects_mismatched_symbol_and_invalid_or_inflated_quantity(symbol, quantity, action):
    decision = parse_synthesizer_decision(json.dumps({
        "action": action, "symbol": symbol, "suggested_quantity": quantity,
        "suggested_price": "8.01", "confidence": 0.95,
    }), fallback_symbol=SYMBOL, fallback_price="8.00")
    risk = evaluate_autopilot_risk(
        decision=decision, sandbox={"active": True, "available_cash": "100000", "total_equity": "100000",
                                    "positions": [{"symbol": SYMBOL, "available_quantity": 125, "market_value": "1000"}]},
        team_state={}, now_dt=OPEN,
    )
    assert not risk["approved"] and risk["approved_quantity"] == 0
    assert risk["reasons"] in (["RISK_SYMBOL_INVALID"], ["RISK_QUANTITY_INVALID"])


def test_exact_odd_lot_position_can_still_be_closed():
    risk = evaluate_autopilot_risk(
        decision={"action": "EXIT", "symbol": SYMBOL, "suggested_quantity": 125, "suggested_price": "8.01"},
        sandbox={"active": True, "positions": [{"symbol": SYMBOL, "available_quantity": 125}]},
        team_state={}, bypass_confidence=True, now_dt=OPEN,
    )
    assert risk["approved"] and risk["approved_quantity"] == 125


def test_five_minute_rule_uses_latest_same_day_slots_and_skips_lunch(tmp_path):
    moment = OPEN.replace(hour=13, minute=5)
    morning = {"time": moment.replace(hour=11, minute=30).isoformat(), "close": "8.01"}
    afternoon = {"time": moment.isoformat(), "close": "8.02"}
    overnight = {"time": (moment - timedelta(days=1)).replace(hour=15, minute=0).isoformat(), "close": "99.99"}
    before_gap = {"time": moment.replace(hour=11, minute=25).isoformat(), "close": "8.05"}
    in_progress = {"time": moment.replace(minute=10).isoformat(), "close": "99.99"}

    def closes(bars, *, basis="END", observed=moment):
        market = {"as_of": observed.isoformat(), "intraday_interval": "5m",
                  "intraday_timestamp_basis": basis, "intraday_bars": bars}
        return sandbox_multi_agent._intraday_technical_indicators(market, observed, tmp_path)[0]

    assert closes([afternoon, overnight, before_gap, morning, in_progress]) == list(map(Decimal, ("8.05", "8.01", "8.02")))
    assert closes([afternoon, overnight, before_gap, in_progress]) == [Decimal("8.02")]
    assert closes([afternoon, afternoon, morning]) == []
    assert closes([afternoon, morning], basis=None) == []
    opened_at = OPEN.replace(hour=9, minute=30)
    start_label = {"time": opened_at.isoformat(), "close": "8.01"}
    assert closes([start_label], basis="START", observed=opened_at + timedelta(minutes=4)) == []
    assert closes([start_label, overnight], basis="START", observed=opened_at + timedelta(minutes=5)) == [Decimal("8.01")]


def test_same_time_volume_needs_complete_same_unit_slots_for_each_trading_day(tmp_path):
    moment = OPEN.replace(hour=9, minute=40)
    day = moment.date()
    bars = []
    for index in range(6):
        if index:
            day = adjacent_trading_day(day, -1, tmp_path)
            assert day is not None
        for minute in (35, 40, 45):
            label = moment.replace(year=day.year, month=day.month, day=day.day, minute=minute)
            bars.append({"time": label.isoformat(), "close": "8.00", "volume": 999999 if minute == 45 else 200 if index == 0 else 100})
    market = {"as_of": moment.isoformat(), "intraday_interval": "5m", "intraday_timestamp_basis": "END",
              "intraday_volume_basis": "INTERVAL", "intraday_volume_unit": "SHARE", "intraday_bars": bars,
              "volume": 999999999, "volume_ratio_5d": 500}

    def ratio(**change):
        return sandbox_multi_agent._intraday_technical_indicators({**market, **change}, moment, tmp_path)[1]

    assert ratio() == Decimal(2)
    assert ratio(intraday_bars=bars[1:]) is None
    assert ratio(intraday_volume_basis="CUMULATIVE") is None
    assert ratio(intraday_volume_unit=None) is None
    assert ratio(intraday_bars=[{**bars[0], "volume_unit": "LOT"}, *bars[1:]]) is None
    assert ratio(as_of=(moment - timedelta(days=1)).isoformat()) is None


@pytest.mark.parametrize("corruption", ["invalid-json", "invalid-utf8", "invalid-container", "read-denied"])
def test_team_recovery_refuses_reads_and_mutations_without_overwriting_file(tmp_path, monkeypatch, corruption):
    team = SandboxMultiAgentStore(tmp_path)
    assert team.status()["watchlist_items"] == []
    team.add_watchlist_items([{"symbol": SYMBOL}])
    original = team.file_path.read_bytes()
    if corruption == "invalid-json":
        team.file_path.write_bytes(b"{broken")
    elif corruption == "invalid-utf8":
        team.file_path.write_bytes(b"\xff")
    elif corruption == "invalid-container":
        state = json.loads(original)
        state["watchlist_items"] = []
        team.file_path.write_text(json.dumps(state), encoding="utf-8")
    else:
        read_text = type(team.file_path).read_text

        def denied(path, *args, **kwargs):
            if path == team.file_path:
                raise PermissionError("test backup preservation")
            return read_text(path, *args, **kwargs)

        monkeypatch.setattr(type(team.file_path), "read_text", denied)
    damaged = team.file_path.read_bytes()

    for operation in (team.status, lambda: team.update_config({"autopilot": {"enabled": True}})):
        with pytest.raises(LocalSandboxError) as exc:
            operation()
        assert exc.value.code == "SANDBOX_LEDGER_RECOVERY_REQUIRED"
        assert "团队配置文件" in str(exc.value)
        assert team.file_path.read_bytes() == damaged
