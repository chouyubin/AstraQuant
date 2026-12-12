import json
from datetime import datetime, timedelta
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_calendar import adjacent_trading_day, next_trading_day
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote
from aq_next.sandbox_multi_agent import (
    SandboxAutopilotWorker,
    SandboxMultiAgentStore,
    _next_price_rule_schedule_delay,
    run_observation_cycle,
)


SHANGHAI = ZoneInfo("Asia/Shanghai")


def _morning_volume_bars(moment, profile_root):
    bars = []
    day = moment.date()
    for day_offset in range(6):
        if day_offset:
            day = adjacent_trading_day(day, -1, profile_root)
            assert day is not None
        first_end = datetime.combine(day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=9, minute=35)
        for slot in range(9 * 60 + 35, moment.hour * 60 + moment.minute + 1, 5):
            end = first_end + timedelta(minutes=slot - (9 * 60 + 35))
            bars.append({"time": end.isoformat(), "close": "8.10", "volume": 100 if day_offset else 200})
    return bars


def test_risk_rejection_does_not_complete_or_consume_rule_trigger(tmp_path):
    moment = datetime.now(SHANGHAI).replace(microsecond=0)
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-retry", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-retry")
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "SEMI_AUTO"}})
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "BUY", "quantity": 100, "max_triggers": 1,
        "valid_until": moment.date().isoformat(), "session_id": "session-v5",
        "command_key": "create-v5-rule",
    })["rule"]

    def evaluate(price, at):
        return team.evaluate_price_rules(
            rule["symbol"], Decimal(price), sandbox_store=sandbox,
            market={"last_price": price, "source": "TEST_CURRENT_QUOTE", "as_of": at.isoformat(timespec="seconds")},
            moment=at, allow_auto_trade=True,
        )

    rejected = evaluate("8.01", moment)
    assert [row["outcome"] for row in rejected] == ["SKIPPED_RISK"]
    state = team.status()["price_rules"]["rules"][0]
    assert state["status"] == "ACTIVE"
    assert state["trigger_count"] == 0

    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    evaluate("7.99", moment + timedelta(seconds=1))
    later = moment + timedelta(seconds=2)
    submitted = evaluate("8.02", later)
    assert [row["outcome"] for row in submitted] == ["ORDER_SUBMITTED"]
    state = team.status()["price_rules"]["rules"][0]
    assert state["status"] == "COMPLETED"
    assert state["trigger_count"] == 1


def test_two_explicit_price_predicates_with_or_trigger_once(tmp_path):
    from aq_next.sandbox_price_language import parse_sandbox_price_language

    message = "海特高新突破8元或跌破7元提醒一次当日有效"
    parsed = parse_sandbox_price_language(message)
    assert parsed["complete"]
    assert parsed["condition_any"] == [
        {"condition": "CROSS_UP", "threshold": "8"},
        {"condition": "CROSS_DOWN", "threshold": "7"},
    ]
    moment = datetime.now(SHANGHAI).replace(microsecond=0)
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-or")
    rule = team.create_price_rule({
        "symbol": "002023.SZ", **{key: parsed[key] for key in ("condition", "condition_any", "threshold", "action", "max_triggers")},
        "valid_until": moment.date().isoformat(), "session_id": "session-or", "command_key": "create-or",
    })["rule"]
    team.evaluate_price_rules(rule["symbol"], Decimal("8.10"), sandbox_store=LocalSandboxStore(tmp_path, "acct-rule-or"),
                              market={"last_price": "8.10", "source": "TEST", "as_of": moment.isoformat()}, moment=moment,
                              allow_auto_trade=False)
    fired = team.evaluate_price_rules(rule["symbol"], Decimal("6.90"), sandbox_store=LocalSandboxStore(tmp_path, "acct-rule-or"),
                                      market={"last_price": "6.90", "source": "TEST", "as_of": (moment + timedelta(seconds=1)).isoformat()},
                                      moment=moment + timedelta(seconds=1), allow_auto_trade=False)
    assert [row["outcome"] for row in fired] == ["ALERTED"]
    assert team.status()["price_rules"]["rules"][0]["status"] == "COMPLETED"


def test_price_rule_limit_and_total_budget_apply_to_cumulative_add_ladder(tmp_path):
    moment = datetime.now(SHANGHAI).replace(microsecond=0)
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-budget", default_initial_cash="200000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-budget")
    team.update_config({"autopilot": {
        "enabled": True, "execution_mode": "FULL_AUTO", "max_single_order_amount": 80000,
        "max_position_pct": 100,
    }})
    created = team.create_price_rule({
        "symbol": "600519.SH", "condition": "AT_OR_BELOW", "threshold": "100.00",
        "action": "ADD", "max_triggers": 2, "valid_until": moment.date().isoformat(),
        "session_id": "session-budget", "command_key": "create-budget-rule",
        "total_budget": "100000", "add_ladder": [
            {"drop_pct": "3", "budget_pct": "25"},
            {"drop_pct": "6", "budget_pct": "75"},
        ],
    })["rule"]

    def evaluate(price, at):
        text = f"{price:.2f}"
        return team.evaluate_price_rules(
            created["symbol"], Decimal(text), sandbox_store=sandbox,
            market={"last_price": text, "source": "TEST_CURRENT_QUOTE", "as_of": at.isoformat(timespec="seconds")},
            moment=at, allow_auto_trade=True,
        )

    assert evaluate(101, moment) == []
    first = evaluate(97, moment + timedelta(seconds=1))
    assert [row["outcome"] for row in first] == ["ORDER_SUBMITTED"]
    order1 = sandbox.status()["orders"][0]
    assert (order1["side"], order1["quantity"], order1["limit_price"]) == ("BUY", 200, "97.00")

    assert evaluate(95, moment + timedelta(seconds=2)) == []
    second = evaluate(94, moment + timedelta(seconds=3))
    assert [row["outcome"] for row in second] == ["ORDER_SUBMITTED"]
    orders = sandbox.status()["orders"]
    assert [row["quantity"] for row in orders] == [200, 700]
    rule = team.status()["price_rules"]["rules"][0]
    assert rule["trigger_count"] == 2
    assert rule["status"] == "COMPLETED"


def test_technical_filters_require_real_observed_metrics_and_match_all_filters(tmp_path):
    trade_day = next_trading_day(datetime.now(SHANGHAI).date(), tmp_path)
    assert trade_day is not None
    moment = datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=9, minute=40)
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-filter")
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_until": moment.date().isoformat(),
        "session_id": "session-filter", "command_key": "create-filter-rule",
        "filters": {"moving_average_days": 10, "volume_ratio_min": "1.5"},
    })["rule"]

    def evaluate(price, at, **indicators):
        text = f"{price:.2f}"
        return team.evaluate_price_rules(
            rule["symbol"], Decimal(text), sandbox_store=LocalSandboxStore(tmp_path, "acct-rule-filter"),
            market={"last_price": text, "source": "TEST_CURRENT_QUOTE", "as_of": at.isoformat(timespec="seconds"), **indicators},
            moment=at, allow_auto_trade=False,
        )

    missing = evaluate(8.1, moment)
    assert [row["outcome"] for row in missing] == ["WAITING_INDICATORS"]
    daily_ratio = evaluate(8.1, moment + timedelta(seconds=1), ma10="8.00", volume_ratio_5d=2.0)
    assert [row["outcome"] for row in daily_ratio] == ["WAITING_INDICATORS"]
    evidence = {"intraday_interval": "5m", "intraday_timestamp_basis": "END",
                "intraday_volume_unit": "SHARE", "intraday_volume_basis": "INTERVAL",
                "intraday_bars": _morning_volume_bars(moment, tmp_path)}
    unmet = evaluate(8.1, moment + timedelta(seconds=2), ma10="8.20", **evidence)
    assert [row["outcome"] for row in unmet] == ["WAITING_FILTERS"]
    matched = evaluate(8.1, moment + timedelta(seconds=3), ma10="8.00", **evidence)
    assert [row["outcome"] for row in matched] == ["ALERTED"]


def test_rule_execution_limit_is_separate_from_trigger_threshold(tmp_path):
    moment = datetime.now(SHANGHAI).replace(microsecond=0)
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-limit", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-limit")
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "BUY", "quantity": 100, "max_triggers": 1,
        "valid_until": moment.date().isoformat(), "session_id": "session-limit",
        "command_key": "create-limit-rule", "execution_limit_price": "8.50",
        "total_budget": "900.00",
    })["rule"]
    rows = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market={"last_price": "8.01", "source": "TEST_CURRENT_QUOTE", "as_of": moment.isoformat(timespec="seconds")},
        moment=moment, allow_auto_trade=True,
    )
    assert [row["outcome"] for row in rows] == ["ORDER_SUBMITTED"]
    order = sandbox.status()["orders"][0]
    assert order["limit_price"] == "8.50"
    assert order["reference_price"] == "8.01"
    assert order["price_rule"]["terms"]["contract_version"] == "AQN-PRICE-RULE/2"
    assert order["price_rule"]["terms"]["threshold"] == "8.00"
    assert order["price_rule"]["trigger_quote"] == {
        "price": "8.01", "source": "TEST_CURRENT_QUOTE",
        "as_of": moment.isoformat(timespec="seconds"),
        "triggered_at": moment.isoformat(timespec="seconds"),
    }


def test_cross_day_scheduled_rule_uses_verified_trading_date_and_exact_minute(tmp_path):
    now = datetime.now(SHANGHAI).replace(microsecond=0)
    next_day = next_trading_day(now.date(), profile_root=tmp_path)
    assert next_day is not None
    schedule_moment = datetime.combine(next_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=9, minute=35)
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-schedule")
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-schedule")
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_from": now.date().isoformat(),
        "valid_until": next_day.isoformat(), "session_id": "session-schedule",
        "command_key": "create-scheduled-rule", "schedule": {"times": ["09:35"], "weekdays": [next_day.isoweekday()]},
    })["rule"]
    delay = _next_price_rule_schedule_delay({"price_rules": {"rules": [rule]}}, now, profile_root=tmp_path)
    assert delay is not None and delay > 0

    rows = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.10"), sandbox_store=sandbox,
        market={"last_price": "8.10", "source": "TEST_CURRENT_QUOTE", "as_of": schedule_moment.isoformat(timespec="seconds")},
        moment=schedule_moment, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in rows] == ["ALERTED"]

    delayed_rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_from": now.date().isoformat(),
        "valid_until": next_day.isoformat(), "session_id": "session-schedule",
        "command_key": "create-delayed-rule", "schedule": {"times": ["09:35"], "weekdays": [next_day.isoweekday()]},
    })["rule"]
    delayed = schedule_moment.replace(second=30)
    late_quote = delayed - timedelta(minutes=1)
    waiting = team.evaluate_price_rules(
        "600519.SH", Decimal("8.10"), sandbox_store=sandbox,
        market={"last_price": "8.10", "source": "TEST_CURRENT_QUOTE", "as_of": late_quote.isoformat(timespec="seconds")},
        moment=delayed, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in waiting] == ["WAITING_FRESH_QUOTE"]
    delayed_state = next(row for row in team.status()["price_rules"]["rules"] if row["rule_id"] == delayed_rule["rule_id"])
    assert f"{next_day.isoformat()}T09:35" in delayed_state["schedule_fires"]
    fresh = delayed + timedelta(seconds=5)
    assert _next_price_rule_schedule_delay({"price_rules": {"rules": [delayed_state]}}, fresh, profile_root=tmp_path) is None
    retry_same_minute = team.evaluate_price_rules(
        "600519.SH", Decimal("8.10"), sandbox_store=sandbox,
        market={"last_price": "8.10", "source": "TEST_CURRENT_QUOTE", "as_of": fresh.isoformat(timespec="seconds")},
        moment=fresh, allow_auto_trade=False,
    )
    assert retry_same_minute == []
    assert next(row for row in team.status()["price_rules"]["rules"] if row["rule_id"] == delayed_rule["rule_id"])["trigger_count"] == 0

    missed = schedule_moment + timedelta(minutes=1)
    missed_rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_from": now.date().isoformat(),
        "valid_until": next_day.isoformat(), "session_id": "session-schedule",
        "command_key": "create-missed-rule", "schedule": {"times": ["09:35"], "weekdays": [next_day.isoweekday()]},
    })["rule"]
    assert team.evaluate_price_rules(
        "600519.SH", Decimal("8.10"), sandbox_store=sandbox,
        market={"last_price": "8.10", "source": "TEST_CURRENT_QUOTE", "as_of": missed.isoformat(timespec="seconds")},
        moment=missed, allow_auto_trade=False,
    ) == []
    assert next(row for row in team.status()["price_rules"]["rules"] if row["rule_id"] == missed_rule["rule_id"])["trigger_count"] == 0


def test_observation_cycle_builds_technical_filters_from_daily_bars_and_live_volume(tmp_path, monkeypatch):
    import aq_next.market_terminal as market_terminal

    from aq_next.sandbox_calendar import next_trading_day

    today = datetime.now(SHANGHAI).date()
    trade_day = next_trading_day(today, profile_root=tmp_path)
    assert trade_day is not None
    moment = datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=10, minute=5)
    team = SandboxMultiAgentStore(tmp_path, "acct-observed-indicators")
    sandbox = LocalSandboxStore(tmp_path, "acct-observed-indicators", default_initial_cash="100000.00")
    sandbox.enable()
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_from": today.isoformat(),
        "valid_until": trade_day.isoformat(), "session_id": "session-observed-indicators",
        "command_key": "create-observed-indicators", "filters": {
            "moving_average_days": 5, "volume_ratio_min": "1.5",
        },
    })["rule"]

    def daily_bars(count):
        return [{"time": (trade_day - timedelta(days=count - index)).isoformat(),
                 "close": "8.00", "high": "8.10", "low": "7.90", "volume": 100}
                for index in range(count)]

    quote_at = moment
    bars = daily_bars(3)
    market_calls = []

    class FakeMarketTerminal:
        def read(self, symbol, *, interval, limit, provider_id=None):
            market_calls.append((symbol, interval, limit, provider_id))
            if interval == "5m":
                return {"interval": "5m", "quote": {
                    "last": "9.00", "volume": 1,
                    "as_of": quote_at.isoformat(timespec="seconds"),
                    "observation_status": "CURRENT",
                }, "bars": _morning_volume_bars(quote_at, tmp_path),
                    "data": {"provider_id": "TEST_PROVIDER", "source_key": "TEST", "timestamp_basis": "END",
                             "volume_unit": "SHARE", "volume_basis": "INTERVAL"}}
            return {"quote": {"last": "8.00", "as_of": trade_day.isoformat()},
                    "bars": bars, "data": {"provider_id": "TEST_PROVIDER", "source_key": "TEST"}}

    monkeypatch.setattr(market_terminal, "MarketTerminal", FakeMarketTerminal)

    first = run_observation_cycle(
        profile_root=tmp_path, sandbox_store=sandbox, team_store=team,
        allow_network_quotes=True, now_dt=moment,
    )
    assert first["status"] == "COMPLETED"
    assert [(row[1], row[2]) for row in market_calls[:2]] == [("5m", 288), ("1d", 30)]
    assert ("1d", 30) in [(row[1], row[2]) for row in market_calls]
    rule_log = team.status()["price_rules"]["execution_log"]
    assert any(row["rule_id"] == rule["rule_id"] and row["outcome"] == "WAITING_INDICATORS" for row in rule_log)

    bars = daily_bars(10)
    quote_at = moment + timedelta(seconds=1)
    market_calls.clear()
    second = run_observation_cycle(
        profile_root=tmp_path, sandbox_store=sandbox, team_store=team,
        allow_network_quotes=True, now_dt=quote_at,
    )
    assert [(row[1], row[2]) for row in market_calls[:2]] == [("5m", 288), ("1d", 30)]
    assert ("1d", 30) in [(row[1], row[2]) for row in market_calls]
    assert second["observed"][0]["last_price"] == "9.00"
    rule_log = team.status()["price_rules"]["execution_log"]
    assert any(row["rule_id"] == rule["rule_id"] and row["outcome"] == "ALERTED" for row in rule_log)


def test_pending_rule_limit_occupies_budget_until_cancelled(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-pending-budget", default_initial_cash="100000.00")
    sandbox.enable()
    def submit(command_key):
        return sandbox.submit_price_rule_order({
            "symbol": "600519.SH", "side": "BUY", "quantity": 100,
            "limit_price": "9.00", "reference_price": "10.00",
            "execution_mode": "IMMEDIATE_OR_PENDING", "command_key": command_key,
        }, max_single_order_amount="20000", max_position_pct="25",
            total_rule_budget="1050.00", rule_id="PR-PENDING-BUDGET", trigger_no=int(command_key[-1]))

    first = submit("rule-order-1")
    assert first["order"]["state"] == "PENDING"
    with pytest.raises(LocalSandboxError) as exc:
        submit("rule-order-2")
    assert exc.value.code == "SANDBOX_PRICE_RULE_TOTAL_BUDGET"
    sandbox.cancel_order(first["order"]["order_id"])
    second = submit("rule-order-2")
    assert second["order"]["state"] == "PENDING"


def test_filled_rule_budget_uses_actual_notional_plus_real_fees(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "acct-rule-fill-budget", default_initial_cash="100000.00")
    sandbox.enable()
    trade_day = next_trading_day(datetime.now(SHANGHAI).date(), profile_root=tmp_path)
    assert trade_day is not None
    market_open = datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=10)

    def submit(command_key, trigger_no, limit_price, reference_price, ask_price):
        moment = market_open + timedelta(seconds=trigger_no)
        evidence = SandboxExecutionQuote(
            "600519.SH", "TEST_RULE_ORDER_BOOK", moment, trade_day, "CONTINUOUS_AM", command_key,
            ask=SandboxExecutionLevel(Decimal(ask_price), 100),
        )
        return sandbox.submit_price_rule_order({
            "symbol": "600519.SH", "side": "BUY", "quantity": 100,
            "limit_price": limit_price, "reference_price": reference_price,
            "execution_mode": "IMMEDIATE_OR_PENDING", "command_key": command_key,
        }, max_single_order_amount="20000", max_position_pct="25",
            total_rule_budget="1020.00", rule_id="PR-FILLED-BUDGET", trigger_no=trigger_no,
            execution_quote=evidence, now_dt=moment)

    first = submit("filled-rule-order-1", 1, "10.00", "9.99", "8.00")
    assert first["order"]["state"] == "FILLED"
    first_snapshot = sandbox.status(now_dt=market_open + timedelta(seconds=1))
    first_fill = first_snapshot["fills"][0]
    assert first_fill["fill_price"] == "8.00"
    assert Decimal(first_snapshot["price_rule_commitments"]["PR-FILLED-BUDGET"]) == (
        Decimal(first_fill["notional"]) + Decimal(first_fill["fees"]["total"]))
    assert Decimal(first_fill["notional"]) + Decimal(first_fill["fees"]["total"]) < Decimal("1000.00")
    second = submit("filled-rule-order-2", 2, "2.00", "1.75", "1.50")
    assert second["order"]["state"] == "FILLED"
    assert len(sandbox.status(now_dt=market_open + timedelta(seconds=2))["fills"]) == 2


def test_rule_history_is_durable_and_pages_beyond_recent_status_window(tmp_path):
    moment = datetime.now(SHANGHAI).replace(microsecond=0)
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-history")
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_until": moment.date().isoformat(),
        "session_id": "session-history", "command_key": "create-history-rule",
    })["rule"]
    team.control_price_rule(rule["rule_id"], "PAUSE", command_key="pause-history-rule")

    first_page = team.get_price_rule_history(rule_id=rule["rule_id"], limit=1)
    assert [row["outcome"] for row in first_page["history"]] == ["PAUSED"]
    assert first_page["has_more"] is True
    reopened = SandboxMultiAgentStore(tmp_path, "acct-rule-history")
    older = reopened.get_price_rule_history(
        rule_id=rule["rule_id"], limit=1, before_id=first_page["next_before_id"],
    )
    assert [row["outcome"] for row in older["history"]] == ["CREATED"]
    assert reopened.price_rule_history_path.is_file()


def test_cross_day_rule_rejects_dates_without_verified_exchange_calendar(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-calendar-unknown")
    with pytest.raises(LocalSandboxError) as exc:
        team.create_price_rule({
            "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
            "action": "ALERT", "max_triggers": 1, "valid_from": "2028-01-04",
            "valid_until": "2028-01-04", "session_id": "session-calendar",
            "command_key": "create-unknown-calendar", "schedule": {"times": ["09:35"], "weekdays": [1]},
        })
    assert exc.value.code == "SANDBOX_PRICE_RULE_CALENDAR_UNKNOWN"


def test_autopilot_worker_shortens_fifteen_minute_poll_to_scheduled_minute(tmp_path, monkeypatch):
    import aq_next.sandbox_multi_agent as sandbox_module

    trade_day = next_trading_day(datetime.now(SHANGHAI).date(), profile_root=tmp_path)
    assert trade_day is not None
    clock = {"moment": datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=9, minute=34),
             "monotonic": 0.0}
    rule = {
        "rule_id": "PR-WAKE", "status": "ACTIVE", "valid_from": trade_day.isoformat(),
        "valid_until": trade_day.isoformat(), "schedule": {"times": ["09:35"], "weekdays": [trade_day.isoweekday()]},
    }

    wait_count = {"value": 0}

    class Wake:
        def wait(self, timeout):
            wait_count["value"] += 1
            if wait_count["value"] > 20:
                worker._stop.set()
                return
            clock["moment"] += timedelta(seconds=timeout)
            clock["monotonic"] += timeout

        def clear(self):
            return None

    class Sandbox:
        profile_root = tmp_path

        def status(self, **_kwargs):
            return {"enabled": True, "active": True}

        def auto_roll_day(self, **_kwargs):
            return None

    class Team:
        def status(self):
            return {
                "autopilot": {"enabled": True, "poll_interval_minutes": 15,
                              "trading_hours_only": False, "eod_review_enabled": False},
                "price_rules": {"rules": [rule]},
            }

    worker = SandboxAutopilotWorker(
        profile_root=tmp_path, account_id="acct-worker-wake",
        context_factory=lambda: (None, None, Sandbox(), Team(), []),
    )
    worker._wake = Wake()
    cycles = []

    def run_cycle(**_kwargs):
        cycles.append(clock["moment"])
        if len(cycles) >= 2:
            worker._stop.set()
        return {"status": "COMPLETED"}

    class InlineStrategy:
        def __init__(self, *, target, args, **_kwargs):
            self.target, self.args = target, args

        def start(self):
            self.target(*self.args)

        def is_alive(self):
            return False

    monkeypatch.setattr(sandbox_module, "_now_dt", lambda: clock["moment"])
    monkeypatch.setattr(sandbox_module.time, "monotonic", lambda: clock["monotonic"])
    monkeypatch.setattr(sandbox_module, "run_observation_cycle", run_cycle)
    monkeypatch.setattr(sandbox_module, "Thread", InlineStrategy)
    worker._loop(worker._stop)
    assert len(cycles) == 2
    assert cycles[1].strftime("%H:%M") == "09:35"


def test_future_resume_is_persisted_cancellable_and_applied_by_actual_patrol(tmp_path):
    from aq_next.sandbox_calendar import next_trading_day

    today = datetime.now(SHANGHAI).date()
    effective_date = next_trading_day(today, profile_root=tmp_path)
    assert effective_date is not None
    team = SandboxMultiAgentStore(tmp_path, "acct-scheduled-resume")
    sandbox = LocalSandboxStore(tmp_path, "acct-scheduled-resume", default_initial_cash="100000.00")
    sandbox.enable()

    def paused_rule(key):
        created = team.create_price_rule({
            "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
            "action": "ALERT", "max_triggers": 1, "valid_from": today.isoformat(),
            "valid_until": effective_date.isoformat(), "session_id": "session-schedule-control",
            "command_key": f"create-{key}",
        })["rule"]
        team.control_price_rule(created["rule_id"], "PAUSE", command_key=f"pause-{key}")
        return created

    rule = paused_rule("apply")
    scheduled = team.schedule_price_rule_control(
        rule["rule_id"], "RESUME", effective_date.isoformat(), command_key="schedule-resume-1",
    )
    replay = SandboxMultiAgentStore(tmp_path, "acct-scheduled-resume").schedule_price_rule_control(
        rule["rule_id"], "RESUME", effective_date.isoformat(), command_key="schedule-resume-1",
    )
    assert replay["replayed"] is True
    assert replay["scheduled_control"]["schedule_id"] == scheduled["scheduled_control"]["schedule_id"]

    cancelled_rule = paused_rule("cancel")
    cancelled = team.schedule_price_rule_control(
        cancelled_rule["rule_id"], "RESUME", effective_date.isoformat(), command_key="schedule-resume-2",
    )
    team.cancel_scheduled_price_rule_control(
        cancelled["scheduled_control"]["schedule_id"], command_key="cancel-schedule-2",
    )

    moment = datetime.combine(effective_date, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=10)
    run_observation_cycle(
        profile_root=tmp_path, sandbox_store=sandbox, team_store=team,
        allow_network_quotes=False, now_dt=moment,
    )
    status = team.status()["price_rules"]
    active = next(row for row in status["rules"] if row["rule_id"] == rule["rule_id"])
    still_paused = next(row for row in status["rules"] if row["rule_id"] == cancelled_rule["rule_id"])
    assert active["status"] == "ACTIVE"
    assert active["last_price"] is None
    assert still_paused["status"] == "PAUSED"
    control_state = {row["schedule_id"]: row for row in status["scheduled_controls"]}
    assert control_state[scheduled["scheduled_control"]["schedule_id"]]["status"] == "APPLIED"
    assert control_state[cancelled["scheduled_control"]["schedule_id"]]["status"] == "CANCELLED"


def test_future_resume_language_requires_preview_confirmation_and_can_be_cancelled(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat
    from aq_next.sandbox_price_language import parse_sandbox_price_language

    today = datetime.now(SHANGHAI).date()
    effective_date = next_trading_day(today, profile_root=tmp_path)
    assert effective_date is not None
    phrase = f"明天恢复规则 PR-00000000"
    parsed = parse_sandbox_price_language(phrase)
    assert parsed == {"kind": "scheduled_control_draft", "action": "RESUME",
                      "rule_id": "PR-00000000", "relative_days": 1, "day_phrase": "明天"}
    schedule_id = "PRSC-12345678"
    assert parse_sandbox_price_language(f"取消未来恢复安排 {schedule_id}") == {
        "kind": "scheduled_control_cancel", "schedule_id": schedule_id, "rule_id": None,
    }

    sandbox = LocalSandboxStore(tmp_path, "acct-resume-language", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-resume-language")
    rule = team.create_price_rule({
        "symbol": "600519.SH", "condition": "ABOVE", "threshold": "8.00",
        "action": "ALERT", "max_triggers": 1, "valid_from": today.isoformat(),
        "valid_until": effective_date.isoformat(), "session_id": "resume-session",
        "command_key": "resume-language-create",
    })["rule"]
    team.control_price_rule(rule["rule_id"], "PAUSE", command_key="resume-language-pause")
    resolver = AshareSymbolResolver(tmp_path, allow_network=False,
                                    directory_fetcher=lambda: [{"symbol": "600519.SH", "name": "贵州茅台"}])
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "resolver": resolver}
    request = f"明天恢复规则 {rule['rule_id']}"
    draft = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "resume-session", "message": request},
    })
    assert draft["kind"] == "RULE_SCHEDULE_CONFIRM"
    assert team.status()["price_rules"]["rules"][0]["status"] == "PAUSED"
    assert team.status()["price_rules"]["scheduled_controls"] == []
    assert draft["confirmation"]["effective_date"] == effective_date.isoformat()

    wrong_session = dispatch_sandbox_chat(**{
        **common, "thread_context": {"previous_sandbox_result": draft},
        "payload": {"thread_id": "other-session", "message": draft["confirmation"]["confirmation_text"]},
    })
    assert wrong_session["kind"] == "RULE_STATUS"
    assert team.status()["price_rules"]["scheduled_controls"] == []

    receipt = dispatch_sandbox_chat(**{
        **common, "thread_context": {"previous_sandbox_result": draft},
        "payload": {"thread_id": "resume-session", "message": draft["confirmation"]["confirmation_text"]},
    })
    assert receipt["kind"] == "RULE_RECEIPT"
    schedule = receipt["scheduled_control"]["scheduled_control"]
    assert schedule["effective_date"] == effective_date.isoformat()
    cancelled = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "resume-session", "message": f"取消未来恢复安排 {schedule['schedule_id']}"},
    })
    assert cancelled["kind"] == "RULE_RECEIPT"
    assert cancelled["scheduled_control"]["scheduled_control"]["status"] == "CANCELLED"


def test_real_chat_route_refuses_unsupported_candle_persistence_and_or_rules(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path, "acct-rule-language-boundaries", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-language-boundaries")
    resolver = AshareSymbolResolver(
        tmp_path, allow_network=False,
        directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"}],
    )
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "resolver": resolver}
    for message, expected in [
        ("海特高新连续两根K线站上8元买一手当日有效", "连续K线"),
        ("海特高新突破8元或放量1.5倍买一手当日有效", "“或”条件"),
        ("海特高新跌破8元且站稳十日均线买一手当日有效", "连续K线"),
    ]:
        reply = dispatch_sandbox_chat(**{
            **common, "payload": {"thread_id": "language-boundaries", "message": message},
        })
        assert reply["kind"] == "RULE_STATUS"
        assert expected in reply["summary"]
        assert team.status()["price_rules"]["rules"] == []
        assert sandbox.status()["orders"] == []


def test_real_chat_route_allocates_budget_in_order_with_separate_capped_confirmations(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path, "acct-rule-budget-language", default_initial_cash="110000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-rule-budget-language")
    resolver = AshareSymbolResolver(
        tmp_path, allow_network=False,
        directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"},
                                   {"symbol": "600519.SH", "name": "贵州茅台"}],
    )
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "resolver": resolver,
              "quote_fetcher": lambda symbol: {"symbol": symbol, "last_price": "8.00", "source": "TEST"}}
    first = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "budget-split", "message": "贵州茅台和海特高新总预算1万元按六四分买入"},
    })
    assert first["kind"] == "ACTION_CONFIRM"
    assert first["order"]["symbol"] == "600519.SH"
    assert first["order"]["quantity"] == 700
    assert first["order"]["allocation_budget"] == "6000.00"
    assert first["order"]["allocation_pct"] == "60.00"
    assert "含预计买入费用" in first["summary"]
    assert first["resume"]["continuation"]
    assert sandbox.status()["orders"] == []
    assert team.status()["price_rules"]["rules"] == []

    trade_day = next_trading_day(datetime.now(SHANGHAI).date(), profile_root=tmp_path)
    assert trade_day is not None
    submitted_at = datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=10)
    with pytest.raises(LocalSandboxError) as cap_error:
        sandbox.submit_order({
            "command_key": "budget-cap-reject", "symbol": "600519.SH", "side": "BUY",
            "quantity": 800, "limit_price": "8.00", "reference_price": "8.00",
            "allocation_budget": "6000.00",
        }, now_dt=submitted_at)
    assert cap_error.value.code == "SANDBOX_ORDER_BUDGET_CAP_EXCEEDED"
    first_receipt = sandbox.submit_order({
        "command_key": "budget-first-order", **first["order"], "execution_mode": "IMMEDIATE_OR_PENDING",
    }, now_dt=submitted_at)
    assert first_receipt["status"] == "PENDING" and first_receipt["fill"] is None
    second = dispatch_sandbox_chat(**{
        **common, "thread_context": {"previous_sandbox_result": {
            "kind": "ACTION_RECEIPT", "action": "order_submitted", "order": first_receipt["order"],
        }}, "payload": first["resume"],
    })
    assert second["kind"] == "ACTION_CONFIRM"
    assert second["order"]["symbol"] == "002023.SZ"
    assert second["order"]["quantity"] == 400
    assert second["order"]["allocation_budget"] == "4000.00"
    second_receipt = sandbox.submit_order({
        "command_key": "budget-second-order", **second["order"], "execution_mode": "IMMEDIATE_OR_PENDING",
    }, now_dt=submitted_at)
    assert second_receipt["status"] == "PENDING" and second_receipt["fill"] is None

    fills = []
    observed_at = submitted_at + timedelta(seconds=1)
    for receipt in (first_receipt, second_receipt):
        order = receipt["order"]
        evidence = SandboxExecutionQuote(
            order["symbol"], "TEST_SPLIT_BUDGET_ORDER_BOOK", observed_at, trade_day, "CONTINUOUS_AM", order["order_id"],
            ask=SandboxExecutionLevel(Decimal("8.00"), order["quantity"]),
        )
        fills.extend(sandbox.update_price_and_match(symbol=order["symbol"], execution_quote=evidence,
                                                   now_dt=observed_at)["matched_orders"])
    assert len(fills) == 2
    actual_spend = sum(Decimal(fill["notional"]) + Decimal(fill["fees"]["total"]) for fill in fills)
    assert actual_spend <= Decimal("10000.00")

    amount_order = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "budget-split", "message": "拿5000元买海特高新"},
    })
    assert amount_order["kind"] == "ACTION_CONFIRM"
    assert amount_order["order"]["quantity"] == 600
    assert amount_order["order"]["side"] == "BUY"
    assert len(sandbox.status()["orders"]) == 2

    numeric_ratio = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "budget-split-numeric",
                              "message": "海特高新和贵州茅台总预算10000元按40%与60%买入"},
    })
    assert numeric_ratio["kind"] == "ACTION_CONFIRM"
    assert numeric_ratio["order"]["symbol"] == "002023.SZ"
    assert numeric_ratio["order"]["allocation_budget"] == "4000.00"
    assert numeric_ratio["order"]["allocation_pct"] == "40.00"
    assert len(sandbox.status()["orders"]) == 2
    for message, first_budget in (
        ("把1万按60%和40%买贵州茅台和海特高新", "6000.00"),
        ("1万六四分买贵州茅台和海特高新", "6000.00"),
        ("预算100000按六四分买贵州茅台和海特高新", "60000.00"),
        ("预算一万二千元按六四分买贵州茅台和海特高新", "7200.00"),
        ("预算一万二千按六四分买贵州茅台和海特高新", "7200.00"),
    ):
        result = dispatch_sandbox_chat(**common, payload={"message": message})
        assert result["kind"] == "ACTION_CONFIRM", result["summary"]
        assert result["order"]["symbol"] == "600519.SH"
        assert result["order"]["allocation_budget"] == first_budget


@pytest.mark.parametrize("case", [
    "qualified", "no_model", "unauthorized", "bad_model", "model_failed",
    "false_pct", "true_pct", "blank_pct", "nonfinite_pct", "out_of_range_pct", "stale", "empty",
])
def test_watchlist_budget_reads_account_and_stages_only_qualified_buys(tmp_path, monkeypatch, case):
    from aq_next import local_sandbox_paper, sandbox_multi_agent
    from aq_next.sandbox_chat_router import bind_sandbox_thread_followup, dispatch_sandbox_chat

    moment = datetime(2026, 12, 4, 10, 0, tzinfo=SHANGHAI)
    monkeypatch.setattr(local_sandbox_paper, "_now_iso", lambda: moment.isoformat())
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: moment.date().isoformat())
    monkeypatch.setattr(sandbox_multi_agent, "_now_dt", lambda: moment)
    sandbox = LocalSandboxStore(tmp_path, "watchlist-allocation", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    main, star, high, stale, risky, extra, overflow = (
        "601899.SH", "688981.SH", "600519.SH", "002023.SZ", "000001.SZ", "603992.SH", "300750.SZ",
    )
    last = "600000.SH"
    promoted, unranked = "688999.SH", "688998.SH"
    prices = {main: "10.00", star: "20.00", high: "2500.00", extra: "30.00"}
    previous_prices = {main: Decimal("10.00"), star: Decimal("20.00"), promoted: Decimal("9.50")}
    screened = []

    def quote(symbol):
        screened.append(symbol)
        stamp = moment - timedelta(minutes=5) if (case == "stale" and symbol != last) or symbol == stale else moment
        return SandboxExecutionQuote(
            symbol, "TEST_ORDER_BOOK", stamp, moment.date(), "CONTINUOUS_AM", symbol,
            ask=SandboxExecutionLevel(Decimal(prices.get(symbol, "10.00")), 1000),
            prev_close=previous_prices.get(symbol),
            security_status="ST" if symbol == risky else "NORMAL",
        )

    holding = sandbox.submit_order({
        "symbol": last, "side": "BUY", "quantity": 100, "limit_price": "10.00", "command_key": "holding",
    }, execution_quote=quote(last), now_dt=moment)
    assert holding["status"] == "FILLED"
    symbols = [main, star, high, stale, risky, extra, overflow, unranked, promoted] if case != "empty" else []
    if symbols:
        team.add_watchlist_items([{"symbol": symbol, "name": symbol} for symbol in symbols])
    screened.clear()

    def model(role, *args):
        if case == "unauthorized":
            raise LocalSandboxError("SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED")
        if role == "portfolio_synthesizer":
            if case == "bad_model":
                return {"content": "先观察。"}
            if case == "model_failed":
                return {"status": "FAILED", "error": "fixture timeout"}
            assert [row["symbol"] for row in json.loads(args[1])["stocks"]] == [promoted, main, star, overflow, extra]
            invalid = {"false_pct": False, "true_pct": True, "blank_pct": " ", "nonfinite_pct": "NaN",
                       "out_of_range_pct": 101}
            ranked = [(star, invalid.get(case, 4.01)), (main, 2.1), (extra, 1), (overflow, 0), (promoted, 0)]
            return {"content": json.dumps({"summary": "优先科创板", "allocations": [
                {"symbol": symbol, "target_position_pct": pct, "reason": "按目标仓位排序"} for symbol, pct in ranked
            ]})}
        if role == "synthesizer":
            return {"content": '{"action":"HOLD","confidence":0.8,"rationale":"保留现有敞口","target_position_pct":5}'}
        return {"content": "盘面观察"}

    common = dict(sandbox_store=sandbox, team_store=team, profile_root=tmp_path, allow_network_quotes=False,
                  quote_fetcher=quote, llm_invoker=None if case == "no_model" else model)
    messages = {
        "no_model": "给你2万帮我从全部自选里自己分配买入",
        "stale": "看看当前持仓，拿1万块钱按你的判断分配买自选股",
    }
    message = messages.get(case, "读取当前持仓并给你1万金额对我的全部自选进行自己分配购买")
    reply = dispatch_sandbox_chat(**common, payload={"thread_id": "allocation", "message": message})
    assert reply["account_views"]["positions"] == [last]
    assert set(reply["account_views"]["watchlist"]) == set(symbols)
    assert last in reply["summary"] and "可用资金" in reply["summary"]
    assert set(screened) == set(symbols)
    assert len(sandbox.status()["orders"]) == 1
    assert team.status()["pending_proposals"] == []
    assert team.status()["symbol_strategies"] == {}
    if case != "qualified":
        expected = {"no_model": "当前没有可用的模型", "unauthorized": "模型尚未获得授权",
                    "bad_model": "没有给出完整的分配建议",
                    "model_failed": "模型调用未完成，请稍后重试",
                    "stale": "报价已过期", "empty": "请先添加想买的自选股"}
        assert reply["kind"] == "STATUS"
        assert expected.get(case, f"{star} 的仓位格式无效，本轮未出单") in reply["summary"], reply["summary"]
        if case == "no_model":
            assert "本次总预算 ¥20000.00" in reply["summary"]
        assert all(symbol in reply["summary"] for symbol in symbols)
        return

    assert reply["kind"] == "ACTION_CONFIRM", reply["summary"]
    assert reply["requires_explicit_confirmation"] is True
    assert reply["order"]["symbol"] == star and reply["order"]["quantity"] == 200
    reports = {row["symbol"]: row for row in reply["allocation_rows"]}
    assert reports[star]["estimated_cost"] == "4005.04"
    assert reports[high]["allocation_budget"] == "0.00" and "总预算含费买不起最低 100 股" in reports[high]["reason"]
    assert reports[extra]["quantity"] == 0 and "含费用买不起最低 100 股" in reports[extra]["reason"]
    assert "报价已过期" in reports[stale]["reason"]
    assert "风险警示" in reports[risky]["reason"]
    assert "前 5 只之后" in reports[unranked]["reason"]
    assert "本轮不加仓" in reports[promoted]["reason"]
    assert "预计剩余现金" in reply["summary"]
    first = sandbox.submit_order({**reply["order"], "command_key": "first"}, execution_quote=quote(star), now_dt=moment)
    assert first["status"] == "FILLED"
    stored_card = {**reply, "command_key": "allocation-card"}
    receipt = {**first, "kind": "ACTION_RECEIPT", "action": "order_submitted", "chat_command_key": "allocation-card"}
    resume = bind_sandbox_thread_followup(
        reply["resume"], [{"evidence": {"sandbox_chat_result": result}} for result in (stored_card, receipt)],
        sandbox.account_id,
    )
    second = dispatch_sandbox_chat(**common, payload=resume, thread_context={"previous_sandbox_result": {"kind": "STATUS"}})
    assert second["requires_explicit_confirmation"] is True
    assert second["order"]["symbol"] == main
    assert "第 2 笔" in second["summary"]
    assert second["per_symbol_results"][0]["status"] == "FILLED"
    assert len(sandbox.status()["orders"]) == 2
    failed = [{**row, "status": "REJECTED"} if row["symbol"] == main else row
              for row in second["per_symbol_results"]]
    retry = dispatch_sandbox_chat(**common, payload={"message": "重试失败项"}, thread_context={
        "previous_sandbox_result": {"per_symbol_results": failed},
    })
    assert retry["kind"] == "STATUS" and "重新计算" in retry["summary"]
    assert len(sandbox.status()["orders"]) == 2


@pytest.mark.parametrize(("message", "amount"), [
    ("预算1万", Decimal("10000.00")),
    ("10000元帮我分配", Decimal("10000.00")),
    ("预算600519.SH", None),
    ("预算2026-12-12", None),
    ("帮我分配买入自选股，限价：10元", None),
    ("给你-1万元帮我分配", None),
    ("给你1万股帮我买全部自选", None),
    ("预算1 万手帮我分配", None),
    ("预算一万二千股帮我分配", None),
    ("预算一万二千手帮我分配", None),
    ("用20,500元买全部自选", Decimal("20500.00")),
    ("用20,50元买全部自选", None),
    ("预算6千元买全部自选", Decimal("6000.00")),
])
def test_watchlist_budget_number_must_be_grounded_in_money(message, amount):
    from aq_next.sandbox_chat_router import _budget_amount

    assert _budget_amount(message) == amount


@pytest.mark.parametrize(("message", "budget", "response"), [
    ("给你1万帮我买全部自选", "10000", None),
    ("用2万元买所有自选股", "20000", None),
    ("拿1万块钱帮我买我的全部自选", "10000", None),
    ("预算10000元，把我的自选股都买一点", "10000", None),
    ("给你1万股帮我买全部自选", None, "请告诉我这次打算用多少模拟资金"),
    ("限价10元把2万自己分配买我的自选", None, "暂不支持指定每股限价"),
    ("每股上限10，用2万元买全部自选", None, "暂不支持指定每股限价"),
    ("每股≤10，用2万元买全部自选", None, "暂不支持指定每股限价"),
    ("每股不超过10，用2万元买全部自选", None, "暂不支持指定每股限价"),
    ("单价上限10，用2万元买全部自选", None, "暂不支持指定每股限价"),
    ("用2万元按8.50买入全部自选", None, "暂不支持指定每股限价"),
    ("预算2万元买全部自选，每只100股", None, "同时指定了股数或排除条件"),
    ("用2万元买全部自选，除开贵州茅台", None, "同时指定了股数或排除条件"),
])
def test_watchlist_budget_entry_honors_budget_and_unit_price(tmp_path, monkeypatch, message, budget, response):
    from aq_next import sandbox_chat_router

    store = LocalSandboxStore(tmp_path, "watchlist-budget-entry")
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    entered = []

    def allocation(amount, *_):
        entered.append(amount)
        return {"kind": "STATUS", "summary": "fixture"}

    monkeypatch.setattr(sandbox_chat_router, "_watchlist_allocation", allocation)
    result = sandbox_chat_router.dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, allow_network_quotes=False, payload={"message": message},
    )
    assert entered == ([Decimal(budget)] if budget else [])
    if response:
        assert result["kind"] == "STATUS" and response in result["summary"]
    assert store.status()["orders"] == []


def test_continuous_completed_five_minute_candles_are_parsed_and_wait_for_complete_bars(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path, "acct-candle-rule", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-candle-rule")
    resolver = AshareSymbolResolver(
        tmp_path, allow_network=False,
        directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"}],
    )
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "resolver": resolver,
              "quote_fetcher": lambda symbol: {"symbol": symbol, "last_price": "8.10", "source": "TEST",
                                                "as_of": datetime.now(SHANGHAI).isoformat(timespec="seconds")}}
    draft = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "candle-session",
                              "message": "海特高新连续两根5分钟K线收在8元上方提醒当日有效"},
    })
    assert draft["kind"] == "RULE_CONFIRM"
    assert draft["confirmation"]["rule"]["filters"]["consecutive_candles"] == {
        "interval": "5m", "count": 2, "direction": "ABOVE",
    }
    assert team.status()["price_rules"]["rules"] == []
    receipt = dispatch_sandbox_chat(**{
        **common, "thread_context": {"previous_sandbox_result": draft},
        "payload": {"thread_id": "candle-session", "command_key": "candle-rule-confirm",
                    "message": draft["confirmation"]["confirmation_text"]},
    })
    original_rule = receipt["price_rule"]["rule"]
    trade_day = next_trading_day(datetime.now(SHANGHAI).date(), tmp_path)
    assert trade_day is not None
    rule = team.create_price_rule({
        **{key: original_rule[key] for key in ("symbol", "condition", "threshold", "action", "max_triggers", "filters")},
        "valid_from": trade_day.isoformat(), "valid_until": trade_day.isoformat(),
        "session_id": "candle-session", "command_key": "candle-rule-observation",
    })["rule"]
    moment = datetime.combine(trade_day, datetime.min.time(), tzinfo=SHANGHAI).replace(hour=13, minute=5)
    quote = {"last_price": "8.10", "source": "TEST_CURRENT_QUOTE",
             "as_of": moment.isoformat(timespec="seconds"), "observation_status": "FRESH",
             "intraday_interval": "5m", "intraday_timestamp_basis": "END"}
    waiting = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.10"), sandbox_store=sandbox,
        market={**quote, "intraday_bars": [
            {"time": moment.isoformat(), "close": "8.01"},
            {"time": moment.replace(hour=11, minute=25).isoformat(), "close": "8.01"},
        ]},
        moment=moment, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in waiting] == ["WAITING_INDICATORS"]
    two_closed = [
        {"time": moment.replace(hour=11, minute=30).isoformat(), "close": "8.01"},
        {"time": moment.isoformat(), "close": "8.01"},
    ]
    triggered = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.10"), sandbox_store=sandbox,
        market={**quote, "intraday_bars": two_closed},
        moment=moment, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in triggered] == ["ALERTED"]
    assert next(row for row in team.status()["price_rules"]["rules"] if row["rule_id"] == rule["rule_id"])["status"] == "COMPLETED"


def test_next_day_and_unbounded_continuous_candle_rules_remain_incomplete(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path, "acct-calendar-boundary", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-calendar-boundary")
    resolver = AshareSymbolResolver(
        tmp_path, allow_network=False,
        directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"}],
    )
    for message in [
        "海特高新下个交易日开盘后跌破8元买一手",
        "海特高新连续两根K线站上8元买一手当日有效",
    ]:
        result = dispatch_sandbox_chat(
            sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
            allow_network_quotes=False, resolver=resolver,
            payload={"thread_id": "calendar-boundary", "message": message},
        )
        assert result["kind"] == "RULE_STATUS"
        assert team.status()["price_rules"]["rules"] == []


def test_next_trading_day_schedule_resolves_to_one_verified_future_day_and_blocks_unknown(tmp_path, monkeypatch):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path, "acct-next-day-rule", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-next-day-rule")
    resolver = AshareSymbolResolver(
        tmp_path, allow_network=False,
        directory_fetcher=lambda: [{"symbol": "002023.SZ", "name": "海特高新"}],
    )
    common = {"sandbox_store": sandbox, "team_store": team, "profile_root": tmp_path,
              "allow_network_quotes": False, "resolver": resolver}
    preview = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "next-day-rule", "message": "海特高新下个交易日开盘后5分钟突破8元提醒"},
    })
    assert preview["kind"] == "RULE_CONFIRM", preview
    from aq_next.sandbox_calendar import next_trading_day
    expected_day = next_trading_day(datetime.now(SHANGHAI).date(), profile_root=tmp_path)
    assert expected_day is not None
    card = preview["confirmation"]["rule"]
    assert card["valid_from"] == card["valid_until"] == expected_day.isoformat()
    assert card["schedule"] == {"times": ["09:35"], "weekdays": [1, 2, 3, 4, 5]}
    assert expected_day.isoformat() in preview["summary"]
    assert "09:35" in preview["summary"]
    assert team.status()["price_rules"]["rules"] == []
    receipt = dispatch_sandbox_chat(**{
        **common,
        "thread_context": {"previous_sandbox_result": preview},
        "payload": {"thread_id": "next-day-rule", "message": preview["confirmation"]["confirmation_text"]},
    })
    assert receipt["kind"] == "RULE_RECEIPT"
    saved = receipt["price_rule"]["rule"]
    assert (saved["valid_from"], saved["valid_until"], saved["schedule"]["times"]) == (
        expected_day.isoformat(), expected_day.isoformat(), ["09:35"],
    )
    assert len(team.status()["price_rules"]["rules"]) == 1

    import aq_next.sandbox_calendar as calendar_module
    monkeypatch.setattr(calendar_module, "next_trading_day", lambda day, profile_root=None: None)
    blocked = dispatch_sandbox_chat(**{
        **common, "payload": {"thread_id": "next-day-unknown", "message": "海特高新下个交易日开盘突破8元提醒"},
    })
    assert blocked["kind"] == "RULE_STATUS"
    assert "日历覆盖未知" in blocked["summary"]
    assert len(team.status()["price_rules"]["rules"]) == 1
