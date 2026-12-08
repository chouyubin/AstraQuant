from __future__ import annotations

import datetime as datetime_module
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
import subprocess
import sys
import textwrap
from zoneinfo import ZoneInfo

import pytest

from aq_next import local_sandbox_paper, sandbox_multi_agent
from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_execution_quote import read_execution_quote
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from sandbox_book_fixture import BOOK_SESSION
from test_local_sandbox_paper import _observed_book


SHANGHAI = ZoneInfo("Asia/Shanghai")


def _now():
    return datetime.now(SHANGHAI).replace(microsecond=0)


def _freeze_price_rule_clock(monkeypatch):
    class SessionClock(datetime):
        @classmethod
        def now(cls, tz=None):
            moment = BOOK_SESSION.astimezone(tz) if tz else BOOK_SESSION.replace(tzinfo=None)
            return cls.fromisoformat(moment.isoformat())

    # The chat router imports datetime inside its price rule handlers.
    for module in (datetime_module, local_sandbox_paper, sandbox_multi_agent):
        monkeypatch.setattr(module, "datetime", SessionClock)
    return BOOK_SESSION


def _market(moment, price, *, age=timedelta(0)):
    return {
        "last_price": f"{price:.2f}",
        "source": "TEST_CURRENT_QUOTE",
        "as_of": (moment - age).isoformat(timespec="seconds"),
    }


def _create(store, *, condition="CROSS_DOWN", action="ALERT", quantity=None, max_triggers=2, key="create-1", moment=None):
    moment = moment or _now()
    payload = {
        "symbol": "600519.SH",
        "condition": condition,
        "threshold": "8.00",
        "action": action,
        "max_triggers": max_triggers,
        "valid_until": moment.date().isoformat(),
        "session_id": "session-test",
        "command_key": key,
    }
    if quantity is not None:
        payload["quantity"] = quantity
    return store.create_price_rule(payload)


def test_cross_rule_rearms_only_after_return_and_restarts_from_persisted_state(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "acct-rules")
    created = _create(team)
    rule_id = created["rule"]["rule_id"]
    sandbox = LocalSandboxStore(tmp_path, "acct-rules")
    moment = _now()

    outcomes = []
    for price in ("8.10", "8.00", "7.99", "7.98"):
        rows = team.evaluate_price_rules(
            "600519.SH", Decimal(price), sandbox_store=sandbox,
            market=_market(moment, Decimal(price)), moment=moment, allow_auto_trade=False,
        )
        outcomes.extend(row["outcome"] for row in rows)

    team = SandboxMultiAgentStore(tmp_path, "acct-rules")
    for price in ("8.02", "7.99"):
        rows = team.evaluate_price_rules(
            "600519.SH", Decimal(price), sandbox_store=sandbox,
            market=_market(moment, Decimal(price)), moment=moment, allow_auto_trade=False,
        )
        outcomes.extend(row["outcome"] for row in rows)

    assert outcomes == ["ALERTED", "ALERTED"]
    assert sandbox.status()["orders"] == []
    reopened = SandboxMultiAgentStore(tmp_path, "acct-rules")
    rule = next(row for row in reopened.status()["price_rules"]["rules"] if row["rule_id"] == rule_id)
    assert rule["status"] == "COMPLETED"
    assert rule["trigger_count"] == 2
    assert len([row for row in reopened.status()["price_rules"]["execution_log"] if row["rule_id"] == rule_id and row["outcome"] == "ALERTED"]) == 2


def test_above_uses_first_fresh_quote_pause_resume_cancel_and_expiry_boundaries(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "acct-lifecycle")
    rule = _create(team, condition="ABOVE", max_triggers=2)["rule"]
    sandbox = LocalSandboxStore(tmp_path, "acct-lifecycle")
    moment = _now()

    stale = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.01"), age=timedelta(minutes=11)), moment=moment, allow_auto_trade=True,
    )
    assert stale == []
    fresh = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.01")), moment=moment, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in fresh] == ["ALERTED"]

    paused = team.control_price_rule(rule["rule_id"], "PAUSE", command_key="pause-1")
    assert paused["rule"]["status"] == "PAUSED"
    resumed = team.control_price_rule(rule["rule_id"], "RESUME", command_key="resume-1")
    assert resumed["rule"]["status"] == "ACTIVE"
    assert resumed["rule"]["last_price"] is None
    cancelled = team.control_price_rule(rule["rule_id"], "CANCEL", command_key="cancel-1")
    assert cancelled["rule"]["status"] == "CANCELLED"
    assert team.control_price_rule(rule["rule_id"], "CANCEL")["rule"]["status"] == "CANCELLED"
    with pytest.raises(LocalSandboxError) as exc:
        team.control_price_rule("PR-MISSING", "PAUSE")
    assert exc.value.code == "SANDBOX_PRICE_RULE_NOT_FOUND"

    expiring = _create(team, key="expire-next-day")["rule"]
    next_day = moment + timedelta(days=1)
    team.evaluate_price_rules(
        expiring["symbol"], Decimal("8.50"), sandbox_store=sandbox,
        market=_market(next_day, Decimal("8.50")), moment=next_day, allow_auto_trade=False,
    )
    expired = next(row for row in team.status()["price_rules"]["rules"] if row["rule_id"] == expiring["rule_id"])
    assert expired["status"] == "EXPIRED"


def test_buy_rule_uses_sandbox_risk_caps_and_command_receipt_is_idempotent(tmp_path, monkeypatch):
    moment = _freeze_price_rule_clock(monkeypatch)
    sandbox = LocalSandboxStore(tmp_path, "acct-buy-rule", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-buy-rule")
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    rule = _create(team, condition="ABOVE", action="BUY", quantity=100, max_triggers=1, moment=moment)["rule"]
    market = _market(moment, Decimal("8.01"))
    market["execution_quote"] = read_execution_quote(_observed_book(rule["symbol"], "8.01", moment, quantity=100))
    rows = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market=market, moment=moment, allow_auto_trade=True,
    )
    assert [row["outcome"] for row in rows] == ["ORDER_SUBMITTED"]
    assert rows[0]["order_receipt"]["status"] == "FILLED"
    assert sandbox.status()["positions"][0]["quantity"] == 100
    assert team.status()["autopilot"]["today_auto_trades"] == 1

    payload = {
        "symbol": rule["symbol"], "side": "BUY", "quantity": 100,
        "limit_price": "8.01", "reference_price": "8.01", "command_key": "stable-replay",
    }
    first = sandbox.submit_price_rule_order(payload, max_single_order_amount="20000", max_position_pct="25")
    second = sandbox.submit_price_rule_order(payload, max_single_order_amount="20000", max_position_pct="25")
    assert first["order"]["order_id"] == second["order"]["order_id"]
    assert second["cached"] is True
    assert len(sandbox.status()["orders"]) == 2


def test_price_rule_recovers_order_saved_by_a_separate_process_before_rule_log(tmp_path, monkeypatch):
    moment = _freeze_price_rule_clock(monkeypatch)
    sandbox = LocalSandboxStore(tmp_path, "acct-crash-boundary", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-crash-boundary")
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    rule = _create(
        team, condition="CROSS_DOWN", action="BUY", quantity=100, max_triggers=2,
        key="crash-boundary-create", moment=moment,
    )["rule"]
    assert team.evaluate_price_rules(
        rule["symbol"], Decimal("8.10"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.10")), moment=moment, allow_auto_trade=True,
    ) == []

    script = textwrap.dedent("""
        import os, sys
        from datetime import datetime
        from decimal import Decimal
        sys.path.insert(0, os.path.join(os.getcwd(), "src"))
        from aq_next.local_sandbox_paper import LocalSandboxStore
        from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote

        root, account, rule_id, stamp = sys.argv[1:]
        moment = datetime.fromisoformat(stamp)
        quote = SandboxExecutionQuote(
            "600519.SH", "TEST_ORDER_BOOK", moment, moment.date(), "CONTINUOUS_AM", "trigger-before-crash",
            ask=SandboxExecutionLevel(Decimal("7.99"), 100),
        )
        store = LocalSandboxStore(root, account)
        receipt = store.submit_price_rule_order(
            {"symbol": "600519.SH", "side": "BUY", "quantity": 100,
             "limit_price": "7.99", "reference_price": "7.99",
             "quote_source": "TEST_CURRENT_QUOTE", "command_key": f"PRICE_RULE:{rule_id}:1"},
            max_single_order_amount="20000", max_position_pct="25",
            daily_trades_today=0, daily_trade_limit=5, rule_id=rule_id, trigger_no=1,
            execution_quote=quote, now_dt=moment,
        )
        assert receipt["status"] == "FILLED", receipt
        os._exit(77)
    """)
    child = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path), "acct-crash-boundary", rule["rule_id"],
         (moment + timedelta(seconds=1)).isoformat()],
        cwd=Path(__file__).resolve().parents[1], capture_output=True, text=True, timeout=30,
    )
    assert child.returncode == 77, child.stderr

    restarted = SandboxMultiAgentStore(tmp_path, "acct-crash-boundary")
    resumed_at = moment + timedelta(seconds=2)
    recovered = restarted.evaluate_price_rules(
        rule["symbol"], Decimal("8.50"), sandbox_store=sandbox,
        market=_market(resumed_at, Decimal("8.50")), moment=resumed_at, allow_auto_trade=True,
    )
    assert [row["outcome"] for row in recovered] == ["ORDER_RECOVERED"]
    current = next(row for row in restarted.status()["price_rules"]["rules"] if row["rule_id"] == rule["rule_id"])
    assert current["trigger_count"] == 1
    assert current["last_price"] == "8.50"
    assert sandbox.status()["positions"][0]["quantity"] == 100
    assert len(sandbox.status()["orders"]) == 1
    execution = recovered[0]["order_receipt"]
    assert execution["order_id"] == sandbox.status()["orders"][0]["order_id"]
    assert execution["fill_id"] == sandbox.status()["fills"][0]["fill_id"]


def test_live_autopilot_and_single_stock_permissions_are_rechecked_at_execution(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "acct-live-guards", default_initial_cash="100000.00")
    sandbox.enable()
    team = SandboxMultiAgentStore(tmp_path, "acct-live-guards")
    team.update_config({"autopilot": {"enabled": True, "execution_mode": "SEMI_AUTO"}})
    rule = _create(team, condition="ABOVE", action="BUY", quantity=100, max_triggers=1, key="live-mode")["rule"]
    moment = _now()
    mode_block = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.01")), moment=moment, allow_auto_trade=True,
    )
    assert mode_block[0]["outcome"] == "SKIPPED_RISK"

    team.update_config({"autopilot": {"enabled": True, "execution_mode": "FULL_AUTO"}})
    team.add_watchlist_items([{"symbol": "601899.SH"}])
    team.update_watchlist_item("601899.SH", auto_trade_enabled=False)
    second = team.create_price_rule({
        "symbol": "601899.SH", "condition": "ABOVE", "threshold": "8.00", "action": "BUY",
        "quantity": 100, "max_triggers": 1, "valid_until": moment.date().isoformat(),
        "session_id": "session-test", "command_key": "single-stock-off",
    })["rule"]
    stock_block = team.evaluate_price_rules(
        second["symbol"], Decimal("8.01"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.01")), moment=moment, allow_auto_trade=True,
    )
    assert stock_block[0]["outcome"] == "SKIPPED_RISK"
    assert sandbox.status()["orders"] == []


def test_inclusive_threshold_and_pending_buy_notional_count_against_position_cap(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "acct-pending-cap", default_initial_cash="100000.00")
    sandbox.enable()
    sandbox.submit_order({
        "symbol": "600519.SH", "side": "BUY", "quantity": 100,
        "limit_price": "100.00", "reference_price": "101.00",
        "execution_mode": "PENDING_LIMIT", "command_key": "pending-buy",
    })
    with pytest.raises(LocalSandboxError) as exc:
        sandbox.submit_price_rule_order({
            "symbol": "600519.SH", "side": "BUY", "quantity": 200,
            "limit_price": "100.00", "reference_price": "100.00", "command_key": "rule-buy",
        }, max_single_order_amount="20000", max_position_pct="25")
    assert exc.value.code == "SANDBOX_PRICE_RULE_POSITION_CAP"

    team = SandboxMultiAgentStore(tmp_path, "acct-pending-cap")
    rule = _create(team, condition="AT_OR_ABOVE", max_triggers=1, key="inclusive-equal")["rule"]
    moment = _now()
    rows = team.evaluate_price_rules(
        rule["symbol"], Decimal("8.00"), sandbox_store=sandbox,
        market=_market(moment, Decimal("8.00")), moment=moment, allow_auto_trade=False,
    )
    assert [row["outcome"] for row in rows] == ["ALERTED"]


def test_rules_reject_unbounded_or_nonfinite_inputs_and_cap_active_set(tmp_path):
    team = SandboxMultiAgentStore(tmp_path, "acct-validation")
    payload = {
        "symbol": "600519.SH", "condition": "CROSS_UP", "threshold": "8",
        "action": "BUY", "quantity": 50, "max_triggers": 1,
        "valid_until": _now().date().isoformat(), "session_id": "session-test", "command_key": "invalid-lot",
    }
    with pytest.raises(LocalSandboxError) as exc:
        team.create_price_rule(payload)
    assert exc.value.code == "SANDBOX_PRICE_RULE_QUANTITY_INVALID"

    for index in range(20):
        _create(team, key=f"create-{index}")
    with pytest.raises(LocalSandboxError) as exc:
        _create(team, key="create-over-cap")
    assert exc.value.code == "SANDBOX_PRICE_RULE_LIMIT_REACHED"
