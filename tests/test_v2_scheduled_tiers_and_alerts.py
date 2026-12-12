"""End-to-end M2 verification: 4-tier scheduled tasks, cooldown intercept,
custom fluctuation-range intraday alerts, cross-channel follow-ups, wake brief,
and slow Weixin async push delivery.
"""
from __future__ import annotations

from datetime import datetime, timedelta
import json
from pathlib import Path
from threading import Event
import time
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_intraday_alerts import evaluate_intraday_alerts, manage_intraday_alerts
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import (
    execute_task_tier,
    manage_scheduled_tasks,
    parse_scheduled_task_command,
    run_due_scheduled_tasks,
    sweep_due_cooldowns,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
FRIDAY = datetime(2026, 12, 4, 9, 50, tzinfo=SHANGHAI)


def _execution_observation(moment):
    return {"last_price": "10.00", "source": "TEST_ORDER_BOOK", "as_of": moment.isoformat()}


def _setup_weixin(tmp_path):
    from test_personal_weixin import http_sandbox, post

    return http_sandbox, post


@pytest.mark.parametrize(("word", "side"), [(word, "BUY") for word in (
    "拦截", "拦住", "别执行", "取消执行", "停止执行", "撤回执行", "不买了", "别买了", "算了",
)] + [("别卖了", "SELL"), ("拦截", "SELL")])
def test_batch1_weixin_intercepts_unannounced_cooldown(tmp_path, word, side):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from aq_next.personal_weixin import PersonalWeixin, _cooldown_notice
    from aq_next.sandbox_scheduled_tasks import add_cooldown, cancel_cooldown

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    bridge = PersonalWeixin(tmp_path, SimpleNamespace(operation=nullcontext))
    now = datetime.now(SHANGHAI)
    order = {"symbol": "601899.SH", "side": "BUY", "quantity": 100, "limit_price": "15.00"}
    preview = "冷静期预告：" + ("买入" if side == "BUY" else "卖出") + "紫金矿业"
    cooldown = add_cooldown(team, task_id="TASK-TEST", order={**order, "side": side},
                            expires_at=now + timedelta(minutes=2), summary=preview, standalone=True)
    orders = {"123456": {"payload": order, "expires_at": now.timestamp() + 600}}
    state = {"sandbox_account": store.account_id, "orders": orders}
    if side == "SELL":
        notice = _cooldown_notice(state, {**cooldown, "side": side, "text": preview})
        code = next(key for key in orders if key != "123456")
        assert "回复「拦截」" in notice and f"拦截 {code}" in notice and "别买了" not in notice
        assert bridge._resolve_bare_answer(state, "别买了", orders, now.timestamp()) == "取消 123456"
        assert team.status()["scheduled_cooldowns"][0]["status"] == "PENDING"
    assert "尚未拦截" in bridge._execute(state, "拦", "hint", None, None, None)[0]
    assert team.status()["scheduled_cooldowns"][0]["status"] == "PENDING"
    result = bridge._execute(state, word, "command", None, None, None,
                             lambda ticket, _: cancel_cooldown(team, ticket["cooldown_id"]))[0]
    assert "已拦截" in result
    assert "仍待确认" in result and "receipt" not in orders["123456"]
    assert team.status()["scheduled_cooldowns"][0]["cooldown_id"] == cooldown["cooldown_id"]
    assert team.status()["scheduled_cooldowns"][0]["status"] == "CANCELLED"
    assert not store.status()["orders"]
    assert "当前没有待确认的模拟单或待执行的冷静期任务" in bridge._execute(
        {**state, "orders": {}}, "算了", "next", None, None, None,
    )[0]


def test_batch1_bulk_named_and_cooldown_controls(tmp_path):
    from aq_next.sandbox_scheduled_tasks import add_cooldown, open_wizard

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    now = datetime.now(SHANGHAI)
    runs = []

    def manage(command):
        def run(task):
            runs.append(task["task_id"])
            return {"reply": "完成本次只读研判"}
        return manage_scheduled_tasks(team, command, run_agent=run, sandbox_store=store, now=now)

    def say(text, focus=None):
        return dispatch_sandbox_chat(sandbox_store=store, team_store=team, profile_root=tmp_path,
                                     payload={"message": text, "thread_id": "test"},
                                     thread_context={"working_memory": {"active_task_ref": focus}},
                                     allow_network_quotes=False, manage_task=manage)

    first, second = [manage({"action": "create", "name": name, "goal": "仅研判", "run_time": "09:25"})["task"]
                     for name in ("早报", "持仓早报")]
    for task in (first, second):
        add_cooldown(team, task_id=task["task_id"], order={"symbol": "601899.SH", "side": "BUY",
                     "quantity": 100, "limit_price": "15.00"}, expires_at=now + timedelta(minutes=2), summary="预告")
    reply = say("暂停所有定时任务")
    assert all(row["task_id"] in reply["summary"] for row in (first, second))
    assert {row["status"] for row in team.status()["scheduled_cooldowns"]} == {"CANCELLED"}
    assert "没有活跃" in say("全停自动任务")["summary"]
    assert {row["status"] for row in say("恢复全部定时任务")["tasks"]} == {"ACTIVE"}
    assert "确认" in say("删除全部定时任务")["summary"]
    assert len(team.status()["scheduled_tasks"]) == 2
    assert say("把早报改成九点二十")["task"]["run_time"] == "09:20"
    named = say("把持仓早报改成九点半")["task"]
    assert named["task_id"] == second["task_id"] and named["run_time"] == "09:30"
    assert say("现在跑一下早报")["run"]["status"] == "COMPLETED" and runs == [first["task_id"]]
    open_wizard(team, {"action": "create", "goal": "找适合短线买入的股票", "run_time": "10:00"})
    assert say("把冷静期改成3分钟", first["task_id"])["task"]["cooldown_seconds"] == 180
    assert team.get_shared_context()["pending_wizard"]
    card = say("把刚才那个任务删了", first["task_id"])
    assert card["requires_explicit_confirmation"] and card["command"]["task_id"] == first["task_id"]
    assert say("不要删任务，只暂停", first["task_id"])["task"]["status"] == "PAUSED"
    assert len(team.status()["scheduled_tasks"]) == 2


def test_wave_c_wizard_and_amount_cap():
    from aq_next.local_sandbox_paper import LocalSandboxError
    from aq_next.sandbox_scheduled_tasks import _new_task, parse_wizard_answer

    assert parse_wizard_answer("M1-1") is None and parse_wizard_answer("10000") is None
    for digit, tier in (("2", "proposal_confirm"), ("3", "notify_then_auto_cooldown")):
        assert parse_wizard_answer(digit) == {"execution_tier": tier}
    for text in ("预算10000", "单只1万", "10000块", "10000元"):
        assert parse_wizard_answer(text) == {"max_amount_per_stock": 10000}
    task = {"goal": "短线筛选", "run_time": "09:50", "execution_tier": "proposal_confirm"}
    assert _new_task({**task, "max_amount_per_stock": 1000000}, FRIDAY)["max_amount_per_stock"] == 1000000
    with pytest.raises(LocalSandboxError, match="1000000"):
        _new_task({**task, "max_amount_per_stock": 1000001}, FRIDAY)


def test_wave_c_board_and_position_sizing():
    from aq_next.local_sandbox_paper import estimate_ashare_fees
    from aq_next.sandbox_scheduled_tasks import _execution_plan

    def plan(action, symbol="002023.SZ", requested=None, available=350, cash=30000, pending=(), budget=None):
        return _execution_plan(task={"execution_tier": "proposal_confirm", "max_amount_per_stock": budget},
                               sandbox_state={}, now_dt=FRIDAY,
                               sandbox={"positions": [{"symbol": symbol, "available_quantity": available}],
                                        "available_cash": cash, "total_equity": 100000}, pending_orders=pending,
                               autopilot={"max_single_order_amount": 30000}, quote={"last_price": "100"},
                               estimate_fees=estimate_ashare_fees,
                               decision={"action": action, "symbol": symbol, "suggested_quantity": requested})

    assert plan("SELL", requested=50)["status"] == "DEGRADED"
    assert plan("SELL", requested=100)["quantity"] == 100
    assert plan("EXIT", requested=100, available=150)["quantity"] == 150
    for cash in (15000, 20000):
        assert plan("BUY", "688001.SH", cash=cash)["reasons"] == ["RISK_INSUFFICIENT_BUDGET"]
    assert plan("BUY", "688001.SH", cash=20150)["quantity"] == 201
    assert plan("BUY", "688001.SH", budget=20000)["reasons"] == ["RISK_INSUFFICIENT_BUDGET"]
    order = {"state": "PENDING", "side": "BUY", "limit_price": 100, "quantity": 250}
    assert plan("BUY", pending=[{**order, "symbol": "600000.SH"}])["quantity"] == 200
    assert plan("BUY", pending=[{**order, "symbol": "002023.SZ"}])["reasons"] == ["RISK_POSITION_LIMIT_EXCEEDED"]


def test_batch1_polish_task_names_never_fall_back_to_unrelated_focus(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {"action": "create", "name": "早报", "goal": "只读研判", "run_time": "09:25"})["task"]
    for message in ("把持仓早报改成九点半", "暂停港股异动任务"):
        result = dispatch_sandbox_chat(
            sandbox_store=store, team_store=team, profile_root=tmp_path, allow_network_quotes=False,
            payload={"message": message, "thread_id": "test"},
            thread_context={"working_memory": {"active_task_ref": task["task_id"]}},
        )
        assert "未找到" in result["summary"]
        assert team.status()["scheduled_tasks"] == [task]
    second = manage_scheduled_tasks(team, {"action": "create", "name": "这个月复盘", "goal": "只读复盘",
                                           "run_time": "15:10"})["task"]
    result = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path, allow_network_quotes=False,
        payload={"message": "暂停这个月复盘", "thread_id": "test"},
        thread_context={"working_memory": {"active_task_ref": task["task_id"]}},
    )
    assert (result["task"]["task_id"], result["task"]["status"]) == (second["task_id"], "PAUSED")
    assert team.status()["scheduled_tasks"][0] == task


@pytest.mark.parametrize("already_missed", [False, True])
def test_batch1_polish_resume_expired_once_keeps_original_missed_slot(tmp_path, already_missed):
    team = SandboxMultiAgentStore(tmp_path)
    task = manage_scheduled_tasks(team, {"action": "create", "goal": "仅研判", "schedule_kind": "once",
                                        "run_time": "09:50", "run_date": FRIDAY.date().isoformat()},
                                  now=FRIDAY - timedelta(minutes=5))["task"]
    later = FRIDAY + timedelta(minutes=16)
    if already_missed:
        assert not run_due_scheduled_tasks(team, now=later, run_agent=lambda _: pytest.fail("已过触发窗口"))
    paused = manage_scheduled_tasks(team, {"action": "pause", "all_tasks": True},
                                    now=later if already_missed else FRIDAY)
    assert paused["tasks"][0]["status"] == "PAUSED"
    resumed = manage_scheduled_tasks(team, {"action": "resume", "all_tasks": True}, now=later)
    assert "可补跑" in resumed["summary"] and resumed["tasks"][0]["status"] == "MISSED"
    assert len(team.status()["scheduled_task_runs"]) == 1
    catch = manage_scheduled_tasks(team, {"action": "catch_up", "task_id": task["task_id"]},
                                   now=later, run_agent=lambda _: {"reply": "补跑完成"})
    assert catch["ok"] and catch["run"]["scheduled_at"] == FRIDAY.isoformat()


def test_batch1_bulk_pause_cancels_cooldown_after_a_once_task_auto_pauses(tmp_path):
    from aq_next.sandbox_scheduled_tasks import add_cooldown

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {"action": "create", "goal": "只读研判", "run_time": "09:50",
                                      "schedule_kind": "once", "run_date": FRIDAY.date().isoformat()},
                                  now=FRIDAY - timedelta(minutes=5))["task"]
    run_due_scheduled_tasks(team, now=FRIDAY, run_agent=lambda _: {"reply": "研判已完成"})
    assert team.status()["scheduled_tasks"][0]["paused_after_once"]
    add_cooldown(team, task_id=task["task_id"], order={"symbol": "601899.SH", "side": "BUY", "quantity": 100,
                 "limit_price": "15.00"}, expires_at=FRIDAY + timedelta(minutes=2), summary="预告")
    paused = manage_scheduled_tasks(team, parse_scheduled_task_command("把定时任务全停"), now=FRIDAY)
    assert task["task_id"] in paused["summary"]
    assert team.status()["scheduled_cooldowns"][0]["status"] == "CANCELLED"


def test_batch1_bulk_pause_includes_missed_recurring_and_inflight_once_catch_up(tmp_path):
    from concurrent.futures import ThreadPoolExecutor
    from aq_next.sandbox_scheduled_tasks import add_cooldown

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    initial = FRIDAY - timedelta(minutes=5)
    base = {"action": "create", "goal": "盘中模拟研判", "run_time": "09:50", "execution_tier": 3}
    periodic = manage_scheduled_tasks(team, base, now=initial)["task"]
    once = manage_scheduled_tasks(team, {**base, "schedule_kind": "once", "run_date": FRIDAY.date().isoformat()},
                                  now=initial)["task"]
    moment = FRIDAY + timedelta(minutes=20)
    assert not run_due_scheduled_tasks(team, now=moment, run_agent=lambda _: pytest.fail("已过时段"))
    assert {row["status"] for row in team.status()["scheduled_tasks"]} == {"MISSED"}
    add_cooldown(team, task_id=periodic["task_id"], order={"symbol": "601899.SH", "side": "BUY", "quantity": 100,
                 "limit_price": "10.00"}, expires_at=moment + timedelta(minutes=2), summary="预告")
    entered, release = Event(), Event()

    def run(_):
        entered.set()
        assert release.wait(5)
        return {"reply": "候选", "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY"}]}

    with ThreadPoolExecutor(max_workers=1) as pool:
        catch = pool.submit(manage_scheduled_tasks, team, {"action": "catch_up", "task_id": once["task_id"]},
                            run_agent=run, now=moment, sandbox_store=store,
                            quote_fetcher=lambda _: _execution_observation(moment))
        try:
            assert entered.wait(5)
            paused = manage_scheduled_tasks(team, parse_scheduled_task_command("暂停所有定时任务"), now=moment)
            assert {row["task_id"] for row in paused["tasks"]} == {periodic["task_id"], once["task_id"]}
        finally:
            release.set()
        assert catch.result(timeout=5)["tier_outcome"]["status"] == "DEGRADED"
    assert {row["status"] for row in team.status()["scheduled_tasks"]} == {"PAUSED"}
    assert [row["status"] for row in team.status()["scheduled_cooldowns"]] == ["CANCELLED"]


def test_batch1_parallel_formal_claim_keeps_trading_trial_authorized(tmp_path):
    from concurrent.futures import ThreadPoolExecutor

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {"action": "create", "goal": "短线模拟研判", "run_time": "09:50",
                                         "execution_tier": 3}, now=FRIDAY - timedelta(minutes=10))["task"]
    entered, release = Event(), Event()

    def trial(_):
        entered.set()
        assert release.wait(5)
        return {"reply": "候选", "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY"}]}

    earlier = FRIDAY - timedelta(seconds=15)
    with ThreadPoolExecutor(max_workers=1) as pool:
        running = pool.submit(manage_scheduled_tasks, team, {"action": "run_now", "task_id": task["task_id"]},
                              run_agent=trial, now=earlier, sandbox_store=store,
                              quote_fetcher=lambda _: _execution_observation(earlier))
        try:
            assert entered.wait(5)
            formal, = run_due_scheduled_tasks(team, now=FRIDAY, run_agent=lambda _: {"reply": "正式读数"})
            assert formal["origin_mode"] == "scheduled"
        finally:
            release.set()
        assert running.result(timeout=5)["tier_outcome"]["status"] == "COOLDOWN_PENDING"
    current, = team.status()["scheduled_tasks"]
    assert current["control_version"] == task["control_version"]
    assert current["last_scheduled_run_id"] == formal["run_id"] and current["last_run_slot"] == FRIDAY.isoformat()
    assert len(team.status()["scheduled_cooldowns"]) == 1 and not store.status()["orders"]


def test_batch1_alert_routing_scope_freshness_and_session_focus(tmp_path):
    from sandbox_book_fixture import fill_at_book

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    fill_at_book(store, {"symbol": "601899.SH", "side": "BUY", "quantity": 100, "limit_price": "10.00"},
                 price="10.00", at=FRIDAY)
    team.add_watchlist_items([{"symbol": "002023.SZ", "name": "海特高新"}])

    def say(text, session="a"):
        return dispatch_sandbox_chat(sandbox_store=store, team_store=team, profile_root=tmp_path,
                                     payload={"message": text, "thread_id": session}, allow_network_quotes=False)

    for query in ("我设了哪些价格提醒", "看看我的提醒", "我有哪些盘中提醒"):
        assert say(query)["action"] == "list"
    assert say("请问紫金矿业跌超3%提醒我吗？")["read_only"]
    assert say("请问能不能设置自选跌超3%的提醒")["read_only"]
    assert "分两条" in say("紫金矿业跌到9元或海特高新涨到12元提醒我")["summary"]
    assert "分两条" in say("紫金矿业跌到9元提醒我，海特高新涨到12元也提醒我")["summary"]
    assert "分两条" in say("紫金矿业跌到9元提醒我，海特高新急涨3%也提醒我")["summary"]
    assert "核对" in say("幻想矿业触发止损提醒我")["summary"]
    assert not team.status()["intraday_alerts"]
    multi = say("紫金矿业和海特高新跌超3%提醒我")["rule"]
    assert set(multi["symbols"]) == {"601899.SH", "002023.SZ"} and multi["direction"] == "drop"
    hits = evaluate_intraday_alerts(team, sandbox_store=store, now=FRIDAY, quote_fetcher=lambda _: {
        **_execution_observation(FRIDAY), "prev_close": 10, "last_price": 9.5,
    })
    assert {row["symbol"] for row in hits} == {"601899.SH", "002023.SZ"}
    held = say("盯一下我全部持仓，哪只跌超4%马上微信告诉我", "b")["rule"]
    assert held["target_scope"] == "holdings" and held["direction"] == "drop"
    assert say("把刚才那个提醒删掉", "c")["read_only"]
    assert say("把刚才那个提醒删掉")["rule"]["rule_id"] == multi["rule_id"]
    assert say("海特高新涨到12元提醒我")["rule"]["direction"] == "price_above"
    below = say("如果紫金矿业跌到9元就提醒我")["rule"]
    assert (below["symbol"], below["direction"], below["low"]) == ("601899.SH", "price_below", 9.0)
    assert say("紫金矿业跌超3%告诉我")["rule"]["direction"] == "drop"

    def sweep(now, price, status="FRESH"):
        return evaluate_intraday_alerts(team, sandbox_store=store, now=now, quote_fetcher=lambda _: {
            **_execution_observation(now), "prev_close": 10, "last_price": price, "freshness_status": status,
        })

    assert sweep(FRIDAY.replace(hour=8, minute=30), 8.0) == []
    assert sweep(FRIDAY, 8.0, "STALE") == []
    assert sweep(FRIDAY, 10.5) == []
    hits = sweep(FRIDAY, 9.5)
    assert {row["symbol"] for row in hits} == {"601899.SH"}
    assert held["rule_id"] in {row["rule_id"] for row in hits}


def test_batch1_percentage_alert_default_repeats_and_explicit_once_survives_edit(tmp_path):
    from aq_next.ashare_symbol_resolver import AshareSymbolResolver
    from aq_next.sandbox_intraday_alerts import parse_intraday_alert_command

    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    resolver = AshareSymbolResolver(tmp_path, allow_network=False)
    for message, once in (("今天紫金矿业跌超3%提醒我", False), ("今天海特高新跌超3%提醒我一次", True)):
        command = parse_intraday_alert_command(message, resolver)
        created = manage_intraday_alerts(team, command, now=FRIDAY)["rule"]
        assert created["once"] is once and created["expires_on"] == FRIDAY.date().isoformat()
        edited = manage_intraday_alerts(team, {"action": "update", "rule_id": created["rule_id"], "pct": 4},
                                        now=FRIDAY)["rule"]
        assert (edited["once"], edited["expires_on"]) == (once, created["expires_on"])

    def sweep(moment, **kwargs):
        return evaluate_intraday_alerts(team, sandbox_store=store, now=moment, require_market_evidence=True,
                                        quote_fetcher=lambda sym: {"last_price": 9.5, "prev_close": 10, "symbol": sym,
                                                                 "source": "TEST_ORDER_BOOK", "quote_time": moment.isoformat(),
                                                                 "freshness": {"freshness_status": "FRESH"}}, **kwargs)

    assert len(sweep(FRIDAY)) == 2
    assert [event["symbol"] for event in sweep(FRIDAY + timedelta(minutes=16))] == ["601899.SH"]
    synced = []
    assert sweep(FRIDAY.replace(hour=15, minute=1), on_expired=lambda: synced.append(team.status())) == []
    assert len(synced) == 1 and {row["status"] for row in synced[0]["intraday_alerts"]} == {"EXPIRED"}


def test_batch1_short_window_requires_current_scoped_ordered_bars(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    symbol = "601899.SH"
    rule = manage_intraday_alerts(team, {"action": "create", "kind": "short_window_pct", "symbol": symbol,
                                        "pct": 2, "window_minutes": 5}, now=FRIDAY)["rule"]
    assert not rule["once"]
    earlier = {"symbol": symbol, "time": (FRIDAY - timedelta(minutes=2)).isoformat(), "low": 9.5, "high": 10}
    current = {"symbol": symbol, "time": FRIDAY.isoformat(), "low": 9.8, "high": 10.1}

    def sweep(bars, quote=None):
        return evaluate_intraday_alerts(team, sandbox_store=store, now=FRIDAY,
                                        quote_fetcher=lambda _: quote or {"last_price": 10},
                                        minute_reader=lambda *_a, **_k: bars)

    assert sweep([earlier, current], {"last_price": 10, "observation_status": "RECENT_LABEL",
                                     "as_of": FRIDAY.isoformat()}) == []
    assert sweep([{**earlier, "symbol": "002023.SZ"}, current]) == []
    assert sweep([{**earlier, "time": (FRIDAY - timedelta(days=1)).isoformat()}, current]) == []
    assert sweep([current, earlier]) == []
    assert sweep([{**earlier, "time": (FRIDAY - timedelta(minutes=6)).isoformat()}]) == []
    assert sweep([{**current, "time": (FRIDAY + timedelta(minutes=1)).isoformat()}]) == []
    assert len(sweep([earlier, current])) == 1


def test_batch1_polish_production_rejects_unqualified_market_packets(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    symbol = "601899.SH"
    manage_intraday_alerts(team, {"action": "create", "kind": "short_window_pct", "symbol": symbol,
                                 "pct": 2, "window_minutes": 5}, now=FRIDAY)
    quote = {"source": "TEST_ORDER_BOOK", "quote_time": FRIDAY.isoformat(), "symbol": symbol,
             "last_price": 10, "freshness": {"freshness_status": "FRESH"}}
    minutes = {**quote, "bars": [{"time": FRIDAY.isoformat(), "low": 9.5, "high": 10}]}

    def sweep(tick, packet):
        return evaluate_intraday_alerts(team, sandbox_store=store, now=FRIDAY, require_market_evidence=True,
                                        quote_fetcher=lambda _: tick, minute_reader=lambda *_a, **_k: packet)

    assert not sweep({"last_price": 10}, minutes)
    assert not sweep({**quote, "freshness": "FRESH"}, minutes)
    assert not sweep(quote, {**minutes, "status": "FAILED"})
    assert not sweep(quote, {**minutes, "source_selection": {"state": "UNAVAILABLE"}})
    assert not sweep(quote, {**minutes, "freshness": "FRESH"})
    assert not sweep(quote, {"symbol": symbol, "bars": minutes["bars"]})
    assert not sweep(quote, {**minutes, "bars": [{**minutes["bars"][0],
                                               "time": (FRIDAY - timedelta(days=1)).isoformat()}]})
    assert len(sweep(quote, minutes)) == 1


def test_batch1_polish_resume_paused_today_alert_after_close_expires(tmp_path):
    from aq_next.sandbox_multi_agent import sandbox_autopilot_required

    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    rule = manage_intraday_alerts(team, {"action": "create", "kind": "intraday_pct", "symbol": "601899.SH",
                                        "pct": 4, "today_only": True}, now=FRIDAY)["rule"]
    manage_intraday_alerts(team, {"action": "pause", "rule_id": rule["rule_id"]}, now=FRIDAY)
    closed = FRIDAY.replace(hour=15, minute=0, second=1)
    result = manage_intraday_alerts(team, {"action": "resume", "rule_id": rule["rule_id"]}, now=closed)
    assert result["rule"]["status"] == "EXPIRED" and "已过期" in result["summary"]
    assert not sandbox_autopilot_required(store.status(), team.status())


def test_batch1_expired_today_only_alert_stops_idle_worker(tmp_path, monkeypatch):
    from aq_next import sandbox_multi_agent

    store = LocalSandboxStore(tmp_path)
    store.enable()
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    manage_intraday_alerts(team, {"action": "create", "kind": "intraday_pct", "symbol": "601899.SH",
                                 "pct": 4, "today_only": True}, now=FRIDAY)
    monkeypatch.setattr(sandbox_multi_agent, "_now_dt", lambda: FRIDAY.replace(hour=15, minute=1))
    worker = sandbox_multi_agent.SandboxAutopilotWorker(profile_root=tmp_path, account_id=store.account_id,
                                                       context_factory=lambda: (None, None, store, team, []))
    worker.start()
    try:
        deadline = time.monotonic() + 5
        while worker.running and time.monotonic() < deadline:
            time.sleep(.01)
        assert not worker.running
        assert team.status()["intraday_alerts"][0]["status"] == "EXPIRED"
    finally:
        worker.stop()


def test_screenshot_sentence_and_tier3_wizard_bare_confirm_and_cooldown_edit(tmp_path):
    http_sandbox, post = _setup_weixin(tmp_path)
    with http_sandbox(tmp_path) as (wb, base, csrf):
        try:
            wb.execute("local_sandbox_enable", {})
            admin = {"X-AQN-CSRF": csrf}
            prefix = "/api/personal-weixin/"
            enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
            bearer = {"Authorization": f"Bearer {token}"}

            def send(mid, text):
                code, res = post(base, prefix + "bridge/message", {
                    "account_id": "wx-m2", "sender_id": "owner", "message_id": mid, "text": text,
                }, **bearer)
                assert code == 200, res
                return res["text"]

            send("pair", "绑定 " + enabled["pairing_code"])
            # Exact screenshot sentence that used to fail!
            q1 = send("m1", "再做一个自动化任务，每天早盘九点五十分帮我找3支适合短线买入的股票，发到微信这里")
            assert "请选执行档位" in q1
            assert "冷静期" in q1 and "2 分钟" in q1
            assert "单只最大金额" in q1 and "持仓上限" in q1

            # Choose Tier 3 + caps
            followup = send("limits", "单只1万，持仓上限20%")
            assert "帮我找3支适合短线买入的股票" in followup and "请选执行档位" in followup
            q2 = send("m2", "选3档")
            assert "3 档" in q2 and "10,000" in q2 and "20%" in q2 and "确认后生效" in q2
            assert SandboxMultiAgentStore(tmp_path, wb._local_sandbox_store().account_id).status()["scheduled_tasks"] == []

            # Bare text "确认" without any numeric code!
            q3 = send("m3", "确认")
            assert "TASK-" in q3 and "3 档" in q3

            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            tasks = team.status()["scheduled_tasks"]
            assert len(tasks) == 1
            t = tasks[0]
            assert (t["run_time"], t["schedule_kind"], t["notify_weixin"]) == ("09:50", "trading_days", True)
            assert (t["execution_tier"], t["max_amount_per_stock"], t["max_position_pct"], t["cooldown_seconds"]) == (
                "notify_then_auto_cooldown", 10000.0, 20.0, 120,
            )

            # Edit cooldown duration via chat without TASK-ID
            cd_edit = send("m4", "把冷静期改成 3 分钟")
            assert "已更新" in cd_edit
            assert team.status()["scheduled_tasks"][0]["cooldown_seconds"] == 180

            # Reschedule by natural name without TASK-ID
            resched = send("m5", "把刚才那个早盘任务改成 9点45")
            assert "已更新" in resched
            assert team.status()["scheduled_tasks"][0]["run_time"] == "09:45"

            # Delete by natural name requires bare 确认
            ask_del = send("m6", "删除刚才那个任务")
            assert "确认" in ask_del
            assert len(team.status()["scheduled_tasks"]) == 1
            done_del = send("m7", "确认")
            assert "已删除" in done_del
            assert team.status()["scheduled_tasks"] == []
        finally:
            wb.close()


def test_tier3_cooldown_weixin_interception_and_expiry_receipt(tmp_path, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from types import SimpleNamespace
    from aq_next import personal_weixin, sandbox_execution_quote, sandbox_multi_agent, sandbox_scheduled_tasks

    clock = [FRIDAY]
    monkeypatch.setattr(personal_weixin, "time", SimpleNamespace(
        time=lambda: clock[0].timestamp(), monotonic=time.monotonic,
    ))
    monkeypatch.setattr(sandbox_scheduled_tasks, "_local_time", lambda now: now or clock[0])
    monkeypatch.setattr(sandbox_multi_agent, "_now_dt", lambda: clock[0])
    http_sandbox, post = _setup_weixin(tmp_path)
    with http_sandbox(tmp_path) as (wb, base, csrf):
        try:
            wb.execute("local_sandbox_enable", {"initial_cash": "100000.00"})
            admin = {"X-AQN-CSRF": csrf}
            prefix = "/api/personal-weixin/"
            enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
            bearer = {"Authorization": f"Bearer {token}"}

            def bridge(action, body=None):
                code, res = post(base, prefix + "bridge/" + action, body, **bearer)
                assert code == 200, res
                return res

            def send(mid, text):
                return bridge("message", {
                    "account_id": "wx-cd", "sender_id": "owner", "message_id": mid, "text": text,
                })["text"]

            send("pair", "绑定 " + enabled["pairing_code"])
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            task = manage_scheduled_tasks(team, {
                "action": "create", "goal": "早盘短线选股", "schedule_kind": "trading_days",
                "run_time": "11:15", "notify_weixin": True,
                "execution_tier": "notify_then_auto_cooldown",
                "max_amount_per_stock": 10000.0, "max_position_pct": 20.0, "cooldown_seconds": 120,
            }, now=FRIDAY - timedelta(minutes=10))["task"]

            # Freeze both ends of the Weixin boundary to the same business clock.
            outcome = execute_task_tier(
                team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
                run_summary="候选：002023.SZ", sandbox_store=store, now=FRIDAY,
                quote_fetcher=lambda _: _execution_observation(FRIDAY),
            )
            assert outcome["status"] == "COOLDOWN_PENDING"
            deliveries = bridge("poll")["deliveries"]
            cd_msg = next(d for d in deliveries if d["id"].startswith("COOLDOWN-"))
            assert "拦截" in cd_msg["text"] and "09:52:00" in cd_msg["text"]
            ticket = next(iter(wb.personal_weixin._read()["orders"].values()))
            assert ticket["expires_at"] == FRIDAY.timestamp() + 120
            assert ticket["business_expires_at"] == outcome["cooldown"]["expires_at"]
            bridge("ack", {"id": cd_msg["id"], "ok": True})
            assert "拦截" in send("confirm-cd", "确认")
            assert team.status()["scheduled_cooldowns"][0]["status"] == "PENDING"

            assert "已拦截" in send("cancel-cd", "别买了")
            assert team.status()["scheduled_cooldowns"][0]["status"] == "CANCELLED"
            assert sweep_due_cooldowns(team, store, now=FRIDAY + timedelta(minutes=5)) == []
            assert store.status()["orders"] == []

            # 2) Second cooldown NOT cancelled -> expires and auto-submits respecting 10,000 cap (900 shares @10 + fee <= 10k)
            outcome2 = execute_task_tier(
                team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
                run_summary="候选：002023.SZ", sandbox_store=store, now=FRIDAY + timedelta(minutes=10),
                quote_fetcher=lambda _: _execution_observation(FRIDAY + timedelta(minutes=10)),
            )
            assert outcome2["status"] == "COOLDOWN_PENDING"
            clock[0] = FRIDAY + timedelta(minutes=10)
            notice = next(d for d in bridge("poll")["deliveries"]
                          if d["id"] == "COOLDOWN-" + outcome2["cooldown"]["cooldown_id"])
            code = notice["text"].split("「拦截 ")[-1].split("」")[0]
            clock[0] += timedelta(seconds=120)
            assert "时限已过" in send("at-deadline", f"拦截 {code}")
            assert store.status()["orders"] == []
            settled = sweep_due_cooldowns(
                team, store, now=clock[0], quote_fetcher=lambda _: _execution_observation(clock[0]),
            )
            assert len(settled) == 1 and settled[0]["status"] == "EXECUTED"
            assert 0 < settled[0]["quantity"] <= 1000
            assert settled[0]["quantity"] % 100 == 0
            orders = store.status()["orders"]
            assert len(orders) == 1
            late = send("after-submit", f"拦截 {code}")
            assert orders[0]["order_id"] in late and "已提交" in late
            assert sweep_due_cooldowns(team, store, now=clock[0]) == []

            clock[0] += timedelta(minutes=1)
            task4 = manage_scheduled_tasks(team, {
                "action": "create", "goal": "四档短线试跑", "run_time": "11:00",
                "execution_tier": "notify_then_auto_immediate", "cooldown_seconds": 60,
            }, now=clock[0])["task"]
            monkeypatch.setattr(wb, "_run_scheduled_research", lambda *_: {
                "reply": "海特高新 002023.SZ", "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY"}],
            })
            monkeypatch.setattr(sandbox_execution_quote, "read_profile_execution_quote",
                                lambda *_: _execution_observation(clock[0]))
            trial = send("trial", f"立即运行 {task4['task_id']}")
            assert "回复「拦截」" in trial and "回复「取消」" not in trial
            stored = next(row for row in team.status()["scheduled_task_runs"] if row["task_id"] == task4["task_id"])
            assert stored["delivery_status"] == "PENDING" and not stored.get("delivered_at")
            delivery = next(row for row in bridge("poll")["deliveries"] if row["id"].startswith("ASYNC-TASKRUN-"))
            assert bridge("ack", {"id": delivery["id"], "ok": False, "error": "WEIXIN_PEER_UNAVAILABLE"})["ok"]
            stored = next(row for row in team.status()["scheduled_task_runs"] if row["run_id"] == stored["run_id"])
            assert stored["delivery_status"] == "FAILED" and stored["delivery_error"] == "WEIXIN_PEER_UNAVAILABLE"
            assert bridge("ack", {"id": delivery["id"], "ok": True})["ok"]
            stored = next(row for row in team.status()["scheduled_task_runs"] if row["run_id"] == stored["run_id"])
            assert stored["delivery_status"] == "DELIVERED" and stored["delivered_at"]
            pending, = [row for row in team.status()["scheduled_cooldowns"] if row["status"] == "PENDING"]
            assert pending["task_id"] == task4["task_id"] and len(store.status()["orders"]) == 1

            started, release = Event(), Event()
            real_chat = wb._personal_weixin_chat

            def slow_chat(store_arg, thread, text, command, **kwargs):
                if text == "看看持仓":
                    started.set()
                    assert release.wait(5)
                return real_chat(store_arg, thread, text, command, **kwargs)

            monkeypatch.setattr(wb, "_personal_weixin_chat", slow_chat)
            with ThreadPoolExecutor(max_workers=1) as pool:
                slow = pool.submit(send, "slow-holdings", "看看持仓")
                try:
                    assert started.wait(2)
                    clock[0] += timedelta(seconds=1)
                    assert "已拦截" in send("stop-trial", "拦截")
                    assert not slow.done()
                    ended = next(row for row in team.status()["scheduled_cooldowns"]
                                 if row["cooldown_id"] == pending["cooldown_id"])
                    assert ended["status"] == "CANCELLED"
                    assert datetime.fromisoformat(ended["cancelled_at"]) < datetime.fromisoformat(pending["expires_at"])
                    assert len(store.status()["orders"]) == 1
                finally:
                    release.set()
                slow.result(timeout=5)
        finally:
            wb.close()


def test_tier4_immediate_and_circuit_degradation_plus_tier2_proposal(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)

    # Tier 2 proposal_confirm
    t2 = manage_scheduled_tasks(team, {
        "action": "create", "goal": "短线筛选", "run_time": "09:50",
        "execution_tier": "proposal_confirm", "max_amount_per_stock": 10000.0,
    }, now=FRIDAY - timedelta(minutes=10))["task"]
    out2 = execute_task_tier(
        team, {**t2, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
        run_summary="短线候选 002023.SZ", sandbox_store=store, now=FRIDAY,
    )
    assert out2["status"] == "PROPOSAL_STAGED"
    assert len(team.status()["pending_proposals"]) == 1
    assert store.status()["orders"] == []

    # Tier 4 immediate auto submit
    t4 = manage_scheduled_tasks(team, {
        "action": "create", "goal": "立即模拟", "run_time": "09:55",
        "execution_tier": "notify_then_auto_immediate", "max_amount_per_stock": 5000.0,
    }, now=FRIDAY - timedelta(minutes=10))["task"]
    out4 = execute_task_tier(
        team, {**t4, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
        run_summary="立即执行候选 002023.SZ", sandbox_store=store, now=FRIDAY,
        quote_fetcher=lambda _: _execution_observation(FRIDAY),
    )
    assert out4["status"] == "AUTO_SUBMITTED"
    assert len(store.status()["orders"]) == 1

    # Circuit breaker tripped -> Tier 4 MUST degrade to notify-only!
    team.update_config({"autopilot": {"execution_mode": "FULL_AUTO"}})
    team.evaluate_circuit("2026-12-04", "100000")
    assert team.evaluate_circuit("2026-12-04", "80000")["tripped"]
    degraded = execute_task_tier(
        team, {**t4, "run_decision": {"symbol": "601899.SH", "action": "BUY", "suggested_price": 10.0}},
        run_summary="熔断候选 601899.SH", sandbox_store=store, now=FRIDAY,
    )
    assert degraded["status"] == "DEGRADED"
    assert "RISK_DRAWDOWN_CIRCUIT" in degraded["reasons"]
    assert len(store.status()["orders"]) == 1


@pytest.mark.parametrize("tier", ["notify_then_auto_cooldown", "notify_then_auto_immediate"])
def test_auto_tier_requires_structured_decision_and_current_quote(tmp_path, tier):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {
        "action": "create", "goal": "短线筛选", "run_time": "09:50",
        "execution_tier": tier, "cooldown_seconds": 60,
    }, now=FRIDAY - timedelta(minutes=5))["task"]
    run, = run_due_scheduled_tasks(
        team, now=FRIDAY, sandbox_store=store, quote_fetcher=lambda _: _execution_observation(FRIDAY),
        run_agent=lambda _: {"reply": "建议买入海特高新 002023.SZ",
                             "verified_symbols": ["002023.SZ"], "verified_prices": {"002023.SZ": "10.00"}},
    )
    assert run["tier_outcome"]["status"] == "NO_TRADEABLE_DECISION"
    task, = team.status()["scheduled_tasks"]
    no_signal = execute_task_tier(
        team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "HOLD"}},
        run_summary="观望", sandbox_store=store, now=FRIDAY,
    )
    assert no_signal["status"] == "NO_TRADEABLE_DECISION"
    decision = {"symbol": "002023.SZ", "action": "BUY", "suggested_price": "10.00"}
    for quote in (None, {"last_price": "10.00", "freshness_status": "FRESH"},
                  {"last_price": "10.00", "freshness": _execution_observation(FRIDAY)},
                  {**_execution_observation(FRIDAY), "freshness": None},
                  _execution_observation(FRIDAY - timedelta(minutes=2))):
        outcome = execute_task_tier(
            team, {**task, "run_decision": decision}, run_summary="买入",
            sandbox_store=store, now=FRIDAY, quote_fetcher=lambda _: quote,
        )
        assert outcome["status"] == "DEGRADED" and "RISK_QUOTE_UNAVAILABLE" in outcome["reasons"]
    assert not store.status()["orders"] and not team.status()["scheduled_cooldowns"]
    if tier == "notify_then_auto_cooldown":
        outcome = execute_task_tier(
            team, {**task, "run_decision": decision}, run_summary="买入", sandbox_store=store,
            now=FRIDAY, quote_fetcher=lambda _: _execution_observation(FRIDAY),
        )
        assert outcome["status"] == "COOLDOWN_PENDING", outcome
        settled, = sweep_due_cooldowns(team, store, now=FRIDAY + timedelta(seconds=60))
        assert settled["status"] == "DEGRADED" and not store.status()["orders"]


def test_stale_task_references_offer_choices_without_mutation(tmp_path, monkeypatch):
    from aq_next import sandbox_scheduled_tasks

    monkeypatch.setattr(sandbox_scheduled_tasks, "_local_time", lambda now: now or FRIDAY)
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    first, second = [
        manage_scheduled_tasks(team, {"action": "create", "goal": goal, "run_time": "10:00"},
                               now=FRIDAY - timedelta(minutes=5))["task"]
        for goal in ("第一项研究", "第二项研究")
    ]

    def chat(text, ref=None):
        return dispatch_sandbox_chat(
            sandbox_store=store, team_store=team, payload={"message": text}, allow_network_quotes=False,
            thread_context={"working_memory": {"active_task_ref": ref}},
        )

    paused = chat("停掉刚才那个任务", first["task_id"])
    assert paused["task"]["task_id"] == first["task_id"] and paused["task"]["status"] == "PAUSED"
    assert "恢复任务" in paused["summary"]
    team.update_shared_context({"last_task_id": second["task_id"],
                                "last_task_at": (FRIDAY - timedelta(hours=1)).isoformat()})
    for message, ref in (("改成14:30", None), ("停掉刚才那个任务", "TASK-FFFFFFFF")):
        reply = chat(message, ref)
        assert "任务编号或名称" in reply["summary"]
        assert first["task_id"] in reply["summary"] and second["task_id"] in reply["summary"]
    assert [(task["status"], task["run_time"]) for task in team.status()["scheduled_tasks"]] == [
        ("PAUSED", "10:00"), ("ACTIVE", "10:00"),
    ]


def test_scheduled_push_populates_shared_context_for_ordinal_followups_and_alerts(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    manage_scheduled_tasks(team, {
        "action": "create", "goal": "早盘短线选3只", "run_time": "09:50", "notify_weixin": True,
    }, now=FRIDAY - timedelta(minutes=5))

    runs = run_due_scheduled_tasks(
        team, now=FRIDAY,
        run_agent=lambda _: {
            "reply": "1. 海特高新 002023.SZ\n2. 紫金矿业 601899.SH\n3. 平安银行 000001.SZ",
            "verified_symbols": ["002023.SZ", "601899.SH", "000001.SZ"],
        },
    )
    assert len(runs) == 1
    assert [row["symbol"] for row in team.get_shared_context()["last_listed_items"]] == [
        "002023.SZ", "601899.SH", "000001.SZ",
    ]

    # 1 minute later in Weixin (no thread_context last_listed_items): multi-ordinal add!
    r_add = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path,
        payload={"message": "把第1和第3只加入自选"}, allow_network_quotes=False,
    )
    assert r_add["kind"] == "ACTION_RECEIPT"
    assert {row["symbol"] for row in team.status()["watchlist_items"]} == {"002023.SZ", "000001.SZ"}

    # Ordinal intraday fluctuation alert for #2!
    r_alert = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path,
        payload={"message": "给第2只设涨跌3%提醒"}, allow_network_quotes=False,
    )
    assert r_alert["kind"] == "INTRADAY_ALERT"
    assert r_alert["rule"]["symbol"] == "601899.SH" and r_alert["rule"]["pct"] == 3.0

    # Custom fluctuation range + 5-min short window + price band via natural Chinese!
    r_5m = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path,
        payload={"message": "002023.SZ 5分钟波动超1.5%推微信"}, allow_network_quotes=False,
    )
    assert r_5m["kind"] == "INTRADAY_ALERT"
    assert (r_5m["rule"]["kind"], r_5m["rule"]["window_minutes"], r_5m["rule"]["pct"]) == ("short_window_pct", 5, 1.5)

    r_band = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path,
        payload={"message": "贵州茅台跌破1400或涨破1550提醒我"}, allow_network_quotes=False,
    )
    assert r_band["kind"] == "INTRADAY_ALERT"
    assert (r_band["rule"]["kind"], r_band["rule"]["low"], r_band["rule"]["high"]) == ("price_range", 1400.0, 1550.0)

    # Evaluate alerts -> fires event!
    events = evaluate_intraday_alerts(
        team, sandbox_store=store,
        quote_fetcher=lambda sym: {**_execution_observation(FRIDAY),
                                   "last_price": 1560.0 if sym == "600519.SH" else 10.4, "prev_close": 10.0},
        minute_reader=lambda sym, minutes=5: [{"symbol": sym, "time": FRIDAY.isoformat(),
                                               "high": 10.2, "low": 10.0}] if sym == "002023.SZ" else [],
        now=FRIDAY,
    )
    assert len(events) == 3


def test_wake_brief_deduplicates_and_slow_weixin_async_pushes(tmp_path):
    http_sandbox, post = _setup_weixin(tmp_path)
    with http_sandbox(tmp_path) as (wb, base, csrf):
        try:
            wb.execute("local_sandbox_enable", {})
            admin = {"X-AQN-CSRF": csrf}
            prefix = "/api/personal-weixin/"
            enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
            token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
            bearer = {"Authorization": f"Bearer {token}"}

            def bridge(action, body=None):
                code, res = post(base, prefix + "bridge/" + action, body, **bearer)
                assert code == 200, res
                return res

            bridge("message", {"account_id": "wx-w", "sender_id": "owner", "message_id": "pair",
                               "text": "绑定 " + enabled["pairing_code"]})
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)

            # Create a missed task -> wake brief records once and deduplicates on repeat
            t = manage_scheduled_tasks(team, {
                "action": "create", "goal": "早盘研判", "run_time": "09:50",
            }, now=FRIDAY - timedelta(minutes=10))["task"]
            run_due_scheduled_tasks(team, now=FRIDAY + timedelta(minutes=30), run_agent=lambda _: {"reply": "ok"})
            brief1 = team.record_wake_brief(now=FRIDAY + timedelta(minutes=35))
            assert brief1 is not None and "漏跑" in brief1["summary"]
            assert team.record_wake_brief(now=FRIDAY + timedelta(minutes=36)) is None
            deliveries = bridge("poll")["deliveries"]
            assert any(d["id"].startswith("WAKE-") and "漏跑" in d["text"] for d in deliveries)
            for d in deliveries:
                bridge("ack", {"id": d["id"], "ok": True})

            # Slow Weixin Agent async push delivery
            wb.personal_weixin._async_timeout = 0.05
            release = Event()
            orig_dispatch = wb._personal_weixin_chat

            def slow_chat(store_arg, thread, text, command, **kwargs):
                release.wait(2.0)
                return thread, {"kind": "AGENT", "summary": "多源查证已完成：002023.SZ 参考价 10.12。"}

            wb._personal_weixin_chat = slow_chat
            try:
                ack = bridge("message", {"account_id": "wx-w", "sender_id": "owner",
                                         "message_id": "slow-1", "text": "帮我深度研究短线股"})
                assert "已受理 DISP-" in ack["text"] and "完成后会把结果发到微信" in ack["text"]
                release.set()
                deadline = time.monotonic() + 3.0
                pushed = []
                while not pushed and time.monotonic() < deadline:
                    pushed = [d for d in bridge("poll")["deliveries"] if d["id"].startswith("ASYNC-")]
                    if not pushed:
                        time.sleep(0.03)
                assert len(pushed) == 1 and "002023.SZ" in pushed[0]["text"]
            finally:
                release.set()
                wb._personal_weixin_chat = orig_dispatch
        finally:
            wb.close()
