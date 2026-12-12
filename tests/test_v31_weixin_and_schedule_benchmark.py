from contextlib import nullcontext
from datetime import datetime, timedelta
from threading import Event
from time import monotonic, sleep
from zoneinfo import ZoneInfo

import pytest

from aq_next import local_sandbox_paper, market_terminal, sandbox_scheduled_tasks as schedules
from aq_next.ashare_symbol_resolver import AshareSymbolResolver
from aq_next.personal_weixin import PersonalWeixin, _message_parts
from aq_next.sandbox_action_policy import advisor_research_request, evaluate_action_policy
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_multi_agent_meeting
from sandbox_book_fixture import fill_at_book


SHANGHAI = ZoneInfo("Asia/Shanghai")
FRIDAY = datetime(2026, 12, 11, 10, tzinfo=SHANGHAI)
MONDAY = datetime(2026, 12, 14, 9, 25, tzinfo=SHANGHAI)
MORNING = "明天早上记得发给我股票信息，还有我那几只股票的信息"
COMPOUND = "海特高新 (002023.SZ)、紫金矿业 (601899.SH) 对这两只股创建自动化研究任务同时帮我针对两支股的近期走势给出推荐策略"


class Lease:
    operation = staticmethod(nullcontext)
    commit_operation = staticmethod(nullcontext)


@pytest.fixture
def account(tmp_path, monkeypatch):
    actual_clock = local_sandbox_paper._market_now
    monkeypatch.setattr(local_sandbox_paper, "_market_now", lambda value=None: actual_clock(value or FRIDAY))
    monkeypatch.setattr(schedules, "_arm_delivery_fallback", lambda *_args: None)
    sandbox = local_sandbox_paper.LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    return sandbox, SandboxMultiAgentStore(tmp_path, sandbox.account_id)


def bound_bridge(account, monkeypatch):
    sandbox, team = account
    bridge = PersonalWeixin(team.profile_root, Lease())
    monkeypatch.setattr(bridge, "_save", lambda _state: None)
    state = {
        "enabled": True, "binding": {"account_id": "bridge-account", "sender_id": "owner"},
        "sandbox_account": sandbox.account_id, "thread": "weixin-sandbox", "notifications_enabled": True,
        "messages": {}, "deliveries": {}, "orders": {}, "seen_events": [],
    }
    return bridge, state


@pytest.mark.parametrize("enabled", [True, False])
def test_wave_c_long_reply_waits_for_previous_ack(account, monkeypatch, enabled):
    from aq_next.personal_weixin import _queue_text

    bridge, state = bound_bridge(account, monkeypatch)
    state["notifications_enabled"] = enabled
    _queue_text(state, "ASYNC-long", "甲" * 3200 + "尾")
    _queue_text(state, "ASYNC-other", "独立")
    def poll():
        return [row["id"] for row in bridge._poll(state, dict)["deliveries"]]
    assert poll() == ["ASYNC-long", "ASYNC-other"]
    bridge._ack(state, {"id": "ASYNC-long", "ok": False})
    assert poll() == ["ASYNC-other"]
    bridge._ack(state, {"id": "ASYNC-other", "ok": True})
    state["deliveries"]["ASYNC-long"]["retry_at"] = 0
    for key in ("ASYNC-long", "ASYNC-long-2", "ASYNC-long-3"):
        assert poll() == [key]
        bridge._ack(state, {"id": key, "ok": True})
    assert poll() == []


@pytest.mark.parametrize("manual", [True, False])
def test_wave_c_single_cooldown_bubble(account, monkeypatch, manual):
    from types import SimpleNamespace
    from aq_next.workbench import Workbench

    sandbox, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    bridge._async_timeout = None
    task = schedules.manage_scheduled_tasks(team, {
        "action": "create", "goal": "短线选股", "run_time": "09:50", "notify_weixin": True,
        "execution_tier": "notify_then_auto_cooldown", "max_amount_per_stock": 10000,
    }, now=FRIDAY - timedelta(minutes=20))["task"]
    moment = datetime.now(SHANGHAI) if manual else FRIDAY
    inputs = dict(now=moment, sandbox_store=sandbox,
                  quote_fetcher=lambda symbol: {"symbol": symbol, "last_price": "10.20", "source": "TEST_ORDER_BOOK",
                                                "as_of": moment.isoformat()},
                  run_agent=lambda _: {"reply": "海特高新 002023.SZ", "verified_symbols": ["002023.SZ"],
                                       "verified_prices": {"002023.SZ": "10.20"},
                                       "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY", "reason": "放量"}]})

    def events():
        return Workbench._personal_weixin_events(SimpleNamespace(root=team.profile_root), sandbox)

    if manual:
        def chat(thread, *_args, **_kwargs):
            return thread, schedules.manage_scheduled_tasks(team, {"action": "run_now", "task_id": task["task_id"]},
                                                           origin_channel="weixin", **inputs)
        reply = bridge._execute(state, "立即运行", "run", chat, None, None)[0]
        assert all(word in reply for word in ("002023.SZ", "交易预告", "取消"))
        assert not bridge._poll(state, events)["deliveries"]
        assert "已拦截" in bridge._execute(state, "取消", "stop", None, None, None,
                                        lambda ticket, _: schedules.cancel_cooldown(team, ticket["cooldown_id"]))[0]
    else:
        schedules.run_due_scheduled_tasks(team, **inputs)
        delivery, = bridge._poll(state, events)["deliveries"]
        assert delivery["id"].startswith("COOLDOWN-") and "002023.SZ" in delivery["text"]
        bridge._ack(state, {"id": delivery["id"], "ok": True})
        schedules.cancel_cooldown(team, team.status()["scheduled_cooldowns"][0]["cooldown_id"], now=moment)
    assert not bridge._poll(state, events)["deliveries"]
    assert not sandbox.status()["orders"]


def test_wave_c_async_order_replaces_placeholder(account, monkeypatch):
    bridge, state = bound_bridge(account, monkeypatch)
    monkeypatch.setattr(bridge, "_read", lambda: state)
    monkeypatch.setattr(bridge, "_submit_direct_orders", lambda *_: "沙盒委托 100 股")
    state["messages"]["wx"] = {"claim_id": "claim", "reply": "已收到"}
    result = {"kind": "ACTION_CONFIRM", "action": "order", "order": {"quantity": 100, "limit_price": "10"}}
    bridge._deliver_async_result("wx", state["binding"], "claim", "买入", {"value": ("thread", result)},
                                 [], None, None, lambda *_args, **_kwargs: None)
    delivery, = bridge._poll(state, dict)["deliveries"]
    assert state["messages"]["wx"]["reply"] == delivery["text"] == "沙盒委托 100 股"


def test_wave_c_async_retry_keeps_original_receipt(account, monkeypatch):
    bridge, state = bound_bridge(account, monkeypatch)
    monkeypatch.setattr(bridge, "_read", lambda: state)
    state["messages"]["wx"] = {"claim_id": "claim", "reply": "已收到"}
    bridge._deliver_async_result("wx", state["binding"], "claim", "查询", {"value": ("thread", {"summary": "甲" * 1700})},
                                 [], None, None, lambda *_args, **_kwargs: None)
    assert state["messages"]["wx"]["reply"] == "已收到"
    first, = bridge._poll(state, dict)["deliveries"]
    assert len(first["text"]) == 1600


def test_wave_c_long_advisor_brief_waits_for_ack(account, monkeypatch):
    _, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    schedules.manage_scheduled_tasks(team, schedules.parse_scheduled_task_command(MORNING, now=FRIDAY),
                                     now=FRIDAY, weixin_channel=bridge._scheduled_channel(state))
    run, = schedules.run_due_scheduled_tasks(team, now=MONDAY, run_agent=lambda _: {
        "reply": "消息一【短线精灵】\n" + "甲" * 1750 + "\n消息二【持仓操作】\n持仓雷达"})
    parts = schedules.scheduled_delivery_parts(run)
    assert len(parts) == 3
    events = lambda: {next(iter(parts)): run["summary"]}
    first, = bridge._poll(state, events)["deliveries"]
    bridge._ack(state, {"id": first["id"], "ok": False})
    assert not bridge._poll(state, events)["deliveries"]
    state["deliveries"][first["id"]]["retry_at"] = 0
    for key in parts:
        delivery, = bridge._poll(state, events)["deliveries"]
        assert delivery["id"] == key and len(delivery["text"]) <= 1600
        bridge._ack(state, {"id": key, "ok": True})
    assert team.status()["scheduled_task_runs"][0]["delivery_status"] == "DELIVERED"


def seed_symbols(sandbox, team):
    fill_at_book(sandbox, {"symbol": "002023.SZ", "name": "海特高新", "side": "BUY",
                          "quantity": 100, "limit_price": "8.10"}, price="8.00", at=FRIDAY)
    team.add_watchlist_items([{"symbol": "002023.SZ", "name": "海特高新"},
                              {"symbol": "601899.SH", "name": "紫金矿业"}])
    sandbox.submit_order({"symbol": "000001.SZ", "name": "平安银行", "side": "BUY",
                          "quantity": 100, "limit_price": "9.00"}, now_dt=FRIDAY)


def test_friday_rolls_to_monday_and_projects_bound_account_scope(account, monkeypatch):
    sandbox, team = account
    seed_symbols(sandbox, team)
    bridge, state = bound_bridge(account, monkeypatch)
    channel = bridge._scheduled_channel(state)
    command = schedules.parse_scheduled_task_command(MORNING, now=FRIDAY)
    reply = schedules.manage_scheduled_tasks(team, command, sandbox_store=sandbox, now=FRIDAY, weixin_channel=channel)
    assert command["run_date"] == "2026-12-14"
    assert reply["next_run_at"] == MONDAY.isoformat()
    assert reply["fallback_check_at"] == MONDAY.replace(minute=40).isoformat()
    assert reply["task"]["bound_symbols"] == [
        {"symbol": "002023.SZ", "name": "海特高新", "source": "position"},
        {"symbol": "601899.SH", "name": "紫金矿业", "source": "watchlist"},
        {"symbol": "000001.SZ", "name": "平安银行", "source": "pending_order"},
    ]
    for label in ("① 已完成的配置", "② 备用发送路径", "③ 通道状态说明", "消息一【短线精灵】", "消息二【持仓操作】",
                  "2026-12-14 (周一) 09:25", "09:40", "海特高新（002023.SZ）", "紫金矿业（601899.SH）",
                  "平安银行（000001.SZ）", "MA5", "MA20", "MA20 斜率", "距 60 日高", "直连", "Webhook"):
        assert label in reply["summary"]
    listing = schedules.manage_scheduled_tasks(team, {"action": "list"}, now=FRIDAY, weixin_channel=channel)
    projection, = listing["tasks"]
    assert projection["next_run_at"] == reply["next_run_at"]
    assert projection["expected_fallback_check_at"] == reply["fallback_check_at"]
    assert projection["bound_symbols"] == reply["task"]["bound_symbols"]
    assert [section["title"] for section in projection["preview_sections"]] == list(schedules.ADVISOR_HEADINGS)
    assert projection["latest_run"] is None
    assert listing["channel_health"] == {"weixin_bound": True, "weixin_ready": True,
                                         "webhook_configured": False, "fallback_enabled": True}


@pytest.mark.parametrize("text", [
    "明天早上自然日发给我股票信息", "明早周末也要发给我股票信息", "明天早盘周末照常发给我股票信息",
    "2026-12-12 09:25 发给我股票信息",
])
def test_explicit_calendar_requests_keep_saturday(text):
    plan = schedules.parse_scheduled_task_command(text, now=FRIDAY)
    assert (plan["run_date"], plan["run_time"]) == ("2026-12-12", "09:25")


@pytest.mark.parametrize(("text", "time", "scope", "notify"), [
    ("每天开盘前发我全部自选分析", "09:20", "watchlist", True),
    ("每个交易日收盘后给我复盘", "15:10", "portfolio", True),
    ("每天午盘分析全部持仓", "11:35", "holdings", True),
    ("每天中午休市提醒我看持仓", "11:35", "holdings", True),
    ("给全部自选建自动盯盘", "09:20", "watchlist", True),
    ("明天上午九点半提醒我看持仓", "09:30", "holdings", True),
    ("每个交易日下午两点半分析全部自选，不用发微信", "14:30", "watchlist", False),
])
def test_batch1_readonly_schedule_time_scope_and_weixin_default(account, text, time, scope, notify):
    store, team = account
    reply = dispatch_sandbox_chat(sandbox_store=store, team_store=team, profile_root=team.profile_root,
                                  payload={"message": text, "channel": "weixin"}, allow_network_quotes=False)
    task = reply["task"]
    assert task["execution_tier"] == "research_only" and task["run_time"] == time
    assert task["target_scope"] == scope and task["notify_weixin"] is notify
    assert time in reply["summary"] and "1 档" in reply["summary"]


def test_batch1_scheduled_scope_uses_current_targets_and_preserves_slot_after_trial(account):
    from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn

    store, team = account
    seed_symbols(store, team)
    created_at = MONDAY - timedelta(minutes=10)
    watch, held = [schedules.manage_scheduled_tasks(
        team, schedules.parse_scheduled_task_command(f"每天9:25分析全部{scope}", now=created_at), now=created_at,
    )["task"] for scope in ("自选", "持仓")]
    extra = {f"{number:06}.SZ" for number in range(2, 23)}
    team.add_watchlist_items([{"symbol": symbol, "name": symbol} for symbol in sorted(extra)])
    observed = []

    def quote(symbol):
        observed.append(symbol)
        return {"ok": True, "symbol": symbol, "source": "BATCH1_FIXTURE", "price": "10.00", "as_of": MONDAY.isoformat()}

    def run(task):
        return run_configured_sandbox_agent_turn(
            task["goal"], sandbox_store=store, team_store=team, payload={}, read_only=True, task_mode="scheduled",
            runtime={"profile_root": team.profile_root, "allow_network_quotes": False, "silent_quote_fetcher": quote},
        )

    later = MONDAY + timedelta(minutes=1)
    trial = schedules.manage_scheduled_tasks(team, {"action": "run_now", "task_id": watch["task_id"]},
                                             now=later, run_agent=run)["run"]
    expected = {"601899.SH", "002023.SZ", *extra}
    assert len(trial["covered_symbols"]) == 20 and set(observed) == set(trial["covered_symbols"])
    assert set(trial["covered_symbols"] + trial["overflow_symbols"]) == expected
    assert all(symbol in trial["summary"] for symbol in expected) and "000001.SZ" not in observed
    assert next(task for task in team.status()["scheduled_tasks"] if task["task_id"] == watch["task_id"])["last_run_slot"] is None
    observed.clear()
    runs = schedules.run_due_scheduled_tasks(team, now=later, run_agent=run)
    assert {row["task_id"] for row in runs} == {watch["task_id"], held["task_id"]}
    assert all(row["scheduled_at"] == MONDAY.isoformat() for row in runs)
    held_run = next(row for row in runs if row["task_id"] == held["task_id"])
    assert held_run["covered_symbols"] == ["002023.SZ"] and not held_run["overflow_symbols"]
    assert not schedules.run_due_scheduled_tasks(team, now=later, run_agent=run)


def test_batch1_formal_slot_can_run_while_manual_trial_is_busy(account):
    from concurrent.futures import ThreadPoolExecutor

    _, team = account
    task = schedules.manage_scheduled_tasks(team, {"action": "create", "goal": "只读研判", "run_time": "09:25"},
                                             now=MONDAY - timedelta(minutes=10))["task"]
    entered, release = Event(), Event()

    def trial(_):
        entered.set()
        assert release.wait(10)
        return {"reply": "试跑结果"}

    with ThreadPoolExecutor(max_workers=1) as pool:
        manual = pool.submit(schedules.manage_scheduled_tasks, team, {"action": "run_now", "task_id": task["task_id"]},
                             now=MONDAY, run_agent=trial)
        try:
            assert entered.wait(5)
            formal, = schedules.run_due_scheduled_tasks(team, now=MONDAY, run_agent=lambda _: {"reply": "正式结果"})
            assert formal["origin_mode"] == "scheduled" and formal["scheduled_at"] == MONDAY.isoformat()
        finally:
            release.set()
        assert manual.result(timeout=5)["run"]["origin_mode"] == "run_now"
    current, = team.status()["scheduled_tasks"]
    assert current["last_run_slot"] == MONDAY.isoformat() and current["last_summary"] == "正式结果"


def test_batch1_pure_clock_reminder_runs_without_model(account):
    store, team = account
    command = schedules.parse_scheduled_task_command("明天上午九点半提醒我看持仓", now=FRIDAY)
    task = schedules.manage_scheduled_tasks(team, command, now=FRIDAY, origin_channel="weixin")["task"]
    when = datetime.fromisoformat(f"{task['run_date']}T09:30:00+08:00")

    def no_model(_):
        raise AssertionError("纯定时提醒不应调用模型")

    run, = schedules.run_due_scheduled_tasks(team, now=when, run_agent=no_model, sandbox_store=store)
    assert run["status"] == "COMPLETED" and run["summary"] == "定时提醒 · 看持仓"
    assert run["delivery_status"] == "PENDING" and not run.get("delivered_at")


def test_fallback_reaches_original_binding_once_after_main_ack_is_missing(account, monkeypatch):
    _, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    channel = bridge._scheduled_channel(state)
    schedules.manage_scheduled_tasks(team, schedules.parse_scheduled_task_command(MORNING, now=FRIDAY),
                                     now=FRIDAY, weixin_channel=channel)
    run, = schedules.run_due_scheduled_tasks(
        team, now=MONDAY, run_agent=lambda _task: {
            "reply": "消息一【短线精灵】\n候选\n消息二【持仓操作】\n持仓雷达",
        },
    )
    assert not schedules.check_scheduled_delivery_fallbacks(team, now=MONDAY.replace(minute=39))
    assert schedules.check_scheduled_delivery_fallbacks(
        team, now=MONDAY.replace(minute=40), weixin_channel=channel,
    ) == [run["run_id"]]
    assert not schedules.check_scheduled_delivery_fallbacks(team, now=MONDAY.replace(minute=40))
    first, second = bridge._poll(state, dict)["deliveries"]
    assert (first["id"], second["id"]) == tuple(schedules.scheduled_delivery_parts(run))
    assert first["sender_id"] == second["sender_id"] == state["binding"]["sender_id"]
    assert "候选" in first["text"] and "持仓雷达" in second["text"]
    assert bridge._poll(state, dict)["deliveries"] == [first, second]
    bridge._ack(state, {"id": first["id"], "ok": True})
    assert bridge._poll(state, dict)["deliveries"] == [second]
    bridge._ack(state, {"id": second["id"], "ok": True})
    assert bridge._poll(state, dict)["deliveries"] == []
    listing = schedules.manage_scheduled_tasks(team, {"action": "list"}, now=MONDAY.replace(minute=40))
    latest = listing["tasks"][0]["latest_run"]
    assert latest["delivery_status"] == "FALLBACK_SENT"
    assert latest["fallback_channel"] == "weixin_direct"
    assert latest["fallback_delivery_status"] == "DELIVERED"
    assert latest["fallback_error"] is None and "桌面备用补发" in latest["fallback_summary"]


@pytest.mark.parametrize("late_nack", [False, True])
def test_batch1_late_main_ack_can_supersede_queued_fallback(account, monkeypatch, late_nack):
    _, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    channel = bridge._scheduled_channel(state)
    schedules.manage_scheduled_tasks(team, {"action": "create", "goal": "早报", "run_time": "09:25",
                                             "notify_weixin": True}, now=FRIDAY, weixin_channel=channel)
    run, = schedules.run_due_scheduled_tasks(team, now=MONDAY, run_agent=lambda _: {
        "reply": "消息一【短线精灵】\n运行结果\n消息二【持仓操作】\n第二段",
    })
    first, second = schedules.scheduled_delivery_parts(run)
    events = lambda: {first: "运行结果"}
    primary = bridge._poll(state, events)["deliveries"]
    assert [item["id"] for item in primary] == [first, second]
    schedules.check_scheduled_delivery_fallbacks(team, now=MONDAY.replace(minute=40), weixin_channel=channel)
    assert bridge._poll(state, events)["deliveries"] == primary
    assert bridge._ack(state, {"id": first, "ok": True})["ok"]
    if late_nack:
        assert bridge._ack(state, {"id": second, "ok": False})["ok"]
        assert team.status()["scheduled_task_runs"][0]["fallback_error"] is None
    assert bridge._poll(state, events)["deliveries"] == [primary[1]]
    assert bridge._ack(state, {"id": second, "ok": True})["ok"]
    assert bridge._poll(state, events)["deliveries"] == []
    recorded, = team.status()["scheduled_task_runs"]
    assert recorded["fallback_delivery_status"] == ("DELIVERED" if late_nack else "SUPERSEDED")
    assert recorded["delivered_at"]


def test_batch1_backup_ack_after_main_nack_is_recorded_as_backup_delivery(account, monkeypatch):
    _, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    channel = bridge._scheduled_channel(state)
    schedules.manage_scheduled_tasks(team, {"action": "create", "goal": "只读分析", "run_time": "09:25",
                                             "notify_weixin": True}, now=FRIDAY, weixin_channel=channel)
    run, = schedules.run_due_scheduled_tasks(team, now=MONDAY, run_agent=lambda _: {"reply": "运行结果"})
    main = f"TASKRUN-{run['run_id']}"
    events = lambda: {main: "运行结果"}
    primary, = bridge._poll(state, events)["deliveries"]
    assert bridge._ack(state, {"id": main, "ok": False})["ok"]
    assert bridge._poll(state, events)["deliveries"] == []
    schedules.check_scheduled_delivery_fallbacks(team, now=MONDAY.replace(minute=40), weixin_channel=channel)
    assert bridge._poll(state, events)["deliveries"] == [primary]
    assert bridge._ack(state, {"id": main, "ok": True})["ok"]
    recorded, = team.status()["scheduled_task_runs"]
    assert recorded["fallback_delivery_status"] == "DELIVERED" and recorded["delivered_at"]


def test_weixin_compound_persists_read_only_task_before_background_research(account, monkeypatch):
    sandbox, team = account
    bridge, state = bound_bridge(account, monkeypatch)
    assert advisor_research_request(COMPOUND)
    for unsafe in ("并自动交易", "并自动下单", "并直接买", "并直接卖"):
        assert not advisor_research_request(COMPOUND + unsafe)
    plan = schedules.parse_compound_research_and_schedule(
        COMPOUND, AshareSymbolResolver(team.profile_root, allow_network=False), now=FRIDAY,
    )
    assert plan["command"]["symbols"] == ["002023.SZ", "601899.SH"]
    release = Event()

    def chat(thread, text, _command, **_kwargs):
        assert all(symbol in text for symbol in plan["command"]["symbols"])
        assert "创建" not in text
        assert release.wait(3)
        return thread, {"summary": "两只股票已完成只读研判"}

    inbound = {**state["binding"], "message_id": "compound", "text": COMPOUND}
    try:
        started = monotonic()
        reply = bridge._message(state, inbound, dict, chat, None, None, lambda *_a, **_kw: None, None)
        assert monotonic() - started < 1
        assert all(term in reply["text"] for term in ("海特高新", "紫金矿业", "TASK-", "09:25", "后台研判", "本对话"))
        task, = team.status()["scheduled_tasks"]
        assert task["symbols"] == plan["command"]["symbols"]
        assert task["execution_tier"] == "research_only" and task["schedule_kind"] == "trading_days"
        assert bridge._message(state, inbound, dict, chat, None, None, None, None) == reply
        assert len(team.status()["scheduled_tasks"]) == 1
    finally:
        release.set()
    deadline = monotonic() + 3
    while not (deliveries := bridge._poll(state, dict)["deliveries"]) and monotonic() < deadline:
        sleep(0.01)
    result, = deliveries
    assert result["id"].startswith("ASYNC-DISP-") and "两只股票已完成" in result["text"]
    sandbox_state = sandbox.status()
    assert not sandbox_state["orders"] and not sandbox_state["broker_enabled"] and not sandbox_state["live_enabled"]
    assert evaluate_action_policy("submit_live_order", "直接买", channel="weixin")["decision"] == "DENY"


@pytest.mark.parametrize("repair_ok", [False, True])
def test_chief_narrative_is_complete_and_only_one_json_repair_is_attempted(account, repair_ok):
    sandbox, team = account
    paragraphs = [f"第{index}段，量比>1 时结合均线和价格逐项评估，缺少新鲜行情时观察。" for index in range(60)]
    prose = "\n\n".join(paragraphs) + "\n终段标记。"
    assert len(prose) > 1600
    chief_calls = []

    def invoker(role, _system, prompt, *_rest):
        if role != "synthesizer":
            return {"content": "上游角色意见"}
        chief_calls.append(prompt)
        if len(chief_calls) == 2 and repair_ok:
            return {"content": '{"action":"HOLD","symbol":"002023.SZ","rationale":"保留观察"}'}
        return {"content": prose}

    result = run_multi_agent_meeting(
        sandbox_store=sandbox, team_store=team, profile_root=team.profile_root,
        payload={"symbol": "002023.SZ", "message": "研究海特高新", "suppress_proposals": True},
        llm_invoker=invoker, allow_network_quotes=False,
    )
    decision = result["run"]["decision"]
    assert len(chief_calls) == 2 and prose in chief_calls[-1]
    assert decision["structured_parsed"] is repair_ok
    assert bool(team.status()["symbol_strategies"]) is repair_ok
    bridge = PersonalWeixin(team.profile_root, Lease())
    reply = bridge._chat_reply({}, "wx", {"kind": "TEAM", "summary": "联席已完成。", "run": result["run"]})
    parts = list(_message_parts(reply))
    if repair_ok:
        assert decision["narrative"].startswith(prose)
        assert "本轮未生成策略卡" not in decision["narrative"]
        assert len(parts) == 2 and all(len(part) <= 1600 for part in parts)
        assert "终段标记" in "".join(parts) and "".join(parts).count("量比>1") == len(paragraphs)
    else:
        notice = "本次未生成有效策略，先观望不下单。"
        assert decision["narrative"].splitlines()[0] == notice
        assert parts == [notice]
        chief_stage = next(role for role in result["run"]["roles"] if role["role_id"] == "synthesizer")
        assert chief_stage["content"] == prose and chief_stage["content"].endswith("终段标记。")


def test_technology_topic_ranks_real_daily_factors_and_remembers_candidates(account, monkeypatch):
    sandbox, team = account
    symbols = {"603992.SH": "松霖科技", "600702.SH": "海云科技", "600703.SH": "晨峰科技"}
    resolver = AshareSymbolResolver(team.profile_root, allow_network=False, directory_fetcher=lambda: [
        {"symbol": symbol, "name": name} for symbol, name in symbols.items()
    ])

    class Terminal:
        def read(self, symbol, *, interval, limit):
            if interval == "1m":
                raise market_terminal.MarketTerminalError("NO_DATA")
            assert interval == "1d" and limit >= 60
            if symbol == "600703.SH":
                raise market_terminal.MarketTerminalError("NO_DATA")
            slope = 0.10 if symbol == "603992.SH" else 0.04
            today = datetime.now(SHANGHAI).date()
            bars = [{"time": (today - timedelta(days=66 - day)).isoformat(), "close": 8 + day * slope,
                     "high": 8.1 + day * slope, "low": 7.9 + day * slope, "volume": 1000}
                    for day in range(65)]
            return {"symbol": symbol, "source": "TEST_DAILY", "bars": bars}

    def model(role, *_args):
        assert role == "topic_research"
        return {"content": '{"candidates":[]}'}

    monkeypatch.setattr(market_terminal, "MarketTerminal", Terminal)
    monkeypatch.setattr(resolver, "search_by_keyword", lambda *_args, **_kwargs: [
        {"symbol": symbol, "name": name} for symbol, name in symbols.items()
    ])
    result = dispatch_sandbox_chat(sandbox_store=sandbox, team_store=team, resolver=resolver,
                                   payload={"message": "科技板块目前最有潜力的"}, llm_invoker=model)
    assert result["kind"] == "TOPIC_SCREEN" and result["read_only"]
    assert "选择要加入自选的主题候选" not in result["summary"]
    assert "行情暂缺" in result["summary"] and "MA20 斜率" in result["summary"]
    assert [row["symbol"] for row in result["candidates"]] == ["603992.SH", "600702.SH", "600703.SH"]
    assert result["candidates"][0]["ma20_slope_pct"] > result["candidates"][1]["ma20_slope_pct"]
    assert result["working_memory"]["active_symbols"] == result["last_listed_items"]
    assert team.get_shared_context()["last_listed_items"] == result["last_listed_items"]
    assert not team.status()["watchlist_items"]
