from contextlib import nullcontext
from datetime import datetime, timedelta
from threading import Event
from time import monotonic, sleep
from zoneinfo import ZoneInfo

import pytest

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.personal_weixin import PersonalWeixin
from aq_next.sandbox_action_policy import advisor_research_request
from aq_next.sandbox_agent_tools import plan_tool_schemas
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import (
    acknowledge_scheduled_delivery,
    check_scheduled_delivery_fallbacks,
    manage_scheduled_tasks,
    parse_scheduled_task_command,
    run_due_scheduled_tasks,
    scheduled_delivery_parts,
)


FRIDAY = datetime(2026, 12, 4, 9, 50, tzinfo=ZoneInfo("Asia/Shanghai"))


@pytest.fixture
def account(tmp_path):
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    return sandbox, SandboxMultiAgentStore(tmp_path, sandbox.account_id)


def test_one_sentence_report_and_trading_confirmation(account):
    _, team = account
    command = parse_scheduled_task_command("明早 09:25 给我发股票信息和持仓操作建议", now=FRIDAY)
    result = manage_scheduled_tasks(team, {**command, "ask_tier": True}, now=FRIDAY)
    assert result["kind"] == "SCHEDULED_TASK"
    assert result["task"]["execution_tier"] == "research_only"
    assert result["task"]["notify_weixin"]
    assert result["next_run_at"] == "2026-12-05T09:25:00+08:00"
    assert result["fallback_check_at"] == "2026-12-05T09:40:00+08:00"
    assert "短线精灵" in result["summary"] and "持仓操作" in result["summary"]
    assert not advisor_research_request("明早 09:25 给我发股票信息和持仓操作建议")
    trade = parse_scheduled_task_command("每天 09:50 给我发短线买入股票信息", now=FRIDAY)
    assert manage_scheduled_tasks(team, {**trade, "ask_tier": True}, now=FRIDAY)["kind"] == "SCHEDULE_WIZARD"


@pytest.mark.parametrize("signed", [False, True])
def test_scheduled_delivery_ack_and_backup_are_idempotent(account, monkeypatch, signed):
    from aq_next import sandbox_scheduled_tasks

    monkeypatch.setattr(sandbox_scheduled_tasks, "_arm_delivery_fallback", lambda *_: None)
    _, team = account
    created = manage_scheduled_tasks(
        team, {"action": "create", "schedule_kind": "daily", "run_time": "09:50",
               "goal": "早报和持仓操作建议", "notify_weixin": True},
        now=FRIDAY - timedelta(minutes=5),
    )
    answer = lambda _: {"reply": "## 消息一【短线精灵】\n候选 000001.SZ\n## 消息二【持仓操作】\n持仓观察"}
    run, = run_due_scheduled_tasks(team, now=FRIDAY, run_agent=answer)
    first, second = scheduled_delivery_parts(run)
    acknowledge_scheduled_delivery(team, first)
    if signed:
        acknowledge_scheduled_delivery(team, second)
    deadline = datetime.fromisoformat(run["fallback_check_at"])
    assert not check_scheduled_delivery_fallbacks(team, now=deadline - timedelta(seconds=1))
    expected = [] if signed else [run["run_id"]]
    assert check_scheduled_delivery_fallbacks(team, now=deadline) == expected
    assert not check_scheduled_delivery_fallbacks(team, now=deadline)
    stored = team.status()["scheduled_task_runs"][0]
    assert stored["delivery_status"] == ("DELIVERED" if signed else "FALLBACK_SENT")
    if not signed:
        assert "持仓观察" in stored["fallback_summary"]
        assert "候选 000001.SZ" not in stored["fallback_summary"]
    sync = manage_scheduled_tasks(team, {"action": "run_now", "task_id": created["task"]["task_id"]},
                                  run_agent=lambda _: {"ok": False, "reply": "测试失败"},
                                  origin_channel="weixin", now=FRIDAY + timedelta(minutes=1))
    assert sync["run"]["delivery_mode"] == "SYNC_REPLY" and not sync["run"]["notify_weixin"]


@pytest.mark.parametrize("channel", ["desktop", "weixin"])
def test_chat_binds_reference_and_reads_configuration(account, monkeypatch, channel):
    from aq_next import sandbox_agent_runtime, sandbox_session_dispatcher

    sandbox, team = account
    symbols = ("000001.SZ", "600000.SH", "600519.SH")
    team.record_listed_items([{"symbol": symbol} for symbol in symbols])
    monkeypatch.setattr(sandbox_session_dispatcher, "predict_dispatch",
                        lambda *_a, **_k: pytest.fail("deterministic route reached the dispatcher"))

    def research(goal, **kwargs):
        assert all(symbol in goal for symbol in symbols)
        assert kwargs["read_only"] and not kwargs["allow_proposals"]
        return {"status": "SUCCESS", "reply": "已逐票研判", "tool_trace": []}

    monkeypatch.setattr(sandbox_agent_runtime, "run_configured_sandbox_agent_turn", research)

    def send(message):
        return dispatch_sandbox_chat(sandbox_store=sandbox, team_store=team,
                                     payload={"message": message, "channel": channel},
                                     allow_network_quotes=False)

    assert send("看下盘面那三只股票怎么操作")["summary"] == "已逐票研判"
    assert "数量一致" in send("盘面那两只股票怎么操作")["summary"]
    for request in ("查询当前详细情况", "看看现在怎么样", "盘面如何"):
        reply = send(request)
        assert reply["read_only"] and all(label in reply["summary"] for label in ("资金", "持仓", "挂单", "盘口"))
    assert "策略方案" in send("查看策略预设")["summary"]
    reply = send("切模型路由为 per_role")
    assert reply["advisor_config"]["data"]["model_routing_mode"] == "per_role"
    assert team.status()["model_routing_mode"] == "per_role"
    assert {"manage_strategy_presets", "manage_model_routing"} <= plan_tool_schemas().keys()


def test_weixin_fast_ack_and_delivery_even_without_notifications(tmp_path, monkeypatch):
    class Lease:
        operation = staticmethod(nullcontext)
        commit_operation = staticmethod(nullcontext)

    bridge = PersonalWeixin(tmp_path, Lease())
    state = {"binding": {"account_id": "demo", "sender_id": "owner"}, "sandbox_account": "sandbox",
             "thread": "thread", "notifications_enabled": False, "messages": {}, "deliveries": {}, "orders": {}}
    monkeypatch.setattr(bridge, "_save", lambda _: None)
    release = Event()

    def chat(thread, *_args, **_kwargs):
        assert release.wait(3)
        return thread, {"summary": "研判完成"}

    message = {**state["binding"], "message_id": "m1", "text": "帮我深度研究短线股"}
    try:
        ack = bridge._message(state, message, dict, chat, None, None, lambda *_a, **_k: None, None)
        assert "DISP-" in ack["text"]
        assert bridge._message(state, message, dict, chat, None, None, None, None) == ack
    finally:
        release.set()
    deadline = monotonic() + 3
    while not (deliveries := bridge._poll(state, dict)["deliveries"]) and monotonic() < deadline:
        sleep(0.01)
    delivery, = deliveries
    assert delivery["id"].startswith("ASYNC-DISP-")
    assert "研判完成" in delivery["text"] and "研判编号 DISP-" in delivery["text"]
    bridge._ack(state, {"id": delivery["id"], "ok": True})
    assert not bridge._poll(state, dict)["deliveries"]


def test_same_symbol_same_direction_alert_cools_down(account, monkeypatch):
    _, team = account
    bridge = PersonalWeixin(team.profile_root, None)
    monkeypatch.setattr(bridge, "_save", lambda _: None)
    state = {"binding": {"account_id": "demo", "sender_id": "owner"}, "sandbox_account": team.account_id,
             "notifications_enabled": True, "messages": {}, "deliveries": {}, "seen_events": []}
    now = datetime.now(tz=ZoneInfo("Asia/Shanghai"))
    alerts = [
        {"event_id": f"ALERTEVT-{index}", "symbol": "000001.SZ", "kind": "intraday_pct",
         "summary": f"平安银行 盘中{direction} 3.00%", "observed_at": (now + timedelta(minutes=minute)).isoformat()}
        for index, (direction, minute) in enumerate([("涨", 0), ("涨", 2), ("跌", 4), ("涨", 15)])
    ]
    with team._lock:
        snapshot = team._load_unlocked()
        snapshot["intraday_alert_events"] = alerts
        team._save_unlocked(snapshot)
    deliveries = bridge._poll(state, lambda: {row["event_id"]: row["summary"] for row in alerts})["deliveries"]
    assert [row["id"] for row in deliveries] == ["ALERTEVT-0", "ALERTEVT-2", "ALERTEVT-3"]
