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


def _setup_weixin(tmp_path):
    from test_personal_weixin import http_sandbox, post

    return http_sandbox, post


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
            q2 = send("m2", "选3档，单只1万，持仓上限20%")
            assert "3 档" in q2 and "10,000" in q2 and "20%" in q2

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


def test_tier3_cooldown_weixin_bare_cancel_and_expiry_execution(tmp_path):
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
                "run_time": "09:50", "notify_weixin": True,
                "execution_tier": "notify_then_auto_cooldown",
                "max_amount_per_stock": 10000.0, "max_position_pct": 20.0, "cooldown_seconds": 120,
            }, now=FRIDAY - timedelta(minutes=10))["task"]

            # 1) Trigger cooldown -> push advance notice -> bare "取消" intercepts it!
            outcome = execute_task_tier(
                team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
                run_summary="候选：002023.SZ", sandbox_store=store, now=FRIDAY,
            )
            assert outcome["status"] == "COOLDOWN_PENDING"
            deliveries = bridge("poll")["deliveries"]
            cd_msg = next(d for d in deliveries if d["id"].startswith("COOLDOWN-"))
            assert "取消" in cd_msg["text"]
            bridge("ack", {"id": cd_msg["id"], "ok": True})

            cancelled = send("cancel-cd", "取消")
            assert "已拦截" in cancelled or "已取消" in cancelled
            assert sweep_due_cooldowns(team, store, now=FRIDAY + timedelta(minutes=5)) == []
            assert store.status()["orders"] == []

            # 2) Second cooldown NOT cancelled -> expires and auto-submits respecting 10,000 cap (900 shares @10 + fee <= 10k)
            outcome2 = execute_task_tier(
                team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY", "suggested_price": 10.0}},
                run_summary="候选：002023.SZ", sandbox_store=store, now=FRIDAY + timedelta(minutes=10),
            )
            assert outcome2["status"] == "COOLDOWN_PENDING"
            settled = sweep_due_cooldowns(team, store, now=FRIDAY + timedelta(minutes=13))
            assert len(settled) == 1 and settled[0]["status"] == "EXECUTED"
            assert 0 < settled[0]["quantity"] <= 1000
            assert settled[0]["quantity"] % 100 == 0
            assert len(store.status()["orders"]) == 1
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
        quote_fetcher=lambda sym: {"last_price": 1560.0} if sym == "600519.SH" else {"last_price": 10.4, "prev_close": 10.0},
        minute_reader=lambda sym, minutes=5: [{"high": 10.2, "low": 10.0}] if sym == "002023.SZ" else [],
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
                assert "正在多源查证" in ack["text"]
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
