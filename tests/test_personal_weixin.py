import json
import re
from io import BytesIO
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile
from zoneinfo import ZoneInfo

import pytest

from aq_next.desktop import start_backend
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.web import handler_for_workbench
from aq_next.workbench import Workbench


def post(base, path, payload=None, **headers):
    request = Request(
        base.rstrip("/") + path, data=json.dumps(payload or {}).encode(),
        headers={"Content-Type": "application/json", **headers}, method="POST",
    )
    try:
        with urlopen(request, timeout=10) as result:
            return result.status, json.load(result)
    except HTTPError as error:
        return error.code, json.load(error)


@contextmanager
def http_sandbox(profile):
    with ProfileLease.acquire(profile) as lease:
        workbench = Workbench(profile, profile_lease=lease)
        handler = handler_for_workbench(workbench)
        backend = start_backend(handler=handler)
        try:
            yield workbench, backend.url, handler.csrf_token.fget(None)
        finally:
            backend.close()


@pytest.fixture
def sandbox_market_clock(monkeypatch):
    from aq_next import local_sandbox_paper, sandbox_multi_agent

    shanghai = ZoneInfo("Asia/Shanghai")
    clock = [datetime(2026, 12, 4, 10, 0, tzinfo=shanghai)]
    monkeypatch.setattr(local_sandbox_paper, "_now_iso", lambda: clock[0].isoformat())
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: clock[0].date().isoformat())
    monkeypatch.setattr(sandbox_multi_agent, "_now_dt", lambda: clock[0])
    return clock


def match_confirmed_buy(store, clock, symbol):
    from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote

    clock[0] += timedelta(seconds=2)
    moment = clock[0]
    order_book = SandboxExecutionQuote(
        symbol, "TEST_ORDER_BOOK", moment, moment.date(), "CONTINUOUS_AM", f"{symbol}-{moment.isoformat()}",
        bid=SandboxExecutionLevel(Decimal("9.99"), 100), ask=SandboxExecutionLevel(Decimal("10.00"), 100),
    )
    matched = store.update_price_and_match(
        symbol=symbol, price="10.00", quote_source="TEST_ORDER_BOOK", execution_quote=order_book, now_dt=moment,
    )
    assert len(matched["matched_orders"]) == 1


@pytest.mark.parametrize("query", ["查询我当前仓位，选股持仓等信息", "查询我当前选股持仓等信息", "查询当前详细情况", "账户详情"])
def test_weixin_bound_account_queries_positions_without_model_grant(tmp_path, query):
    prefix = "/api/personal-weixin/"
    with http_sandbox(tmp_path / "profile") as (workbench, base, csrf):
        rc, enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert rc == 200, enabled
        connection = json.loads(Path(enabled["connection_file"]).read_text())
        bearer = {"Authorization": f"Bearer {connection['token']}"}

        def message(message_id, text):
            return post(base, prefix + "bridge/message", {
                "account_id": "wechat-account", "sender_id": "personal",
                "message_id": message_id, "text": text,
            }, **bearer)

        assert message("pair", "绑定 " + enabled["pairing_code"])[0] == 200
        workbench.execute("local_sandbox_enable", {"initial_cash": "12345.00", "start_automatic": False})
        rc, reply = message("positions", query)
        assert rc == 200, reply
        assert "可用资金 ¥12345.00" in reply["text"]
        assert "持仓：空" in reply["text"]
        assert [line for line in reply["text"].splitlines() if line.startswith("【")] == [
            "【资金与仓位】", "【持仓与 T+1 明细】", "【挂单队列】", "【自选与策略】", "【运行与盘口】",
        ]
        assert "当前无挂单" in reply["text"] and "策略卡 0 张" in reply["text"]
        assert "公开五档演练（PUBLIC_L1_PRACTICE）" in reply["text"]
        assert "请带上选定的证券代码" not in reply["text"]


def test_weixin_reads_new_briefs_and_sizes_without_order(tmp_path, sandbox_market_clock):
    with http_sandbox(tmp_path / "profile") as (workbench, base, csrf):
        prefix = "/api/personal-weixin/"
        rc, enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert rc == 200
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

        def message(key, text):
            rc, reply = post(base, prefix + "bridge/message", {"account_id": "wechat", "sender_id": "owner",
                             "message_id": key, "text": text}, Authorization=f"Bearer {token}")
            assert rc == 200, reply
            return reply["text"]

        message("pair", "绑定 " + enabled["pairing_code"])
        workbench.execute("local_sandbox_enable", {"initial_cash": "100000", "start_automatic": False})
        assert "盘前自检" in message("pre", "开盘前检查")
        assert "建议" in message("risk", "测算 002023.SZ 7.8 买 7.2 止损仓位，最大亏 1%")
        assert "成交 0 笔" in message("post", "今日交易复盘")


@pytest.mark.parametrize("channel", ["desktop", "weixin"])
def test_sandbox_confirmation_survives_interjection_and_rejects_old_terms(tmp_path, monkeypatch, channel):
    from aq_next import sandbox_chat_router
    from aq_next.local_sandbox_paper import LocalSandboxError

    calls = []

    def dispatch(**kwargs):
        message = kwargs["payload"]["message"]
        context = kwargs["thread_context"]["dispatch_context"]
        assert context["channel"] == ("desktop" if message == "删第二笔" else channel)
        assert "forged" not in [row["id"] for row in context["pending_confirmations"]]
        calls.append(message)
        if message == "这两只买100股":
            return {"kind": "CLARIFY", "summary": "每只还是合计？", "last_clarify": {"question": "每只还是合计？"},
                    "last_listed_items": [{"symbol": "000001.SZ", "name": "平安银行"},
                                          {"symbol": "002594.SZ", "name": "比亚迪"}]}
        if message == "每只100股":
            assert context["last_clarify"]["question"] == "每只还是合计？"
            assert [row["symbol"] for row in context["last_listed_items"]] == ["000001.SZ", "002594.SZ"]
            assert not context["pending_confirmations"]
            return {"kind": "ACTION_CONFIRM", "action": "order", "summary": "核对委托",
                    "order": {"symbol": "000001.SZ", "side": "BUY", "quantity": 100, "limit_price": "10.00"},
                    "last_clarify": None}
        if message == "买比亚迪":
            return {"kind": "ACTION_CONFIRM", "action": "order", "summary": "核对委托",
                    "order": {"symbol": "002594.SZ", "side": "BUY", "quantity": 100, "limit_price": "11.00"}}
        if message == "查现金":
            if channel == "desktop":
                assert len(context["pending_confirmations"]) == 2
            return {"kind": "STATUS", "summary": "现金查询"}
        assert len(context["pending_confirmations"]) == 2
        if message == "删第二笔":
            assert context["pending_confirmations"][1]["symbol"] == "002594.SZ"
            return {"kind": "STATUS", "summary": "第二笔草稿已撤销",
                    "pending_confirmations": context["pending_confirmations"][:1]}
        assert message == "改第一只7.6"
        return {"kind": "STATUS", "summary": "委托草稿已改价",
                "pending_confirmations": [{**context["pending_confirmations"][0], "limit_price": "7.60"},
                                          context["pending_confirmations"][1]]}

    monkeypatch.setattr(sandbox_chat_router, "dispatch_sandbox_chat", dispatch)
    with http_sandbox(tmp_path / "profile") as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {"start_automatic": False})
        if channel == "weixin":
            prefix = "/api/personal-weixin/"
            rc, enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
            assert rc == 200, enabled
            connection = json.loads(Path(enabled["connection_file"]).read_text())

            def send(message_id, text):
                code, reply = post(base, prefix + "bridge/message", {
                    "account_id": "wechat-account", "sender_id": "personal",
                    "message_id": message_id, "text": text,
                }, Authorization=f"Bearer {connection['token']}")
                assert code == 200, reply
                return reply["text"]

            assert "已绑定" in send("bind", "绑定 " + enabled["pairing_code"])
            assert "每只还是合计" in send("clarify", "这两只买100股")
            first_exec = send("stage", "每只100股")
            assert "回复：确认 " not in first_exec and "沙盒委托" in first_exec
            second_exec = send("stage-2", "买比亚迪")
            assert "回复：确认 " not in second_exec and "沙盒委托" in second_exec
            assert send("cash", "查现金") == "现金查询"
            assert len(workbench._local_sandbox_store().status()["orders"]) == 2
            return
        else:
            thread = workbench.execute("home_thread_create", {"scope": "sandbox", "title": "测试"})["thread"]["thread_id"]

            def send(command, message):
                return workbench.execute("local_sandbox_dispatch", {
                    "thread_id": thread, "command_key": command, "message": message,
                    "dispatch_context": {"pending_confirmations": [{"id": "forged"}]},
                })

            assert send("clarify", "这两只买100股")["kind"] == "CLARIFY"
            card = send("stage", "每只100股")
            second = send("stage-2", "买比亚迪")
            assert send("cash", "查现金")["summary"] == "现金查询"
            assert send("amend", "改第一只7.6")["summary"] == "委托草稿已改价"
            assert send("amend", "改第一只7.6")["pending_confirmations"][0]["limit_price"] == "7.60"
            with pytest.raises(LocalSandboxError, match="已修改"):
                workbench.execute("local_sandbox_submit_order", {
                    **card["order"], "thread_id": thread, "chat_command_key": "stage", "command_key": "old",
                })
            assert len(send("drop", "删第二笔")["pending_confirmations"]) == 1
            with pytest.raises(LocalSandboxError, match="已撤销"):
                workbench.execute("local_sandbox_submit_order", {
                    **second["order"], "thread_id": thread, "chat_command_key": "stage-2", "command_key": "old-2",
                })
        assert calls == ["这两只买100股", "每只100股", "买比亚迪", "查现金", "改第一只7.6", "删第二笔"]
        assert workbench._local_sandbox_store().status()["orders"] == []


def test_sandbox_knowledge_shares_account_preference_without_accepting_model_invented_mutations(tmp_path, monkeypatch):
    from aq_next import sandbox_chat_router

    with http_sandbox(tmp_path / "profile") as (workbench, _base, _csrf):
        workbench.execute("local_sandbox_enable", {"start_automatic": False})
        store = workbench._local_sandbox_store()
        other = "sandbox:other-account"
        workbench.strategy_store.save_account_preference(account_id=other, key="answer_style", value="detailed")
        desktop = workbench.execute("home_thread_create", {"scope": "sandbox", "title": "测试"})["thread"]["thread_id"]
        weixin = workbench._personal_weixin_thread(store)

        def desktop_chat(command, text):
            return workbench.execute("local_sandbox_dispatch", {
                "thread_id": desktop, "command_key": command, "message": text,
            })

        assert desktop_chat("remember", "记住我偏好简洁回答")["preference"]["value"] == "concise"
        _, reply = workbench._personal_weixin_chat(store, weixin, "查看我的长期偏好", "WX-read", pending_confirmations=[])
        assert reply["preferences"][0]["value"] == "concise"

        def typed_dispatch(**kwargs):
            callback = kwargs["thread_context"]["execute_knowledge"]
            message = kwargs["payload"]["message"]
            assert callback({"action": "remember", "key": "answer_style", "value": "balanced"}, message) is None
            return callback({"action": "forget", "key": "answer_style"}, message)

        monkeypatch.setattr(sandbox_chat_router, "dispatch_sandbox_chat", typed_dispatch)
        _, reply = workbench._personal_weixin_chat(
            store, weixin, "查现金，然后忘记我偏好简洁回答", "WX-forget", pending_confirmations=[],
        )
        assert reply["summary"] == "已清除沙盒长期答复偏好。"
        assert desktop_chat("verify", "查看我的长期偏好")["preferences"] == []
        assert workbench.strategy_store.list_account_preferences(account_id=other)[0]["value"] == "detailed"


@pytest.mark.parametrize(("candidates", "suffix"), [
    ([], ""),
    ([{"name": "松霖科技"}], ""),
    ([{"name": "松霖科技", "symbol": "603992.SH"}],
     "\n候选 松霖科技（603992.SH）\n请带上选定的证券代码重新发送指令。"),
])
def test_weixin_candidate_reply_only_requests_selection_for_valid_candidates(candidates, suffix):
    from aq_next.personal_weixin import PersonalWeixin

    service = object.__new__(PersonalWeixin)
    summary = "未能唯一识别证券。"
    reply = service._chat_reply({}, "message", {
        "kind": "CANDIDATE_CONFIRM", "summary": summary, "candidates": candidates,
    })
    assert reply == summary + suffix


def test_scheduled_research_from_desktop_and_weixin_pushes_once(tmp_path, monkeypatch, sandbox_market_clock):
    from datetime import timedelta
    from threading import Event
    from aq_next import sandbox_agent_runtime, sandbox_scheduled_tasks
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    clock = sandbox_market_clock
    clock[0] = clock[0].replace(hour=9, minute=49)
    monkeypatch.setattr(sandbox_scheduled_tasks, "_local_time", lambda now: now or clock[0])
    calls = []
    executed = Event()

    def research(message, *, read_only, **kwargs):
        assert read_only is True
        calls.append(message)
        executed.set()
        return {"status": "SUCCESS", "reply": "已核对测试榜单；风险为行情延迟。", "tool_trace": []}

    monkeypatch.setattr(sandbox_agent_runtime, "run_configured_sandbox_agent_turn", research)
    message = "做一个自动化任务，每天早盘九点五十分帮我找 3 支适合短线买入的股票，发到微信这里"
    with http_sandbox(tmp_path) as (wb, base, csrf):
        try:
            wb.execute("local_sandbox_enable", {})
            admin = {"X-AQN-CSRF": csrf}
            api = "/api/local-sandbox/scheduled-tasks"
            assert post(base, api)[0] == 403
            code, wizard = post(base, "/api/local-sandbox/chat/dispatch", {"message": message}, **admin)
            assert code == 200, wizard
            assert wizard["kind"] == "SCHEDULE_WIZARD"
            assert "冷静期" in wizard["summary"] and "单只最大金额" in wizard["summary"]
            assert "绑定个人微信" in wizard["summary"]
            code, created = post(base, "/api/local-sandbox/chat/dispatch", {"message": "1 档"}, **admin)
            assert code == 200, created
            assert "绑定个人微信" in created["summary"]
            task_id = created["task"]["task_id"]
            assert post(base, api, {"action": "pause", "task_id": task_id}, **admin)[1]["task"]["status"] == "PAUSED"
            prefix = "/api/personal-weixin/"
            enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
            connection = json.loads(Path(enabled["connection_file"]).read_text())
            bearer = {"Authorization": f"Bearer {connection['token']}"}

            def bridge(action, body=None):
                code, result = post(base, prefix + "bridge/" + action, body, **bearer)
                assert code == 200, result
                return result

            def send(mid, text):
                return bridge("message", {"account_id": "wechat-test", "sender_id": "owner",
                                          "message_id": mid, "text": text})

            send("bind", "绑定 " + enabled["pairing_code"])
            wx_wizard = send("schedule-wizard", "再" + message)
            assert "请选执行档位" in wx_wizard["text"] and "单只最大金额" in wx_wizard["text"]
            wx = send("schedule", "1 档")
            assert "TASK-" in wx["text"]
            assert send("schedule", "1 档") == wx
            rows = post(base, api, {"action": "list"}, **admin)[1]["tasks"]
            assert len(rows) == 2
            assert all((t["run_time"], t["schedule_kind"], t["read_only"], t["notify_weixin"])
                       == ("09:50", "trading_days", True, True) for t in rows)
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            assert not team.status()["autopilot"]["enabled"] and not calls
            clock[0] += timedelta(minutes=1)
            wb._sync_local_sandbox_autopilot(store, team)
            assert executed.wait(4)
            from time import monotonic, sleep
            deadline = monotonic() + 4
            while not (deliveries := bridge("poll")["deliveries"]) and monotonic() < deadline:
                sleep(0.03)
            assert len(deliveries) == 1 and deliveries[0]["id"].startswith("TASKRUN-")
            assert "已核对测试榜单" in deliveries[0]["text"]
            assert bridge("poll")["deliveries"] == deliveries
            assert bridge("ack", {"id": deliveries[0]["id"], "ok": True})["ok"]
            assert bridge("poll")["deliveries"] == []
            assert len(calls) == 1
            assert store.status()["orders"] == store.status()["fills"] == []
            assert not store.status()["broker_enabled"] and not store.status()["live_enabled"]
        finally:
            wb.close()


def test_weixin_pairing_orders_notifications_and_revoke(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import sandbox_chat_router

    profile = tmp_path / "profile"
    prefix = "/api/personal-weixin/"
    # Fixed quote input. Dispatch, thread persistence, confirmation, and fills are real.
    quote = {"last_price": "10.00", "source": "LOCAL_RETAINED_DAILY"}
    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: quote)
    with http_sandbox(profile) as (workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        assert post(base, prefix + "status")[0] == 403
        assert post(base, prefix + "status", **admin)[1]["enabled"] is False
        assert not (profile / "personal-weixin").exists()
        assert not (profile / "local-sandbox-paper").exists()
        rc, enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)
        assert rc == 200, enabled
        connection = json.loads(Path(enabled["connection_file"]).read_text())
        assert connection["baseUrl"] == base.rstrip("/")
        bearer = {"Authorization": f"Bearer {connection['token']}"}

        def bridge(action, payload=None, **overrides):
            return post(base, prefix + "bridge/" + action, payload, **{**bearer, **overrides})

        def message(command, text, sender="personal", **headers):
            return bridge("message", {
                "account_id": "wechat-account", "sender_id": sender, "message_id": command, "text": text,
            }, **headers)

        binding = "绑定 " + enabled["pairing_code"]
        assert bridge("poll", Authorization="Bearer invalid")[0] == 401
        assert bridge("poll", **{"X-AQN-CSRF": csrf, "Authorization": ""})[0] == 401
        assert bridge("poll", Origin=base.rstrip("/")) == (403, {"error": "ORIGIN_REJECTED"})
        assert bridge("poll") == (200, {"deliveries": []})
        assert message("pair", "绑定 00000000")[0] == 403
        rc, paired = message("pair", binding)
        assert rc == 200 and "看看我的自选和持仓" in paired["text"]
        assert "/qv" not in paired["text"]
        assert message("pair", "/qv " + binding) == (rc, paired)
        assert message("pair", binding + "!", sender="different")[0] == 403
        assert message("pair", binding + "!")[0] == 409
        assert post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]["bound"]
        assert not (profile / "local-sandbox-paper").exists()

        workbench.execute("local_sandbox_enable", {})
        rc, add = message("watchlist", "把 松霖科技 添加到自选")
        assert rc == 200 and "603992.SH" in add["text"]
        rc, auto = message("auto", "开启全自动交易")
        assert rc == 200 and "启动全自动模拟" in auto["text"]
        assert "回复：确认 " not in auto["text"]
        rc, missing_quantity = message("get-quantity", "买入 紫金矿业 限价10元")
        assert rc == 200 and "买入 601899.SH [股数] 股，限价 10 元" in missing_quantity["text"]
        quote.clear()
        rc, missing_price = message("get-price", "买入 紫金矿业 100股")
        assert rc == 200 and "买入 601899.SH 100 股，限价 [每股限价] 元" in missing_price["text"]
        assert "回复：确认 " not in missing_price["text"]
        quote.update(last_price="10.00", source="LOCAL_RETAINED_DAILY")
        order_text = "买入 紫金矿业 100股 限价10元"
        rc, receipt = message("draft", order_text)
        assert rc == 200, receipt
        assert "回复：确认 " not in receipt["text"]
        assert "/qv" not in receipt["text"]
        assert "沙盒委托" in receipt["text"] and "行情" in receipt["text"] and "已成交" not in receipt["text"]
        assert message("draft", "/qv " + order_text)[1] == receipt
        sandbox = workbench._local_sandbox_store()
        assert sandbox.status()["fills"] == []
        assert len(sandbox.status()["orders"]) == 1
        rc, malformed = message("malformed-confirm", "确认 WX-123")
        assert rc == 200 and "回复：确认 " not in malformed["text"]
        rc, unknown = message("wrong", "/qv 确认 WX-0000000000000000")
        assert rc == 200 and "未找到确认码" in unknown["text"]
        assert len(sandbox.status()["orders"]) == 1
        assert bridge("poll")[1] == {"deliveries": []}
        match_confirmed_buy(sandbox, sandbox_market_clock, "601899.SH")
        assert len(sandbox.status()["fills"]) == 1
        import time
        expired_code = "654321"
        state = workbench.personal_weixin._read()
        state["orders"][expired_code] = {
            "command": "expired-order-cmd", "payload": {"symbol": "601899.SH", "side": "BUY", "quantity": 100, "limit_price": "10.00"},
            "expires_at": time.time() - 1,
        }
        workbench.personal_weixin._save(state)
        rc, expired = message("expired-unexecuted", "确认 " + expired_code)
        assert rc == 200 and "已过期" in expired["text"] and "尚未执行" in expired["text"]
        assert len(workbench._local_sandbox_store().status()["fills"]) == 1
        composite_code = "WX-ABCDEF1234567890"
        state = workbench.personal_weixin._read()
        state["orders"][composite_code] = {
            "command": "original-composite-command", "payload": {}, "expires_at": time.time() - 1,
            "receipt": "已提交委托回执", "resume": {"message": "剩余买入指令"},
        }
        workbench.personal_weixin._save(state)
        rc, composite = message("expired-composite", "确认 " + composite_code)
        assert rc == 200 and composite["text"] == "已提交委托回执"
        assert workbench.personal_weixin._read()["orders"][composite_code]["resume"] == {"message": "剩余买入指令"}
        assert len(workbench._local_sandbox_store().status()["fills"]) == 1
        rc, rule_card = message("rule-draft", "今天 002023.SZ 跌破 8 元时提醒我一次")
        assert rc == 200 and "规则草稿" in rule_card["text"]
        rule_confirmation = re.search(r"确认创建规则 [A-F0-9]{8}", rule_card["text"])
        assert rule_confirmation, rule_card
        rc, rule_receipt = message("rule-confirm", rule_confirmation.group())
        assert rc == 200 and "已登记并启用" in rule_receipt["text"]
        rc, status = message("status", "看看我的持仓和自选")
        assert rc == 200
        holding = sandbox.status()["positions"][0]
        assert all(value in status["text"] for value in (
            "松霖科技（603992.SH）", "紫金矿业（601899.SH）", "总持 100 股", "今日可卖 0 股", "T+1 锁定 100 股",
            f"成本 ¥{holding['avg_cost']}", f"现价 ¥{holding['last_price']}", f"浮动盈亏 ¥{holding['unrealized_pnl']}",
            "可用资金", "【运行与盘口】",
        ))

        rc, result = bridge("poll")
        assert rc == 200
        delivery, = result["deliveries"]
        assert delivery["sender_id"] == "personal"
        assert delivery["account_id"] == "wechat-account"
        assert all(term in delivery["text"] for term in ("紫金矿业", "601899.SH", "模拟成交费用", "通知时可用资金"))
        assert bridge("ack", {"id": delivery["id"], "ok": False, "error": "untrusted remote body"})[0] == 200
        failed = post(base, prefix + "status", **admin)[1]["last_delivery"]
        assert (failed["ok"], failed["error"], failed["retry_at"] - failed["at"]) == (
            False, "WEIXIN_DELIVERY_FAILED", 900,
        )
        assert bridge("poll")[1] == {"deliveries": []}
        assert message("draft", "/qv 买入 紫金矿业 100股 限价10元")[1] == receipt
        assert bridge("poll")[1] == {"deliveries": []}
        assert message("new-status", "/qv 查持仓")[0] == 200
        assert bridge("poll")[1] == result
        assert bridge("ack", {"id": delivery["id"], "ok": True})[0] == 200
        assert bridge("poll")[1] == {"deliveries": []}
        assert post(base, prefix + "status", **admin)[1]["last_delivery"]["ok"] is True

        from aq_next.sandbox_multi_agent import SandboxMultiAgentStore, run_eod_review
        sandbox = workbench._local_sandbox_store()
        team = SandboxMultiAgentStore(profile, sandbox.account_id)
        review = run_eod_review(
            sandbox_store=sandbox, team_store=team, force=True,
            now_dt=datetime(2026, 11, 20, 7, 10, tzinfo=timezone.utc),
        )["review"]
        team.update_config({"autopilot": {"execution_mode": "FULL_AUTO"}})
        team.evaluate_circuit("2026-11-20", "10000")
        assert team.evaluate_circuit("2026-11-20", "5000")["tripped"]
        result = bridge("poll")[1]
        assert {row["text"] for row in result["deliveries"]} == {
            review["summary"], team.status()["autopilot"]["circuit_reason"],
        }
        post(base, prefix + "enable", {"notifications_enabled": False}, **admin)
        assert bridge("poll")[1] == {"deliveries": []}
        post(base, prefix + "enable", {"notifications_enabled": True}, **admin)
        assert bridge("poll")[1] == {"deliveries": []}

        pending = sandbox.submit_order({
            "symbol": "601899.SH", "side": "BUY", "quantity": 100, "limit_price": "9",
            "execution_mode": "PENDING_LIMIT",
        })
        order_id = pending["order"]["order_id"]
        rc, cancel = message("cancel", f"撤单 {order_id}")
        assert rc == 200 and order_id in cancel["text"]
        cancel_code = re.search(r"回复：确认 ([0-9]{6})$", cancel["text"])[1]
        assert next(row["state"] for row in sandbox.status()["orders"] if row["order_id"] == order_id) == "PENDING"
        rc, receipt = message("confirm-cancel", "确认 " + cancel_code)
        assert rc == 200 and order_id in receipt["text"] and "已撤单" in receipt["text"]
        assert message("repeat-cancel", "撤单确认 " + cancel_code)[1] == receipt
        assert next(row["state"] for row in sandbox.status()["orders"] if row["order_id"] == order_id) == "CANCELLED"

        from aq_next.local_sandbox_paper import LocalSandboxStore
        monkeypatch.setattr(workbench, "_local_sandbox_store", lambda: LocalSandboxStore(profile, "sandbox-new"))
        assert bridge("poll")[0] == 409
        assert post(base, prefix + "status", **admin)[1]["account_changed"] is True
        assert post(base, prefix + "disable", **admin)[1]["enabled"] is False
        assert bridge("poll")[0] == 401


@pytest.mark.parametrize("text", ["确认清空自选", "确认安排恢复 12345678", "确认动态规则 ABCDEF12",
                                  "确认创建规则 AABBCCDD", "确认 WX-123"])
def test_weixin_dispatches_non_code_confirmation(text):
    from aq_next.personal_weixin import PersonalWeixin

    service = object.__new__(PersonalWeixin)
    def chat(thread, message, command, *, pending_confirmations):
        assert message == text and pending_confirmations == []
        return thread, {"kind": "STATUS", "summary": "已送达会话路由"}
    reply, _, _ = service._execute({"orders": {}, "thread": "t"}, text, "msg", chat, None, None)
    assert reply == "已送达会话路由"


def test_weixin_pending_proposals_push_decide_and_replay(tmp_path, sandbox_market_clock):
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    profile = tmp_path / "proposals"
    prefix = "/api/personal-weixin/"
    with http_sandbox(profile) as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {"start_automatic": False})
        enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **{"X-AQN-CSRF": csrf})[1]
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]
        def bridge(action, payload):
            status, reply = post(base, prefix + "bridge/" + action, payload, Authorization="Bearer " + token)
            assert status == 200, reply
            return reply
        def send(key, text):
            return bridge("message", {"message_id": key, "account_id": "account", "sender_id": "sender", "text": text})["text"]

        send("pair", "绑定 " + enabled["pairing_code"])
        store = workbench._local_sandbox_store()
        team = SandboxMultiAgentStore(profile, store.account_id)
        for key, symbol in [("approve", "601899.SH"), ("dismiss", "603992.SH")]:
            team.record_run({"symbol": symbol, "run_id": key}, proposal={
                "proposal_id": key, "symbol": symbol, "quantity": 100, "limit_price": "10.00",
                "status": "PENDING", "side": "BUY", "action": "BUY",
            })
        deliveries = bridge("poll", {})["deliveries"]
        codes = {row["id"]: re.search(r"回复：批准 ([0-9]{6}) 或 忽略 \1", row["text"])[1] for row in deliveries}
        assert codes.keys() == {"approve", "dismiss"} and len(set(codes.values())) == 2
        assert not store.status()["orders"]
        assert "请核对" in send("wrong-verb", "确认 " + codes["approve"])
        assert "已忽略提案" in send("ignore", "忽略 " + codes["dismiss"])
        receipt = send("approve", "批准 " + codes["approve"])
        assert "已批准提案" in receipt and "SBX-O-" in receipt
        assert receipt == send("replay", "批准 " + codes["approve"])
        assert len(store.status()["orders"]) == 1
        assert not team.status()["pending_proposals"]


def test_weixin_partial_watchlist_order_rejects_one_then_retries_only_that_ticket(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import sandbox_chat_router
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY",
    })
    profile = tmp_path / "profile"
    prefix = "/api/personal-weixin/"
    with http_sandbox(profile) as (workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
        connection = json.loads(Path(enabled["connection_file"]).read_text())
        bearer = {"Authorization": f"Bearer {connection['token']}"}

        def message(command, text):
            return post(base, prefix + "bridge/message", {
                "account_id": "wechat-account", "sender_id": "isolated-test",
                "message_id": command, "text": text,
            }, **bearer)

        assert message("pair", "绑定 " + enabled["pairing_code"])[0] == 200
        workbench.execute("local_sandbox_enable", {"initial_cash": "2000.00", "start_automatic": False})
        team = SandboxMultiAgentStore(profile, "sandbox-default")
        team.add_watchlist_items([
            {"symbol": "601899.SH", "name": "紫金矿业"},
            {"symbol": "603992.SH", "name": "松霖科技"},
        ])
        assert message("list", "看看我的自选")[0] == 200
        rc, batch = message("batch", "这两只分别买入100股，限价10元")
        assert rc == 200 and "601899.SH" in batch["text"], batch
        assert "SANDBOX_INSUFFICIENT_CASH" in batch["text"]
        assert "603992.SH" in batch["text"] and "被拒绝" in batch["text"]
        assert "重试失败项" in batch["text"]
        match_confirmed_buy(workbench._local_sandbox_store(), sandbox_market_clock, "601899.SH")
        thread = workbench.personal_weixin._read()["thread"]
        history = workbench.strategy_store.open_home_thread(
            account_id="sandbox:sandbox-default", thread_id=thread, limit=30,
        )
        failure_receipt = next(
            row["evidence"]["sandbox_chat_result"] for row in reversed(history["items"])
            if row["evidence"].get("sandbox_chat_result", {}).get("status") == "REJECTED"
        )
        assert failure_receipt["code"] == "SANDBOX_INSUFFICIENT_CASH"
        assert failure_receipt["per_symbol_results"][1]["reason"] == "SANDBOX_INSUFFICIENT_CASH"
        assert failure_receipt["retry_symbols"] == ["603992.SH"]
        before_retry = workbench._local_sandbox_store().status()
        assert len(before_retry["fills"]) == 1
        assert [row["symbol"] for row in before_retry["orders"]] == ["601899.SH"]

        workbench.execute("local_sandbox_adjust_cash", {
            "action": "deposit", "amount": "2000.00", "command_key": "isolated-retry-funds",
        })
        rc, retry_receipt = message("retry-failed", "重试失败项")
        assert rc == 200 and "603992.SH" in retry_receipt["text"] and "行情" in retry_receipt["text"], retry_receipt
        sandbox = workbench._local_sandbox_store()
        match_confirmed_buy(sandbox, sandbox_market_clock, "603992.SH")
        final = sandbox.status()
        assert {row["symbol"] for row in final["fills"]} == {"601899.SH", "603992.SH"}
        assert len(final["orders"]) == 2


def test_weixin_reserves_closed_orders_waits_for_session_quote_and_reports_ledger_recovery(
    tmp_path, monkeypatch, sandbox_market_clock,
):
    from aq_next import sandbox_chat_router

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "9.00", "source": "LOCAL_RETAINED_DAILY",
    })
    sandbox_market_clock[0] += timedelta(days=2)
    with http_sandbox(tmp_path / "profile") as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {"start_automatic": False})
        prefix = "/api/personal-weixin/"
        enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})[1]
        connection = json.loads(Path(enabled["connection_file"]).read_text())

        def send(key, text):
            status, reply = post(base, prefix + "bridge/message", {
                "account_id": "wechat-account", "sender_id": "personal", "message_id": key, "text": text,
            }, Authorization=f"Bearer {connection['token']}")
            assert status == 200, reply
            return reply["text"]

        send("pair", "绑定 " + enabled["pairing_code"])
        reservation = send("closed-draft", "买入 紫金矿业 100 股 限价10元")
        assert "休市预约已受理" in reservation and "目标交易日 2026-12-07" in reservation
        assert "已成交" not in reservation
        assert reservation == send("closed-draft", "买入 紫金矿业 100 股 限价10元")
        store = workbench._local_sandbox_store()
        assert len(store.status()["orders"]) == 1 and store.status()["fills"] == []
        before = store.path.read_bytes()
        overview = send("account", "账户详情")
        snapshot = store.status()
        assert all(part in overview for part in (
            snapshot["orders"][0]["order_id"], "紫金矿业（601899.SH）", "买入 100 股", "限价 ¥10.00",
            "休市预约已受理", "目标交易日 2026-12-07", f"挂单冻结 ¥{snapshot['reserved_cash']}",
        ))
        assert store.path.read_bytes() == before

        sandbox_market_clock[0] += timedelta(days=1)
        waiting = send("open-draft", "买入 松霖科技 100 股 限价10元")
        assert "合格盘中行情" in waiting and "目标交易日 2026-12-07" in waiting
        assert "已成交" not in waiting and store.status()["fills"] == []

        corrupt = b'{"orders":['
        store.path.write_bytes(corrupt)
        for message_id in ("recover-confirm", "recover-confirm"):
            recovery = send(message_id, "买入 海特高新 100 股 限价10元")
            assert "SANDBOX_LEDGER_RECOVERY_REQUIRED" in recovery and "账本" in recovery
            assert "已成交" not in recovery and store.path.read_bytes() == corrupt


def test_weixin_order_cache_retains_only_bounded_receipts_and_recent_expiries():
    import time
    from aq_next.personal_weixin import (
        MAX_PENDING_ORDERS, MAX_RETAINED_EXPIRED_ORDERS, MAX_RETAINED_RECEIPTS,
        PersonalWeixin, _prune_order_cache,
    )

    now = time.time()
    orders = {
        f"expired-{index}": {"expires_at": now - index - 1, "payload": {}}
        for index in range(MAX_RETAINED_EXPIRED_ORDERS + 5)
    }
    orders.update({
        f"receipt-{index}": {"expires_at": now - index - 1, "receipt": "receipt"}
        for index in range(MAX_RETAINED_RECEIPTS + 5)
    })
    _prune_order_cache(orders, now)
    assert sum("receipt" in item for item in orders.values()) == MAX_RETAINED_RECEIPTS
    assert sum("receipt" not in item for item in orders.values()) == MAX_RETAINED_EXPIRED_ORDERS

    active = {
        f"active-{index}": {"expires_at": now + 600, "payload": {}}
        for index in range(MAX_PENDING_ORDERS)
    }
    reply = object.__new__(PersonalWeixin)._chat_reply({"orders": active}, "next-command", {
        "kind": "ACTION_CONFIRM", "action": "order", "summary": "委托草稿",
        "order": {"symbol": "601899.SH", "side": "BUY", "quantity": 100, "limit_price": "10"},
    })
    assert "未新增委托" in reply
    assert len(active) == MAX_PENDING_ORDERS


def test_weixin_confirms_each_watchlist_order_once(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import ashare_symbol_resolver, sandbox_multi_agent

    # The bound-account scenario uses directory fixtures. A denied research request does not need market I/O.
    monkeypatch.setattr(ashare_symbol_resolver, "_fetch_directory", lambda _: [])
    market_reads = []
    def market_context(symbol, **_kwargs):
        market_reads.append(symbol)
        return {"symbol": symbol, "source": "NO_LIVE_QUOTE"}
    monkeypatch.setattr(sandbox_multi_agent, "fetch_market_context", market_context)
    monkeypatch.setattr("aq_next.sandbox_execution_quote._fetch_public_book", lambda *_: "")
    from aq_next import sandbox_chat_router
    from aq_next.providers.settings import LLMSettingsStore

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY",
    })
    prefix = "/api/personal-weixin/"
    profile = tmp_path / "profile"
    with http_sandbox(profile) as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {})
        settings = LLMSettingsStore(profile, profile_lease=workbench._profile_lease)
        settings.save({
            "enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
            "base_url": "https://models.example/v1", "quick_model": "fixture", "deep_model": "fixture",
            "api_key": "fixture",
        })
        status, enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})
        assert status == 200, enabled
        connection = json.loads(Path(enabled["connection_file"]).read_text())

        def send(message_id, text):
            status, reply = post(base, prefix + "bridge/message", {
                "account_id": "wechat-account", "sender_id": "personal",
                "message_id": message_id, "text": text,
            }, Authorization=f"Bearer {connection['token']}")
            assert status == 200, reply
            return reply["text"]

        assert "已绑定" in send("pair", "绑定 " + enabled["pairing_code"])
        denied_message = "请分析紫金矿业"
        denied = send("denied", denied_message)
        assert market_reads == []
        assert "云端模型授权" in denied and "保存后重新发送" in denied
        assert "601899.SH" in send("watchlist-a", "把紫金矿业加入自选")
        assert "603992.SH" in send("watchlist-b", "把松霖科技加入自选")
        watchlist = send("watchlist", "看看我的自选")
        assert all(symbol in watchlist for symbol in ("601899.SH", "603992.SH"))
        batch_reply = send("draft", "这两只分别买入100股，限价10元")
        assert "回复：确认 " not in batch_reply and "601899.SH" in batch_reply and "603992.SH" in batch_reply
        sandbox = workbench._local_sandbox_store()
        assert [(row["symbol"], row["quantity"], row["state"]) for row in sandbox.status()["orders"]] == [
            ("601899.SH", 100, "PENDING"), ("603992.SH", 100, "PENDING"),
        ]
        assert send("draft", "这两只分别买入100股，限价10元") == batch_reply
        assert sandbox.status()["fills"] == []
        single_reply = send("unrelated-order", "购买海特高新一百股")
        assert "回复：确认 " not in single_reply and "002023.SZ" in single_reply
        assert len(sandbox.status()["orders"]) == 3
        threads = workbench.execute("home_thread_list", {"scope": "sandbox"})
        assert threads["wechat_thread_id"]
        thread = workbench.execute("home_thread_open", {"scope": "sandbox", "thread_id": threads["wechat_thread_id"]})
        assert thread["thread"]["source"] == "personal_weixin"
        transcript = [(row["sender_type"], row["content"]) for row in thread["items"]]
        assert transcript[:2] == [("USER", denied_message), ("AGENT", denied)]
        assert all(enabled["pairing_code"] not in text and connection["token"] not in text for _, text in transcript)


def test_desktop_then_weixin_confirmation_replays_one_fill(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import sandbox_chat_router
    from aq_next.providers.settings import LLMSettingsStore

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY",
    })
    profile = tmp_path / "cross-channel"
    prefix = "/api/personal-weixin/"
    with http_sandbox(profile) as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {})
        settings = LLMSettingsStore(profile, profile_lease=workbench._profile_lease)
        settings.save({
            "enabled": True, "provider_type": "openai-compatible", "deployment": "USER_CONFIGURED_REMOTE",
            "base_url": "https://models.example/v1", "quick_model": "fixture", "deep_model": "fixture",
            "api_key": "fixture",
        })
        enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})[1]
        connection = json.loads(Path(enabled["connection_file"]).read_text())

        def send(message_id, text):
            status, reply = post(base, prefix + "bridge/message", {
                "account_id": "wechat-account", "sender_id": "personal", "message_id": message_id, "text": text,
            }, Authorization=f"Bearer {connection['token']}")
            assert status == 200, reply
            return reply["text"]

        send("pair", "绑定 " + enabled["pairing_code"])
        reply = send("draft", "买入 紫金矿业 100股 限价10元")
        assert "回复：确认 " not in reply and "沙盒委托" in reply
        sandbox = workbench._local_sandbox_store()
        orders = sandbox.status()["orders"]
        assert len(orders) == 1
        match_confirmed_buy(sandbox, sandbox_market_clock, "601899.SH")
        assert send("draft", "买入 紫金矿业 100股 限价10元") == reply
        card_cmd = next(k for k in workbench.personal_weixin._read()["messages"] if k != next(iter(workbench.personal_weixin._read()["messages"])))
        thread_id = workbench.personal_weixin._read()["thread"]
        items = workbench.strategy_store.open_home_thread(account_id="sandbox:sandbox-default", thread_id=thread_id, limit=20)["items"]
        stored_order = next(row["evidence"]["sandbox_chat_result"]["order"] for row in items
                            if row["evidence"].get("sandbox_chat_result", {}).get("order"))
        desktop_replay = workbench._personal_weixin_submit(
            sandbox, thread_id, card_cmd, "DESKTOP-CONFIRM", stored_order,
        )
        assert desktop_replay["order"]["order_id"] == orders[0]["order_id"]
        assert len(sandbox.status()["orders"]) == len(sandbox.status()["fills"]) == 1


def test_weixin_staged_action_waits_for_sell_fill_and_uses_net_proceeds(monkeypatch):
    from aq_next.personal_weixin import PersonalWeixin

    now = __import__("time").time()
    code = "WX-0123456789ABCDEF"
    state = {"orders": {code: {
        "command": "WX-CARD", "payload": {}, "expires_at": now + 600,
        "resume": {"message": "用全部实际到账买入海特高新"},
    }}, "thread": "thread"}
    service = object.__new__(PersonalWeixin)
    monkeypatch.setattr(PersonalWeixin, "_save", lambda *_args: None)
    calls = {"submit": 0, "chat": []}

    def submit(*_args):
        calls["submit"] += 1
        if calls["submit"] == 1:
            return {"status": "PENDING", "summary": "PENDING", "order": {"side": "SELL", "order_id": "O-1"}}
        if calls["submit"] == 2:
            return {
                "status": "PENDING", "summary": "PENDING",
                "order": {"side": "SELL", "order_id": "O-1", "filled_quantity": 100, "remaining_quantity": 100},
            }
        return {
            "status": "FILLED", "summary": "FILLED", "order": {"side": "SELL", "order_id": "O-1"},
            "fills": [
                {"fill_id": "F-1", "notional": "1001.00", "fees": {"commission": "1.00", "total": "1.00"}},
                {"fill_id": "F-2", "notional": "1000.50", "fees": {"commission": "0.50", "total": "0.50"}},
            ],
        }

    def chat(thread, message, command, *, resume=None, pending_confirmations):
        assert len(pending_confirmations) == 1
        assert pending_confirmations[0]["id"] == code
        assert pending_confirmations[0]["status"] == "filled"
        calls["chat"].append((message, resume))
        return thread, {"kind": "STATUS", "summary": "续做预览已生成"}

    first, _, _ = service._execute(state, "确认 " + code, "WX-M1", chat, submit, lambda *_a, **_k: None)
    assert "尚未全部成交" in first and not calls["chat"] and state["orders"][code].get("resume")
    state["orders"][code]["expires_at"] = now - 1
    second, _, _ = service._execute(state, "确认 " + code, "WX-M2", chat, submit, lambda *_a, **_k: None)
    assert "已成交 100 股，余 100 股" in second and not calls["chat"]
    third, _, _ = service._execute(state, "确认 " + code, "WX-M3", chat, submit, lambda *_a, **_k: None)
    assert "已成交" in third and "续做预览已生成" in third
    assert calls["chat"][0][1]["actual_net_proceeds"] == "2000.00"


def test_weixin_actual_net_proceeds_buy_is_preflighted_as_a_new_confirmation(monkeypatch):
    from aq_next.workbench import Workbench

    workbench = object.__new__(Workbench)
    card = {"kind": "ACTION_CONFIRM", "action": "order", "summary": "确认买入",
            "order": {"symbol": "002023.SZ", "side": "BUY", "quantity": None,
                      "limit_price": "10.00", "reference_price": "10.00"}}
    monkeypatch.setattr(workbench, "_execute_local_sandbox", lambda *_args, **_kwargs: card)

    class FakeStore:
        def status(self):
            return {"enabled": True}

        def preview_order(self, order):
            assert order["quantity"] == 200
            return {"expected_state": "FILLED"}

    _, result = workbench._personal_weixin_chat(
        FakeStore(), "thread", "用全部实际到账买入海特高新", "WX-NEXT",
        resume={"actual_net_proceeds": "3000.00"},
    )
    assert result["kind"] == "ACTION_CONFIRM"
    assert result["order"]["quantity"] == 200
    assert "仍需单独确认" in result["summary"]


def test_weixin_and_desktop_use_one_order_idempotency_key(monkeypatch):
    from aq_next.home_conversation import internal_command_key
    from aq_next.workbench import Workbench

    workbench = object.__new__(Workbench)
    captured = {}
    monkeypatch.setattr(workbench, "_execute_local_sandbox", lambda action, body, **_kw: captured.update(action=action, body=body) or {})
    workbench._personal_weixin_submit(object(), "thread", "WX-card-command", "WX-message-command", {
        "symbol": "002023.SZ", "side": "BUY", "quantity": 100, "limit_price": "10.00",
    })
    assert captured["body"]["command_key"] == "SANDBOX-ORDER-" + internal_command_key("WX-card-command")


def test_weixin_restart_rotates_connection_and_preserves_binding(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import sandbox_chat_router

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "10.00", "source": "LOCAL_RETAINED_DAILY",
    })
    profile = tmp_path / "restart"
    prefix = "/api/personal-weixin/"
    with http_sandbox(profile) as (workbench, base, csrf):
        admin = {"X-AQN-CSRF": csrf}
        enabled = post(base, prefix + "enable", {"notifications_enabled": True}, **admin)[1]
        connection_file = Path(enabled["connection_file"])
        before = json.loads(connection_file.read_text())
        auth = {"Authorization": f"Bearer {before['token']}"}
        def message(identifier, text, **headers):
            return post(base, prefix + "bridge/message", {
                "account_id": "account", "sender_id": "sender", "message_id": identifier, "text": text,
            }, **headers)

        assert message("bind", "绑定 " + enabled["pairing_code"], **auth)[0] == 200
        workbench.execute("local_sandbox_enable", {})
        save = workbench.personal_weixin._save
        prior_keys = set(workbench.personal_weixin._read()["messages"])

        def interrupted_commit(state):
            if any("reply" in item for key, item in state["messages"].items() if key not in prior_keys):
                raise OSError("simulated interruption after ledger commit")
            return save(state)

        monkeypatch.setattr(workbench.personal_weixin, "_save", interrupted_commit)
        assert message("in-flight", "买入 紫金矿业 100股 限价10元", **auth)[0] == 503
        sandbox = workbench._local_sandbox_store()
        assert len(sandbox.status()["orders"]) == 1 and not sandbox.status()["fills"]
        match_confirmed_buy(sandbox, sandbox_market_clock, "601899.SH")

    with http_sandbox(profile) as (workbench, base, csrf):
        # This must already be usable before the first page opens.
        current = json.loads(connection_file.read_text())
        assert current["baseUrl"] == base.rstrip("/")
        assert current["token"] != before["token"]
        assert post(base, prefix + "bridge/poll", **auth)[0] == 401
        assert post(base, prefix + "status", **{"X-AQN-CSRF": csrf})[1]["bound"]
        auth = {"Authorization": f"Bearer {current['token']}"}
        status, interrupted = message("in-flight", "买入 紫金矿业 100股 限价10元", **auth)
        assert status == 200
        assert "结果待核对" in interrupted["text"] and "个人微信会话" in interrupted["text"]
        assert "核对前请勿重发" in interrupted["text"]
        assert len(workbench._local_sandbox_store().status()["fills"]) == 1
        delivery, = post(base, prefix + "bridge/poll", **auth)[1]["deliveries"]
        assert post(base, prefix + "bridge/ack", {"id": delivery["id"], "ok": True}, **auth)[0] == 200

    with http_sandbox(profile) as (_, base, _csrf):
        current = json.loads(connection_file.read_text())
        auth = {"Authorization": f"Bearer {current['token']}"}
        assert post(base, prefix + "bridge/poll", **auth)[1] == {"deliveries": []}


def test_weixin_target_holding_add_and_omitted_unit_direct_orders(tmp_path, monkeypatch, sandbox_market_clock):
    from aq_next import sandbox_chat_router

    monkeypatch.setattr(sandbox_chat_router, "fetch_market_context", lambda *_args, **_kwargs: {
        "last_price": "7.75", "source": "LOCAL_RETAINED_DAILY",
    })
    prefix = "/api/personal-weixin/"
    with http_sandbox(tmp_path / "target-add") as (workbench, base, csrf):
        workbench.execute("local_sandbox_enable", {"start_automatic": False})
        sandbox = workbench._local_sandbox_store()
        # Seed existing 100-share holding in 002023.SZ.
        sandbox.submit_order({
            "command_key": "seed-100", "symbol": "002023.SZ", "side": "BUY",
            "quantity": 100, "limit_price": "10.00", "reference_price": "7.75",
            "execution_mode": "IMMEDIATE_OR_PENDING",
        })
        match_confirmed_buy(sandbox, sandbox_market_clock, "002023.SZ")
        assert sandbox.status()["positions"][0]["quantity"] == 100

        enabled = post(base, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})[1]
        connection = json.loads(Path(enabled["connection_file"]).read_text())
        bearer = {"Authorization": f"Bearer {connection['token']}"}

        def send(msg_id, text):
            rc, reply = post(base, prefix + "bridge/message", {
                "account_id": "wx", "sender_id": "me", "message_id": msg_id, "text": text,
            }, **bearer)
            assert rc == 200, reply
            return reply["text"]

        assert "已绑定" in send("bind", "绑定 " + enabled["pairing_code"])
        # 1. Target holding "追加到200股" -> delta = 200 - 100 = 100 shares, executed directly without 6-digit code.
        r1 = send("target-200", "将002023.SZ持仓追加到200股")
        assert "回复：确认 " not in r1
        assert "当前持仓 100 股，目标 200 股，拟追加买入 100 股" in r1
        assert "沙盒委托" in r1 and "买入 100 股" in r1
        orders = sandbox.status()["orders"]
        assert len(orders) == 2 and orders[-1]["quantity"] == 100
        assert orders[-1]["order_id"] in r1 and "限价 ¥7.75" in r1 and "目标交易日" in r1
        assert send("target-200", "将002023.SZ持仓追加到200股") == r1

        # 2. Incremental add omitting "股" -> "将海特高新持股再追加300" -> buys 300 shares directly.
        r2 = send("inc-300", "将海特高新持股再追加300")
        assert "回复：确认 " not in r2
        assert "沙盒委托" in r2 and "002023.SZ" in r2 and "买入 300 股" in r2
        orders = sandbox.status()["orders"]
        assert len(orders) == 3 and orders[-1]["quantity"] == 300

        # 3. Novel Chinese phrasing via LLM dispatcher with grounded symbol + grounded "两手=200".
        from aq_next import sandbox_session_dispatcher
        monkeypatch.setattr(
            sandbox_session_dispatcher, "predict_dispatch",
            lambda msg, ctx, **_kw: sandbox_session_dispatcher.DispatchOutcome(
                status="OK",
                plan={
                    "speech_act": "ACTION",
                    "constraints": {"no_order": False, "no_research": False, "only_advice": False, "allocation_mode": None},
                    "steps": [{"id": "s1", "op": "stage_order", "depends_on": [],
                               "params": {"symbols": ["002023.SZ"], "side": "buy", "quantity": 200},
                               "on_error": "stop"}],
                    "clarify_question": None,
                },
            ),
        )
        r3 = send("novel-synonym", "把海特高新多拿两手")
        assert "回复：确认 " not in r3 and "沙盒委托" in r3 and "买入 200 股" in r3
        orders = sandbox.status()["orders"]
        assert len(orders) == 4 and orders[-1]["quantity"] == 200


def test_weixin_bootstrap_and_local_address_gate(tmp_path, monkeypatch):
    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.web import handler_for_bootstrap

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "user-data"))
    profile = tmp_path / "bootstrap"
    prefix = "/api/personal-weixin/"
    with ProfileLease.acquire(profile) as lease:
        app = create_bootstrap_application(profile, lease)
        try:
            handler = handler_for_bootstrap(app)
            backend = start_backend(handler=handler)
            try:
                csrf = handler.csrf_token.fget(None)
                admin = {"X-AQN-CSRF": csrf}
                assert post(backend.url, prefix + "status", **admin)[0] == 200
                assert post(backend.url, prefix + "status", **admin, Origin="http://other.local")[0] == 403
                with urlopen(backend.url.rstrip("/") + prefix + "connector.zip", timeout=10) as response:
                    assert response.headers.get_content_type() == "application/zip"
                    with ZipFile(BytesIO(response.read())) as archive:
                        assert set(archive.namelist()) == {
                            "package.json", "openclaw.plugin.json", "index.js", "README.txt",
                        }
                monkeypatch.setattr(type(app), "restore_marker_status", lambda self: "PENDING")
                assert post(backend.url, prefix + "enable", {"notifications_enabled": True}, **admin)[0] == 409
            finally:
                backend.close()

            class RemotePeer(handler):
                def setup(self):
                    super().setup()
                    self.client_address = ("192.0.2.1", self.client_address[1])

            backend = start_backend(handler=RemotePeer)
            try:
                assert post(backend.url, prefix + "bridge/poll") == (
                    403, {"error": "PERSONAL_WEIXIN_LOOPBACK_REQUIRED"},
                )
            finally:
                backend.close()
        finally:
            app.close()
