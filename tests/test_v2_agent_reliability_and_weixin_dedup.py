"""End-to-end regressions for Agent tool reliability, mature-Agent upgrades,
contextual short commands, Weixin single-bubble deduplication, and Tier 2/3/4 wiring.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from decimal import Decimal
import json
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from aq_next import sandbox_agent_runtime as agent
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
from aq_next.sandbox_scheduled_tasks import (
    execute_task_tier,
    manage_scheduled_tasks,
    parse_bare_task_control,
    run_due_scheduled_tasks,
    sweep_due_cooldowns,
)

SHANGHAI = ZoneInfo("Asia/Shanghai")
FRIDAY = datetime(2026, 12, 4, 9, 50, tzinfo=SHANGHAI)


class _FakePingAn:
    def query_hot_stocks(self):
        return {
            "items": [
                {"code": "SH600519", "name": "贵州茅台"},
                {"code": "SZ002023", "name": "海特高新"},
                {"code": "SZ000001", "name": "平安银行"},
            ]
        }

    def query_quotes(self, symbols):
        prices = {"600519.SH": 1500.00, "002023.SZ": 10.20, "000001.SZ": 11.50}
        return {
            "items": [
                {"code": sym, "price": prices[sym]}
                for sym in symbols if sym in prices
            ]
        }


class _FakeTerminal:
    def __init__(self, quotes: dict[str, tuple[float, float]]):
        self._quotes = quotes

    def read(self, symbol, interval="5m", limit=24, minute_source_order=None):
        if symbol not in self._quotes:
            raise RuntimeError("NO_DATA")
        o, c = self._quotes[symbol]
        return {
            "bars": [
                {"time": "09:35", "open": o, "high": max(o, c), "low": min(o, c), "close": o, "volume": 1000},
                {"time": "09:40", "open": o, "high": max(o, c), "low": min(o, c), "close": c, "volume": 2000},
            ],
            "data": {"upstream": "TENCENT_MINUTE", "minute_failover_order": minute_source_order or ["tencent"]},
        }


# ---------------------------------------------------------------------------
# 1. Dynamic capability + intent tool pruning
# ---------------------------------------------------------------------------
def test_schemas_prune_unavailable_pingan_and_irrelevant_scheduled_tools():
    callbacks = {
        "get_account_overview": lambda: {},
        "screen_watchlist_quotes": lambda **_: {},
        "submit_screening_candidates": lambda **_: {},
        "get_market_quote": lambda **_: {},
        "get_intraday_kline": lambda **_: {},
        "manage_scheduled_tasks": lambda **_: {},
        "manage_watchlist": lambda **_: {},
    }
    no_pingan = {
        s["function"]["name"]
        for s in agent._schemas(callbacks, True, pingan_ready=False, task_mode="scheduled", goal="帮我找3支短线股票")
    }
    assert not any(name.startswith("pingan_") for name in no_pingan)
    assert "get_market_quote" not in no_pingan
    assert "manage_watchlist" not in no_pingan
    assert "manage_scheduled_tasks" not in no_pingan
    assert {"get_account_overview", "screen_watchlist_quotes", "get_intraday_kline", "submit_screening_candidates"} <= no_pingan

    with_pingan_stock = {
        s["function"]["name"]
        for s in agent._schemas(callbacks, True, pingan_ready=True, task_mode="scheduled", goal="帮我找3支短线股票")
    }
    assert "pingan_hot_stocks" in with_pingan_stock
    assert "pingan_quotes" in with_pingan_stock
    assert "pingan_mutual_funds" not in with_pingan_stock
    assert "pingan_etf_filter" not in with_pingan_stock
    assert "pingan_guyouquan" not in with_pingan_stock

    with_pingan_etf = {
        s["function"]["name"]
        for s in agent._schemas(callbacks, True, pingan_ready=True, task_mode="scheduled", goal="筛选高股息红利 ETF")
    }
    assert "pingan_etf_filter" in with_pingan_etf


# ---------------------------------------------------------------------------
# 2. Deterministic prefetch hybrid flow + public watchlist fallback (Option A)
# ---------------------------------------------------------------------------
def test_scheduled_deterministic_prefetch_prevents_model_no_tool_failure_with_pingan():
    seen_messages = []

    def lazy_native(messages, schemas, remaining, tool_choice=None):
        seen_messages.append(messages)
        # Lazy model answers directly using prefetched data without calling extra tools!
        return agent._ModelTurn(
            {"content": "1. 海特高新 002023.SZ，参考价 10.20 元，短线动能偏强。", "tool_calls": []},
            40, 20,
        )

    result = agent.run_sandbox_agent_turn(
        "帮我找3支适合短线买入的股票",
        llm_invoker=lambda _: pytest.fail("native should handle this"),
        native_invoker=lazy_native,
        pingan_client=_FakePingAn(),
        read_only=True,
        task_mode="scheduled",
        tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
    )
    assert result["status"] == "SUCCESS", result
    assert any(row.get("prefetched") and row["tool"] == "pingan_hot_stocks" for row in result["tool_trace"])
    assert any(row.get("prefetched") and row["tool"] == "pingan_quotes" for row in result["tool_trace"])
    assert result["verified_symbols"] == ["002023.SZ"]
    assert result["verified_prices"]["002023.SZ"] == "10.20"
    assert any("确定性预取" in m["content"] for m in seen_messages[0])


@pytest.mark.parametrize("protocol", ["native", "react"])
def test_scheduled_opening_accepts_strict_alternating_gateways(protocol):
    wires = []

    def gateway(messages):
        wires.append(messages)
        if [row["role"] for row in messages] != ["system", "user"]:
            from aq_next.providers.budgeted import BudgetedProviderError

            raise BudgetedProviderError("REQUEST_INVALID", "messages must alternate")
        body = messages[1]["content"]
        assert "历史偏好保留" in body and "确定性预取" in body and "核对海特高新" in body
        if protocol == "native":
            return {"content": "海特高新 002023.SZ，样本参考价 10.20 元。"}
        return {"action": "final", "reply": "海特高新 002023.SZ，样本参考价 10.20 元。"}

    result = agent.run_sandbox_agent_turn(
        "核对海特高新", read_only=True, task_mode="scheduled", weixin_context=True,
        memory="历史偏好保留", pingan_client=_FakePingAn(),
        tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
        native_invoker=(lambda messages, schemas, remaining: gateway(messages)) if protocol == "native" else None,
        llm_invoker=gateway if protocol == "react" else lambda _: pytest.fail("native request should pass"),
    )
    assert result["status"] == "SUCCESS", result
    assert len(wires) == 1 and result["verified_prices"]["002023.SZ"] == "10.20"


def test_react_final_keeps_observation_without_a_trailing_system_role(monkeypatch):
    elapsed = [0]
    wires = []

    def gateway(messages):
        wires.append(messages)
        assert [row["role"] for row in messages] == ["system", "user"]
        if len(wires) == 1:
            return {"action": "tool", "tool": "get_account_overview", "arguments": {}}
        assert "停止调用工具" in messages[0]["content"] and '{"action":"final"' in messages[0]["content"]
        assert "12345.67" in messages[1]["content"] and "盘点账户" in messages[1]["content"]
        return {"action": "final", "reply": "快照可用资金 12345.67 元。"}

    def event(row):
        if row["type"] == "tool_end":
            elapsed[0] = agent._INTERACTIVE_TIMEOUT - 7

    monkeypatch.setattr(agent, "monotonic", lambda: elapsed[0])
    result = agent.run_sandbox_agent_turn("盘点账户", llm_invoker=gateway, on_event=event,
                                         tools={"get_account_overview": lambda: {"available_cash": "12345.67"}})
    assert result["status"] == "SUCCESS", result
    assert len(wires) == 2 and "12345.67" in result["reply"]


def test_scheduled_prefetch_falls_back_to_public_watchlist_quotes_when_pingan_missing(tmp_path):
    from aq_next.sandbox_chat_actions import change_watchlist

    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    change_watchlist(team, "add", [{"symbol": "002023.SZ", "name": "海特高新"}])

    terminal = _FakeTerminal({"002023.SZ": (10.00, 10.45)})

    def mock_llm(role, system, prompt, model, service_id, effort):
        assert "当前未接入平安热股榜" in prompt
        assert "002023.SZ" in prompt
        return json.dumps({
            "action": "final",
            "reply": "当前未接入平安热股榜，仅基于自选股公开行情筛选：1. 海特高新 002023.SZ，现价 10.45 元。",
        }, ensure_ascii=False)

    result = agent.run_configured_sandbox_agent_turn(
        "帮我找3支适合短线买入的股票",
        sandbox_store=store,
        team_store=team,
        read_only=True,
        task_mode="scheduled",
        payload={"channel": "weixin"},
        runtime={
            "profile_root": tmp_path,
            "llm_invoker": mock_llm,
            "pingan_client": None,
            "market_terminal": terminal,
            "allow_network_quotes": True,
        },
    )
    assert result["status"] == "SUCCESS", result
    assert any(row.get("prefetched") and row["tool"] == "screen_watchlist_quotes" for row in result["tool_trace"])
    assert result["verified_symbols"] == ["002023.SZ"]
    assert result["verified_prices"]["002023.SZ"] == "10.45"


def test_scheduled_prefetch_empty_watchlist_no_pingan_reports_actionable_gap_honestly(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)

    def mock_llm(role, system, prompt, model, service_id, effort):
        assert "自选股与持仓均为空" in prompt
        return json.dumps({
            "action": "final",
            "reply": "当前自选股与持仓均为空，且未配置平安投研 API Key，暂无法选股。请先添加自选股或配置平安 Key。",
        }, ensure_ascii=False)

    result = agent.run_configured_sandbox_agent_turn(
        "帮我找3支适合短线买入的股票",
        sandbox_store=store,
        team_store=team,
        read_only=True,
        task_mode="scheduled",
        payload={"channel": "weixin"},
        runtime={"profile_root": tmp_path, "llm_invoker": mock_llm, "pingan_client": None},
    )
    assert result["status"] == "SUCCESS", result
    assert "未配置平安" in result["reply"]
    assert result["verified_symbols"] == []


# ---------------------------------------------------------------------------
# 3. Interactive Turn-1 no-tool nudge + tool_choice="required" + fallback
# ---------------------------------------------------------------------------
def test_interactive_nudge_recovers_when_turn1_omits_tool_calls():
    choices_seen = []

    def native(messages, schemas, remaining, tool_choice=None):
        choices_seen.append(tool_choice)
        if len(choices_seen) == 1:
            return agent._ModelTurn({"content": "请问您想看哪个板块的短线股？", "tool_calls": []}, 10, 10)
        if len(choices_seen) == 2:
            return agent._ModelTurn({
                "content": None,
                "tool_calls": [{
                    "id": "call_1", "type": "function",
                    "function": {"name": "pingan_hot_stocks", "arguments": "{}"},
                }],
            }, 15, 10)
        return agent._ModelTurn({"content": "热股包含 002023.SZ 海特高新。", "tool_calls": []}, 20, 10)

    result = agent.run_sandbox_agent_turn(
        "帮我找短线股票",
        llm_invoker=lambda _: pytest.fail("native handled turn"),
        native_invoker=native,
        pingan_client=_FakePingAn(),
        tools={"get_account_overview": lambda: {"watchlist": []}},
    )
    assert result["status"] == "SUCCESS", result
    assert choices_seen == [None, "required", None]
    assert result["verified_symbols"] == ["002023.SZ"]


def test_budgeted_client_serializes_tool_choice_and_keeps_default_digest(tmp_path, isolated_profile_lease_factory):
    from test_budgeted_prepared_request import _client, _Opener

    opener = _Opener({
        "choices": [{"message": {"content": "ok", "tool_calls": []}}],
        "model": "gpt-4o-mini", "usage": {"prompt_tokens": 50, "completion_tokens": 5},
    })
    _, client = _client(
        tmp_path, opener, model="gpt-4o-mini", isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    messages = [{"role": "user", "content": "查热股"}]
    schemas = agent._schemas({"get_account_overview": object()}, False, pingan_ready=False)
    p_default = client.prepare_request(messages, chat_tools=schemas)
    p_required = client.prepare_request(messages, chat_tools=schemas, tool_choice="required")
    assert p_default.body_digest != p_required.body_digest
    assert "tool_choice" not in json.loads(p_default.wire_bytes)
    assert json.loads(p_required.wire_bytes)["tool_choice"] == "required"
    client.complete_with_metadata(
        "tc-req", messages, chat_tools=schemas, tool_choice="required",
        expected_body_digest=p_required.body_digest,
    )
    assert json.loads(opener.calls[0][0].data)["tool_choice"] == "required"


def test_structured_sink_rejects_unverified_fabricated_symbol():
    turns = iter([
        agent._ModelTurn({
            "content": None,
            "tool_calls": [{
                "id": "bad_1", "type": "function",
                "function": {
                    "name": "submit_screening_candidates",
                    "arguments": json.dumps({
                        "candidates": [{"symbol": "600999.SH", "action": "BUY", "reason": "瞎编的"}]
                    }, ensure_ascii=False),
                },
            }],
        }, 20, 10),
        agent._ModelTurn({
            "content": "1. 海特高新 002023.SZ（参考价 10.20 元）。",
            "tool_calls": [],
        }, 20, 10),
    ])

    result = agent.run_sandbox_agent_turn(
        "找短线标的",
        llm_invoker=lambda _: pytest.fail("native used"),
        native_invoker=lambda m, s, r, tool_choice=None: next(turns),
        pingan_client=_FakePingAn(),
        read_only=True,
        task_mode="scheduled",
        tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
    )
    assert result["status"] == "SUCCESS"
    sink_rows = [row for row in result["tool_trace"] if row["tool"] == "submit_screening_candidates"]
    assert sink_rows and sink_rows[0]["ok"] is False and sink_rows[0]["summary"] == "UNVERIFIED_CANDIDATE_SYMBOL"
    assert "screening_candidates" not in result


def test_desktop_run_now_still_pushes_single_weixin_notification(tmp_path):
    from test_personal_weixin import http_sandbox, post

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

            bridge("message", {
                "account_id": "wx-dt", "sender_id": "owner", "message_id": "pair",
                "text": "绑定 " + enabled["pairing_code"],
            })
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            task = manage_scheduled_tasks(team, {
                "action": "create", "goal": "早盘短线筛选", "run_time": "09:50",
                "notify_weixin": True, "execution_tier": "research_only",
            }, now=FRIDAY - timedelta(minutes=10))["task"]

            # Triggered from desktop -> Weixin SHOULD receive 1 push notification!
            manage_scheduled_tasks(
                team, {"action": "run_now", "task_id": task["task_id"]},
                run_agent=lambda _: {"reply": "桌面触发研判：002023.SZ", "verified_symbols": ["002023.SZ"]},
                sandbox_store=store, origin_channel="desktop", now=FRIDAY,
            )
            deliveries = [d for d in bridge("poll")["deliveries"] if d["id"].startswith("TASKRUN-")]
            assert len(deliveries) == 1
            assert "002023.SZ" in deliveries[0]["text"]
        finally:
            wb.close()


# ---------------------------------------------------------------------------
# 4. Structured sink tool submit_screening_candidates (never buys AVOID stock!)
# ---------------------------------------------------------------------------
def test_structured_sink_picks_explicit_buy_and_ignores_rejected_first_symbol(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {
        "action": "create", "goal": "找短线买入标的", "run_time": "09:50",
        "execution_tier": "notify_then_auto_cooldown",
        "max_amount_per_stock": 10000.0, "max_position_pct": 20.0, "cooldown_seconds": 120,
    }, now=FRIDAY - timedelta(minutes=5))["task"]

    turns = iter([
        agent._ModelTurn({
            "content": None,
            "tool_calls": [{
                "id": "sub_1", "type": "function",
                "function": {
                    "name": "submit_screening_candidates",
                    "arguments": json.dumps({
                        "candidates": [
                            {"symbol": "600519.SH", "action": "AVOID", "reason": "估值与单手门槛过高，暂不建议买入"},
                            {"symbol": "002023.SZ", "action": "BUY", "reason": "短线放量突破，参考价 10.20"},
                        ]
                    }, ensure_ascii=False),
                },
            }],
        }, 30, 20),
        agent._ModelTurn({
            # Prose mentions 600519.SH FIRST, yet explicitly marks it AVOID!
            "content": "对比 600519.SH（1500.00 元太贵不建议买入），主推 002023.SZ（现价 10.20 元建议短线买入）。",
            "tool_calls": [],
        }, 40, 20),
    ])

    def run_agent(t):
        return agent.run_sandbox_agent_turn(
            t["goal"],
            llm_invoker=lambda _: pytest.fail("native used"),
            native_invoker=lambda m, s, r, tool_choice=None: next(turns),
            pingan_client=_FakePingAn(),
            read_only=True,
            task_mode="scheduled",
            tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
        )

    res = manage_scheduled_tasks(
        team, {"action": "run_now", "task_id": task["task_id"]},
        run_agent=run_agent, sandbox_store=store, origin_channel="desktop", now=FRIDAY,
    )
    assert res["ok"] is True
    assert res["tier_outcome"]["status"] == "COOLDOWN_PENDING"
    cd = team.status()["scheduled_cooldowns"][-1]
    assert cd["order"]["symbol"] == "002023.SZ"  # NEVER 600519.SH!
    assert cd["order"]["limit_price"] == "10.20"


def test_structured_sink_empty_or_watch_only_stages_zero_orders(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    task = manage_scheduled_tasks(team, {
        "action": "create", "goal": "找短线买入标的", "run_time": "09:50",
        "execution_tier": "notify_then_auto_cooldown",
        "max_amount_per_stock": 10000.0, "max_position_pct": 20.0,
    }, now=FRIDAY - timedelta(minutes=5))["task"]

    turns = iter([
        agent._ModelTurn({
            "content": None,
            "tool_calls": [{
                "id": "sub_empty", "type": "function",
                "function": {
                    "name": "submit_screening_candidates",
                    "arguments": json.dumps({"candidates": []}, ensure_ascii=False),
                },
            }],
        }, 20, 10),
        agent._ModelTurn({
            "content": "今日市场波动偏大，002023.SZ 暂观察，宁缺毋滥建议空仓观望。",
            "tool_calls": [],
        }, 20, 10),
    ])

    res = manage_scheduled_tasks(
        team, {"action": "run_now", "task_id": task["task_id"]},
        run_agent=lambda t: agent.run_sandbox_agent_turn(
            t["goal"],
            llm_invoker=lambda _: pytest.fail("native used"),
            native_invoker=lambda m, s, r, tool_choice=None: next(turns),
            pingan_client=_FakePingAn(),
            read_only=True,
            task_mode="scheduled",
            tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
        ),
        sandbox_store=store, origin_channel="desktop", now=FRIDAY,
    )
    assert res["ok"] is True
    assert res["tier_outcome"]["status"] == "NO_TRADEABLE_DECISION"
    assert team.status()["scheduled_cooldowns"] == []


# ---------------------------------------------------------------------------
# 5. Full Weixin screenshot flow: bare "立即运行" + zero duplicate bubbles + bare "取消" + ordinal add
# ---------------------------------------------------------------------------
def test_weixin_bare_run_now_single_bubble_cooldown_intercept_and_ordinal_followup(tmp_path, monkeypatch):
    from test_personal_weixin import http_sandbox, post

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
                    "account_id": "wx-e2e", "sender_id": "owner", "message_id": mid, "text": text,
                })["text"]

            send("pair", "绑定 " + enabled["pairing_code"])

            # Stub scheduled research runner to run real agent turn with fake Ping An + structured sink
            def fake_scheduled_research(store, team_store, settings, task):
                turns = iter([
                    agent._ModelTurn({
                        "content": None,
                        "tool_calls": [{
                            "id": "sc_1", "type": "function",
                            "function": {
                                "name": "submit_screening_candidates",
                                "arguments": json.dumps({
                                    "candidates": [
                                        {"symbol": "002023.SZ", "action": "BUY", "reason": "短线强势"},
                                        {"symbol": "000001.SZ", "action": "WATCH", "reason": "温和放量"},
                                    ]
                                }, ensure_ascii=False),
                            },
                        }],
                    }, 30, 15),
                    agent._ModelTurn({
                        "content": "1. 海特高新 002023.SZ（参考价 10.20 元，建议短线关注买入）\n2. 平安银行 000001.SZ（参考价 11.50 元，观察）",
                        "tool_calls": [],
                    }, 40, 20),
                ])
                return agent.run_sandbox_agent_turn(
                    task["goal"],
                    llm_invoker=lambda _: pytest.fail("native used"),
                    native_invoker=lambda m, s, r, tool_choice=None: next(turns),
                    pingan_client=_FakePingAn(),
                    read_only=True,
                    task_mode="scheduled",
                    tools={"get_account_overview": lambda: {"watchlist": [], "positions": []}},
                )

            monkeypatch.setattr(wb, "_run_scheduled_research", fake_scheduled_research)

            # Exact Weixin flow from user screenshot!
            q1 = send("m1", "再做一个自动化任务，每天早盘九点五十分帮我找3支适合短线买入的股票，发到微信这里")
            assert "请选执行档位" in q1
            q2 = send("m2", "选3档，单只1万，持仓20%")
            assert "3 档" in q2 and "10,000" in q2
            from test_personal_weixin import confirm_text
            q3 = send("m3", confirm_text(q2))
            assert "TASK-" in q3

            # Bare "立即运行" WITHOUT TASK-ID and WITHOUT the word "任务"!
            run_reply = send("m4", "立即运行")
            assert "002023.SZ" in run_reply
            assert "交易预告" in run_reply
            assert "取消" in run_reply
            assert "模型未调用工具" not in run_reply

            # CRITICAL: Weixin outbox poll MUST NOT send a duplicate TASKRUN or COOLDOWN bubble!
            deliveries = bridge("poll")["deliveries"]
            dup_ids = [d["id"] for d in deliveries if d["id"].startswith(("TASKRUN-", "COOLDOWN-"))]
            assert dup_ids == [], f"Unexpected duplicate Weixin bubbles: {deliveries}"

            # Bare "取消" immediately intercepts the cooldown registered by synchronous run_now!
            cancel_reply = send("m5", "取消")
            assert "已拦截" in cancel_reply or "已取消" in cancel_reply
            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            assert team.status()["scheduled_cooldowns"][-1]["status"] == "CANCELLED"
            assert store.status()["orders"] == []

            # Ordinal follow-up immediately works because run_now populated shared_context.last_listed_items!
            add_reply = send("m6", "把第1只加入自选")
            assert "002023.SZ" in add_reply
            assert any(row["symbol"] == "002023.SZ" for row in team.status()["watchlist_items"])
        finally:
            wb.close()


def test_background_tier3_scheduled_run_emits_single_merged_weixin_bubble(tmp_path):
    from test_personal_weixin import http_sandbox, post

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

            bridge("message", {
                "account_id": "wx-bg", "sender_id": "owner", "message_id": "pair",
                "text": "绑定 " + enabled["pairing_code"],
            })

            store = wb._local_sandbox_store()
            team = SandboxMultiAgentStore(tmp_path, store.account_id)
            manage_scheduled_tasks(team, {
                "action": "create", "goal": "早盘短线选股", "run_time": "09:50",
                "notify_weixin": True, "execution_tier": "notify_then_auto_cooldown",
                "max_amount_per_stock": 10000.0, "max_position_pct": 20.0,
            }, now=FRIDAY - timedelta(minutes=10))

            runs = run_due_scheduled_tasks(
                team, now=FRIDAY, sandbox_store=store,
                run_agent=lambda _: {
                    "reply": "候选：海特高新 002023.SZ 10.20 元",
                    "verified_symbols": ["002023.SZ"],
                    "verified_prices": {"002023.SZ": "10.20"},
                    "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY", "reason": "放量"}],
                },
            )
            assert len(runs) == 1
            deliveries = bridge("poll")["deliveries"]
            task_or_cd = [d for d in deliveries if d["id"].startswith(("TASKRUN-", "COOLDOWN-"))]
            assert len(task_or_cd) == 1
            assert task_or_cd[0]["id"].startswith("COOLDOWN-")
            assert "002023.SZ" in task_or_cd[0]["text"]
            bridge("ack", {"id": task_or_cd[0]["id"], "ok": True})

            # Cancel cooldown and poll again -> must NEVER retroactively push TASKRUN-*!
            bridge("message", {
                "account_id": "wx-bg", "sender_id": "owner", "message_id": "cancel-1", "text": "取消",
            })
            after_cancel = [d for d in bridge("poll")["deliveries"] if d["id"].startswith(("TASKRUN-", "COOLDOWN-"))]
            assert after_cancel == []
        finally:
            wb.close()


# ---------------------------------------------------------------------------
# 6. Option A Tier-4 manual run_now step-down, risk daily limit & quote dataclass
# ---------------------------------------------------------------------------
def test_tier4_manual_run_now_steps_down_to_cooldown_for_safety(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    t4 = manage_scheduled_tasks(team, {
        "action": "create", "goal": "立即自动单", "run_time": "09:50",
        "execution_tier": "notify_then_auto_immediate", "max_amount_per_stock": 10000.0,
    }, now=FRIDAY - timedelta(minutes=10))["task"]

    res = manage_scheduled_tasks(
        team, {"action": "run_now", "task_id": t4["task_id"]},
        run_agent=lambda _: {
            "reply": "主推 002023.SZ 10.00 元",
            "verified_symbols": ["002023.SZ"],
            "verified_prices": {"002023.SZ": "10.00"},
            "screening_candidates": [{"symbol": "002023.SZ", "action": "BUY", "reason": "突破"}],
        },
        sandbox_store=store, now=FRIDAY,
    )
    assert res["tier_outcome"]["status"] == "COOLDOWN_PENDING"
    assert "手动试跑已自动降级为冷静期保护" in res["summary"]
    assert store.status()["orders"] == []


def test_tier_risk_gate_reads_team_daily_auto_trades_and_accepts_quote_dataclass(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    team.update_config({"autopilot": {"max_daily_auto_trades": 2}})
    task = manage_scheduled_tasks(team, {
        "action": "create", "goal": "测试日限额", "run_time": "09:50",
        "execution_tier": "notify_then_auto_cooldown", "max_amount_per_stock": 10000.0,
    }, now=FRIDAY - timedelta(minutes=10))["task"]

    quote_obj = SandboxExecutionQuote(
        symbol="002023.SZ", source="PUBLIC_L1_PRACTICE_TENCENT",
        as_of=FRIDAY, trade_date=date(2026, 12, 4), session="CONTINUOUS_AM",
        observation_id="obs-1",
        ask=SandboxExecutionLevel(price=Decimal("10.00"), available_quantity=5000),
        bid=SandboxExecutionLevel(price=Decimal("9.99"), available_quantity=5000),
        practice_public_l1=True,
    )
    ok_out = execute_task_tier(
        team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY"}},
        run_summary="候选 002023.SZ", sandbox_store=store,
        quote_fetcher=lambda sym: quote_obj, now=FRIDAY,
    )
    assert ok_out["status"] == "COOLDOWN_PENDING"

    # Exhaust team_store daily_auto_trades -> MUST degrade with RISK_DAILY_TRADE_LIMIT_REACHED!
    with team._lock:
        state = team._load_unlocked()
        state["daily_auto_trades"][FRIDAY.date().isoformat()] = 2
        team._save_unlocked(state)
    blocked_out = execute_task_tier(
        team, {**task, "run_decision": {"symbol": "002023.SZ", "action": "BUY"}},
        run_summary="候选 002023.SZ", sandbox_store=store,
        quote_fetcher=lambda sym: quote_obj, now=FRIDAY,
    )
    assert blocked_out["status"] == "DEGRADED"
    assert "RISK_DAILY_TRADE_LIMIT_REACHED" in blocked_out["reasons"]


def test_bare_task_control_disambiguates_multiple_tasks_when_no_recent_focus(tmp_path):
    store = LocalSandboxStore(tmp_path)
    store.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, store.account_id)
    manage_scheduled_tasks(team, {
        "action": "create", "goal": "早盘筛选", "run_time": "09:50",
    }, now=FRIDAY - timedelta(hours=3))
    manage_scheduled_tasks(team, {
        "action": "create", "goal": "尾盘复盘", "run_time": "14:40",
    }, now=FRIDAY - timedelta(hours=2))
    # Clear recent task focus so neither task is uniquely focused
    team.update_shared_context({"last_task_id": None, "last_task_at": None, "last_entity_type": None})

    assert parse_bare_task_control("立即运行") == {"action": "run_now", "strong": True}
    assert parse_bare_task_control("不要立即运行") is None
    assert parse_bare_task_control("可以立即运行吗？") is None

    reply = dispatch_sandbox_chat(
        sandbox_store=store, team_store=team, profile_root=tmp_path,
        payload={"message": "立即运行"}, allow_network_quotes=False,
    )
    assert reply["kind"] == "STATUS"
    assert "早盘筛选" in reply["summary"] and "尾盘复盘" in reply["summary"]
