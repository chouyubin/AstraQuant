from datetime import datetime, timedelta, timezone

from aq_next.weixin_context_assembler import (
    assemble_weixin_context, bounded_messages, estimate, limit_tool_schemas, prompt_size, render,
)
from aq_next.weixin_context_compactor import compact_thread_memory, read_structured_summary


def test_50_rounds_large_tool_payloads_do_not_pollute_current_cash_or_position():
    rows = [{"sender_type": "USER", "content": "以公告核验为主 看 002023.SZ"}]
    rows.extend([{"sender_type": "AGENT", "content": 'bars": [' + "OHLCV" * 1000}] * 45)
    rows.append({"sender_type": "AGENT", "content": "当前持仓 500 股，可用资金 ¥99999。"})
    context = assemble_weixin_context({"messages": rows, "discipline": [{"value": "避开科创板"}]},
                                      {"positions": [], "cash": "12000.00"}, goal="看 002023.SZ")
    wire = render(context)
    assert estimate(wire) < 5000 and "OHLCV" not in wire and "500 股" not in wire and "99999" not in wire
    assert "避开科创板" in context["preferences"]
    assert context["ledger_current_only"]["positions"] == [] and context["ledger_current_only"]["cash"] == "12000.00"
    assert len(context["recent_not_facts"]) <= 16


def test_tool_budget_preserves_pairing_and_latest_observation():
    records = [{"role": "system", "content": "base"}, {"role": "user", "content": "证券研究"}]
    for i in range(4):
        records += [{"role": "assistant", "content": "", "tool_calls": [{"id": str(i)}]},
                    {"role": "tool", "tool_call_id": str(i),
                     "content": render({"source": "样本", "ok": True, "raw": str(i) * 1300})}]
    wire = bounded_messages(records)
    assert prompt_size(wire) <= 8000
    projected = [row for row in wire if row["role"] == "tool"]
    assert [row["tool_call_id"] for row in projected] == ["0", "1", "2", "3"]
    assert all("history_compacted" in row["content"] for row in projected[:-1])
    assert "3" * 1300 in projected[-1]["content"]
    assert bounded_messages([*records, {"role": "user", "content": "证" * 4000}]) is None


def test_compaction_crosses_trade_day_and_keeps_only_verified_local_topic():
    now = datetime(2026, 12, 8, 0, 31, tzinfo=timezone.utc)
    last = now - timedelta(minutes=2)
    rows = [
        {"request_id": "r1", "message_id": "m1", "sender_type": "USER", "content": "重点核查公告", "created_at": last.isoformat()},
        {"request_id": "r2", "message_id": "m2", "sender_type": "AGENT", "content": "当前持仓 500 股", "created_at": last.isoformat()},
    ]

    class Store:
        def save_home_thread_summary(self, **kwargs):
            assert kwargs["through_message_id"] == "m2"
            assert kwargs["expected_revision"] == 0
            return {"summary": kwargs["summary"], "revision": 1}

    compacted = compact_thread_memory(Store(), account="qa", thread="test", memory={"items": rows, "summary": None},
                                      command="current", now=now)
    assert compacted["items"] == []
    assert read_structured_summary(compacted["summary"])["topics"] == ["重点核查公告"]


def test_real_runtime_checks_budget_before_native_dispatch():
    from aq_next.sandbox_agent_runtime import run_sandbox_agent_turn

    calls = []
    def native(messages, schemas, seconds):
        assert prompt_size(messages, schemas) <= 8000
        if schemas:
            assert schemas[0]["function"]["name"] == "get_account_overview"
        calls.append(True)
        if len(calls) == 1:
            return {"tool_calls": [{"id": "c1", "type": "function",
                                    "function": {"name": "get_account_overview", "arguments": "{}"}}]}
        return {"content": "已查账户。"}

    result = run_sandbox_agent_turn("持仓情况", native_invoker=native, llm_invoker=lambda _: None,
                                    compact_tools=True, weixin_context=True, memory="旧资料" * 5000,
                                    tools={"get_account_overview": lambda: {"positions": [], "cash": 123}})
    assert result["status"] == "SUCCESS" and len(calls) == 2


def test_final_synthesis_preserves_verbatim_goal_latest_quote_and_all_gaps():
    import json
    from aq_next.sandbox_agent_runtime import run_sandbox_agent_turn

    goal = "逐项核对海特高新的持有风险。仅整理本轮已验证证据。"
    stamp = "2026-12-08T14:59:00+08:00"
    calls = [
        ("get_intraday_kline", {"symbol": "002023.SZ", "interval": "5m"}),
        ("search_research_documents", {"query": "旧资料一"}),
        ("search_research_documents", {"query": "旧资料二"}),
        ("get_stock_decision_brief", {"query": "002023.SZ"}),
        ("get_intraday_kline", {"symbol": "002023.SZ", "interval": "15m"}),
        ("search_research_documents", {"query": "缺失资料"}),
    ]
    observed = []

    def native(messages, schemas, _remaining):
        assert prompt_size(messages, schemas) <= 8000
        if schemas is None:
            assert [row["role"] for row in messages] == ["system", "user"]
            assert len(render({"messages": messages}).encode()) <= 8000
            text = messages[-1]["content"]
            assert text.startswith(goal)
            assert f"002023.SZ 最新参考价 10.21 元（fixture-new，{stamp}）" in text
            assert "fixture-old" not in text
            assert text.index(stamp) < text.index("全部数据缺口")
            assert "search_research_documents: NO_DATA" in text
            assert "002023.SZ/news: SOURCE_UNAVAILABLE" in text
            assert "002023.SZ/daily: TOOL_TIMEOUT" in text
            assert "报价时点未核实" in text and "601899.SH" in text
            observed.append(text)
            return {"content": "已取得研究证据，新闻及部分报价时点仍待核查。"}
        return {"tool_calls": [{"id": f"fixture-{i}", "type": "function", "function": {
            "name": name, "arguments": json.dumps(args)}} for i, (name, args) in enumerate(calls)]}

    def kline(symbol, interval):
        fresh = interval == "15m"
        return {"symbol": symbol, "source_id": "fixture-new" if fresh else "fixture-old",
                "last_price": "10.21" if fresh else "9.87",
                "observed_at": stamp if fresh else "2026-12-08T09:31:00+08:00"}

    result = run_sandbox_agent_turn(
        goal, native_invoker=native, llm_invoker=lambda _: None, weixin_context=True,
        memory="旧记忆不可视为当前事实" * 2000,
        tools={
            "get_intraday_kline": kline,
            "search_research_documents": lambda query: [] if query == "缺失资料" else {"snippet": query * 1300},
            "get_stock_decision_brief": lambda **_: {"symbol": "002023.SZ",
                "gaps": {"news": "SOURCE_UNAVAILABLE", "daily": "TOOL_TIMEOUT"},
                "quote": [{"symbol": "601899.SH", "last_price": "21.50"}]},
        },
    )
    assert result["status"] == "SUCCESS" and len(observed) == 1 and len(result["tool_trace"]) == 6


def test_synthesis_reserves_all_gaps_even_when_verified_facts_exceed_budget():
    from decimal import Decimal
    from aq_next.sandbox_agent_runtime import _QuoteObservation, _weixin_synthesis_messages

    entries = [_QuoteObservation(f"{600000+i}.SH", "last_price",
                                 f"2026-12-08T14:{i % 60:02d}:00+08:00", "verified-fixture", Decimal(i + 1))
               for i in range(300)]
    messages = _weixin_synthesis_messages("只读研究", "原始意图", entries,
                                          ["quote: TOOL_TIMEOUT", "news: NO_DATA"], ["旧重复证据" * 1600], [])
    assert messages and len(render({"messages": messages}).encode()) <= prompt_size(messages) <= 8000
    text = messages[-1]["content"]
    assert text.startswith("原始意图") and "quote: TOOL_TIMEOUT" in text and "news: NO_DATA" in text
    assert "600299.SH" in text and "部分报价因上下文预算未列出" in text and "旧重复证据" not in text


def test_new_thread_does_not_execute_or_keep_old_context(tmp_path):
    import json
    from pathlib import Path
    from test_personal_weixin import http_sandbox, post

    with http_sandbox(tmp_path) as (wb, url, csrf):
        wb.execute("local_sandbox_enable", {"initial_cash": "100000"})
        prefix = "/api/personal-weixin/"
        enabled = post(url, prefix + "enable", {"notifications_enabled": False}, **{"X-AQN-CSRF": csrf})[1]
        token = json.loads(Path(enabled["connection_file"]).read_text())["token"]

        def send(mid, text):
            rc, reply = post(url, prefix + "bridge/message", {
                "account_id": "wx", "sender_id": "owner", "message_id": mid, "text": text,
            }, Authorization="Bearer " + token)
            assert rc == 200, reply
            return reply["text"]

        send("bind", "绑定 " + enabled["pairing_code"])
        send("holds", "查询持仓")
        before = wb.personal_weixin._read()["thread"]
        ack = send("reset", "/new")
        after = wb.personal_weixin._read()["thread"]
        assert before != after and send("reset", "/new") == ack
        assert wb.personal_weixin._read()["thread"] == after
        assert wb.strategy_store.read_home_thread_memory(account_id="sandbox:sandbox-default", thread_id=before)["summary"]
        assert not wb._local_sandbox_store().status()["orders"]
        wb.close()
