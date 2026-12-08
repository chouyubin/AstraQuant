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
