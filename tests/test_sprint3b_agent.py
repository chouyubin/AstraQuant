import json

import pytest

from aq_next import sandbox_agent_runtime as agent
from aq_next.providers.configured_model import ConfiguredModelCapability
from aq_next.providers.openai_compatible import LLMProviderConfig, extract_chat_tool_message

from test_budgeted_prepared_request import _client, _Opener


def test_react_large_results_keep_raw_price_evidence_and_bounded_wire():
    rows = [{"symbol": "000001.SZ", "close": "10.12", "report": "说明" * 100} for _ in range(20)]
    rows.append({"symbol": "600519.SH", "unitNav": "12.346"})
    calls = []

    def invoke(messages):
        calls.append([row["role"] for row in messages])
        if len(messages) == 2:
            return """<think>not sent again</think>
```JSON
{"action":"tool","tool":"get_account_overview","arguments":{}}
```"""
        assert "not sent again" not in messages[-2]["content"]
        wire = messages[-1]["content"].split("：", 1)[1]
        payload = json.loads(wire)
        assert payload["truncated"] is True
        assert len(wire) <= agent._TOOL_OUTPUT_LIMIT
        assert 0 < len(payload["data"]["rows"]) < len(rows)
        assert payload["data"]["rows"][0]["close"] == "10.12"
        assert "unitNav" not in wire
        return {"action": "final", "reply": "600519.SH 单位净值 12.35；000001.SZ 收盘价 10.13。"}

    result = agent.run_sandbox_agent_turn(
        "请分析", llm_invoker=invoke,
        tools={"get_account_overview": lambda: {"rows": rows, "as_of": "2026-12-07"}},
    )
    assert result["status"] == "SUCCESS"
    assert calls == [["system", "user"], ["system", "user", "assistant", "user"]]


@pytest.mark.parametrize("action, expected", [
    ("tool", "AGENT_EVIDENCE_MISMATCH"),
    ("final", "AGENT_EVIDENCE_UNAVAILABLE"),
])
def test_failed_evidence_never_returns_a_confirmation_card(action, expected):
    final = {"action": "final", "reply": "600999.SH 参考价 99.12"}
    proposal = {"action": "tool", "tool": "propose_order_draft",
                "arguments": {"symbol": "000001.SZ", "side": "BUY", "quantity": 100, "limit_price": 10}}
    replies = iter([proposal, final] if action == "tool" else [final])
    result = agent.run_sandbox_agent_turn(
        "准备草稿", llm_invoker=lambda _: next(replies), tools={
            "propose_order_draft": lambda **_: {
                "symbol": "000001.SZ", "_draft_card": {"kind": "ACTION_CONFIRM"},
            },
        },
    )
    assert result["status"] == "FAILED"
    assert result["detail"] == expected
    assert "draft_card" not in result


def test_native_reasoning_history_and_public_usage_are_bounded():
    call = {"id": "qwen:tools.1", "type": "function",
            "function": {"name": "get_account_overview", "arguments": "{}"}}

    def native(messages, _schemas, _remaining):
        if len(messages) == 2:
            return agent._ModelTurn(
                {"content": None, "tool_calls": [call], "reasoning_content": "a" * 20_000,
                 "reasoning": "continue"},
                24, 9,
            )
        assert len(messages[-2]["reasoning_content"]) == 16_384
        assert messages[-2]["reasoning"] == "continue"
        assert messages[-1]["tool_call_id"] == call["id"]
        return agent._ModelTurn({"content": "000001.SZ 参考价 10.12", "tool_calls": []}, 31, 12)

    result = agent.run_sandbox_agent_turn(
        "研究 000001.SZ", llm_invoker=lambda _: pytest.fail("native tools were accepted"),
        native_invoker=native, tools={
            "get_account_overview": lambda: {"price": "10.12"},
            "resolve_ashare_symbol": lambda query: {"match": {"symbol": query}},
        },
    )
    assert result["status"] == "SUCCESS"
    assert result["usage"].keys() == {"input_tokens", "output_tokens", "total_elapsed_ms"}
    assert result["usage"]["input_tokens"] == 55
    assert result["usage"]["output_tokens"] == 21
    with pytest.raises(ValueError, match="empty tool completion"):
        extract_chat_tool_message({"content": None, "tool_calls": []})


def test_reasoning_wire_and_durable_prompt_tokens(tmp_path, isolated_profile_lease_factory):
    opener = _Opener({
        "choices": [{"message": {"content": "已完成", "tool_calls": []}}],
        "model": "o4-mini", "usage": {"prompt_tokens": 219, "completion_tokens": 17},
    })
    store, client = _client(
        tmp_path, opener, model="o4-mini", isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    messages = [{"role": "user", "content": "查看账户"}]
    schemas = agent._schemas({"get_account_overview": object()}, False)
    digest = client.prepare_request(messages, chat_tools=schemas).body_digest
    result = client.complete_with_metadata("reasoning", messages, chat_tools=schemas, expected_body_digest=digest)
    wire = json.loads(opener.calls[0][0].data)
    assert wire["max_completion_tokens"] == 1024
    assert "max_tokens" not in wire
    assert "temperature" not in wire
    assert result.input_tokens == client.reservation("reasoning").input_tokens == 219
    cached = client.complete_with_metadata("reasoning", messages, chat_tools=schemas, expected_body_digest=digest)
    assert cached.receipt.cached and cached.input_tokens is None
    assert len(opener.calls) == 1
    assert store.reservation("model@1", "reasoning").input_tokens == 219


def test_agent_output_floor_applies_to_local_usage_grant(tmp_path, isolated_profile_lease_factory):
    from aq_next.providers.budgeted import BudgetStore

    path = tmp_path / "budget.sqlite3"
    store = BudgetStore(path, profile_lease=isolated_profile_lease_factory(path, parent=True))
    for deployment, scheme, host, expected in (
        ("USER_CONFIGURED_LOCAL", "http", "127.0.0.1:1234", 1536),
        ("USER_CONFIGURED_REMOTE", "https", "example.test", 512),
    ):
        config = LLMProviderConfig(
            provider_type="openai-compatible", base_url=f"{scheme}://{host}/v1",
            quick_model="qwen", deep_model="qwen",
            deployment=deployment, max_output_tokens=512,
        )
        client = ConfiguredModelCapability(config, "fixture").create_usage_client(
            store=store, grant_id=f"{deployment}@1", grant_version=1, account_id=deployment,
            output_cap=1536, use_local_output_floor=True,
        )
        assert client.prepare_request([{"role": "user", "content": "测试"}]).max_output_tokens == expected
        assert store.effective_policy(f"{deployment}@1").max_output_tokens == expected


@pytest.mark.parametrize("tool, arguments, field", [
    ("pingan_quotes", {"symbols": ["000001"]}, "symbols"),
    ("pingan_fundflow", {}, "symbols"),
    ("pingan_kline", {"symbol": "000001.SZ", "last_n": 181}, "last_n"),
    ("pingan_etf_filter", {"fields": "code", "wheres": [{"field": "code", "type": 9, "value": "000001.SZ"}]}, "wheres"),
    ("pingan_mutual_funds", {"command": "special", "period": "week"}, "type"),
    ("pingan_guyouquan", {"action": "hot_holdings", "question": "秘密"}, "circle_id"),
])
def test_tool_validation_gives_safe_field_and_example(tool, arguments, field):
    result = agent._tool_call(tool, arguments, {}, object(), False)
    assert result["code"] == "INVALID_ARGUMENT"
    assert field in result["message"] and "合法示例" in result["message"]
    assert "秘密" not in result["message"]
