from __future__ import annotations

import json
from threading import Event

import pytest

from aq_next import sandbox_agent_runtime as agent
from aq_next.data.pingan_skill_contracts import PingAnSkillError
from aq_next.providers.budgeted import BudgetedProviderError


def _call(name, **arguments):
    return {"action": "tool", "tool": name, "arguments": arguments}


def _answer(reply="完成研究"):
    return {"action": "final", "reply": reply}


def _sequence(*turns):
    replies = iter(turns)
    return lambda _messages: json.dumps(next(replies), ensure_ascii=False)


class _PingAn:
    def query_hot_stocks(self):
        return {"items": [{"code": "SZ000001", "name": "平安银行"}]}

    def query_fundflow(self, symbols):
        assert symbols == ["000001.SZ"]
        return {"items": [{"code": "SZ000001", "main_net_inflow": 12500}]}

    def query_quotes(self, symbols):
        assert symbols == ["000001.SZ"]
        return {"items": [{"code": "SZ000001", "price": 10.12, "observed_at": "2026-12-08T14:30:00+08:00"}]}

    def search_news(self, query):
        assert query == "平安银行"
        return [{"title": "平安银行公告"}]


def test_agent_react_uses_tool_observations():
    replies = _sequence(
        _call("pingan_hot_stocks"),
        _call("pingan_fundflow", symbols=["000001.SZ"]),
        _call("pingan_quotes", symbols=["000001.SZ"]),
        _call("pingan_news", query="平安银行"),
        _answer("平安银行 000001.SZ 参考价 10.12，主力净流入 12500，仍需核对公告。"),
    )

    def invoke(messages):
        assert [row["role"] for row in messages[2:]] == ["assistant", "user"] * ((len(messages) - 2) // 2)
        observed = [row["content"] for row in messages[3::2]]
        expected = ("平安银行", "12500", "10.12", "平安银行公告")
        for message, value in zip(observed, expected):
            assert value in message
            assert '"execution_evidence": false' in message
        return replies(messages)

    result = agent.run_sandbox_agent_turn("帮我找 3 支适合短线买入的股票", llm_invoker=invoke, pingan_client=_PingAn())
    assert result["status"] == "SUCCESS"
    assert "10.12" in result["reply"]
    assert "平安证券 AI Skill" in result["reply"]
    assert [row["tool"] for row in result["tool_trace"]] == [
        "pingan_hot_stocks", "pingan_fundflow", "pingan_quotes", "pingan_news",
    ]
    assert all(row["ok"] and "10.12" not in row["summary"] for row in result["tool_trace"])


def test_open_research_routes_real_tools_and_weixin_draft_needs_confirmation(tmp_path, monkeypatch):
    from aq_next import sandbox_multi_agent
    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.personal_weixin import PersonalWeixin
    from aq_next.sandbox_chat_router import dispatch_sandbox_chat

    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable(initial_cash="100000.00")
    team = sandbox_multi_agent.SandboxMultiAgentStore(tmp_path, sandbox.account_id)
    monkeypatch.setattr(sandbox_multi_agent, "_pingan_research_client", lambda *_: _PingAn())
    turns = iter((
        _call("pingan_hot_stocks"), _call("pingan_fundflow", symbols=["000001.SZ"]),
        _call("pingan_quotes", symbols=["000001.SZ"]), _call("pingan_news", query="平安银行"),
        _answer("参考价 10.12 元。"),
        _call("propose_order_draft", symbol="000001.SZ", side="BUY", quantity=100, limit_price=10.12),
        _answer("请核对草稿。"),
    ))

    def model(role, *_args):
        assert role == "sandbox_agent"
        return next(turns)

    def chat(text):
        return dispatch_sandbox_chat(sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
                                     payload={"message": text}, llm_invoker=model, allow_network_quotes=False)

    result = chat("帮我找 3 支适合短线买入的股票")
    assert result["kind"] == "AGENT" and "10.12" in result["summary"]
    assert [step["tool"] for step in result["tool_trace"]] == [
        "pingan_hot_stocks", "pingan_fundflow", "pingan_quotes", "pingan_news",
    ]
    text = "对比行情和研报，帮我拟一个平安银行委托草稿"
    draft = chat(text)
    assert draft["kind"] == "ACTION_CONFIRM" and draft["requires_explicit_confirmation"]
    assert draft["order"]["quantity"] == 100
    service = object.__new__(PersonalWeixin)
    state = {"orders": {}, "thread": "wx-thread"}
    reply, _, receipt = service._execute(
        state, text, "wx-message", lambda *a, **kw: ("wx-thread", draft),
        lambda *_: pytest.fail("Agent draft submitted without consent"), lambda *_: None,
    )
    assert "回复：确认" in reply and not receipt
    assert sandbox.status()["orders"] == sandbox.status()["fills"] == []


def test_agent_native_tool_exchange_and_fallback():
    calls = []

    def native(messages, schemas, timeout):
        assert 0 < timeout <= 45
        assert "pingan_hot_stocks" in [row["function"]["name"] for row in schemas]
        calls.append([dict(row) for row in messages])
        if len(calls) == 1:
            return {"content": None, "tool_calls": [
                {"id": "call_hot", "type": "function", "function": {"name": "pingan_hot_stocks", "arguments": "{}"}},
            ]}
        assert messages[-1]["role"] == "tool" and messages[-1]["tool_call_id"] == "call_hot"
        assert "平安银行" in messages[-1]["content"]
        raise BudgetedProviderError("CHAT_TOOLS_UNSUPPORTED", "unsupported")

    def react(messages):
        assert [row["role"] for row in messages] == ["system", "user", "assistant", "user"]
        assert "平安银行" in messages[-1]["content"]
        return _answer("榜单包含平安银行。")

    result = agent.run_sandbox_agent_turn("热股研究", llm_invoker=react, native_invoker=native, pingan_client=_PingAn())
    assert result["status"] == "SUCCESS"
    assert [row["tool"] for row in result["tool_trace"]] == ["pingan_hot_stocks"]


def test_agent_loop_cannot_exceed_six_calls():
    observed = []
    result = agent.run_sandbox_agent_turn(
        "查询账户", llm_invoker=lambda _: _call("get_account_overview"),
        tools={"get_account_overview": lambda: observed.append(True) or {"sandbox_only": True}},
    )
    assert result["detail"] == "AGENT_STEP_LIMIT"
    assert len(result["tool_trace"]) == agent.MAX_AGENT_STEPS == 6
    assert len(observed) == 1
    assert all(row["summary"] == "TOOL_REPEAT_SUPPRESSED" for row in result["tool_trace"][1:])


def test_agent_read_only_blocks_mutations_and_unknown_broker_tools():
    observed = []
    callbacks = {
        "propose_order_draft": lambda **_: observed.append("order"),
        "propose_watchlist_change": lambda **_: observed.append("watchlist"),
        "manage_scheduled_tasks": lambda **args: observed.append(args["action"]) or {"tasks": []},
        "submit_broker_order": lambda **_: observed.append("broker"),
    }
    result = agent.run_sandbox_agent_turn(
        "定时研究", read_only=True, tools=callbacks, llm_invoker=_sequence(
            _call("propose_order_draft", symbol="000001.SZ", side="BUY", quantity=100, limit_price=10),
            _call("propose_watchlist_change", action="add", symbols=["000001.SZ"]),
            _call("manage_scheduled_tasks", action="run_now"),
            _call("submit_broker_order"),
            _call("manage_scheduled_tasks", action="list"),
            _answer(),
        ),
    )
    assert observed == ["list"]
    assert [row["summary"] for row in result["tool_trace"]] == [
        "READ_ONLY", "READ_ONLY", "READ_ONLY", "UNKNOWN_TOOL", "本地模拟沙盒",
    ]


@pytest.mark.parametrize("client,expected,hint", [
    (None, "PINGAN_SKILL_NOT_CONFIGURED", "尚未配置"),
    ("limited", "RATE_LIMIT_EXCEEDED", "接口限流"),
])
def test_agent_identifies_market_data_gap(client, expected, hint):
    class Limited(_PingAn):
        def query_hot_stocks(self):
            raise PingAnSkillError("RATE_LIMIT_EXCEEDED", "upstream key never belongs in the trace", 429)

    result = agent.run_sandbox_agent_turn(
        "找热股", pingan_client=Limited() if client else None,
        llm_invoker=_sequence(_call("pingan_hot_stocks"), _answer("未经核验的结论")),
    )
    assert result["status"] == "FAILED"
    assert result["detail"] == "AGENT_EVIDENCE_UNAVAILABLE"
    assert hint in result["reply"]
    assert "未经核验的结论" not in result["reply"]
    assert result["tool_trace"][0]["summary"] == expected


@pytest.mark.parametrize("turns", [
    (_answer("买入 600999.SH，股价 100 元"),),
    (_call("get_account_overview"), _call("pingan_hot_stocks"), _answer("买入 600999.SH，股价 100 元")),
    (_call("pingan_quotes", symbols=["000001.SZ"]), _answer("平安银行 000001.SZ，参考价 99.12 元")),
])
def test_agent_drops_unverified_codes_and_prices(turns):
    result = agent.run_sandbox_agent_turn(
        "研究短线标的", llm_invoker=_sequence(*turns), pingan_client=_PingAn(),
        tools={"get_account_overview": lambda: {"cash": "1000.00"}},
    )
    assert "暂无法给出查证结论" in result["reply"]
    assert result["status"] == "FAILED"
    assert result["detail"] == ("AGENT_EVIDENCE_MISMATCH" if len(turns) > 1 else "AGENT_EVIDENCE_UNAVAILABLE")
    assert "600999.SH" not in result["reply"]
    assert "99.12" not in result["reply"]


def test_agent_keeps_private_query_out_of_pingan():
    class Private(_PingAn):
        def search_news(self, query):
            pytest.fail("account identifiers must never reach the external client")

    result = agent.run_sandbox_agent_turn(
        "查询新闻", pingan_client=Private(),
        llm_invoker=_sequence(_call("pingan_news", query="账户编号 123456789 查询"), _answer()),
    )
    assert result["tool_trace"][0]["summary"] == "EXTERNAL_QUERY_PRIVATE"


def test_agent_draft_artifact_is_local_and_expires(monkeypatch):
    card = {"kind": "ACTION_CONFIRM", "order": {"symbol": "000001.SZ", "quantity": 100}}
    call = _call("propose_order_draft", symbol="000001.SZ", side="BUY", quantity=100, limit_price=10)

    def model(messages):
        if len(messages) == 2:
            return call
        assert "ACTION_CONFIRM" not in messages[-1]["content"]
        return _answer()

    result = agent.run_sandbox_agent_turn("准备草稿", llm_invoker=model, tools={
        "propose_order_draft": lambda **_: {"status": "DRAFT", "_draft_card": card},
    })
    assert result["status"] == "SUCCESS"
    assert result["draft_card"] == card
    release = Event()
    monkeypatch.setattr(agent, "_TOOL_TIMEOUT", 0.02)

    def slow_draft(**_):
        release.wait(2)
        return {"status": "DRAFT", "_draft_card": card}

    try:
        result = agent.run_sandbox_agent_turn("准备草稿", llm_invoker=model, tools={"propose_order_draft": slow_draft})
        assert result["status"] == "FAILED"
        assert "draft_card" not in result
        assert result["tool_trace"][0]["summary"] == "TOOL_TIMEOUT"
    finally:
        release.set()


def test_agent_tool_and_turn_deadlines(monkeypatch):
    release = Event()
    monkeypatch.setattr(agent, "_TOOL_TIMEOUT", 0.02)
    try:
        result = agent.run_sandbox_agent_turn(
            "查询账户", llm_invoker=_sequence(_call("get_account_overview"), _answer()),
            tools={"get_account_overview": lambda: release.wait(2)},
        )
        assert result["tool_trace"][0]["summary"] == "TOOL_TIMEOUT"
        monkeypatch.setattr(agent, "_INTERACTIVE_TIMEOUT", 0.02)
        assert agent.run_sandbox_agent_turn(
            "查询账户", llm_invoker=lambda _: release.wait(2),
        )["detail"] == "DISPATCH_MODEL_TIMEOUT"
    finally:
        release.set()


def test_budgeted_native_tool_transcript_uses_wire_digest_and_receipt(tmp_path, isolated_profile_lease_factory):
    from test_budgeted_prepared_request import _client, _Opener

    message = {"role": "assistant", "content": None, "tool_calls": [
        {"id": "call_a", "type": "function", "function": {"name": "get_account_overview", "arguments": "{}"}},
    ]}
    opener = _Opener({"choices": [{"message": message}], "usage": {"completion_tokens": 10}})
    store, client = _client(tmp_path, opener, isolated_profile_lease_factory=isolated_profile_lease_factory)
    schemas = agent._schemas({"get_account_overview": object()}, False)
    transcript = [{"role": "user", "content": "查账户"}]
    prepared = client.prepare_request(transcript, chat_tools=schemas)
    result = client.complete_with_metadata(
        "agent-native-1", transcript, chat_tools=schemas, expected_body_digest=prepared.body_digest,
    )
    assert json.loads(result.receipt.content) == message
    assert client.reservation("agent-native-1").output_tokens == 10
    assert json.loads(opener.calls[0][0].data)["tools"][0]["function"]["name"] == "get_account_overview"

    transcript.extend([message, {"role": "tool", "tool_call_id": "call_a", "content": "{}"}])
    followup = client.prepare_request(transcript, chat_tools=schemas)
    assert followup.body_digest != prepared.body_digest
    assert json.loads(followup.wire_bytes)["messages"][-1]["tool_call_id"] == "call_a"


@pytest.mark.parametrize("trigger", ["step_limit", "low_time"])
def test_native_final_synthesis_preserves_observations_without_tool_roles(trigger, monkeypatch):
    from aq_next.providers.budgeted import BudgetedModelClient

    calls = [
        ("pingan_news", {"query": "平安银行"}),
        ("pingan_quotes", {"symbols": ["000001.SZ"]}),
    ]
    if trigger == "step_limit":
        calls = [("pingan_hot_stocks", {"size": i + 1})
                 for i in range(agent.MAX_AGENT_STEPS - len(calls))] + calls
    elapsed = [0]
    exchanges = iter(enumerate(calls))

    class PingAn(_PingAn):
        def query_hot_stocks(self, **kwargs):
            return super().query_hot_stocks()

        def search_news(self, query):
            return []

        def query_quotes(self, symbols):
            return {"items": [{"code": "SZ000001", "price": 10.12, "observed_at": "2099-01-05T15:00:00+08:00"}]}

    def native(messages, schemas, remaining):
        if schemas is None:
            normalized = BudgetedModelClient._messages(messages)
            assert [row["role"] for row in normalized] == ["system", "user"]
            evidence = normalized[1]["content"]
            assert "2099-01-05T15:00:00+08:00" in evidence
            assert "平安证券 AI Skill" in evidence and "NO_DATA" in evidence
            assert "本轮工具观测" in evidence
            return {"content": "平安银行 000001.SZ，参考价 10.12 元，公告证据缺失。"}
        batch = [next(exchanges)] if trigger == "low_time" else list(exchanges)
        return {"tool_calls": [
            {"id": f"call_{i}", "type": "function", "function": {
                "name": name, "arguments": json.dumps(args),
            }} for i, (name, args) in batch
        ]}

    def event(row):
        if trigger == "low_time" and row["type"] == "tool_end" and row["tool"] == "pingan_quotes":
            elapsed[0] = agent._INTERACTIVE_TIMEOUT - 7

    monkeypatch.setattr(agent, "monotonic", lambda: elapsed[0])
    result = agent.run_sandbox_agent_turn(
        "核对平安银行现价和公告", native_invoker=native, pingan_client=PingAn(),
        llm_invoker=lambda *_: pytest.fail("must not replay tools"), on_event=event,
    )
    assert result["status"] == "SUCCESS", result
    assert "10.12" in result["reply"] and "数据缺口" in result["reply"]
    assert len(result["tool_trace"]) == len(calls)

def test_scheduled_model_preference_survives_chat_switch_and_grant_reordering(tmp_path, monkeypatch):
    from types import SimpleNamespace

    from aq_next.local_sandbox_paper import LocalSandboxStore
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.settings import LLMSettingsStore
    from aq_next.sandbox_multi_agent import SandboxMultiAgentStore
    from aq_next.workbench import Workbench

    # This is an offline cloud test; only synthetic credentials cross the
    # Windows-only DPAPI boundary. Authorization and fingerprinting are real.
    monkeypatch.setattr("aq_next.providers.secret_store._crypt", lambda data, **_: data)
    service_b = "svc-" + "b" * 24
    a = {"service_id": "default", "model": "preferred-a"}
    b = {"service_id": service_b, "model": "backup-b"}
    common = {"enabled": True, "provider_type": "openai-compatible", "protocol": "openai-chat-completions",
              "deployment": "USER_CONFIGURED_REMOTE", "api_key": "synthetic-fixture"}
    with ProfileLease.acquire(tmp_path) as lease:
        settings = LLMSettingsStore(tmp_path, profile_lease=lease)
        settings.save({**common, "base_url": "https://a.example.invalid/v1", "quick_model": a["model"],
                       "deep_model": a["model"]})
        settings.save_named_chat_service(service_b, {
            **common, "base_url": "https://b.example.invalid/v1", "display_name": "Fixture B",
            "quick_model": b["model"], "deep_model": b["model"],
        }, create=True)
        store = LocalSandboxStore(tmp_path)
        team = SandboxMultiAgentStore(tmp_path, store.account_id)
        options = {r["model"]: r for r in team.sandbox_cloud_permissions(settings, {})["models"]}
        team.sandbox_cloud_permissions(settings, {**options[a["model"]], "enabled": True})
        team.update_config({"default_research_model": a})
        team.sandbox_cloud_permissions(settings, {**options[b["model"]], "enabled": True})
        wb = SimpleNamespace(root=tmp_path, _profile_lease=lease, _scheduled_market_terminal=object(),
                             _model_settings_store=settings, validation_session=None)

        def config(payload):
            result = Workbench._execute_local_sandbox(wb, "local_sandbox_team_config", payload,
                                                       sandbox_store=store)
            assert result["status"] == "SAVED"
            return result["multi_agent"]
        dispatches = []

        def model(goal, *, payload, runtime, read_only, **_):
            assert read_only and runtime["thread_context"] is payload
            payload["_cloud_grant_check"](*(
                settings.connection_settings() if payload["service_id"] == "default"
                else settings.named_chat_service(payload["service_id"])
            ))
            dispatches.append(payload["model"])
            return {"status": "SUCCESS", "model": payload["model"], "reply": "研究完成"}

        monkeypatch.setattr(agent, "run_configured_sandbox_agent_turn", model)

        def run():
            dispatches.clear()
            return Workbench._run_scheduled_research(wb, store, team, settings, {"goal": "只读研究"})

        bound = team.bind_research_context(settings, explicit=options[b["model"]], weixin=True)
        assert bound["model"] == b["model"] and bound["model_route"]["rationale"] == "EXPLICIT_ROUTE"
        invalid = team.bind_research_context(settings, explicit={**options[b["model"]], "connection_id": "stale"},
                                             weixin=True)
        assert invalid["model"] == a["model"] and invalid["model_route_issue"] == "SANDBOX_RESEARCH_MODEL_UNAVAILABLE"
        config({"default_chat_model": b})
        assert team.bind_cloud_context(settings, {})["model"] == b["model"]
        assert team.status()["default_research_model"] == a
        first = run()
        assert dispatches == [a["model"]]
        assert first["model_route"] == {**options[a["model"]], "rationale": "ACCOUNT_RESEARCH_PREFERENCE"}

        team.sandbox_cloud_permissions(settings, {**options[a["model"]], "enabled": False})
        rejected = run()
        assert rejected["error_code"] == "SANDBOX_REMOTE_CONTEXT_NOT_AUTHORIZED" and not dispatches
        assert config({"research_backup_model": b})["default_chat_model"] == b
        reopened = SandboxMultiAgentStore(tmp_path, store.account_id).status()
        assert reopened["default_chat_model"] == b and reopened["default_research_model"] == a
        assert reopened["research_backup_model"] == b
        grants = Workbench._execute_local_sandbox(wb, "local_sandbox_cloud_grant", {}, sandbox_store=store)
        assert grants["grants"] == [{**options[b["model"]], "weixin": True}]
        recovered = run()
        assert dispatches == [b["model"]]
        assert recovered["model_route"] == {**options[b["model"]], "rationale": "EXPLICIT_RESEARCH_BACKUP"}
        assert recovered["model_route_issue"] == rejected["error_code"]


@pytest.mark.parametrize("case", ["correct", "swapped", "missing_time", "scenario"])
def test_quote_evidence_is_rendered_per_security_and_never_writes_ledger(tmp_path, case):
    from aq_next.local_sandbox_paper import LocalSandboxStore

    ledger = LocalSandboxStore(tmp_path)
    ledger.enable(initial_cash="100000.00")
    original = ledger.path.read_bytes()
    stamp = "2026-12-08T14:30:00+08:00"

    class Quotes:
        def query_quotes(self, symbols):
            assert symbols == ["000001.SZ", "601899.SH"]
            return {"items": [
                {"symbol": "000001.SZ", "last_price": "10.12", "observed_at": stamp, "source_id": "fixture-A"},
                {"symbol": "601899.SH", "last_price": "21.56", "source_id": "fixture-B",
                 **({} if case == "missing_time" else {"observed_at": stamp})},
            ]}

    goal = "查询两股；用户条件止损价 9 元"
    reply = {
        "correct": "000001.SZ 现价 10.12 元；601899.SH 参考价 21.56 元。",
        "swapped": "000001.SZ 现价 21.56 元；601899.SH 参考价 10.12 元。",
        "missing_time": "000001.SZ 参考价 10.12 元；601899.SH 参考价 21.56 元。",
        "scenario": "000001.SZ 目标价 21.56 元；用户条件止损价 9 元；601899.SH 参考价 21.56 元。",
    }[case]
    turn = agent.run_sandbox_agent_turn(
        goal, llm_invoker=_sequence(_call("pingan_quotes", symbols=["000001.SZ", "601899.SH"]), _answer(reply)),
        pingan_client=Quotes(), read_only=True,
    )
    assert ledger.path.read_bytes() == original
    assert not ledger.status()["orders"] and not ledger.status()["fills"]
    if case == "swapped":
        assert turn["detail"] == "AGENT_EVIDENCE_MISMATCH"
        assert "21.56" not in turn["reply"] and not turn.get("quote_evidence")
    else:
        assert turn["status"] == "SUCCESS"
        assert turn["quote_evidence"][0] == {"symbol": "000001.SZ", "value": "10.12", "quote_field": "last_price",
                                             "source_id": "fixture-A", "observed_at": stamp}
        assert "000001.SZ 最新参考价 10.12 元（fixture-A，" + stamp in turn["reply"]
        if case == "missing_time":
            assert "报价时点未核实" in turn["reply"] and "21.56" not in turn["reply"]
            assert "601899.SH" not in turn["verified_prices"]
        else:
            assert "601899.SH 最新参考价 21.56 元（fixture-B，" + stamp in turn["reply"]
        if case == "scenario":
            assert "假设价位（非行情）：000001.SZ 目标价 21.56 元" in turn["reply"]
            assert "用户条件（非行情）：用户条件止损价 9 元" in turn["reply"]
