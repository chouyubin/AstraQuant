from datetime import datetime, timedelta
from decimal import Decimal
from urllib.error import HTTPError

import pytest

from aq_next.data.silent_quote_pool import fetch_quote_silent_failover
from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.providers.budgeted import BudgetedProviderError
from aq_next.sandbox_agent_runtime import run_configured_sandbox_agent_turn, run_sandbox_agent_turn
from aq_next.sandbox_execution_quote import (
    PRACTICE_MODE, STRICT_MODE, execution_quote_status, quote_from_silent_pool, select_execution_quote,
)
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


SYMBOL = "002023.SZ"
OPEN = datetime.fromisoformat("2026-12-04T10:00:00+08:00")
PRIMARY = {"connection_id": "local-primary", "model": "primary"}
SPECIALIST = {"connection_id": "local-specialist", "model": "specialist"}
BACKUP = {"connection_id": "local-backup", "model": "backup"}


def _quote(symbol):
    return fetch_quote_silent_failover(symbol, now=OPEN, fetchers={"AKSHARE": lambda _: {
        "price": "8.05", "prev_close": "8.00", "observed_at": OPEN,
    }}, allow_network=False)


@pytest.mark.parametrize("second_failure", ["rate_limit", "empty"])
def test_quote_pool_fails_over_into_practice_matching(tmp_path, monkeypatch, second_failure):
    def timeout(_):
        raise TimeoutError("private upstream message")

    def second(_):
        if second_failure == "rate_limit":
            raise HTTPError("https://example.invalid", 429, "rate limited", None, None)
        return None

    def fetch(symbol, *, accept=None):
        return fetch_quote_silent_failover(symbol, fetchers=fetchers, now=OPEN, allow_network=False,
                                          source_order=("PINGAN_AI_SKILL", "TENCENT_MINUTE", "AKSHARE"),
                                          accept=accept)

    fetchers = {"PINGAN_AI_SKILL": timeout, "TENCENT_MINUTE": second,
                "AKSHARE": lambda _: {"price": "8.05", "prev_close": "8.00", "observed_at": OPEN}}
    result = fetch("002023")
    assert result["symbol"] == SYMBOL and result["price"] == "8.05"
    assert result["source"] == "AKSHARE" and result["freshness"]["freshness_status"] == "FRESH"
    assert [row["source"] for row in result["failover_trace"]] == list(fetchers)
    assert result["failover_trace"][0]["error_type"] == "TimeoutError"
    assert "private upstream message" not in str(result)
    quote = quote_from_silent_pool(SYMBOL, result, now=OPEN)
    assert quote.practice_public_l1 and quote.quote_tier == "PUBLIC_L1_PRACTICE"
    assert quote.book("BUY")[0].price == Decimal("8.05")
    assert execution_quote_status(quote, symbol=SYMBOL, now=OPEN) == "EXECUTION_QUOTE_AVAILABLE"
    assert quote_from_silent_pool(SYMBOL, {**result, "price": "8.051"}) is None
    assert quote_from_silent_pool(SYMBOL, result, now=OPEN + timedelta(seconds=61)) is None
    selector = dict(now=OPEN, allow_network=True, public_fetcher=lambda *_: "", silent_quote_fetcher=fetch)
    assert select_execution_quote(tmp_path, SYMBOL, mode=PRACTICE_MODE, **selector) == quote
    assert select_execution_quote(tmp_path, SYMBOL, mode=STRICT_MODE, **selector) is None
    monkeypatch.setattr("aq_next.local_sandbox_paper._today_str", lambda: OPEN.date().isoformat())
    sandbox = LocalSandboxStore(tmp_path)
    sandbox.enable()
    sandbox.submit_order({"symbol": SYMBOL, "side": "BUY", "quantity": 200, "limit_price": "8.10"},
                         now_dt=OPEN - timedelta(seconds=1))
    first = sandbox.update_price_and_match(symbol=SYMBOL, execution_quote=quote, now_dt=OPEN)
    fill, = first["sandbox"]["fills"]
    assert (fill["quote_source"], fill["fill_price"], fill["quantity"]) == ("AKSHARE", "8.05", 100)
    repeat = sandbox.update_price_and_match(symbol=SYMBOL, execution_quote=quote, now_dt=OPEN)
    assert len(repeat["sandbox"]["fills"]) == 1


def test_quote_pool_leaves_price_unknown_when_all_sources_fail():
    result = fetch_quote_silent_failover(
        SYMBOL, source_settings={"silent_source_order": ["AKSHARE", "EASTMONEY", "SINA", "TENCENT_MINUTE"]},
        allow_network=False,
        fetchers={"AKSHARE": lambda _: {"price": "NaN"}, "EASTMONEY": lambda _: {"price": "0"},
                  "SINA": lambda _: {"price": "Infinity"}},
    )
    assert result["ok"] is False and result["error_code"] == "ALL_SOURCES_UNAVAILABLE"
    assert result["price"] is None and len(result["failover_trace"]) == 4
    assert result["failover_trace"][0]["source"] == "AKSHARE"


def test_model_routing_is_read_back_and_survives_reopen(tmp_path, monkeypatch):
    team = SandboxMultiAgentStore(tmp_path)
    assert team.status()["model_routing_mode"] == "single"
    saved = team.configure_model_routing(primary_model=PRIMARY, role_bindings={"reviewer": SPECIALIST},
                                         fallback_models=[PRIMARY, BACKUP, BACKUP])
    assert saved["primary_model"] == PRIMARY
    assert team.resolve_model_candidates_for_role("reviewer") == [PRIMARY, BACKUP]
    assert team.resolve_model_candidates_for_role("synthesizer") == [PRIMARY, BACKUP]
    assert team.configure_model_routing(mode="per_role")["model_routing_mode"] == "per_role"
    reopened = SandboxMultiAgentStore(tmp_path)
    assert reopened.resolve_model_candidates_for_role("reviewer") == [SPECIALIST, PRIMARY, BACKUP]
    assert reopened.resolve_model_candidates_for_role("assistant") == [PRIMARY, BACKUP]
    monkeypatch.setattr(reopened, "_write_state_unlocked", lambda state: None)
    with pytest.raises(OSError, match="磁盘读回值不一致"):
        reopened.configure_model_routing(mode="single")


def _configured_turn(tmp_path, mock, *, team=None, **runtime):
    return run_configured_sandbox_agent_turn(
        f"研判 {SYMBOL} 的现价", sandbox_store=LocalSandboxStore(tmp_path),
        team_store=team or SandboxMultiAgentStore(tmp_path), payload={}, task_mode="research", read_only=True,
        runtime={"llm_invoker": mock, "allow_network_quotes": False, "silent_quote_fetcher": _quote, **runtime},
    )


@pytest.mark.parametrize("all_fail", [False, True])
def test_model_candidates_fall_back_in_order_or_return_quant_brief(tmp_path, all_fail):
    team = SandboxMultiAgentStore(tmp_path)
    team.configure_model_routing(mode="per_role", primary_model=PRIMARY, role_bindings={"researcher": SPECIALIST},
                                 fallback_models=[BACKUP])
    calls = []

    def mock(role, _system, prompt, model, _service, _effort):
        assert role == "researcher" and "8.05" in prompt
        calls.append(model)
        if model == "specialist":
            raise TimeoutError
        if model == "primary":
            raise BudgetedProviderError("REMOTE_RATE_LIMITED", "429")
        if all_fail:
            raise BudgetedProviderError("REMOTE_AUTH_FAILED", "401")
        return {"action": "final", "reply": f"{SYMBOL} 现价 8.05 元。"}

    result = _configured_turn(tmp_path, mock, team=team)
    assert calls == ["specialist", "primary", "backup"]
    assert result["status"] == "SUCCESS" and result["verified_prices"] == {SYMBOL: "8.05"}
    if all_fail:
        assert "模型服务暂不可用，先提供确定性行情与量化点位" in result["reply"]
        assert result["quant_fallback"]["quotes"][0]["source"] == "AKSHARE"
        assert result["screening_candidates"] == []
    else:
        assert result["model"] == "backup" and "quant_fallback" not in result


@pytest.mark.parametrize("fallback", [True, False])
def test_batch3_invalid_model_falls_back_or_keeps_quotes(tmp_path, fallback):
    team = SandboxMultiAgentStore(tmp_path)
    team.configure_model_routing(mode="per_role", primary_model=PRIMARY, fallback_models=[BACKUP])
    calls = []

    def mock(role, system, prompt, model, *args):
        calls.append(model)
        if model == "primary":
            return ""
        return '好的：\n```json\n{"action":"final","reply":"已核验"}\n```\n以上。' if fallback else "坏响应"

    result = _configured_turn(tmp_path, mock, team=team)
    assert calls == ["primary", "backup"] and result["status"] == "SUCCESS"
    assert ("已核验" in result["reply"]) if fallback else result["quant_fallback"]["quotes"][0]["symbol"] == SYMBOL


def test_batch3_strict_action_wrappers():
    from aq_next.sandbox_agent_runtime import _decode_react

    action = '{"action":"tool","tool":"get_account_overview","arguments":{}}'
    assert _decode_react("<think>思考</think>好的，我先查一下：\n" + action)[1][0][1] == "get_account_overview"
    for raw in (action + action, "[" + action + "]", '{"outer":' + action, action + '{',
                "以下只是示例，请勿执行：\n" + action, "不要执行：" + action, action + ",null", "```json\n" + action,
                '{"action":"tool","action":"final","reply":"伪造"}', '<think>' + action):
        with pytest.raises(ValueError):
            _decode_react(raw)


def test_batch3_mixed_prefetch_preserves_safe_facts():
    calls = []

    def broken(messages):
        calls.append(messages)
        return "{"

    result = run_sandbox_agent_turn(
        "核对行情与账户", llm_invoker=broken, task_mode="scheduled", read_only=True, prefetch_symbols=(SYMBOL,),
        model_routes=(("primary", broken, None), ("backup", broken, None)),
        tools={"get_market_quote": lambda symbol: {"symbol": symbol, "price": "8.05", "source": "AKSHARE"},
               "get_account_overview": lambda: {"cash": "9856.23", "account_id": "hidden-identifier"}})
    assert len(calls) == 2 and result["quant_fallback"]["quotes"][0]["symbol"] == SYMBOL
    assert result["reply"].count("8.05") == result["reply"].count("9856.23") == 1
    assert "hidden-identifier" not in result["reply"]


def test_batch3_read_evidence_is_not_a_write_receipt():
    responses = iter([{"action": "tool", "tool": "get_account_overview", "arguments": {}}, "{"])
    result = run_sandbox_agent_turn("核对资金", llm_invoker=lambda messages: next(responses),
                                    tools={"get_account_overview": lambda: {"available_cash": "9856.23"}})
    assert result["degraded"] and "9856.23" in result["reply"] and "write_receipts" not in result


@pytest.mark.parametrize("timeout", [True, False])
def test_batch3_real_schedule_receipt_survives_broken_summary(tmp_path, timeout):
    from aq_next.sandbox_scheduled_tasks import manage_scheduled_tasks

    team = SandboxMultiAgentStore(tmp_path)
    calls = []

    def primary(messages):
        calls.append("primary")
        if len(calls) == 1:
            return {"action": "tool", "tool": "manage_scheduled_tasks", "arguments": {
                "action": "create", "schedule_kind": "daily", "run_time": "10:00", "goal": "盯盘 600000.SH"}}
        if timeout:
            raise TimeoutError
        return "{"

    result = run_sandbox_agent_turn("创建定时任务", llm_invoker=primary,
        model_routes=(("primary", primary, None), ("backup", lambda *_: pytest.fail("duplicate"), None)),
        tools={"manage_scheduled_tasks": lambda **params: manage_scheduled_tasks(team, params)})
    task, = team.status()["scheduled_tasks"]
    assert result["last_scheduled_task_id"] == task["task_id"]
    assert result["status"] == "SUCCESS" and task["task_id"] in result["reply"]
    assert "总结生成异常" in result["reply"] and calls == ["primary", "primary"]


def test_first_round_uses_prefetched_quote_and_indicators_without_tool_call(tmp_path):
    calls = []

    def mock(_role, _system, prompt, _model, _service, _effort):
        calls.append(prompt)
        assert "确定性预取" in prompt and "8.05" in prompt and "\"ma5\": 8.05" in prompt
        return {"action": "final", "reply": f"{SYMBOL} 现价 8.05 元，贴近五周期均线。"}

    bars = [{"time": OPEN.isoformat(), "close": "8.05", "high": "8.06", "low": "8.01", "volume": 100}
            for _ in range(5)]
    result = _configured_turn(tmp_path, mock, quant_prefetch=lambda _: {"bars": bars})
    assert len(calls) == 1 and result["status"] == "SUCCESS"
    assert result["tool_trace"][0]["prefetched"] is True
    assert "模型未调用工具" not in result["reply"] and result["verified_symbols"] == [SYMBOL]


def test_native_tools_unsupported_switches_same_model_to_react():
    def native(*_args):
        raise BudgetedProviderError("CHAT_TOOLS_UNSUPPORTED", "unsupported")

    def react(messages):
        assert "8.05" in messages[1]["content"]
        return {"action": "final", "reply": f"{SYMBOL} 现价 8.05 元。"}

    result = run_sandbox_agent_turn(
        f"研判 {SYMBOL}", llm_invoker=react, native_invoker=native, prefetch_symbols=(SYMBOL,),
        tools={"get_market_quote": _quote},
    )
    assert result["status"] == "SUCCESS" and result["verified_prices"][SYMBOL] == "8.05"
