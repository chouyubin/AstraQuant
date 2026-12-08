import json
import re

import pytest

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.sandbox_chat_router import dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


SYMBOLS = ("002023.SZ", "601899.SH")
REFUSAL = "现有数据不足，无法提供本轮策略。"


@pytest.fixture
def console(tmp_path):
    sandbox = LocalSandboxStore(tmp_path, "intent-ux")
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, "intent-ux")
    team.add_watchlist_items([{"symbol": symbol, "name": name}
                              for symbol, name in zip(SYMBOLS, ("海特高新", "紫金矿业"))])

    def unexpected_model(*args):
        pytest.fail("确定性路由不应调用模型")

    def dispatch(message, *, model=unexpected_model, resolver=None, previous=None, **payload):
        return dispatch_sandbox_chat(
            sandbox_store=sandbox, team_store=team, profile_root=tmp_path, resolver=resolver,
            allow_network_quotes=False, llm_invoker=model,
            thread_context={"previous_sandbox_result": previous},
            payload={"message": message, **payload},
        )

    return sandbox, team, dispatch


@pytest.mark.parametrize("message", [
    "清空自选会怎么样", "清空自选什么意思", "想了解清空自选的影响", "清空自选有什么影响？",
    "如果清空自选会怎样", "先不要清空自选", "我刚才提到清空自选", "开启自动盯盘；先不要清空自选",
])
def test_discussing_watchlist_clear_does_not_change_items_or_receipts(console, message):
    _, team, dispatch = console
    before = team.status()
    reply = dispatch(message)
    assert reply["kind"] == "STATUS"
    assert "全部标的移出自选列表" in reply["summary"]
    after = team.status()
    for key in ("watchlist_items", "action_receipts", "autopilot"):
        assert after[key] == before[key]


@pytest.mark.parametrize("message", ["清空自选", "请直接清空当前自选股！", "把自选里的所有股票都移除"])
def test_explicit_watchlist_clear_records_removal(console, message):
    _, team, dispatch = console
    count = len(team.status()["action_receipts"])
    confirm = dispatch(message, thread_id="clear-thread")
    assert confirm["kind"] == "ACTION_CONFIRM" and confirm["action"] == "clear_watchlist"
    assert len(team.status()["watchlist_items"]) == 2
    reply = dispatch("确认清空自选", thread_id="clear-thread", previous=confirm)
    assert reply["kind"] == "ACTION_RECEIPT"
    after = team.status()
    assert after["watchlist_items"] == []
    assert len(after["action_receipts"]) == count + 1


def test_relative_orders_get_actionable_clarification_before_symbol_lookup(console):
    sandbox, _, dispatch = console
    previous = dispatch("当前自选有哪些")

    first = dispatch("第一只买100股，第二只先等等", previous=previous, resolver=object(), symbol=SYMBOLS[1])
    assert first["kind"] == "STATUS"
    assert "证券简称或代码" in first["summary"] and "一次只提交一只" in first["summary"]
    assert "未在 A 股目录识别" not in first["summary"]
    sell = dispatch("两只分别卖出100股", previous=previous, resolver=object())
    assert sell["kind"] == "STATUS"
    assert "持仓为空" in sell["summary"] and "可卖股数" in sell["summary"]
    assert "order" not in first and "order" not in sell and sandbox.status()["orders"] == []


def model_for(*, invalid_symbols=(), invalid_response=REFUSAL):
    def model(role, system, prompt, *args):
        if role == "synthesizer":
            symbol = re.search(r"只研究 .*?（([0-9]{6}\.[A-Z]+)）", prompt)
            symbol = symbol[1] if symbol else SYMBOLS[0]
            if symbol in invalid_symbols:
                return {"content": invalid_response}
            data = {"action": "HOLD", "symbol": symbol, "confidence": 0.8,
                    "rationale": "观察量价变化", "thesis": "等待放量确认"}
        elif role == "portfolio_synthesizer":
            data = {"summary": "组合继续观察。", "allocations": [
                {"symbol": symbol, "target_position_pct": 10, "reason": "测试排序"} for symbol in SYMBOLS
            ]}
        else:
            return {"content": "上游研究报告"}
        return {"content": json.dumps(data, ensure_ascii=False)}

    return model


@pytest.mark.parametrize("invalid_response", [REFUSAL, '{"rationale": "缺少决策"}', '{"action": "UNKNOWN"}'])
def test_invalid_chief_content_saves_research_but_never_writes_a_strategy(console, invalid_response):
    sandbox, team, dispatch = console
    symbol = SYMBOLS[0]
    for existing in (False, True):
        if existing:
            team.upsert_symbol_strategy(symbol, {"status": "PAUSED", "thesis": "既有策略"})
        old_cards = team.status()["symbol_strategies"]
        result = dispatch("请制定策略", symbols=[symbol], model=model_for(
            invalid_symbols=(symbol,), invalid_response=invalid_response,
        ))
        run = result["run"]
        assert result["kind"] == "TEAM"
        assert "本轮未生成策略卡" in result["summary"]
        assert run["decision"]["action"] == "HOLD" and run["decision"]["structured_parsed"] is False
        assert run["roles"][-1]["content"] == invalid_response
        assert run["roles"][0]["content"] == "上游研究报告"
        assert team.status()["recent_runs"][-1]["run_id"] == run["run_id"]
        assert team.status()["symbol_strategies"] == old_cards
        assert result["proposal"] is None and sandbox.status()["orders"] == []


def test_structured_hold_can_create_active_card(console):
    _, team, dispatch = console
    result = dispatch("请制定策略", symbols=[SYMBOLS[0]], model=model_for())
    run = result["run"]
    assert run["decision"]["action"] == "HOLD" and run["decision"]["structured_parsed"] is True
    assert run["strategy_card"] == team.status()["symbol_strategies"][SYMBOLS[0]]
    assert run["strategy_card"]["status"] == "ACTIVE"
    assert result["proposal"] is None


@pytest.mark.parametrize("invalid_symbols", [(SYMBOLS[0],), SYMBOLS])
def test_portfolio_only_persists_stocks_with_structured_strategy(console, invalid_symbols):
    sandbox, team, dispatch = console
    team.upsert_symbol_strategy(SYMBOLS[0], {"status": "PAUSED", "thesis": "既有策略"})
    old = team.status()["symbol_strategies"][SYMBOLS[0]]
    result = dispatch("请制定策略", symbols=list(SYMBOLS), model=model_for(invalid_symbols=invalid_symbols))
    assert result["kind"] == "PORTFOLIO"
    assert "未形成" in result["summary"] or "未生成" in result["summary"]
    cards = team.status()["symbol_strategies"]
    assert cards[SYMBOLS[0]] == old
    assert (SYMBOLS[1] in cards) == (SYMBOLS[1] not in invalid_symbols)
    for stock in result["run"]["stocks"]:
        assert ("strategy_card" in stock) == (stock["symbol"] not in invalid_symbols)
    assert sandbox.status()["orders"] == []
