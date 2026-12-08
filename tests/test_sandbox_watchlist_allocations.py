from __future__ import annotations

import pytest

from aq_next.local_sandbox_paper import LocalSandboxStore
from aq_next.personal_weixin import PersonalWeixin
from aq_next.sandbox_chat_router import _update_batch_receipt, dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


@pytest.fixture
def sandbox_chat(tmp_path):
    account = "watchlist-allocation-test"
    sandbox = LocalSandboxStore(tmp_path, account)
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, account)
    team.add_watchlist_items([
        {"symbol": "002023.SZ", "name": "海特高新"},
        {"symbol": "601899.SH", "name": "紫金矿业"},
    ])

    def dispatch(message, *, previous=None):
        return dispatch_sandbox_chat(
            sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
            allow_network_quotes=False, llm_invoker=lambda *_a, **_k: pytest.fail("order routing used a model"),
            thread_context={"previous_sandbox_result": previous} if previous is not None else None,
            payload={"thread_id": "allocation-thread", "message": message},
        )

    return sandbox, team, dispatch


def test_explicit_watchlist_scope_uses_current_pool_and_each_allocation(sandbox_chat):
    sandbox, team, dispatch = sandbox_chat
    previous = dispatch("查看自选列表")
    team.remove_watchlist_items(["002023.SZ", "601899.SH"])
    team.add_watchlist_items([{"symbol": "600519.SH", "name": "贵州茅台"},
                              {"symbol": "000001.SZ", "name": "平安银行"}])

    result = dispatch("当前自选池两只分别买入100股，限价10元", previous=previous)
    assert result["kind"] == "ACTION_CONFIRM"
    assert result["order"]["symbol"] == result["per_symbol_results"][0]["symbol"]
    assert {row["symbol"] for row in result["per_symbol_results"]} == {"600519.SH", "000001.SZ"}
    assert result["order"]["quantity"] == 100
    assert {row["symbol"]: row["quantity"] for row in result["per_symbol_results"]} == {
        "600519.SH": 100, "000001.SZ": 100,
    }
    assert result["per_symbol_results"][0]["status"] == "AWAITING_CONFIRMATION"
    assert result["per_symbol_results"][1]["status"] == "NOT_STARTED"
    assert sandbox.status()["orders"] == []


def test_aggregate_share_count_is_conserved_and_impossible_lot_split_is_rejected(sandbox_chat):
    sandbox, _, dispatch = sandbox_chat
    previous = dispatch("当前自选列表")
    impossible = dispatch("两只合计买入100股", previous=previous)
    assert impossible["kind"] == "STATUS"
    assert "100 股无法" in impossible["summary"]
    assert sandbox.status()["orders"] == []

    result = dispatch("自选池两只合计买入300股，限价10元", previous=previous)
    assert result["kind"] == "ACTION_CONFIRM"
    assert [(row["symbol"], row["quantity"]) for row in result["per_symbol_results"]] == [
        ("002023.SZ", 200), ("601899.SH", 100),
    ]
    assert sum(row["quantity"] for row in result["per_symbol_results"]) == 300
    assert sandbox.status()["orders"] == []


def test_retry_failed_batch_targets_only_rejected_symbols(sandbox_chat):
    sandbox, _, dispatch = sandbox_chat
    batch = [
        {"symbol": "002023.SZ", "name": "海特高新", "quantity": 100, "limit_price": "10",
         "status": "AWAITING_CONFIRMATION", "attempts": 0},
        {"symbol": "601899.SH", "name": "紫金矿业", "quantity": 200, "limit_price": "10",
         "status": "NOT_STARTED", "attempts": 0},
    ]
    batch = _update_batch_receipt(batch, {"status": "FILLED", "order": {"symbol": "002023.SZ", "order_id": "O-1"}})
    batch[1]["status"] = "AWAITING_CONFIRMATION"
    batch = _update_batch_receipt(batch, {"status": "REJECTED", "order": {"symbol": "601899.SH", "order_id": "O-2"}})
    previous = {
        "kind": "ACTION_RECEIPT", "action": "order_submitted", "status": "REJECTED",
        "summary": "模拟委托已拒绝。",
        "per_symbol_results": batch,
        "retry_symbols": ["601899.SH"],
    }
    result = dispatch("重试失败项", previous=previous)
    assert result["kind"] == "ACTION_CONFIRM"
    assert result["order"]["symbol"] == "601899.SH"
    assert result["order"]["quantity"] == 200
    assert [(row["symbol"], row["status"]) for row in result["per_symbol_results"]] == [
        ("002023.SZ", "FILLED"), ("601899.SH", "AWAITING_CONFIRMATION"),
    ]
    weixin_reply = PersonalWeixin._chat_reply(object.__new__(PersonalWeixin), {}, "", previous)
    assert "海特高新（002023.SZ）100股：已成交" in weixin_reply
    assert "紫金矿业（601899.SH）200股：被拒绝" in weixin_reply
    assert "重试失败项" in weixin_reply
    assert sandbox.status()["orders"] == []
