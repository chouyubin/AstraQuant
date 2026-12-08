import pytest

from aq_next.local_sandbox_paper import LocalSandboxError, LocalSandboxStore
from aq_next.sandbox_chat_router import bind_sandbox_thread_followup, dispatch_sandbox_chat
from aq_next.sandbox_multi_agent import SandboxMultiAgentStore


@pytest.fixture
def console(tmp_path):
    account = "followup-test"
    sandbox = LocalSandboxStore(tmp_path, account)
    sandbox.enable(initial_cash="100000.00")
    team = SandboxMultiAgentStore(tmp_path, account)

    def forbidden_model(*args, **kwargs):
        pytest.fail("A deterministic order must not call a model")

    def dispatch(message, *, previous=None, **options):
        return dispatch_sandbox_chat(
            sandbox_store=sandbox, team_store=team, profile_root=tmp_path,
            allow_network_quotes=False, llm_invoker=forbidden_model,
            thread_context={"previous_sandbox_result": previous},
            payload={"message": message, **options},
        )

    return sandbox, team, dispatch


@pytest.mark.parametrize("message", ["两只分别购买100股", "这两只分别买入100股，限价10元", "这两只各买入100股，限价10元", "每只买入100股"])
def test_stages_previous_watchlist_in_one_card_at_a_time(console, message):
    sandbox, team, dispatch = console
    team.add_watchlist_items([
        {"symbol": "002023.SZ", "name": "海特高新"},
        {"symbol": "601899.SH", "name": "紫金矿业"},
    ])
    status = dispatch("当前自选有哪些")
    symbols = [item["symbol"] for item in status["watchlist_reference"]]
    assert set(symbols) == {"002023.SZ", "601899.SH"}
    team.remove_watchlist_items(symbols)
    team.add_watchlist_items([{"symbol": "600519.SH", "name": "贵州茅台"}])

    first = dispatch(message, previous=status, symbol="600519.SH")
    assert first["kind"] == "ACTION_CONFIRM"
    assert (first["order"]["symbol"], first["order"]["side"], first["order"]["quantity"]) == (symbols[0], "BUY", 100)
    assert sandbox.status()["orders"] == []
    assert first["order"]["limit_price"] == ("10" if "限价" in message else None)

    card = {"evidence": {"sandbox_chat_result": {**first, "command_key": "first-card"}}}
    with pytest.raises(LocalSandboxError, match="当前会话"):
        bind_sandbox_thread_followup(first["resume"], [card], team.account_id)

    submit = sandbox.submit_order({**first["order"], "limit_price": "10", "reference_price": "10",
                                   "command_key": "confirm-1"})
    receipt = {"kind": "ACTION_RECEIPT", "action": "order_submitted", "chat_command_key": "first-card"}
    unrelated_card = {"evidence": {"sandbox_chat_result": {"kind": "ACTION_CONFIRM", "command_key": "other-card"}}}
    rows = [card, unrelated_card, {"evidence": {"sandbox_chat_result": receipt}}]
    with pytest.raises(LocalSandboxError, match="当前会话"):
        bind_sandbox_thread_followup(first["resume"], rows[1:], team.account_id)
    with pytest.raises(LocalSandboxError, match="当前会话"):
        bind_sandbox_thread_followup(first["resume"], rows, "different-account")
    continuation = bind_sandbox_thread_followup(first["resume"], rows, team.account_id)
    second = dispatch(**continuation)
    assert second["kind"] == "ACTION_CONFIRM"
    assert (second["order"]["symbol"], second["order"]["side"], second["order"]["quantity"]) == (symbols[1], "BUY", 100)
    assert "resume" not in second
    assert [order["order_id"] for order in sandbox.status()["orders"]] == [submit["order"]["order_id"]]


def test_relative_buy_requests_clarification_for_missing_context_or_count(console):
    sandbox, team, dispatch = console
    team.add_watchlist_items([{"symbol": "002023.SZ", "name": "海特高新"}])
    status = dispatch("当前自选有哪些")
    for message, previous, hint in [
        ("两只分别购买100股", None, "当前会话查询自选"),
        ("两只分别购买100股", {"kind": "SINGLE", "watchlist_reference": status["watchlist_reference"]}, "当前会话查询自选"),
        ("两只分别购买100股", status, "上一条自选列表有 1 只"),
        ("两只购买100股", status, "明确每只股票"),
    ]:
        reply = dispatch(message, previous=previous, symbol="002023.SZ")
        assert reply["kind"] == "STATUS"
        assert hint in reply["summary"]
    assert sandbox.status()["orders"] == []


def test_named_purchase_with_chinese_share_count_uses_standard_confirmation(console):
    sandbox, _, dispatch = console
    result = dispatch("购买海特高新一百股", symbol="601899.SH")
    assert result["kind"] == "ACTION_CONFIRM"
    assert (result["order"]["symbol"], result["order"]["side"], result["order"]["quantity"]) == ("002023.SZ", "BUY", 100)
    assert dispatch("购买海特高新零股")["kind"] == "STATUS"
    assert dispatch("购买海特高新一百五股")["kind"] == "STATUS"
    assert sandbox.status()["orders"] == []
