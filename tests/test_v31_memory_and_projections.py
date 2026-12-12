"""Local-ledger and owned-conversation contracts for QuantVista v3.1 Batch 1A."""

from datetime import datetime, timedelta
from decimal import Decimal
import json

import pytest

from aq_next import local_sandbox_paper, sandbox_chat_router, sandbox_session_dispatcher
from aq_next.home_conversation import internal_command_key
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.sandbox_execution_quote import SandboxExecutionLevel, SandboxExecutionQuote
from aq_next.sandbox_multi_agent import _sandbox_thread_model_context
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.unified_memory import assemble_unified_memory
from aq_next.workbench import Workbench


SYMBOL = "603992.SH"
NAME = "松霖科技"
SESSION = datetime.fromisoformat("2026-12-04T10:00:00+08:00")


@pytest.fixture
def workspace(tmp_path, monkeypatch):
    market_now = local_sandbox_paper._market_now
    monkeypatch.setattr(local_sandbox_paper, "_market_now", lambda value=None: market_now(value or SESSION))
    monkeypatch.setattr(local_sandbox_paper, "_today_str", lambda: SESSION.date().isoformat())
    with ProfileLease.acquire(tmp_path) as lease:
        bench = Workbench(tmp_path, profile_lease=lease)
        monkeypatch.setattr(bench, "_sync_local_sandbox_autopilot", lambda *_: False)
        sandbox, team, settings = bench._sandbox_ui_stores()
        sandbox.enable(initial_cash="100000.00")
        account_id = bench._sandbox_thread_account(sandbox)
        binding = {"account_id": account_id, "thread_id": bench.strategy_store.create_home_thread(account_id=account_id)["thread_id"]}
        yield bench, sandbox, team, settings, binding


def _submit(workspace, *, weixin=False):
    bench, sandbox, _, _, binding = workspace
    card_key = "v31-order-card"
    card = {**binding, "command": "SANDBOX-" + internal_command_key(card_key)}
    order = {"symbol": SYMBOL, "side": "BUY", "quantity": 200, "limit_price": "8.00"}
    assert bench.strategy_store.claim_sandbox_home_thread(**card, message=f"买入{NAME} 200 股", request_options={}) is None
    bench.strategy_store.complete_sandbox_home_thread(
        **card, result={"kind": "ACTION_CONFIRM", "action": "order", "order": order,
                        "symbol_name": NAME, "summary": f"确认买入{NAME}"},
    )
    if weixin:
        result = bench._personal_weixin_submit(sandbox, binding["thread_id"], card_key, card_key, order)
        bench._record_personal_weixin_reply(sandbox, binding["thread_id"], card_key,
                                           message=f"买入{NAME} 200 股", reply=result["summary"], receipt=True)
    else:
        result = bench._sandbox_thread_submit({**order, "thread_id": binding["thread_id"],
                                               "chat_command_key": card_key, "command_key": "v31-submit"}, sandbox)
    assert result["kind"] == "ACTION_RECEIPT"
    assert result["last_listed_items"] == [{"symbol": SYMBOL, "name": NAME}]
    return result


def _chat(workspace, message, *, key="v31-follow-up", weixin=False):
    bench, sandbox, team, settings, binding = workspace
    return bench._sandbox_thread_dispatch(
        {"thread_id": binding["thread_id"], "command_key": key, "message": message,
         "allow_network_quotes": False, "market_hint": {"symbol": "600000.SH"}},
        sandbox, team, settings, weixin_pending=[] if weixin else None,
    )


@pytest.mark.parametrize("weixin,message", [(False, "对此股你有没有什么推荐的策略"), (True, "这只股怎么操作")])
def test_submitted_order_is_the_focus_for_the_next_research_turn(workspace, monkeypatch, weixin, message):
    bench, _, _, _, binding = workspace
    _submit(workspace, weixin=weixin)
    observed = {}

    def research(items, request, runtime, *_):
        observed.update(items=items, context=runtime["thread_context"], request=request)
        return {"kind": "TEAM", "summary": "已进入策略研究", "run": {"symbol": items[0]["symbol"]}}

    def unexpected_dispatch(*args, **kwargs):
        pytest.fail("这条指代研究应由确定性路由绑定标的")

    monkeypatch.setattr(sandbox_chat_router, "_run_research", research)
    monkeypatch.setattr(sandbox_session_dispatcher, "predict_dispatch", unexpected_dispatch)
    workspace_memory = bench._sandbox_memory_workspace({})
    assert workspace_memory["working_memory_thread_id"] == binding["thread_id"]
    assert workspace_memory["working_memory"]["focused_symbol"] == SYMBOL
    reply = _chat(workspace, message, weixin=weixin)
    active = observed["context"]["working_memory"]["active_symbols"]
    assert {key: active[0][key] for key in ("symbol", "name", "source")} == {
        "symbol": SYMBOL, "name": NAME, "source": "order_submitted",
    }
    assert datetime.fromisoformat(active[0]["at"])
    assert observed["context"]["dispatch_context"]["last_listed_items"][0]["symbol"] == SYMBOL
    assert [row["symbol"] for row in observed["items"]] == [SYMBOL]
    assert observed["request"]["suppress_proposals"] is True
    assert reply["kind"] == "TEAM" and reply["run"]["symbol"] == SYMBOL


def test_batch3_entity_focus_is_independent(tmp_path):
    from types import SimpleNamespace
    from aq_next.unified_memory import project_working_memory

    evidence = [{"kind": "SINGLE", "symbol": SYMBOL}, {"task": {"task_id": "TASK-00000001"}},
                {"rule": {"rule_id": "ALERT-00000002"}}, {"order": {"order_id": "SBX-3"}},
                {"dispatch_task_id": "DISP-00000004"}]
    history = {"thread": {}, "next_cursor": None, "items": [
        {"evidence": row, "created_at": SESSION.isoformat()} for row in evidence]}
    focus = project_working_memory(SimpleNamespace(profile=tmp_path), account_id="sandbox", thread_id="test", history=history)
    assert focus["last_research_symbol"] == SYMBOL
    assert focus["last_dispatch_id"] == "DISP-00000004"
    assert focus["active_task_ref"] == "DISP-00000004"
    assert focus["last_scheduled_task_id"] == "TASK-00000001"
    assert focus["last_alert_id"] == "ALERT-00000002" and focus["last_order_id"] == "SBX-3"


def test_recent_order_query_reads_actual_partial_fill_without_resubmitting(workspace):
    _, sandbox, _, _, _ = workspace
    placed = _submit(workspace)
    assert placed["status"] == "PENDING" and placed["order"]["filled_quantity"] == 0
    pending = _chat(workspace, "刚下的单成交了吗", key="v31-before-fill")
    assert pending["status"] == "PENDING" and pending["remaining_quantity"] == 200
    event_time = SESSION + timedelta(seconds=1)
    quote = SandboxExecutionQuote(SYMBOL, "TEST_BOOK", event_time, SESSION.date(), "CONTINUOUS_AM", "PARTIAL-V31",
                                  ask=SandboxExecutionLevel(Decimal("8.00"), 100))
    sandbox.update_price_and_match(symbol=SYMBOL, execution_quote=quote, now_dt=event_time)
    snap = sandbox.status()
    order = snap["orders"][0]
    assert snap["account_mode"] == "PAPER" and snap["ledger_authority"] == "LOCAL_SANDBOX"
    assert snap["broker_locked"] is True and snap["broker_enabled"] is snap["live_enabled"] is False
    assert snap["pause_semantics"] == "RUNNING"
    assert order["state"] == "PENDING" and order["display_state"] == "PARTIAL_FILLED"
    assert order["external_order_id"] is None and order["transport_status"] == "ACKNOWLEDGED"
    assert snap["positions"][0]["name"] == NAME
    assert sandbox.analytics_state()["orders"][0]["state"] == "PENDING"
    assert "display_state" not in sandbox.analytics_state()["orders"][0]

    reply = _chat(workspace, "刚才那笔成交了吗")
    assert reply["order_id"] == placed["order"]["order_id"]
    assert reply["status"] == "PARTIAL_FILLED" and reply["remaining_quantity"] == reply["filled_quantity"] == 100
    assert reply["read_only"] and "部分成交" in reply["summary"]
    assert sandbox.status()["orders"] == [order]

    paused = sandbox.pause()
    assert paused["pause_semantics"] == "PAUSED_KEEP_OPEN_ORDERS"
    assert paused["orders"][0]["display_state"] == "PARTIAL_FILLED"
    sandbox.cancel_order(order["order_id"])
    cancelled = _chat(workspace, "上一笔委托状态", key="v31-after-cancel")
    assert cancelled["status"] == "PARTIAL_CANCELLED" and cancelled["remaining_quantity"] == 100
    assert cancelled["order_id"] == order["order_id"] and len(sandbox.status()["orders"]) == 1


def test_cold_reopen_projects_legacy_receipt_behind_the_summary(workspace):
    bench, _, _, _, binding = workspace
    store = bench.strategy_store
    legacy = {"kind": "ACTION_RECEIPT", "action": "order_submitted", "summary": "沙盒委托已受理",
              "order": {"symbol": SYMBOL, "side": "BUY", "order_id": "SBX-O-0000000000000001"}}
    command = {**binding, "command": "SANDBOX-LEGACY-ORDER"}
    store.claim_sandbox_home_thread(**command, message="确认买入松霖科技 100 股。", request_options={})
    store.complete_sandbox_home_thread(**command, result=legacy)
    rows = store.open_home_thread(**binding)["items"]
    store.save_home_thread_summary(**binding, through_message_id=rows[-1]["message_id"], summary="委托已受理。")

    reopened = StrategyWorkspaceStore(bench.root, profile_lease=store._profile_lease)
    memory = assemble_unified_memory(reopened, profile_root=bench.root, **binding)
    assert memory["recent_messages"] == []
    working = memory["working_memory"]
    assert working["focused_symbol"] == SYMBOL
    assert working["recent_order_refs"] == [{**legacy["order"], "name": NAME, "at": rows[-1]["created_at"]}]
    assert working["active_symbols"][0]["source"] == "order_submitted"


def test_model_and_dispatcher_receive_bounded_working_context(workspace, monkeypatch):
    bench, _, _, _, binding = workspace
    receipt = _submit(workspace)
    memory = assemble_unified_memory(bench.strategy_store, profile_root=bench.root, **binding)
    rows = memory["recent_messages"] + [
        {"evidence": {"sandbox_chat_result": {"kind": kind, "summary": f"摘要 {kind}"}}}
        for kind in ("TEAM", "SCHEDULED_TASK", "STATUS")
    ]
    rows.append({"evidence": {"sandbox_chat_result": {"kind": "SINGLE", "turn": {
        "connection_id": "other", "model": "other", "user_message": "其他模型的问题", "reply": "其他模型的回答",
    }}}})
    _, history = _sandbox_thread_model_context({"messages": rows}, {"connection_id": "local", "model": "qwen"})
    assert len(history) == 4 and f"[ACTION_RECEIPT {SYMBOL}]" in history[0]["content"]
    assert all(kind in row["content"] for kind, row in zip(("TEAM", "SCHEDULED_TASK", "STATUS"), history[1:]))

    projected = sandbox_session_dispatcher.build_dispatch_context({"unified_memory": memory}, {})
    messages = sandbox_session_dispatcher.build_messages("对此股怎么看", projected)
    working = json.loads(messages[-1]["content"])["context"]["working_memory"]
    assert working["focused_symbol"] == SYMBOL and working["active_symbols"] == [{"symbol": SYMBOL, "name": NAME}]
    assert working["recent_order_refs"][0]["order_id"] == receipt["order"]["order_id"]

    monkeypatch.setattr(sandbox_chat_router, "_run_research", lambda items, *args: {
        "kind": "TEAM", "summary": "已绑定", "symbols": [item["symbol"] for item in items],
    })
    short = _chat(workspace, "这两只股怎么操作", key="v31-missing-one")
    assert short["kind"] == "STATUS" and "请明确" in short["summary"]
    explicit = _chat(workspace, "这只股先看看紫金矿业怎么操作", key="v31-explicit")
    assert explicit["symbols"] == ["601899.SH"]
    pair = _chat(workspace, "这两支股怎么操作", key="v31-pair")
    assert pair["symbols"] == ["601899.SH", SYMBOL]
