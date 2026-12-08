"""Chat replacement drafts use explicit new-order quantity and original owners.

The integration case uses the real Workbench, App, Coordinator, Ledger and
workspace archive with the existing controlled PaperDefault fixture. No model,
market service or real execution account is used.
"""

from copy import deepcopy

import pytest

import test_paper_application_manual_preview as preview_fixtures
from aq_next.home_conversation import (
    PREVIEW_REQUEST_SCHEMA,
    build_preview_proposal,
    parse_home_action,
)
from aq_next.workbench import Workbench


ORDER_ID = "O-0123456789abcdef01234567"


def test_replace_draft_requires_explicit_new_order_quantity_and_preserves_binding():
    for verb in ("改单", "修改订单", "修改委托"):
        parsed = parse_home_action(f"{verb} {ORDER_ID} 新单数量200 限价9.05")
        assert parsed.action_intent is True
        assert parsed.operation == "REPLACE"
        assert parsed.fields == {"order_id": ORDER_ID, "quantity": 200, "limit_price": "9.05"}
        assert parsed.blockers == ()
        assert "新单" in parsed.reply
        assert "已成交" in parsed.reply
        assert build_preview_proposal(
            parsed=parsed, command_key="home-replace-controlled",
            account_id="controlled-account-a", ledger_version=7,
        ) == {
            "schema": PREVIEW_REQUEST_SCHEMA,
            "command_key": "home-replace-controlled",
            "operation": "REPLACE",
            "account_id": "controlled-account-a",
            "expected_ledger_version": 7,
            "order_id": ORDER_ID,
            "quantity": 200,
            "limit_price": "9.05",
        }


def test_ambiguous_replace_text_is_only_clarification_without_executable_fields():
    messages = [
        "改单",
        "改单 新单数量200 限价9.05",
        "改单 O-invalid 新单数量200 限价9.05",
        f"改单 {ORDER_ID} 数量200 限价9.05",
        f"改单 {ORDER_ID} 总数量200 限价9.05",
        f"改单 {ORDER_ID} 剩余量200 限价9.05",
        f"改单 {ORDER_ID} 追加量200 限价9.05",
        f"改单 {ORDER_ID} 新单数量200",
        f"改单 {ORDER_ID} 限价9.05",
        f"改单 {ORDER_ID} 新单数量0 限价9.05",
        f"改单 {ORDER_ID} 新单数量1000000001 限价9.05",
        f"改单 {ORDER_ID} 新单数量{'9' * 1000} 限价9.05",
        f"改单 {ORDER_ID} 新单数量200 限价0",
        f"改单 {ORDER_ID} 新单数量200 限价{'9' * 500}",
        f"改单 {ORDER_ID} 新单数量200 限价9.05；撤单 {ORDER_ID}",
        f"改单 {ORDER_ID} 新单数量200 限价9.05，再买入 CN.SH.600519 数量100 限价9.05",
        f"不要改单 {ORDER_ID} 新单数量200 限价9.05",
        f"可以改单 {ORDER_ID} 新单数量200 限价9.05吗？",
        f"改单 {ORDER_ID} 新单数量200 限价9.05？",
        f"把订单 {ORDER_ID} 改为200股限价9.05",
        f"订单 {ORDER_ID} 改成200股",
        f"改价 {ORDER_ID} 到9.05",
        f"改量 {ORDER_ID} 到200",
    ]
    for message in messages:
        parsed = parse_home_action(message)
        assert parsed.action_intent is True, message
        assert parsed.operation is None, message
        assert parsed.fields is None, message
        assert parsed.reply and parsed.blockers, message
        with pytest.raises(ValueError, match="HOME_ORDER_PARSE_REQUIRED"):
            build_preview_proposal(
                parsed=parsed, command_key="must-not-create-preview",
                account_id="controlled-account-a", ledger_version=7,
            )


def test_replace_direct_aliases_and_incomplete_followup_remain_deterministic():
    for verb in ("改订单", "改委托"):
        parsed = parse_home_action(f"{verb} {ORDER_ID} 新单数量200 限价9.05")
        assert parsed.action_intent is True
        assert parsed.operation == "REPLACE"
        assert parsed.fields == {"order_id": ORDER_ID, "quantity": 200, "limit_price": "9.05"}
        assert parsed.blockers == ()
    for text in (
        "新单数量200 限价9.05",
        f"替换订单 {ORDER_ID} 新单数量200 限价9.05",
    ):
        parsed = parse_home_action(text)
        assert parsed.action_intent is True
        assert parsed.operation is None
        assert parsed.fields is None
        assert parsed.reply and parsed.blockers


def _home_evidence(message):
    return message.get("evidence", {}).get("home_conversation", {})


def test_replace_chat_uses_original_preview_confirm_archive_and_stale_guards(tmp_path, monkeypatch):
    app, profile, lease, _clock = preview_fixtures._create_paper_default_application(tmp_path)
    workbench = Workbench(profile, application=app)
    model_calls, preview_calls, confirm_calls = [], [], []
    original_preview = app.preview_manual_order
    original_confirm = app.confirm_manual_order_preview

    def forbidden_model(*args, **kwargs):
        model_calls.append((args, kwargs))
        raise AssertionError("chat replacement terms must not be model-completed")

    def observe_preview(*, request):
        preview_calls.append(deepcopy(request))
        return original_preview(request=request)

    def observe_confirm(*, request):
        confirm_calls.append(deepcopy(request))
        return original_confirm(request=request)

    monkeypatch.setattr(app.strategy_model_client, "complete", forbidden_model)
    monkeypatch.setattr(app, "preview_manual_order", observe_preview)
    monkeypatch.setattr(app, "confirm_manual_order_preview", observe_confirm)
    try:
        ledger = app._runtime._ledger
        seed_request = preview_fixtures._paper_preview_request(
            app, "chat-replace-seed", "SUBMIT", instrument_id=preview_fixtures.INSTRUMENT,
            side="BUY", quantity=100, limit_price="9.05",
        )
        seed_preview = workbench.execute("manual_order_preview", seed_request)
        assert seed_preview["status"] == "PREVIEW_READY", seed_preview
        seed = workbench.execute(
            "manual_order_preview_confirm",
            preview_fixtures._confirm_request(seed_preview, seed_request["command_key"]),
        )
        assert seed["status"] == "ACCEPTED", seed
        old_order_id = seed["operation_receipt"]["order_id"]
        preview_calls.clear()
        confirm_calls.clear()
        before_chat = ledger.snapshot()
        request = {
            "command_key": "chat-replace-one",
            "message": f"改单 {old_order_id} 新单数量100 限价9.10",
        }
        drafted = workbench.execute("home_chat", request)
        proposal = drafted["action_proposal"]
        assert proposal == {
            "schema": PREVIEW_REQUEST_SCHEMA, "command_key": proposal["command_key"],
            "operation": "REPLACE", "account_id": before_chat["account_id"],
            "expected_ledger_version": before_chat["version"], "order_id": old_order_id,
            "quantity": 100, "limit_price": "9.10",
        }
        assert proposal["command_key"].startswith("HOME-PREVIEW-")
        assert drafted["blockers"] == []
        assert workbench.execute("home_chat", request) == drafted
        assert ledger.snapshot() == before_chat
        assert preview_calls == confirm_calls == model_calls == []

        for number, text in enumerate((
            f"改单 {old_order_id} 数量200 限价9.10",
            f"不要改单 {old_order_id} 新单数量200 限价9.10",
            f"可以改单 {old_order_id} 新单数量200 限价9.10吗？",
            f"改单 {old_order_id} 新单数量200 限价9.10；撤单 {old_order_id}",
        )):
            clarification = workbench.execute("home_chat", {
                "command_key": f"chat-replace-clarify-{number}", "message": text,
            })
            assert clarification["action_proposal"] is None
            assert clarification["blockers"]
        assert ledger.snapshot() == before_chat
        assert preview_calls == confirm_calls == model_calls == []

        cross_account = workbench.execute("manual_order_preview", {
            **proposal, "command_key": "chat-replace-wrong-account", "account_id": "different-account",
        })
        assert cross_account["status"] == "STALE", cross_account
        assert cross_account["error_code"] == "MANUAL_ORDER_PREVIEW_STALE"
        assert ledger.snapshot() == before_chat

        shown = workbench.execute("manual_order_preview", proposal)
        assert shown["status"] == "PREVIEW_READY", shown
        assert shown["operation"] == "REPLACE"
        assert shown["original_terms"]["quantity"] == 100
        assert shown["proposed_terms"]["quantity"] == 100
        assert shown["proposed_terms"]["limit_price"] == "9.10"
        assert ledger.snapshot() == before_chat
        confirmation = preview_fixtures._confirm_request(shown, proposal["command_key"])
        wrong_account = workbench.execute("manual_order_preview_confirm", {
            **confirmation, "expected_account_id": "different-account",
        })
        assert wrong_account["status"] == "STALE", wrong_account
        assert ledger.snapshot() == before_chat

        accepted = workbench.execute("manual_order_preview_confirm", confirmation)
        assert accepted["status"] == "REPLACED", accepted
        after_confirm = ledger.snapshot()
        new_order_id = accepted["operation_receipt"]["order_id"]
        assert after_confirm["orders"][old_order_id]["state"] == "REPLACED"
        assert after_confirm["orders"][new_order_id]["terms"]["quantity"] == 100
        assert after_confirm["orders"][new_order_id]["terms"]["limit_price"] == "9.10"
        assert len(after_confirm["orders"]) == len(before_chat["orders"]) + 1
        assert workbench.execute("manual_order_preview_confirm", confirmation) == accepted
        assert ledger.snapshot() == after_confirm
        assert model_calls == []

        # A later Ledger version makes a second frozen replacement preview stale.
        stale_draft = workbench.execute("home_chat", {
            "command_key": "chat-replace-stale",
            "message": f"改单 {new_order_id} 新单数量100 限价9.15",
        })["action_proposal"]
        stale_preview = workbench.execute("manual_order_preview", stale_draft)
        assert stale_preview["status"] == "PREVIEW_READY", stale_preview
        app._runtime.pause("chat-replace-ledger-change")
        after_change = ledger.snapshot()
        stale = workbench.execute("manual_order_preview_confirm", preview_fixtures._confirm_request(
            stale_preview, stale_draft["command_key"],
        ))
        assert stale["status"] == "STALE", stale
        assert stale["operation_receipt"] is None
        assert ledger.snapshot() == after_change
        assert model_calls == []

        archived = workbench.strategy_store.messages(channel="room")
        home_draft = next(
            row for row in archived if _home_evidence(row).get("response") == drafted
        )
        assert _home_evidence(home_draft)["origin"] == "PARSER"
        lifecycle = [
            _home_evidence(row)["lifecycle"] for row in archived
            if _home_evidence(row).get("lifecycle")
            and _home_evidence(row).get("action_proposal", {}).get("command_key") == proposal["command_key"]
        ]
        assert [(row["phase"], row["status"]) for row in lifecycle] == [
            ("PREVIEW", "PREVIEW_READY"), ("CONFIRM", "STALE"), ("CONFIRM", "REPLACED"),
        ]
        successful_confirmation = next(
            _home_evidence(row) for row in archived
            if _home_evidence(row).get("lifecycle", {}).get("status") == "REPLACED"
            and _home_evidence(row).get("action_proposal", {}).get("command_key") == proposal["command_key"]
        )
        assert successful_confirmation["blockers"] == []
        assert len([row for row in confirm_calls if row == confirmation]) == 2
    finally:
        app.close()
        lease.close()
