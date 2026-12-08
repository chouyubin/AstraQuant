"""Home close-available parsing and App boundary checks.

Uses the original profile Lease, App, Workbench and Workspace. Runtime execution
is controlled in the dispatch checks; these cases do not qualify liquidation,
market data, a browser, or a live account.
"""

from copy import deepcopy
from dataclasses import replace

import pytest

import test_paper_application_manual_preview as app_fixtures
from aq_next.home_conversation import build_preview_proposal, parse_home_action
from aq_next.paper_application import PaperApplicationError
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.workbench import Workbench


PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


@pytest.fixture
def issued(tmp_path):
    app, profile, lease, _clock = app_fixtures._create_paper_default_application(tmp_path)
    try:
        yield app, profile, lease
    finally:
        app.close()
        lease.close()


def _home(message):
    return message.get("evidence", {}).get("home_conversation", {})


def _confirmation(preview, command_key):
    return {
        "schema": CONFIRM_SCHEMA,
        "command_key": command_key,
        "preview_id": preview["preview_id"],
        "preview_digest": preview["preview_digest"],
        "expected_account_id": preview["account_id"],
        "expected_ledger_version": preview["ledger_version"],
    }


def test_close_intent_only_proposes_current_account_available_scope():
    for message in ("清仓", "清可卖部分", "卖出全部可卖", "请清仓"):
        parsed = parse_home_action(message)
        assert parsed.action_intent is True
        assert parsed.operation == "CLOSE_AVAILABLE"
        assert parsed.fields == {}
        proposal = build_preview_proposal(
            parsed=parsed, command_key="home-close-controlled",
            account_id="controlled-close-account", ledger_version=9,
        )
        assert proposal == {
            "schema": PREVIEW_SCHEMA,
            "command_key": "home-close-controlled",
            "operation": "CLOSE_AVAILABLE",
            "account_id": "controlled-close-account",
            "expected_ledger_version": 9,
        }
        assert "预览" in parsed.reply
        assert "可卖" in parsed.reply


def test_ambiguous_close_stays_clarification_and_original_chat_is_durable(issued, monkeypatch):
    app, profile, lease = issued
    workbench = Workbench(profile, application=app)
    model_calls = []

    def forbidden_model(*args, **kwargs):
        model_calls.append((args, kwargs))
        raise AssertionError("An ambiguous close instruction must not reach the model")

    monkeypatch.setattr(app.strategy_model_client, "complete", forbidden_model)
    before = deepcopy(app._runtime._ledger.snapshot())
    ambiguous = (
        "清仓 CN.SH.600519", "清仓 数量100", "清仓 限价9.05",
        "不要清仓", "是否清仓？", "清仓并买入 CN.SH.600519 数量100 限价9.05",
        "卖出全部可卖 CN.SH.600519", "清仓另一个账户",
    )
    for number, message in enumerate(ambiguous):
        parsed = parse_home_action(message)
        assert parsed.action_intent is True
        assert parsed.operation is None
        assert parsed.fields is None
        response = workbench.execute("home_chat", {
            "command_key": f"ambiguous-close-{number}", "message": message,
        })
        assert response["action_proposal"] is None
        assert response["blockers"]
    request = {"command_key": "home-close-durable", "message": "清仓"}
    response = workbench.execute("home_chat", request)
    proposal = response["action_proposal"]
    assert proposal["operation"] == "CLOSE_AVAILABLE"
    assert set(proposal) == {
        "schema", "command_key", "operation", "account_id", "expected_ledger_version",
    }
    assert proposal["account_id"] == before["account_id"]
    assert proposal["expected_ledger_version"] == before["version"]
    assert workbench.execute("home_chat", request) == response
    assert model_calls == []
    assert app._runtime._ledger.snapshot() == before
    reopened_store = StrategyWorkspaceStore(profile, profile_lease=lease)
    assert reopened_store.home_proposal_for_preview_command(proposal["command_key"]) == proposal
    persisted = [row for row in reopened_store.messages(channel="room")
                 if _home(row).get("response") == response]
    assert len(persisted) == 2
    assert all(_home(row)["origin"] == "PARSER" for row in persisted)


def test_app_routes_frozen_close_with_preset_binding_and_records_original_lifecycle(issued, monkeypatch):
    app, profile, lease = issued
    workbench = Workbench(profile, application=app)
    before = deepcopy(app._runtime._ledger.snapshot())
    close_records, preview_calls, confirmation_calls = {}, [], []
    # The CONFIG6 decision is controlled; the original Scheduler reader,
    # profile locks and preset-context builder are still exercised.
    monkeypatch.setattr(app, "_manual_order_preset_binding_required", lambda: True)

    def preview_owner(**kwargs):
        preview_calls.append(deepcopy(kwargs))
        request = kwargs["request"]
        response = {
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW/1",
            "operation": "CLOSE_AVAILABLE", "status": "PREVIEW_READY", "confirmable": True,
            "preview_id": "controlled-frozen-close-preview", "preview_digest": "a" * 64,
            "account_id": request["account_id"], "ledger_version": request["expected_ledger_version"],
            "proposed_terms": {"action": "CLOSE_AVAILABLE", "items": [
                {"instrument_id": "CN.SH.600519", "quantity": 100, "limit_price": "9.05"},
            ]},
            "original_terms": {"controlled_position_quantity": 200},
            "impact": {"items": [{
                "instrument_id": "CN.SH.600519", "held_quantity": 200,
                "sellable_quantity": 100, "reserved_quantity": 0,
                "planned_quantity": 100, "unavailable_quantity": 100,
                "estimated_fee_total": None, "estimated_fee_lines": None,
                "reasons": ["T_PLUS_ONE_NOT_SELLABLE"], "children": [],
            }], "estimated_fee_total": None},
            "evidence": {"controlled_source": "APP_CLOSE_BOUNDARY",
                         "ledger_version": request["expected_ledger_version"]},
            "expires_at": "2026-09-15T10:00:30+08:00",
        }
        close_records[request["command_key"]] = deepcopy(response)
        return response

    receipt = {
        "schema": "AQN-CLOSE-AVAILABLE-RESULT/1",
        "items": [{"instrument_id": "CN.SH.600519", "status": "ACCEPTED", "quantity": 100}],
    }

    def confirm_owner(**kwargs):
        confirmation_calls.append(deepcopy(kwargs))
        unavailable = kwargs.get("preset_binding") == {"state": "UNAVAILABLE"}
        return {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM/1", "operation": "CLOSE_AVAILABLE",
            "status": "STALE" if unavailable else "SUBMITTED",
            "operation_receipt": None if unavailable else deepcopy(receipt),
        }

    def forbidden_single_order(**_kwargs):
        raise AssertionError("Frozen close must not use the individual-order owner")

    monkeypatch.setattr(app._runtime, "preview_close_available", preview_owner, raising=False)
    monkeypatch.setattr(app._runtime, "confirm_close_available_preview", confirm_owner, raising=False)
    monkeypatch.setattr(app._runtime, "read_close_available_preview",
                        lambda *, command_key: deepcopy(close_records.get(command_key)), raising=False)
    monkeypatch.setattr(app._runtime, "preview_manual_order", forbidden_single_order)
    monkeypatch.setattr(app._runtime, "confirm_manual_order_preview", forbidden_single_order)
    draft = workbench.execute("home_chat", {"command_key": "home-frozen-close", "message": "清仓"})
    proposal = draft["action_proposal"]
    preview = dict(workbench.execute("manual_order_preview", proposal))
    assert preview_calls[0]["request"] == proposal
    assert preview_calls[0]["bind_preset"] is True
    assert preview_calls[0]["policy_id"] == app.spec.policy.policy_id
    assert preview_calls[0]["calendar_id"] == app.spec.calendar_id
    binding = preview_calls[0]["preset_binding"]
    assert binding["schema"] == "AQN-PAPER-MANUAL-PRESET-BINDING/1"
    assert binding["activation_binding"] is None
    assert dict(workbench.execute("manual_order_preview", proposal)) == preview
    confirmation = _confirmation(preview, proposal["command_key"])
    confirmed = dict(workbench.execute("manual_order_preview_confirm", confirmation))
    assert confirmed["status"] == "SUBMITTED"
    assert confirmation_calls[0] == {
        "request": confirmation, "preset_binding": binding, "bind_preset": True,
    }
    # Repeat delivery is still sent to the same original owner and token;
    # Runtime command idempotence itself belongs to Trading's checks.
    assert dict(workbench.execute("manual_order_preview_confirm", confirmation)) == confirmed
    assert confirmation_calls[1] == confirmation_calls[0]
    reopened_store = StrategyWorkspaceStore(profile, profile_lease=lease)
    lifecycle = [_home(row) for row in reopened_store.messages(channel="room")
                 if _home(row).get("action_proposal", {}).get("command_key") == proposal["command_key"]]
    assert [entry["lifecycle"]["status"] for entry in lifecycle] == ["PREVIEW_READY", "SUBMITTED"]
    archived_preview = lifecycle[0]["lifecycle"]["owner_result"]
    for field in ("original_terms", "proposed_terms", "impact", "evidence", "expires_at"):
        assert archived_preview[field] == preview[field]
    assert archived_preview["impact"]["estimated_fee_total"] is None
    assert archived_preview["impact"]["items"][0]["reasons"] == ["T_PLUS_ONE_NOT_SELLABLE"]
    assert lifecycle[1]["blockers"] == []
    assert lifecycle[1]["lifecycle"]["owner_result"]["operation_receipt"] == receipt

    def unavailable_context(_activation):
        raise PaperApplicationError("CONTROLLED_PRESET_BINDING_UNAVAILABLE")

    monkeypatch.setattr(app, "_manual_order_preset_context", unavailable_context)
    stale = dict(app.confirm_manual_order_preview(request=confirmation))
    assert stale["status"] == "STALE"
    assert confirmation_calls[-1] == {
        "request": confirmation, "preset_binding": {"state": "UNAVAILABLE"}, "bind_preset": True,
    }
    assert app._runtime._ledger.snapshot() == before


def test_app_rejects_client_terms_and_conflicting_or_unreadable_preview_owners(issued, monkeypatch):
    app, _profile, _lease = issued
    before = deepcopy(app._runtime._ledger.snapshot())
    proposal = {
        "schema": PREVIEW_SCHEMA, "command_key": "close-owner-routing",
        "operation": "CLOSE_AVAILABLE", "account_id": before["account_id"],
        "expected_ledger_version": before["version"],
    }
    confirmation = {
        "schema": CONFIRM_SCHEMA, "command_key": proposal["command_key"],
        "preview_id": "controlled-owner", "preview_digest": "a" * 64,
        "expected_account_id": before["account_id"], "expected_ledger_version": before["version"],
    }
    calls = []

    def forbidden_owner(**kwargs):
        calls.append(kwargs)
        raise AssertionError("Rejected input must not reach a mutation owner")

    monkeypatch.setattr(app._runtime, "preview_close_available", forbidden_owner, raising=False)
    monkeypatch.setattr(app._runtime, "confirm_close_available_preview", forbidden_owner, raising=False)
    monkeypatch.setattr(app._runtime, "preview_manual_order", forbidden_owner)
    monkeypatch.setattr(app._runtime, "confirm_manual_order_preview", forbidden_owner)
    for extra in ({"instrument_id": "CN.SH.600519"}, {"quantity": 100}, {"limit_price": "9.05"}):
        with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_REQUEST_INVALID"):
            app.preview_manual_order(request={**proposal, **extra})
    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID"):
        app.confirm_manual_order_preview(request={**confirmation, "operation": "CLOSE_AVAILABLE"})

    coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    monkeypatch.setattr(coordinator, "_manual_preview_record", lambda _key: None)
    monkeypatch.setattr(app._runtime, "read_close_available_preview",
                        lambda **_kwargs: {"operation": "CLOSE_AVAILABLE"}, raising=False)
    submit = {**proposal, "operation": "SUBMIT", "instrument_id": "CN.SH.600519",
              "side": "BUY", "quantity": 100, "limit_price": "9.05"}
    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT"):
        app.preview_manual_order(request=submit)
    monkeypatch.setattr(coordinator, "_manual_preview_record",
                        lambda _key: ("controlled", {"response": {"operation": "REPLACE"}}))
    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_COMMAND_CONFLICT"):
        app.confirm_manual_order_preview(request=confirmation)

    monkeypatch.setattr(coordinator, "_manual_preview_record", lambda _key: None)
    monkeypatch.setattr(app._runtime, "read_close_available_preview",
                        lambda **_kwargs: {"operation": "SUBMIT"})
    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_PLAN_INVALID"):
        app.confirm_manual_order_preview(request=confirmation)

    def unreadable(**_kwargs):
        raise OSError("controlled owner unavailable")

    monkeypatch.setattr(app._runtime, "read_close_available_preview", unreadable)
    with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_PREVIEW_OWNER_UNAVAILABLE"):
        app.confirm_manual_order_preview(request=confirmation)
    assert calls == []
    assert app._runtime._ledger.snapshot() == before


def test_close_result_missing_plan_is_readable_while_paused_without_model_or_execution(issued, monkeypatch):
    app, _profile, _lease = issued
    app.control("controlled-pause-before-close-read", "PAUSE")
    monkeypatch.setattr(app, "_spec", replace(app.spec, model_ready=False))
    assert app.strategy_model_client is None
    runtime = app._runtime
    before_ledger = deepcopy(runtime._ledger.snapshot())
    assert before_ledger["new_enabled"] is False
    before_session = deepcopy(runtime._session_store.load())
    calls = []

    def forbidden(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("A legacy close-result read must not admit or execute work")

    for name in ("status", "intervention_scope", "_manual_order_active_binding", "_manual_order_preset_context"):
        monkeypatch.setattr(app, name, forbidden)
    for name in ("prepare_close_available_replay", "close_available",
                 "preview_close_available", "confirm_close_available_preview"):
        monkeypatch.setattr(runtime, name, forbidden)
    result = dict(app.read_close_available_result(command_key="controlled-old-key-without-plan"))
    assert result == {
        "schema": "AQN-CLOSE-AVAILABLE-RESULT/1", "status": "UNKNOWN",
        "command_key": "controlled-old-key-without-plan",
        "account_id": before_ledger["account_id"], "ledger_version": before_ledger["version"],
        "error_code": "CLOSE_AVAILABLE_PLAN_NOT_FOUND",
        "read_only": True, "requires_new_preview": True,
        "receipt_state_meaning": "ACCEPTED_IS_NOT_FILLED", "items": [],
    }
    assert dict(app.read_close_available_result(command_key=result["command_key"])) == result
    assert calls == []
    assert runtime._ledger.snapshot() == before_ledger
    assert runtime._session_store.load() == before_session
    assert runtime._session_store.load_close_available_plan(result["command_key"]) is None


def test_close_result_reader_rejects_invalid_requests_binding_and_unverified_results(issued, monkeypatch):
    app, _profile, _lease = issued
    runtime = app._runtime
    before = deepcopy(runtime._ledger.snapshot())
    calls = []
    key = "controlled-close-result-boundary"
    valid = {
        "schema": "AQN-CLOSE-AVAILABLE-RESULT/1", "status": "UNKNOWN", "command_key": key,
        "account_id": before["account_id"], "ledger_version": before["version"],
        "error_code": "CLOSE_AVAILABLE_PLAN_NOT_FOUND", "read_only": True,
        "requires_new_preview": True, "items": [],
    }

    def reader(*, command_key):
        calls.append(command_key)
        return deepcopy(valid)

    monkeypatch.setattr(runtime, "read_close_available_result", reader)
    for invalid in (None, "", " ", "bad\nkey", "x" * 257):
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_COMMAND_KEY_INVALID"):
            app.read_close_available_result(command_key=invalid)
    assert calls == []
    monkeypatch.setattr(runtime, "read_close_available_result", None)
    with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULT_UNAVAILABLE"):
        app.read_close_available_result(command_key=key)

    for bad_result in (
        None, {}, {**valid, "schema": "WRONG"}, {**valid, "command_key": "another-key"},
        {**valid, "read_only": False}, {**valid, "requires_new_preview": None},
        {**valid, "requires_new_preview": 1}, {**valid, "account_id": "another-account"},
        {**valid, "ledger_version": True}, {**valid, "ledger_version": -1},
    ):
        monkeypatch.setattr(runtime, "read_close_available_result", lambda **_kwargs: deepcopy(bad_result))
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULT_INVALID"):
            app.read_close_available_result(command_key=key)

    def failed_reader(**_kwargs):
        raise OSError("controlled corrupt close-result store")

    monkeypatch.setattr(runtime, "read_close_available_result", failed_reader)
    with pytest.raises(OSError, match="controlled corrupt"):
        app.read_close_available_result(command_key=key)
    monkeypatch.setattr(runtime, "read_close_available_result", reader)
    with monkeypatch.context() as scoped:
        scoped.setattr(app, "_spec", replace(app.spec, account_id="another-account"))
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULT_BINDING_INVALID"):
            app.read_close_available_result(command_key=key)
    assert calls == []
    for flag in ("_closed", "_closing", "_close_research_quiesced"):
        with monkeypatch.context() as scoped:
            scoped.setattr(app, flag, True)
            with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSED"):
                app.read_close_available_result(command_key=key)
    assert calls == []

    def changed_during_read(*, command_key):
        calls.append(command_key)
        app._spec = replace(app.spec, account_id="changed-during-read")
        return deepcopy(valid)

    with monkeypatch.context() as scoped:
        scoped.setattr(app, "_spec", app.spec)
        scoped.setattr(runtime, "read_close_available_result", changed_during_read)
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULT_BINDING_INVALID"):
            app.read_close_available_result(command_key=key)
    assert calls == [key]
    assert runtime._ledger.snapshot() == before

