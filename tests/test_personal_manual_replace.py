"""CONFIG7 manual REPLACE from the original owner-produced accepted BUY."""

from hashlib import sha256

from aq_next.persistence.ledger import canonical
from test_daily_scope_order_source import (
    _confirm_request,
    _paper_preview_request,
    committed_order_personal_case,
    committed_order_host,
)
# Register the original personal case prerequisite used by committed_order_host.


def test_config7_manual_replace_changes_only_price_and_replays_once(
    committed_order_host, monkeypatch,
):
    host, old_order_id = committed_order_host
    app, runtime = host.application, host.application._runtime
    ledger = runtime._ledger
    assert app.spec.account_configuration_schema == "AQN-PAPER-ACCOUNT-CONFIG/7"

    before = ledger.snapshot()
    old_order = before["orders"][old_order_id]
    old_terms = dict(old_order["terms"])
    old_progress = old_order.get("fill_progress", {})
    assert old_order["state"] == "ACCEPTED"
    assert old_terms["side"] == "BUY"
    assert old_progress.get("filled_quantity", 0) == 0
    assert old_progress.get("fills", []) == []
    assert runtime._session_store.load_control_receipt(
        action="MANUAL_ORDER", control_key="controlled-old-order-accept",
    ) is not None

    command_key = "controlled-personal-manual-replace-price"
    request = _paper_preview_request(
        app, command_key, "REPLACE", order_id=old_order_id,
        quantity=old_terms["quantity"], limit_price="10.01",
    )
    preview = dict(app.preview_manual_order(request=request))
    assert preview["status"] == "PREVIEW_READY", preview
    assert preview["operation"] == "REPLACE"
    assert "daily_scope" in preview["evidence"]
    assert preview["original_terms"]["limit_price"] == old_terms["limit_price"]
    assert preview["proposed_terms"]["limit_price"] == "10.01"
    assert preview["proposed_terms"]["quantity"] == old_terms["quantity"]
    assert canonical(ledger.snapshot()) == canonical(before)

    confirmation = _confirm_request(preview, command_key)
    from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner

    replace_delta_results = []
    original_replace_delta = _RuntimeQualificationOwner._manual_pending_replace_delta_matches

    def record_replace_delta(**kwargs):
        result = original_replace_delta(**kwargs)
        replace_delta_results.append(result)
        return result

    monkeypatch.setattr(
        _RuntimeQualificationOwner, "_manual_pending_replace_delta_matches",
        staticmethod(record_replace_delta),
    )
    replaced = dict(app.confirm_manual_order_preview(request=confirmation))
    assert replace_delta_results and all(replace_delta_results)
    assert replaced["status"] == "REPLACED", replaced
    assert replaced["operation"] == "REPLACE"
    operation_receipt = replaced["operation_receipt"]
    new_order_id = operation_receipt["order_id"]
    assert new_order_id != old_order_id

    after = ledger.snapshot()
    assert after["version"] == before["version"] + 1
    replaced_old = after["orders"][old_order_id]
    new_order = after["orders"][new_order_id]
    assert replaced_old["state"] == "REPLACED"
    assert replaced_old["terms"] == old_terms
    assert replaced_old.get("fill_progress", {}).get("fills", []) == []
    assert new_order["state"] == "ACCEPTED"
    assert new_order["fill_progress"].get("fills", []) == []
    expected_terms = dict(old_terms, limit_price="10.01")
    assert new_order["terms"] == expected_terms

    # The durable REPLACE request names the old order; its result names the
    # new accepted order, binding the replacement without editing old history.
    ledger_key = command_key
    command_receipt = ledger.command_receipt(ledger_key)
    assert command_receipt["status"] == "COMMITTED"
    command_request = command_receipt["request"]
    assert command_request["expected_version"] == before["version"]
    assert command_request["payload"]["action"] == "REPLACE"
    assert command_request["payload"]["order_id"] == old_order_id
    assert command_request["payload"]["terms"] == expected_terms
    assert command_receipt["result"]["order_id"] == new_order_id

    replace_session_receipt = runtime._session_store.load_control_receipt(
        action="REPLACE_ORDER", control_key=command_key,
    )
    assert replace_session_receipt is not None
    assert after["cash"] == before["cash"]
    assert after["lots"] == before["lots"]
    assert after["realized_pnl"] == before["realized_pnl"]

    replay = dict(app.confirm_manual_order_preview(request=confirmation))
    assert replay == replaced
    assert canonical(ledger.snapshot()) == canonical(after)
    assert runtime._session_store.load_control_receipt(
        action="REPLACE_ORDER", control_key=command_key,
    ) == replace_session_receipt


def test_config7_replace_pending_delta_rejects_extra_order_wrong_old_id_and_wrong_row():
    from copy import deepcopy
    from types import SimpleNamespace

    from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner

    command_key = "replace-proof-delta-short"
    ledger_key = command_key
    old_order_id = "O-" + "1" * 24
    new_order_id = "O-" + sha256(ledger_key.encode("utf-8")).hexdigest()[:24]
    old_terms = {
        "instrument_id": "CN.SH.600000", "side": "BUY", "quantity": 100,
        "target_date": "2026-11-03", "limit_price": "10.00",
        "policy_id": "policy-config7", "calendar_id": "calendar-config7",
    }
    new_terms = dict(old_terms, limit_price="10.01")
    old_before = {
        "order_id": old_order_id, "terms": old_terms, "state": "ACCEPTED",
        "reserved_cash": "1000.00", "lot_allocations": [],
        "fill_progress": {
            "filled_quantity": 0, "remaining_quantity": 100,
            "cancelled_quantity": 0, "fills": [],
        },
    }
    old_after = deepcopy(old_before)
    old_after["state"] = "REPLACED"
    old_after["reserved_cash"] = "0.00"
    old_after["fill_progress"]["cancelled_quantity"] = 100
    old_after["fill_progress"]["remaining_quantity"] = 0
    new_order = {"order_id": new_order_id, "terms": new_terms, "state": "ACCEPTED"}
    before_state = {
        "version": 7, "account_id": "account-config7", "orders": {old_order_id: old_before},
        "cash": "100000.00", "initial_cash": "100000.00", "lots": [],
        "realized_pnl": "0.00", "policy_bindings": {"policy-config7": "bound"},
        "calendar_bindings": {"calendar-config7": ["2026-11-03"]},
        "origin": "PAPER_DEFAULT", "new_enabled": True, "read_enabled": True,
        "tail_enabled": True, "hard_lock": False,
        "last_clock_lower": "2026-11-03T08:00:00+08:00",
        "last_clock_upper": "2026-11-03T08:00:01+08:00",
    }
    current_state = deepcopy(before_state)
    current_state["version"] = 8
    current_state["last_clock_lower"] = "2026-11-03T08:00:00+08:00"
    current_state["last_clock_upper"] = "2026-11-03T08:00:02+08:00"
    current_state["orders"] = {
        old_order_id: old_after, new_order_id: new_order,
    }
    operation_request = {
        "action": "REPLACE", "order_id": old_order_id, "terms": new_terms,
    }
    preview_record = {
        "operation": "REPLACE",
        "command_key": command_key,
        "account_id": "account-config7",
        "request": {
            "operation": "REPLACE", "command_key": command_key,
            "order_id": old_order_id,
        },
        "operation_request": operation_request,
        "operation_call": {
            "command_key": command_key, "order_id": old_order_id, "terms": new_terms,
        },
        "owner_plan": None,
        "original_terms_digest": sha256(canonical(old_terms).encode("utf-8")).hexdigest(),
    }
    args = {
        "application": SimpleNamespace(_spec=SimpleNamespace(
            account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/7",
        )),
        "preview_record": preview_record,
        "command_key": command_key,
        "ledger_key": ledger_key,
        "request": {"expected_version": 7, "payload": dict(operation_request)},
        "result": {
            "order_id": new_order_id, "state": "ACCEPTED", "version": 8,
            "timing_status": "VERIFIED",
            "durable_at_upper": "2026-11-03T08:00:02+08:00",
        },
        "before_state": before_state,
        "current_state": current_state,
    }
    match = _RuntimeQualificationOwner._manual_pending_replace_delta_matches
    assert match(**args) is True

    extra_order_args = dict(args)
    extra_order_args["current_state"] = deepcopy(current_state)
    extra_id = "O-" + "f" * 24
    if extra_id in extra_order_args["current_state"]["orders"]:
        extra_id = "O-" + "e" * 24
    extra_order_args["current_state"]["orders"][extra_id] = deepcopy(new_order)
    assert match(**extra_order_args) is False

    wrong_old_id_args = dict(args)
    wrong_old_id_args["request"] = {
        "expected_version": 7,
        "payload": dict(operation_request, order_id="O-" + "e" * 24),
    }
    assert match(**wrong_old_id_args) is False

    wrong_row_args = dict(args)
    wrong_row_args["current_state"] = deepcopy(current_state)
    wrong_row_args["current_state"]["orders"][old_order_id]["state"] = "ACCEPTED"
    assert match(**wrong_row_args) is False
