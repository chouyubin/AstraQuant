"""DATA-only receipt chronology; no SOURCE/model/readiness authority."""
from copy import deepcopy
import hashlib
import json

import pytest

from aq_next.daily_scope_result_receipts import (
    DailyScopeResultReceiptError, validate_daily_scope_result_receipts,
)
from test_daily_scope_research_result_receipts import _proof_case


def _digest(value):
    return hashlib.sha256(json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")).hexdigest()


def _with_chronology(args):
    preparations = []
    for index, fact in enumerate(args["acceptances"]):
        prepared_sequence = index * 2 + 1
        fact["prepared_sequence"] = prepared_sequence
        fact["session_sequence"] = prepared_sequence + 1
        preparations.append({
            "result_id": fact["result_id"],
            "instrument_id": fact["instrument_id"],
            "acceptance_request": fact["acceptance_request"],
            "expected_version": fact["expected_version"],
            "research_binding_hash": fact["research_binding_hash"],
            "prepared_binding_hash": fact["prepared_binding_hash"],
            "session_sequence": prepared_sequence,
            "target_date": "2026-11-07",
            "policy_id": "approved-policy",
            "calendar_id": "original-calendar",
        })
    args["preparations"] = tuple(preparations)
    return args


def test_owned_receipts_follow_financial_chronology_not_model_list_order():
    # The actual runner prioritizes held exits without rewriting result.intents.
    # Its genuine receipt chronology therefore need not be model-list order.
    args = _with_chronology(_proof_case())
    args["intents"] = tuple(reversed(args["intents"]))
    validate_daily_scope_result_receipts(**args)

    reversed_financial_chain = deepcopy(args)
    reversed_financial_chain["acceptances"] = tuple(reversed(
        reversed_financial_chain["acceptances"]
    ))
    reversed_financial_chain["preparations"] = tuple(reversed(
        reversed_financial_chain["preparations"]
    ))
    for index, fact in enumerate(reversed_financial_chain["acceptances"]):
        prepared_sequence = index * 2 + 1
        fact["prepared_sequence"] = prepared_sequence
        fact["session_sequence"] = prepared_sequence + 1
    for index, preparation in enumerate(reversed_financial_chain["preparations"]):
        preparation["session_sequence"] = index * 2 + 1
    with pytest.raises(DailyScopeResultReceiptError):
        validate_daily_scope_result_receipts(**reversed_financial_chain)

    duplicate_intent = deepcopy(args)
    duplicate_intent["intents"] = (args["intents"][0], args["intents"][0])
    with pytest.raises(DailyScopeResultReceiptError):
        validate_daily_scope_result_receipts(**duplicate_intent)

    # A prepared-only failure does not block a later member's own accepted
    # command. Its expected version is checked at its Session sequence.
    subset = _proof_case()
    failed_instrument = subset["intents"][0]["instrument_id"]
    accepted_fact = deepcopy(subset["acceptances"][1])
    accepted_instrument = accepted_fact["instrument_id"]
    accepted_order_id = accepted_fact["receipt"]["order_id"]
    failed_order_id = subset["acceptances"][0]["receipt"]["order_id"]
    subset["current_book"]["orders"].pop(failed_order_id)
    subset["current_book"]["orders"][accepted_order_id]["state"] = "ACCEPTED"
    subset["current_book"]["orders"][accepted_order_id]["fill_progress"] = {
        "filled_quantity": 0, "fills": [],
    }
    subset["current_book"]["version"] = 21
    subset["current_book"]["available_cash"] = "9000.00"
    subset["current_context"]["ledger_version"] = 21
    subset["current_context"]["ledger_state_digest"] = _digest(subset["current_book"])
    subset["current_context"]["live_order_instruments"] = [
        row for row in subset["current_context"]["live_order_instruments"]
        if row["instrument_id"] == accepted_instrument
    ]
    accepted_fact["expected_version"] = 20
    accepted_fact["command_version"] = 21
    accepted_fact["receipt"]["version"] = 21
    accepted_fact["verified_receipt"] = dict(accepted_fact["receipt"])
    accepted_fact["receipt_hash"] = _digest(accepted_fact["receipt"])
    subset["acceptances"] = (accepted_fact,)
    preparations = _with_chronology({
        **subset,
        "acceptances": [accepted_fact],
    })["preparations"]
    failed_preparation = {
        "result_id": subset["result_id"],
        "instrument_id": failed_instrument,
        "acceptance_request": subset["acceptances"][0]["acceptance_request"],
        "expected_version": 20,
        "research_binding_hash": subset["acceptances"][0]["research_binding_hash"],
        "prepared_binding_hash": subset["acceptances"][0]["prepared_binding_hash"],
        "session_sequence": 1,
        "target_date": "2026-11-07",
        "policy_id": "approved-policy",
        "calendar_id": "original-calendar",
    }
    accepted_fact["prepared_sequence"] = 2
    accepted_fact["session_sequence"] = 3
    accepted_preparation = dict(preparations[0], session_sequence=2)
    subset["preparations"] = (failed_preparation, accepted_preparation)
    validate_daily_scope_result_receipts(**subset)

    prepared_only_order = deepcopy(subset)
    prepared_order_id = "O-" + hashlib.sha256((
        "intent-" + hashlib.sha256(
            (subset["result_task_id"] + ":" + failed_instrument).encode("utf-8")
        ).hexdigest()
    ).encode("utf-8")).hexdigest()[:24]
    prepared_only_order["current_book"]["orders"][prepared_order_id] = {
        "terms": {"instrument_id": failed_instrument},
        "state": "ACCEPTED",
        "fill_progress": {"filled_quantity": 0, "fills": []},
    }
    prepared_only_order["current_book"]["version"] = 22
    prepared_only_order["current_context"]["ledger_version"] = 22
    prepared_only_order["current_context"]["ledger_state_digest"] = _digest(
        prepared_only_order["current_book"]
    )
    prepared_only_order["current_context"]["live_order_instruments"].append({
        "order_id": prepared_order_id, "instrument_id": failed_instrument,
    })
    with pytest.raises(DailyScopeResultReceiptError):
        validate_daily_scope_result_receipts(**prepared_only_order)

    bad_preparation_version = deepcopy(subset)
    bad_preparation_version["preparations"][0]["expected_version"] = 21
    with pytest.raises(DailyScopeResultReceiptError):
        validate_daily_scope_result_receipts(**bad_preparation_version)
