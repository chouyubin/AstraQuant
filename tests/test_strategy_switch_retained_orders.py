"""Only original, determinate cancellation refusals may retain old orders."""
from copy import deepcopy

import pytest

from aq_next.persistence.ledger import LedgerError
from aq_next.runtime import ApplicationRuntimeError, _switch_retained_order_reason


def _order():
    return {"state": "PARTIALLY_FILLED", "terms": {
        "phase_id": "OPEN_AUCTION", "instrument_id": "CN.SH.600000", "quantity": 300,
    }, "fill_progress": {"filled_quantity": 100, "remaining_quantity": 200}}


def _runtime_refusal(code):
    try:
        raise LedgerError(code)
    except LedgerError as cause:
        try:
            raise ApplicationRuntimeError("CANCEL_ORDER_REJECTED", code) from cause
        except ApplicationRuntimeError as error:
            return error


@pytest.mark.parametrize("code", [
    "CANCELLATION_NOT_ACCEPTED_IN_AUCTION", "CANCELLATION_WINDOW_CLOSED",
])
def test_original_noncancellable_order_keeps_unchanged_terms_and_filled_history(code):
    before = _order()
    after = deepcopy(before)
    # A fill may finish while cancellation is refused, without replacing the
    # order the user approved. Already committed history is preserved.
    after["fill_progress"].update(filled_quantity=200, remaining_quantity=100)
    assert _switch_retained_order_reason(_runtime_refusal(code), before, after) == code
    assert before["fill_progress"]["filled_quantity"] == 100
    assert after["fill_progress"]["filled_quantity"] == 200


@pytest.mark.parametrize("code", [
    "CLOCK_PHASE_UNCERTAIN", "PROFILE_LEASE_NOT_OWNER", "VERSION_CONFLICT",
    "ORDER_RESULT_UNKNOWN", "PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED",
])
def test_unknown_or_stale_cancel_does_not_authorize_switch_with_old_order(code):
    assert _switch_retained_order_reason(_runtime_refusal(code), _order(), _order()) is None


@pytest.mark.parametrize("state", ["AWAITING_EVIDENCE", "UNRESOLVED"])
def test_known_noncancellable_commitment_can_wait_for_original_fill_evidence(state):
    order = _order()
    order["state"] = state
    assert _switch_retained_order_reason(
        _runtime_refusal("CANCELLATION_WINDOW_CLOSED"), order, deepcopy(order),
    ) == "CANCELLATION_WINDOW_CLOSED"


@pytest.mark.parametrize("change", ["terms", "timing", "missing", "message_only", "other_operation"])
def test_cancel_reason_cannot_be_reused_for_changed_or_unverified_order(change):
    before, after = _order(), _order()
    error = _runtime_refusal("CANCELLATION_WINDOW_CLOSED")
    if change == "terms":
        after["terms"]["quantity"] = 400
    elif change == "timing":
        after["state"] = "TIMING_UNVERIFIED"
    elif change == "missing":
        after = None
    elif change == "message_only":
        error = ApplicationRuntimeError("CANCEL_ORDER_REJECTED", "CANCELLATION_WINDOW_CLOSED")
    else:
        error.code = "REPLACE_ORDER_REJECTED"
    assert _switch_retained_order_reason(error, before, after) is None
