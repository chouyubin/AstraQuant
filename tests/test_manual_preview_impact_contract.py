"""CONTROLLED reconciliation of manual preview impact to the original Ledger."""

import pytest
from decimal import Decimal
from dataclasses import replace

import test_paper_partial_coordinator_v6 as partial
from aq_next.persistence.ledger import OrderTerms


PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


def _preview(coordinator, ledger, *, key, operation, order_id, quantity=None):
    before = ledger.snapshot()
    request = {
        "schema": PREVIEW_SCHEMA,
        "command_key": key,
        "operation": operation,
        "account_id": before["account_id"],
        "expected_ledger_version": before["version"],
        "order_id": order_id,
    }
    if operation == "REPLACE":
        request.update(quantity=quantity, limit_price="10.00")
    shown = coordinator.preview_manual_order(
        request=request,
        account_id=before["account_id"],
        expected_ledger_version=before["version"],
        target_date=partial.DAY_2,
        policy_id=partial.POLICY_ID,
        calendar_id=partial.CALENDAR_ID,
    )
    assert shown["status"] == "PREVIEW_READY", shown
    return request, shown


def _confirm(coordinator, request, shown):
    return coordinator.confirm_manual_order_preview(request={
        "schema": CONFIRM_SCHEMA,
        "command_key": request["command_key"],
        "preview_id": shown["preview_id"],
        "preview_digest": shown["preview_digest"],
        "expected_account_id": shown["account_id"],
        "expected_ledger_version": shown["ledger_version"],
    })


@pytest.fixture
def partially_filled_sell(tmp_path):
    lease = partial._lease_support.open_for(tmp_path)
    try:
        policy, ledger, _unused, clock, _calendar, _ledger_path, jobs_path = partial._open(
            tmp_path, policy=partial._policy(cap=301, position_lots=4), cash="10000.00",
        )
        coordinator = partial._coordinator(ledger, jobs_path, clock)
        bought = partial._manual(
            coordinator, key="impact-seed-buy", quantity=301, limit="10.00",
            day=partial.DAY_1,
        )
        full_buy = partial._fill(
            coordinator, ledger, clock, policy, bought["order_id"],
            volume=3_010, price="10.00", index=1, day=partial.DAY_1,
        )
        assert full_buy["state"] == "FILLED"

        clock.set(f"{partial.DAY_2}T10:00:00+08:00")
        sold = partial._manual(
            coordinator, key="impact-partial-sell", side="SELL", quantity=201,
            limit="10.00", day=partial.DAY_2,
        )
        original_terms = OrderTerms(**ledger.snapshot()["orders"][sold["order_id"]]["terms"])
        extended = coordinator.replace_order(
            "impact-extend-reference-window", sold["order_id"],
            replace(
                original_terms,
                expires_at=f"{partial.DAY_2}T10:20:00+08:00",
                settle_by=f"{partial.DAY_2}T10:22:00+08:00",
            ),
        )
        order_id = extended["order_id"]
        partial_sell = partial._fill(
            coordinator, ledger, clock, policy, order_id,
            volume=1_000, price="10.00", index=1, day=partial.DAY_2,
        )
        assert partial_sell["state"] == "PARTIALLY_FILLED"
        current = ledger.snapshot()["orders"][order_id]
        assert current["fill_progress"]["filled_quantity"] == 100
        assert current["fill_progress"]["remaining_quantity"] == 101
        assert sum(row["quantity"] for row in current["lot_allocations"]) == 101
        yield ledger, coordinator, order_id
    finally:
        lease.close()
        partial._lease_support.clear()


@pytest.mark.parametrize("operation", ["CANCEL", "REPLACE"])
def test_partial_fill_impact_reconciles_before_and_after_ledger_commit(
    partially_filled_sell, operation,
):
    ledger, coordinator, order_id = partially_filled_sell
    before = ledger.snapshot()
    original = before["orders"][order_id]
    original_allocated = sum(row["quantity"] for row in original["lot_allocations"])
    total_sellable = sum(
        lot["quantity"] for lot in before["lots"]
        if lot["instrument_id"] == partial.SYMBOL
        and lot["sellable_date"] <= partial.DAY_2
    )
    key = f"impact-partial-{operation.lower()}"
    request, shown = _preview(
        coordinator, ledger, key=key, operation=operation,
        order_id=order_id, quantity=200 if operation == "REPLACE" else None,
    )
    impact = shown["impact"]
    assert "sellable_quantity_delta" not in impact
    quantities = impact["order_quantities"]["original_order"]
    assert quantities["before_confirm"] == {
        "total_quantity": 201,
        "filled_quantity": 100,
        "remaining_quantity": 101,
        "cancelled_quantity": 0,
    }
    assert quantities["after_confirm"] == {
        "total_quantity": 201,
        "filled_quantity": 100,
        "remaining_quantity": 0,
        "cancelled_quantity": 101,
    }
    assert quantities["remaining_quantity_cancelled_on_confirm"] == 101
    assert impact["reservation_delta"]["shares_released"] == original_allocated == 101
    assert impact["sellable_quantity"]["total_sellable_shares"] == total_sellable == 201
    assert impact["sellable_quantity"]["available_to_sell_before"] == 100
    assert impact["sellable_quantity"]["currently_sellable"] == 100
    assert impact["reservation_delta"]["shares"] == (-101 if operation == "CANCEL" else 99)
    assert ledger.snapshot() == before  # Preview itself is read-only.

    result = _confirm(coordinator, request, shown)
    assert result["status"] == ("CANCELLED" if operation == "CANCEL" else "REPLACED")
    after = ledger.snapshot()
    old_after = after["orders"][order_id]
    assert old_after["fill_progress"]["filled_quantity"] == quantities["after_confirm"]["filled_quantity"]
    assert old_after["fill_progress"]["remaining_quantity"] == quantities["after_confirm"]["remaining_quantity"]
    assert old_after["fill_progress"]["cancelled_quantity"] == quantities["after_confirm"]["cancelled_quantity"]
    assert old_after["fill_progress"]["cumulative_fees"] == impact["already_incurred_fees"]["total"]

    if operation == "CANCEL":
        assert old_after["state"] == "CANCELLED"
        assert after["available_cash"] == str(
            Decimal(before["available_cash"]) + Decimal(original["reserved_cash"])
        )
        assert impact["reservation_delta"]["cash"] == f"-{original['reserved_cash']}"
        assert impact["sellable_quantity"]["available_to_sell_after_reservation_change"] == total_sellable
    else:
        replacement_id = result["operation_receipt"]["order_id"]
        replacement = after["orders"][replacement_id]
        new_quantities = impact["order_quantities"]["new_order_after_acceptance"]
        assert new_quantities == {
            "total_quantity": 200,
            "filled_quantity": 0,
            "remaining_quantity": 200,
            "cancelled_quantity": 0,
        }
        assert replacement["fill_progress"]["remaining_quantity"] == new_quantities["remaining_quantity"]
        assert Decimal(impact["reservation_delta"]["cash"]) == (
            Decimal(replacement["reserved_cash"]) - Decimal(original["reserved_cash"])
        )
        assert impact["projected_position_quantity_delta_if_fully_filled"] == -200
        assert after["available_cash"] == impact["cash"]["available_after_reservation_change"]
        active_reserved = sum(
            row["quantity"] for order in after["orders"].values()
            if order["state"] in {"ACCEPTED", "PARTIALLY_FILLED"}
            and order["terms"]["side"] == "SELL"
            and order["terms"]["instrument_id"] == partial.SYMBOL
            for row in order["lot_allocations"]
        )
        assert impact["sellable_quantity"]["available_to_sell_after_reservation_change"] == total_sellable - active_reserved
