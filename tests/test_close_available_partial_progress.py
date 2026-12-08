"""CONTROLLED close-plan regression with real Ledger commands and FIFO lots."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from aq_next.execution.close_available import (
    CloseAvailableError, available_from_initial_lots, build_plan,
    flatten_children, read_exact_manual_proof,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_risk_gate import PaperRiskGate
from aq_next.execution.risk_policy_store import RiskPolicyStore
from aq_next.paper_application import _PolicyBoundGate
from aq_next.runtime import ApplicationRuntime
from test_paper_partial_coordinator_v6 import (
    ALIAS, CALENDAR_ID, DAY_1, DAY_2, POLICY_ID, SYMBOL,
    _fill, _isolated_test_lease, _manual, _open, _policy, _reopen,
)


def _prepared(tmp_path, *, risk_bound=False):
    opened = _open(tmp_path)
    policy, ledger, coordinator, clock, *_ = opened
    if risk_bound:
        policies = RiskPolicyStore(tmp_path / "close-risk.sqlite3", profile_lease=ledger.profile_lease)
        coordinator.risk_gate = _PolicyBoundGate(
            PaperRiskGate(), policies, ledger.snapshot()["account_id"], ledger=ledger,
            round_resolver=lambda reading: "close-risk-" + reading.lower.date().isoformat(),
        )
        coordinator.risk_gate_required = True
        ledger.require_risk_admission = True
    for index, symbol in enumerate((SYMBOL, ALIAS)):
        accepted = _manual(coordinator, key=f"close-seed-{index}", instrument=symbol, quantity=201)
        _fill(coordinator, ledger, clock, policy, accepted["order_id"],
              volume=2010, price="10.00", index=1 + index * 3)
    clock.set(f"{DAY_2}T10:00:00+08:00")
    plan = build_plan(
        command_key="partial-close", state=ledger.snapshot(), target_date=DAY_2,
        policy=policy, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        price_resolver=lambda *_: "10.00",
    )
    assert len(plan["items"]) == 1
    assert [child["quantity"] for child in plan["items"][0]["children"]] == [202, 200]
    assert [row["instrument_id"] for row in plan["items"][0]["initial_lots"]] == [SYMBOL, ALIAS]
    return opened, plan


def _submit(coordinator, child):
    return _manual(coordinator, key=child["command_key"], instrument=child["instrument_id"],
                   side="SELL", quantity=child["quantity"], limit=child["limit_price"], day=DAY_2)


def _available(ledger, plan, proof):
    state = ledger.snapshot()
    state["_close_target_date"] = DAY_2
    order_id = proof["receipt"]["order_id"]
    return available_from_initial_lots(
        state, plan["items"][0], allowed_order_ids=frozenset({order_id}),
        allowed_lot_allocations={order_id: proof["initial_lot_allocations"]},
    )


@pytest.mark.parametrize("terminal", [None, "FILLED", "CANCELLED", "EXPIRED_PARTIAL"])
def test_real_child_progress_and_cold_read_explain_exact_lot_consumption(tmp_path, terminal):
    opened, plan = _prepared(tmp_path)
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = opened
    child = flatten_children(plan)[0]
    accepted = _submit(coordinator, child)
    order_id = accepted["order_id"]
    initial_allocations = deepcopy(ledger.snapshot()["orders"][order_id]["lot_allocations"])
    assert [row["quantity"] for row in initial_allocations] == [201, 1]
    _fill(coordinator, ledger, clock, policy, order_id, volume=1000, price="10.00", index=1, day=DAY_2)
    if terminal == "FILLED":
        _fill(coordinator, ledger, clock, policy, order_id, volume=1020, price="10.00", index=2, day=DAY_2)
    elif terminal == "CANCELLED":
        coordinator.cancel_order("close-cancel-remainder", order_id)
    elif terminal == "EXPIRED_PARTIAL":
        clock.set(f"{DAY_2}T15:00:00+08:00")
        coordinator.expire_unfilled("close-expire-remainder", order_id)
    _, reopened, resumed = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    proof = read_exact_manual_proof(resumed, child, plan)
    assert proof["receipt"] == accepted
    assert proof["initial_lot_allocations"] == initial_allocations
    assert _available(reopened, plan, proof) == (302 if terminal in {"CANCELLED", "EXPIRED_PARTIAL"} else 200)


def test_partial_child_without_original_allocations_fails_closed(tmp_path):
    opened, plan = _prepared(tmp_path)
    policy, ledger, coordinator, clock, *_ = opened
    accepted = _submit(coordinator, flatten_children(plan)[0])
    _fill(coordinator, ledger, clock, policy, accepted["order_id"],
          volume=1000, price="10.00", index=1, day=DAY_2)
    state = ledger.snapshot()
    state["_close_target_date"] = DAY_2
    with pytest.raises(CloseAvailableError, match="CLOSE_AVAILABLE_CHILD_LOT_PROOF_REQUIRED"):
        available_from_initial_lots(state, plan["items"][0], allowed_order_ids=frozenset({accepted["order_id"]}))


def test_result_projection_counts_both_real_alias_lots_after_partial_fill(tmp_path):
    opened, plan = _prepared(tmp_path)
    policy, ledger, coordinator, clock, *_ = opened
    child = flatten_children(plan)[0]
    accepted = _submit(coordinator, child)
    partial = _fill(coordinator, ledger, clock, policy, accepted["order_id"],
                    volume=1000, price="10.00", index=1, day=DAY_2)
    assert partial["state"] == "PARTIALLY_FILLED"
    proof = read_exact_manual_proof(coordinator, child, plan)

    result = ApplicationRuntime._project_close_available_result(
        SimpleNamespace(_ledger=ledger), plan,
        {child["command_key"]: proof["receipt"]}, {},
    )
    actual = sum(lot["quantity"] for lot in ledger.snapshot()["lots"]
                 if lot["instrument_id"] in {SYMBOL, ALIAS})
    assert actual == 302
    assert result["items"][0]["current_position_quantity"] == actual


def test_own_fill_does_not_explain_an_unrelated_sell_or_redistributed_lot_quantity(tmp_path):
    opened, plan = _prepared(tmp_path)
    policy, ledger, coordinator, clock, *_ = opened
    child = flatten_children(plan)[0]
    accepted = _submit(coordinator, child)
    _fill(coordinator, ledger, clock, policy, accepted["order_id"],
          volume=1000, price="10.00", index=1, day=DAY_2)
    proof = read_exact_manual_proof(coordinator, child, plan)
    state = ledger.snapshot()
    state["_close_target_date"] = DAY_2
    # Keep the aggregate total identical while redistributing consumption.
    state["lots"][0]["quantity"] += 1
    state["lots"][1]["quantity"] -= 1
    with pytest.raises(CloseAvailableError, match="CLOSE_AVAILABLE_INITIAL_LOT_CHANGED"):
        available_from_initial_lots(
            state, plan["items"][0], allowed_order_ids=frozenset({accepted["order_id"]}),
            allowed_lot_allocations={accepted["order_id"]: proof["initial_lot_allocations"]},
        )
    other = _manual(coordinator, key="unrelated-sell", instrument=ALIAS,
                    side="SELL", quantity=200, day=DAY_2)
    _fill(coordinator, ledger, clock, policy, other["order_id"],
          volume=2000, price="10.00", index=4, day=DAY_2)
    with pytest.raises(CloseAvailableError, match="CLOSE_AVAILABLE_INITIAL_LOT_CHANGED"):
        _available(ledger, plan, proof)


def test_original_risk_bound_accept_receipt_is_not_rejected_as_legacy_payload(tmp_path):
    opened, plan = _prepared(tmp_path, risk_bound=True)
    _policy_value, ledger, coordinator, _clock, *_ = opened
    child = flatten_children(plan)[0]
    accepted = _submit(coordinator, child)
    proof = read_exact_manual_proof(coordinator, child, plan)
    assert proof["receipt"] == accepted
    assert _available(ledger, plan, proof) == 200


@pytest.mark.parametrize("symbol,held,cap,expected", [
    ("600000.SH", 450, 349, [300, 150]),
    ("000001.SZ", 450, 349, [300, 150]),
    ("300001.SZ", 450, 349, [300, 150]),
    ("688001.SH", 400, 301, [200, 200]),
    ("920001.BJ", 150, 101, [101]),
])
def test_new_quantity_contract_split_preserves_board_lot_and_tail_rules(symbol, held, cap, expected):
    policy = paper_default_policy_from_config(
        policy_id=POLICY_ID, known_at=f"{DAY_1}T00:00:00+08:00", instruments=(symbol,),
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT, max_order_quantity=cap,
    )
    state = dict(origin="PAPER_DEFAULT", account_id="quantity-fixture", version=1,
                 new_enabled=True, hard_lock=False, timing_pending=[], orders={},
                 lots=[dict(order_id="original-lot", instrument_id=symbol, quantity=held,
                            sellable_date=DAY_2, cost="0.00")])
    item = build_plan(command_key="quantity-close", state=state, target_date=DAY_2,
                      policy=policy, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
                      price_resolver=lambda *_: "10.00")["items"][0]
    assert [child["quantity"] for child in item["children"]] == expected
    assert item["planned_quantity"] == sum(expected)
    if sum(expected) < held:
        assert "SELL_LOT_CONSTRAINT" in item["initial_residual_reasons"]
