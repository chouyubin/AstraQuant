"""Controlled offline SHORT_SELL / BUY_TO_RETURN reducer tests."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal, Context, localcontext, ROUND_CEILING
import json

import pytest

from aq_next.execution.credit_contract import StockLoanItem
from aq_next.execution.credit_execution import (
    bind_registered_credit_execution, make_credit_execution_event,
    make_credit_price_floor_evidence, project_credit_execution,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import PAPER_SIMULATED_COMMIT_DEADLINE
from aq_next.execution.credit_reducer import (
    COMMAND_SCHEMA, CreditReducerError, initial_credit_short_state,
    reduce_credit_short, replay_credit_short_commands,
)
from aq_next.execution.credit_interest import (
    begin_credit_interest, credit_interest_accrual_to_record,
    credit_interest_terms_from_policy,
)
from test_credit_account_genesis import _policy


def _binding(*, cash="100000.00", inventory_quantity=100,
             inventory_available_at="2026-09-22T10:05:00+08:00",
             tail_allowed=True, simulated=False):
    policy = _policy()
    policy = replace(
        policy,
        risk_disposition_permission=replace(
            policy.risk_disposition_permission,
            accepted_order_tail_while_paused=tail_allowed,
        ),
    )
    loan_inventory = replace(
        policy.stock_loan_inventory,
        available_at=inventory_available_at,
        items=(StockLoanItem("CN.SH.600000", inventory_quantity),),
    )
    coverage = replace(
        policy.equity_coverage, status="COMPLETE_FOR_NEW_RISK", unsupported_event_types=(),
    )
    policy = replace(policy, stock_loan_inventory=loan_inventory, equity_coverage=coverage)
    execution = paper_default_policy_from_config(
        policy_id="CONTROLLED-CREDIT-EXECUTION@1",
        known_at="2026-09-22T10:00:00+08:00",
        instruments=("600000.SH",), lower="0.01", upper="30.00",
        simulation_closeout_policy_id=(
            PAPER_SIMULATED_COMMIT_DEADLINE if simulated else None
        ),
    )
    binding = bind_registered_credit_execution(
        credit_policy=policy, execution_policy=execution,
        policy_registry={execution.policy_id: execution},
        calendar_id="CONTROLLED-CALENDAR@1",
        calendar_registry={"CONTROLLED-CALENDAR@1": (
            "2026-09-23", "2026-09-24", "2026-09-25", "2026-09-28",
        )},
    )
    return binding, initial_credit_short_state(
        binding, initial_cash=cash, new_risk_enabled=True,
    )


def _command(kind, key, version, **fields):
    if type(kind) is str and kind in {"ACCEPT_SHORT", "ACCEPT_RETURN"} and "accepted_at" not in fields:
        if "decision_at" in fields:
            fields["accepted_at"] = fields["decision_at"]
    if type(kind) is str and kind in {"EXECUTE_SHORT", "EXECUTE_RETURN", "NO_FILL"}:
        event = fields.get("event_record")
        if type(event) is dict and "available_at" in event:
            fields.setdefault("observation_cutoff", event["available_at"])
            fields.setdefault(
                "observed_at",
                (datetime.fromisoformat(event["available_at"]) + timedelta(minutes=1)).isoformat(),
            )
    return {"schema": COMMAND_SCHEMA, "kind": kind, "command_key": key,
            "expected_version": version, **fields}


def _event(binding, day, *, price, row="row", available="10:07:00", quantity=100,
           occurred="10:06:00"):
    available_at = (available if "T" in available else f"{day}T{available}+08:00")
    occurred_at = (occurred if "T" in occurred else f"{day}T{occurred}+08:00")
    return make_credit_execution_event(
        binding, source_provider="CONTROLLED-SOURCE@1", source_record_id=row,
        source_payload_sha256="b" * 64, instrument_id="CN.SH.600000",
        target_date=day, occurred_at=occurred_at,
        available_at=available_at, price=price,
        executable_quantity=quantity,
    ).record()


def _floor_event(binding, day="2026-09-23", *, price="8.00", liquidity_basis="TRADE"):
    return make_credit_execution_event(
        binding, source_provider="CONTROLLED-SOURCE@1", source_record_id="floor-row",
        source_payload_sha256="c" * 64, instrument_id="CN.SH.600000",
        target_date=day, occurred_at=f"{day}T10:03:00+08:00",
        available_at=f"{day}T10:04:00+08:00", price=price,
        executable_quantity=100, liquidity_basis=liquidity_basis,
    ).record()


def _accept_short(
    binding, state, *, order="short-1", limit="9.00", day="2026-09-23", key=None,
    price_floor_basis="LATEST_TRADE", price_floor_record=None,
):
    return reduce_credit_short(state, _command(
        "ACCEPT_SHORT", key or f"accept-{order}", state["version"],
        order_id=order, instrument_id="CN.SH.600000", quantity=100,
        limit_price=limit, target_date=day,
        decision_at=f"{day}T10:05:00+08:00",
        knowledge_cutoff=f"{day}T10:04:00+08:00",
        price_floor_basis=price_floor_basis,
        price_floor_record=price_floor_record or _floor_event(binding, day),
    ), binding)


def _execute_short(binding, state, event, *, order="short-1", key="execute-short-1"):
    return reduce_credit_short(state, _command(
        "EXECUTE_SHORT", key, state["version"], order_id=order,
        event_record=event,
    ), binding)


def _accept_return(binding, state, *, debt_id="DEBT:short-1", order="return-1",
                   limit="11.00", day="2026-09-24", quantity=100, key=None,
                   accepted_at=None):
    return reduce_credit_short(state, _command(
        "ACCEPT_RETURN", key or f"accept-{order}", state["version"],
        order_id=order, debt_id=debt_id, quantity=quantity,
        limit_price=limit, target_date=day,
        decision_at=f"{day}T10:05:00+08:00",
        knowledge_cutoff=f"{day}T10:04:00+08:00",
        **({"accepted_at": accepted_at} if accepted_at is not None else {}),
    ), binding)


def test_short_then_t1_return_is_deterministic_and_uses_an_independent_cash_oracle():
    binding, genesis = _binding()
    accepted, accepted_receipt = _accept_short(binding, genesis)
    short_event = _event(binding, "2026-09-23", price="10.00", row="short-fill")
    opened, open_receipt = _execute_short(binding, accepted, short_event)
    assert accepted_receipt["status"] == "ACCEPTED"
    assert open_receipt["status"] == "FILLED"
    assert opened["inventory"]["CN.SH.600000"] == {
        "total": 100, "available": 0, "reserved": 0, "outstanding": 100,
    }
    debt = opened["debts"]["DEBT:short-1"]
    assert debt["restricted_proceeds"] == "1000.00"
    assert debt["quantity"] == 100

    returned_order, accept_receipt = _accept_return(binding, opened)
    buy_event = _event(binding, "2026-09-24", price="8.00", row="buy-fill")
    projection = project_credit_execution(
        binding, business_type="BUY_TO_RETURN", instrument_id="CN.SH.600000",
        quantity=100, limit_price="11.00",
        accepted_at="2026-09-24T10:05:00+08:00",
        observation_cutoff="2026-09-24T10:07:00+08:00",
        observed_at="2026-09-24T10:08:00+08:00", event_record=buy_event,
    )
    closed, close_receipt = reduce_credit_short(returned_order, _command(
        "EXECUTE_RETURN", "execute-return-1", returned_order["version"],
        order_id="return-1", event_record=buy_event,
    ), binding)

    # Independent arithmetic: one natural day at 10.1% on the bound opening
    # value, rounded up to the policy's one-cent quantum.
    expected_interest = (
        (Decimal("1000.00") * Decimal("0.101") / Decimal(365))
        .quantize(Decimal("0.01"), rounding=ROUND_CEILING)
    )
    assert expected_interest == Decimal("0.28")
    expected_cash = (
        Decimal("100000.00") + Decimal(open_receipt["gross"]) - Decimal(open_receipt["fee"])
        - Decimal(projection.gross_amount) - Decimal(projection.fee_amount) - expected_interest
    ).quantize(Decimal("0.01"))
    assert close_receipt["interest_paid"] == "0.28"
    assert closed["cash_balance"] == format(expected_cash, ".2f")
    assert closed["debts"]["DEBT:short-1"]["status"] == "CLOSED"
    assert closed["inventory"]["CN.SH.600000"]["available"] == 100
    assert closed["inventory"]["CN.SH.600000"]["outstanding"] == 0
    assert closed["orders"]["short-1"]["status"] == "FILLED"
    assert closed["orders"]["return-1"]["status"] == "FILLED"
    assert accept_receipt["status"] == "ACCEPTED"


def test_full_return_interest_is_bound_to_open_date_across_weekend():
    binding, state = _binding()
    state, _ = _accept_short(binding, state)
    state, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row="weekend-open"),
    )
    state, _ = _accept_return(binding, state, day="2026-09-28")
    closed, receipt = reduce_credit_short(state, _command(
        "EXECUTE_RETURN", "weekend-close", state["version"], order_id="return-1",
        event_record=_event(binding, "2026-09-28", price="8.00", row="weekend-close"),
    ), binding)

    expected = (Decimal("1000.00") * Decimal("0.101") * Decimal(5) / Decimal(365))
    expected = expected.quantize(Decimal("0.01"), rounding=ROUND_CEILING)
    assert expected == Decimal("1.39")
    assert receipt["interest_paid"] == "1.39"
    debt = closed["debts"]["DEBT:short-1"]
    assert debt["last_return_date"] == "2026-09-28"
    assert debt["interest_last_day"] == "2026-09-23"
    assert debt["interest_accrual"]["incremental_amount"] == "1.39"


def test_open_debt_interest_cursor_cannot_be_advanced_to_undercharge_return():
    binding, state = _binding()
    state, _ = _accept_short(binding, state)
    opened, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row="cursor-open"),
    )
    forged_debt = dict(opened["debts"]["DEBT:short-1"], interest_last_day="2026-09-27")
    forged = dict(opened, debts={"DEBT:short-1": forged_debt})
    before = forged
    with pytest.raises(CreditReducerError, match="INTEREST_CURSOR_INVALID"):
        _accept_return(binding, forged, day="2026-09-28")
    assert forged is before
    assert forged["debts"]["DEBT:short-1"]["interest_last_day"] == "2026-09-27"


def test_recovery_cannot_change_the_bound_open_value_interest_base():
    binding, state = _binding()
    state, _ = _accept_short(binding, state)
    opened, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row="base-open"),
    )
    terms = credit_interest_terms_from_policy(
        binding.credit_policy, "SHORT_LOAN", "1.00",
        expected_policy_digest=binding.credit_policy_digest,
    )
    accrual = begin_credit_interest(
        terms, expected_policy_digest=binding.credit_policy_digest,
    )
    forged_debt = dict(
        opened["debts"]["DEBT:short-1"], interest_base="1.00",
        interest_accrual=credit_interest_accrual_to_record(
            accrual, expected_policy_digest=binding.credit_policy_digest,
        ),
    )
    forged = dict(opened, debts={"DEBT:short-1": forged_debt})
    with pytest.raises(CreditReducerError, match="DEBT_EVOLUTION_INVALID"):
        _accept_return(binding, forged, day="2026-09-24")
    assert opened["debts"]["DEBT:short-1"]["interest_base"] == "1000.00"


@pytest.mark.parametrize("tail_allowed", [False, True])
def test_accepted_short_execution_obeys_paused_tail_permission(tail_allowed):
    binding, state = _binding(tail_allowed=tail_allowed)
    accepted, _ = _accept_short(binding, state)
    paused = dict(accepted, paused=True)
    event = _event(binding, "2026-09-23", price="10.00", row=f"paused-short-{tail_allowed}")
    if not tail_allowed:
        with pytest.raises(CreditReducerError, match="ACCEPTED_ORDER_TAIL_DISABLED_WHILE_PAUSED"):
            _execute_short(binding, paused, event)
        assert paused["version"] == accepted["version"]
        assert paused["inventory"] == accepted["inventory"]
        assert paused["debts"] == {}
    else:
        filled, receipt = _execute_short(binding, paused, event)
        assert receipt["status"] == "FILLED"
        assert filled["debts"]["DEBT:short-1"]["quantity"] == 100


@pytest.mark.parametrize("tail_allowed", [False, True])
def test_accepted_return_execution_obeys_paused_tail_permission(tail_allowed):
    binding, state = _binding(tail_allowed=tail_allowed)
    state, _ = _accept_short(binding, state)
    state, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row=f"paused-open-{tail_allowed}"),
    )
    accepted, _ = _accept_return(binding, state)
    paused = dict(accepted, paused=True)
    event = _event(binding, "2026-09-24", price="8.00", row=f"paused-return-{tail_allowed}")
    if not tail_allowed:
        with pytest.raises(CreditReducerError, match="ACCEPTED_ORDER_TAIL_DISABLED_WHILE_PAUSED"):
            reduce_credit_short(paused, _command(
                "EXECUTE_RETURN", "execute-paused-return", paused["version"],
                order_id="return-1", event_record=event,
            ), binding)
        assert paused["version"] == accepted["version"]
        assert paused["debts"] == accepted["debts"]
        assert paused["orders"] == accepted["orders"]
    else:
        filled, receipt = reduce_credit_short(paused, _command(
            "EXECUTE_RETURN", "execute-paused-return", paused["version"],
            order_id="return-1", event_record=event,
        ), binding)
        assert receipt["status"] == "FILLED"
        assert filled["debts"]["DEBT:short-1"]["status"] == "CLOSED"


@pytest.mark.parametrize("kind", [[], {}, None])
def test_malformed_command_kind_raises_stable_reducer_error(kind):
    binding, state = _binding()
    with pytest.raises(CreditReducerError, match="COMMAND_UNSUPPORTED"):
        reduce_credit_short(state, _command(
            kind, "malformed-kind", state["version"],
        ), binding)
    assert state["version"] == 0
    assert state["cash_balance"] == "100000.00"


def test_applied_command_receipt_index_cannot_be_forged_or_truncated():
    binding, genesis = _binding()
    accepted, receipt = _accept_short(binding, genesis)
    request_digest = receipt["request_digest"]
    # A complete, internally valid-looking receipt cannot be grafted onto a
    # genesis that has no matching order projection.
    forged = dict(
        genesis, version=1,
        applied_commands={receipt["command_key"]: {
            "request_digest": request_digest, "receipt": receipt,
        }},
    )
    with pytest.raises(CreditReducerError, match="COMMAND_RECEIPT_INVALID"):
        reduce_credit_short(forged, _command(
            "ACCEPT_SHORT", receipt["command_key"], 1,
        ), binding)

    truncated = dict(accepted, applied_commands={})
    with pytest.raises(CreditReducerError, match="COMMAND_INDEX_INVALID"):
        reduce_credit_short(truncated, _command(
            "CANCEL", "cancel-after-index-truncate", truncated["version"],
            order_id="short-1", reason="USER_CANCELLED",
        ), binding)


@pytest.mark.parametrize("schema", [
    "AQN-CREDIT-SHORT-REDUCER-STATE/1",
    "AQN-CREDIT-SHORT-REDUCER-STATE/2",
    "AQN-CREDIT-SHORT-REDUCER-STATE/3",
])
def test_previous_reducer_state_schemas_are_rejected_after_format_upgrade(schema):
    binding, genesis = _binding()
    old_state = dict(genesis, schema=schema)
    with pytest.raises(CreditReducerError, match="STATE_INVALID"):
        reduce_credit_short(old_state, _command(
            "ACCEPT_SHORT", "old-state-schema", 0,
        ), binding)


def test_terminal_order_reservations_and_debt_ids_remain_type_checked():
    binding, state = _binding()
    accepted, _ = _accept_short(binding, state)
    cancelled, _ = reduce_credit_short(accepted, _command(
        "CANCEL", "cancel-for-terminal-tamper", accepted["version"],
        order_id="short-1", reason="USER_CANCELLED",
    ), binding)
    malformed = dict(cancelled["orders"]["short-1"], margin_reserved=[])
    forged = dict(cancelled, orders={"short-1": malformed})
    with pytest.raises(CreditReducerError, match="MONEY_INVALID"):
        reduce_credit_short(forged, _command(
            "ACCEPT_SHORT", "after-malformed-history", forged["version"],
            order_id="short-2", instrument_id="CN.SH.600000", quantity=100,
            limit_price="9.00", target_date="2026-09-23",
            decision_at="2026-09-23T10:05:00+08:00",
            knowledge_cutoff="2026-09-23T10:04:00+08:00",
            price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
        ), binding)

    state, _ = _execute_short(
        binding, accepted,
        _event(binding, "2026-09-23", price="10.00", row="debt-instrument-type"),
    )
    malformed_debt = dict(state["debts"]["DEBT:short-1"], instrument_id=[])
    forged = dict(state, debts={"DEBT:short-1": malformed_debt})
    with pytest.raises(CreditReducerError, match="DEBT_INVALID"):
        reduce_credit_short(forged, _command(
            "ACCEPT_RETURN", "malformed-debt-instrument", forged["version"],
            order_id="return-1", debt_id="DEBT:short-1", quantity=100,
            limit_price="11.00", target_date="2026-09-24",
            decision_at="2026-09-24T10:05:00+08:00",
            knowledge_cutoff="2026-09-24T10:04:00+08:00",
        ), binding)


def test_replay_rejects_non_json_receipt_with_structured_history_error():
    binding, genesis = _binding()
    command = _command(
        "ACCEPT_SHORT", "replay-non-json", 0, order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    with pytest.raises(CreditReducerError, match="HISTORY_INVALID"):
        replay_credit_short_commands(genesis, [{
            "command": command, "receipt": {"invalid": set()},
        }], binding)


def test_unhashable_recovery_fields_raise_structured_errors():
    binding, state = _binding()
    accepted, _ = _accept_short(binding, state)
    forged_order = dict(accepted["orders"]["short-1"], instrument_id=[])
    forged = dict(accepted, orders={"short-1": forged_order})
    with pytest.raises(CreditReducerError, match="ORDER_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "bad-instrument", forged["version"], order_id="short-1",
            reason="USER_CANCELLED",
        ), binding)

    state, _ = _execute_short(
        binding, accepted,
        _event(binding, "2026-09-23", price="10.00", row="bad-debt-open"),
    )
    state, _ = _accept_return(binding, state)
    state, _ = reduce_credit_short(state, _command(
        "EXECUTE_RETURN", "bad-debt-close", state["version"], order_id="return-1",
        event_record=_event(binding, "2026-09-24", price="8.00", row="bad-debt-close"),
    ), binding)
    forged_order = dict(state["orders"]["return-1"], debt_id=[])
    forged = dict(state, orders={**state["orders"], "return-1": forged_order})
    with pytest.raises(CreditReducerError, match="IDENTIFIER_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "bad-debt-id", forged["version"], order_id="return-1",
            reason="USER_CANCELLED",
        ), binding)


def test_short_acceptance_reserves_finite_stock_and_fails_closed_when_disabled_or_underfunded():
    binding, genesis = _binding(cash="100.00")
    with pytest.raises(CreditReducerError, match="INSUFFICIENT_FREE_CASH"):
        _accept_short(binding, genesis)
    assert genesis["version"] == 0
    assert genesis["inventory"]["CN.SH.600000"]["available"] == 100

    disabled = dict(genesis, new_risk_enabled=False)
    with pytest.raises(CreditReducerError, match="NEW_RISK_DISABLED"):
        _accept_short(binding, disabled)

    binding, genesis = _binding(inventory_quantity=100)
    accepted, _ = _accept_short(binding, genesis)
    assert accepted["inventory"]["CN.SH.600000"]["available"] == 0
    assert accepted["inventory"]["CN.SH.600000"]["reserved"] == 100
    with pytest.raises(CreditReducerError, match="LOAN_INVENTORY_EXHAUSTED"):
        _accept_short(binding, accepted, order="short-2")


def test_short_order_price_must_respect_a_time_bound_trade_or_previous_close_reference():
    binding, genesis = _binding()
    with pytest.raises(CreditReducerError, match="SHORT_LIMIT_BELOW_PRICE_FLOOR"):
        _accept_short(binding, genesis, limit="7.99")
    assert genesis["version"] == 0
    assert genesis["inventory"]["CN.SH.600000"]["available"] == 100

    previous_close = _floor_event(binding, "2026-09-23", price="10.00")
    accepted, receipt = reduce_credit_short(genesis, _command(
        "ACCEPT_SHORT", "accept-previous-close", genesis["version"],
        order_id="short-previous-close", instrument_id="CN.SH.600000",
        quantity=100, limit_price="10.00", target_date="2026-09-24",
        decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
        price_floor_basis="PREVIOUS_CLOSE", price_floor_record=previous_close,
    ), binding)
    assert receipt["status"] == "ACCEPTED"
    assert accepted["orders"]["short-previous-close"]["price_floor"] == "10.00"

    with pytest.raises(CreditReducerError, match="PRICE_FLOOR_EVIDENCE_INVALID"):
        _accept_short(
            binding, genesis,
            price_floor_record=_floor_event(
                binding, liquidity_basis="ORDER_BOOK",
            ),
        )


def test_paper_short_price_floor_is_explicitly_a_capacity_free_bar_reference():
    binding, genesis = _binding(simulated=True)
    floor = make_credit_price_floor_evidence(
        binding,
        source_provider="akshare-tencent-sina@1.18.95",
        source_record_id="minute-bar-20260923-1003",
        source_payload_sha256="d" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:03:00+08:00",
        available_at="2026-09-23T10:04:00+08:00",
        price="8.00",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    ).record()
    accepted, receipt = _accept_short(
        binding, genesis,
        price_floor_basis="PAPER_SIMULATED_BAR_CLOSE",
        price_floor_record=floor,
    )
    assert receipt["status"] == "ACCEPTED"
    assert accepted["orders"]["short-1"]["price_floor"] == "8.00"
    assert "executable_quantity" not in floor

    with pytest.raises(CreditReducerError, match="PRICE_FLOOR_EVIDENCE_INVALID"):
        _accept_short(binding, genesis, price_floor_record=floor)


def test_paper_short_can_bind_a_prior_day_close_without_claiming_current_day_fill_capacity():
    binding, genesis = _binding(simulated=True)
    floor = make_credit_price_floor_evidence(
        binding,
        source_provider="akshare-tencent-sina@1.18.95",
        source_record_id="daily-close-20260923",
        source_payload_sha256="e" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T15:00:00+08:00",
        available_at="2026-09-24T09:00:00+08:00",
        price="8.25",
        basis="PAPER_SIMULATED_PREVIOUS_CLOSE",
    ).record()
    accepted, receipt = _accept_short(
        binding, genesis, day="2026-09-24", limit="8.25",
        price_floor_basis="PAPER_SIMULATED_PREVIOUS_CLOSE",
        price_floor_record=floor,
    )
    assert receipt["status"] == "ACCEPTED"
    assert accepted["orders"]["short-1"]["price_floor"] == "8.25"


@pytest.mark.parametrize(
    "basis", ["PAPER_SIMULATED_BAR_CLOSE", "PAPER_SIMULATED_PREVIOUS_CLOSE"],
)
def test_recovered_state_cannot_claim_paper_price_floor_without_bound_simulation_policy(basis):
    binding, state = _binding()
    accepted, _ = _accept_short(binding, state)
    tampered = deepcopy(accepted)
    tampered["orders"]["short-1"]["price_floor_basis"] = basis
    cancel = _command(
        "CANCEL", "cancel-after-floor-tamper", tampered["version"],
        order_id="short-1", reason="USER_CANCELLED",
    )
    with pytest.raises(CreditReducerError, match="PRICE_FLOOR_INVALID"):
        reduce_credit_short(tampered, cancel, binding)


def test_new_risk_rejects_policy_inventory_not_yet_available_at_cutoff():
    binding, genesis = _binding(
        inventory_available_at="2026-09-23T10:05:00+08:00",
    )
    with pytest.raises(CreditReducerError, match="POLICY_NOT_KNOWN_AT_DECISION"):
        _accept_short(binding, genesis)
    assert genesis["inventory"]["CN.SH.600000"]["available"] == 100


def test_same_event_capacity_cannot_be_reused_with_a_new_command_key():
    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a")
    state, _ = _accept_short(binding, state, order="short-b")
    event = _event(binding, "2026-09-23", price="10.00", row="same-capacity")
    state, _ = _execute_short(binding, state, event, order="short-a", key="fill-a")
    before = state
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_EXHAUSTED"):
        _execute_short(binding, state, event, order="short-b", key="fill-b")
    assert before["version"] == state["version"]
    assert state["inventory"]["CN.SH.600000"]["outstanding"] == 100


def test_event_capacity_cannot_be_reused_through_changed_timing_decoration():
    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a")
    state, _ = _accept_short(binding, state, order="short-b")
    event = _event(binding, "2026-09-23", price="10.00", row="same-source-row")
    state, _ = _execute_short(binding, state, event, order="short-a", key="fill-a")

    # Source payload identity and executable capacity are stable.  Repacking
    # the same row with another caller-supplied availability decoration changes
    # event evidence_id, but must not mint a second fill capacity.
    decorated = _event(
        binding, "2026-09-23", price="10.00", row="same-source-row",
        available="10:08:00",
    )
    assert decorated["evidence_id"] != event["evidence_id"]
    before = state
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_IDENTITY_MISMATCH"):
        _execute_short(binding, state, decorated, order="short-b", key="fill-b")
    assert before["version"] == state["version"]
    assert state["inventory"]["CN.SH.600000"]["outstanding"] == 100


def test_same_source_identity_cannot_consume_capacity_at_conflicting_prices():
    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a")
    state, _ = _accept_short(binding, state, order="short-b")
    first = _event(
        binding, "2026-09-23", price="10.00", row="conflicting-price", quantity=200,
    )
    state, _ = _execute_short(binding, state, first, order="short-a", key="price-fill-a")
    conflicting = _event(
        binding, "2026-09-23", price="12.00", row="conflicting-price", quantity=200,
    )
    before = json.loads(json.dumps(state, sort_keys=True))
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_IDENTITY_MISMATCH"):
        _execute_short(binding, state, conflicting, order="short-b", key="price-fill-b")
    assert state == before


def test_short_sell_limit_no_fill_releases_stock_and_cancel_is_idempotent():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis, limit="11.00")
    event = _event(binding, "2026-09-23", price="10.00", row="below-limit")
    no_fill, receipt = reduce_credit_short(accepted, _command(
        "NO_FILL", "no-fill-1", accepted["version"], order_id="short-1",
        reason="LIMIT_NOT_MET", event_record=event,
    ), binding)
    assert receipt["status"] == "NO_FILL"
    assert no_fill["inventory"]["CN.SH.600000"]["available"] == 100
    assert no_fill["inventory"]["CN.SH.600000"]["reserved"] == 0

    open_state, _ = _accept_short(binding, genesis, order="short-2")
    cancelled, cancel_receipt = reduce_credit_short(open_state, _command(
        "CANCEL", "cancel-2", open_state["version"], order_id="short-2",
        reason="USER_CANCELLED",
    ), binding)
    replayed, again = reduce_credit_short(open_state, _command(
        "CANCEL", "cancel-2", open_state["version"], order_id="short-2",
        reason="USER_CANCELLED",
    ), binding)
    assert again == cancel_receipt
    assert replayed == cancelled
    assert cancelled["inventory"]["CN.SH.600000"]["available"] == 100


def test_no_fill_obeys_paused_accepted_order_tail_for_short_and_return():
    binding, genesis = _binding(tail_allowed=False)
    short, _ = _accept_short(binding, genesis, limit="9.00")
    paused_short = dict(short, paused=True)
    with pytest.raises(CreditReducerError, match="ACCEPTED_ORDER_TAIL_DISABLED_WHILE_PAUSED"):
        reduce_credit_short(paused_short, _command(
            "NO_FILL", "paused-short-no-fill", paused_short["version"],
            order_id="short-1", reason="LIMIT_NOT_MET",
            event_record=_event(binding, "2026-09-23", price="8.00", row="paused-short"),
        ), binding)

    opened, _ = _execute_short(
        binding, short, _event(binding, "2026-09-23", price="10.00", row="tail-open"),
    )
    pending, _ = _accept_return(binding, opened, limit="7.50")
    paused_return = dict(pending, paused=True)
    with pytest.raises(CreditReducerError, match="ACCEPTED_ORDER_TAIL_DISABLED_WHILE_PAUSED"):
        reduce_credit_short(paused_return, _command(
            "NO_FILL", "paused-return-no-fill", paused_return["version"],
            order_id="return-1", reason="LIMIT_NOT_MET",
            event_record=_event(binding, "2026-09-24", price="8.00", row="paused-return"),
        ), binding)


def test_no_fill_and_fill_must_agree_on_the_same_source_row_identity():
    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a", limit="9.00")
    state, _ = _accept_short(binding, state, order="short-b", limit="12.00")
    filled_event = _event(
        binding, "2026-09-23", price="10.00", row="fill-then-no-fill", quantity=100,
    )
    state, _ = _execute_short(binding, state, filled_event, order="short-a", key="fill-first")
    conflicting_no_fill = _event(
        binding, "2026-09-23", price="8.00", row="fill-then-no-fill", quantity=100,
    )
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_IDENTITY_MISMATCH"):
        reduce_credit_short(state, _command(
            "NO_FILL", "no-fill-after-fill", state["version"], order_id="short-b",
            reason="LIMIT_NOT_MET", event_record=conflicting_no_fill,
        ), binding)

    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a", limit="9.00")
    state, _ = _accept_short(binding, state, order="short-b", limit="9.00")
    no_fill_event = _event(
        binding, "2026-09-23", price="8.00", row="no-fill-then-fill", quantity=100,
    )
    state, _ = reduce_credit_short(state, _command(
        "NO_FILL", "no-fill-first", state["version"], order_id="short-a",
        reason="LIMIT_NOT_MET", event_record=no_fill_event,
    ), binding)
    conflicting_fill = _event(
        binding, "2026-09-23", price="10.00", row="no-fill-then-fill", quantity=100,
    )
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_IDENTITY_MISMATCH"):
        _execute_short(binding, state, conflicting_fill, order="short-b", key="fill-after")


def test_reducer_and_replay_reject_order_decision_time_reversal_after_return():
    binding, genesis = _binding()
    state = genesis
    records = []

    def apply(command):
        nonlocal state
        state, receipt = reduce_credit_short(state, command, binding)
        records.append({"command": command, "receipt": receipt})

    apply(_command(
        "ACCEPT_SHORT", "open-accept", state["version"], order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    ))
    apply(_command(
        "EXECUTE_SHORT", "open-fill", state["version"], order_id="short-1",
        event_record=_event(binding, "2026-09-23", price="10.00", row="timeline-open"),
    ))
    apply(_command(
        "ACCEPT_RETURN", "return-accept", state["version"], order_id="return-1",
        debt_id="DEBT:short-1", quantity=100, limit_price="11.00",
        target_date="2026-09-24", decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
    ))
    apply(_command(
        "EXECUTE_RETURN", "return-fill", state["version"], order_id="return-1",
        event_record=_event(binding, "2026-09-24", price="8.00", row="timeline-return"),
    ))
    assert state["inventory"]["CN.SH.600000"]["available"] == 100
    assert state["debts"]["DEBT:short-1"]["status"] == "CLOSED"

    backdated = _command(
        "ACCEPT_SHORT", "backdated-short", state["version"], order_id="short-2",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        reduce_credit_short(state, backdated, binding)
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        replay_credit_short_commands(
            genesis, records + [{"command": backdated, "receipt": {}}], binding,
        )
    assert state["version"] == 4
    assert state["inventory"]["CN.SH.600000"]["available"] == 100


def test_cancel_receipt_reason_cannot_be_rewritten_as_no_fill():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis)
    cancelled, _ = reduce_credit_short(accepted, _command(
        "CANCEL", "cancel-reason", accepted["version"], order_id="short-1",
        reason="USER_CANCELLED",
    ), binding)

    forged = json.loads(json.dumps(cancelled))
    forged["applied_commands"]["cancel-reason"]["receipt"]["reason"] = "LIMIT_NOT_MET"
    with pytest.raises(CreditReducerError, match="COMMAND_RECEIPT_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "cancel-reason", accepted["version"], order_id="short-1",
            reason="USER_CANCELLED",
        ), binding)


def test_recovery_cannot_extend_contract_maturity():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis)
    opened, _ = _execute_short(
        binding, accepted, _event(binding, "2026-09-23", price="10.00", row="maturity-open"),
    )
    debt = dict(opened["debts"]["DEBT:short-1"], maturity_date="2027-12-31")
    forged = dict(opened, debts={"DEBT:short-1": debt})

    with pytest.raises(CreditReducerError, match="DEBT_MATURITY_INVALID"):
        _accept_return(binding, forged, day="2026-09-24")
    assert opened["debts"]["DEBT:short-1"]["maturity_date"] != "2027-12-31"


def test_replay_rejects_return_acceptance_before_debt_opening_fill():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis, key="b-open-accept")
    opened, _ = _execute_short(
        binding, accepted, _event(binding, "2026-09-23", price="10.00", row="ordering-open"),
        key="c-open-fill",
    )
    pending, _ = _accept_return(binding, opened, key="z-return-accept")
    closed, _ = reduce_credit_short(pending, _command(
        "EXECUTE_RETURN", "a-return-fill", pending["version"], order_id="return-1",
        event_record=_event(binding, "2026-09-24", price="8.00", row="ordering-close"),
    ), binding)

    forged = json.loads(json.dumps(closed))
    for record in forged["applied_commands"].values():
        receipt = record["receipt"]
        if receipt["command_key"] == "z-return-accept":
            receipt["version"] = 1
        elif receipt["command_key"] == "b-open-accept":
            receipt["version"] = 2
        elif receipt["command_key"] == "c-open-fill":
            receipt["version"] = 3
        elif receipt["command_key"] == "a-return-fill":
            receipt["version"] = 4

    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "ordering-probe", forged["version"], order_id="short-1",
            reason="USER_CANCELLED",
        ), binding)


def test_t1_and_evidence_causality_are_enforced_without_mutating_state():
    binding, genesis = _binding()
    state, _ = _accept_short(binding, genesis)
    state, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row="short"),
    )
    before = state
    with pytest.raises(CreditReducerError, match="T1_RETURN_BLOCKED"):
        _accept_return(
            binding, state, day="2026-09-23",
            accepted_at="2026-09-23T10:08:00+08:00",
        )
    pending, _ = _accept_return(binding, state)
    future = _event(binding, "2026-09-24", price="8.00", row="future",
                    available="10:06:00")
    with pytest.raises(CreditReducerError, match="OBSERVATION_TIME_INVALID"):
        reduce_credit_short(pending, _command(
            "EXECUTE_RETURN", "future-evidence", pending["version"],
            order_id="return-1", event_record=future,
            observation_cutoff="2026-09-24T10:05:00+08:00",
            observed_at="2026-09-24T10:08:00+08:00",
        ), binding)
    assert state is before
    assert state["debts"]["DEBT:short-1"]["quantity"] == 100


def test_command_replay_reconstructs_state_and_detects_receipt_tampering():
    binding, genesis = _binding()
    accept = _command(
        "ACCEPT_SHORT", "accept-replay", 0, order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    state, receipt = reduce_credit_short(genesis, accept, binding)
    records = [{"command": accept, "receipt": receipt}]
    replayed = replay_credit_short_commands(genesis, records, binding)
    assert replayed == state
    tampered = [{"command": accept, "receipt": dict(receipt, status="FILLED")}]
    with pytest.raises(CreditReducerError, match="RECEIPT_REPLAY_MISMATCH"):
        replay_credit_short_commands(genesis, tampered, binding)


def test_post_accept_event_window_fills_and_replays_exactly():
    binding, genesis = _binding()
    accept = _command(
        "ACCEPT_SHORT", "causal-accept", 0, order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        accepted_at="2026-09-23T10:05:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    accepted, accept_receipt = reduce_credit_short(genesis, accept, binding)
    event = _event(
        binding, "2026-09-23", price="10.00", row="causal-fill",
        occurred="10:06:00", available="10:07:00",
    )
    execute = _command(
        "EXECUTE_SHORT", "causal-execute", 1, order_id="short-1",
        event_record=event, observation_cutoff="2026-09-23T10:07:00+08:00",
        observed_at="2026-09-23T10:08:00+08:00",
    )
    filled, execute_receipt = reduce_credit_short(accepted, execute, binding)
    assert filled["orders"]["short-1"]["accepted_at"] == "2026-09-23T10:05:00+08:00"
    assert filled["orders"]["short-1"]["event_occurred_at"] == "2026-09-23T10:06:00+08:00"
    assert filled["orders"]["short-1"]["event_available_at"] == "2026-09-23T10:07:00+08:00"
    assert execute_receipt["observed_at"] == "2026-09-23T10:08:00+08:00"
    assert replay_credit_short_commands(genesis, [
        {"command": accept, "receipt": accept_receipt},
        {"command": execute, "receipt": execute_receipt},
    ], binding) == filled


@pytest.mark.parametrize("change", [
    lambda command: command.update({"observation_cutoff": "2026-09-23T10:06:59+08:00"}),
    lambda command: command.update({"observed_at": "2026-09-23T10:06:59+08:00"}),
    lambda command: command.update({"observed_at": "2026-09-24T10:08:00+08:00"}),
])
def test_execute_rejects_late_availability_early_observation_and_cross_day(change):
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis)
    event = _event(
        binding, "2026-09-23", price="10.00", row="bad-window",
        occurred="10:06:00", available="10:07:00",
    )
    command = _command(
        "EXECUTE_SHORT", "bad-window", accepted["version"],
        order_id="short-1", event_record=event,
        observation_cutoff="2026-09-23T10:07:00+08:00",
        observed_at="2026-09-23T10:08:00+08:00",
    )
    change(command)
    with pytest.raises(CreditReducerError, match="OBSERVATION_TIME_INVALID"):
        reduce_credit_short(accepted, command, binding)
    assert accepted["orders"]["short-1"]["status"] == "ACCEPTED"


def test_execute_rejects_event_at_or_before_acceptance_and_observation_regression():
    binding, genesis = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, genesis, order="short-a")
    state, _ = _accept_short(binding, state, order="short-b")
    early = _event(
        binding, "2026-09-23", price="10.00", row="early",
        occurred="10:05:00", available="10:07:00",
    )
    with pytest.raises(CreditReducerError, match="OBSERVATION_TIME_INVALID"):
        _execute_short(binding, state, early, order="short-a", key="early-fill")
    first = _event(
        binding, "2026-09-23", price="10.00", row="first",
        occurred="10:06:00", available="10:07:00",
    )
    state, _ = _execute_short(binding, state, first, order="short-a", key="first-fill")
    second = _event(
        binding, "2026-09-23", price="10.00", row="second",
        occurred="10:06:30", available="10:07:00",
    )
    regressed = _command(
        "EXECUTE_SHORT", "regressed-fill", state["version"], order_id="short-b",
        event_record=second, observation_cutoff="2026-09-23T10:07:00+08:00",
        observed_at="2026-09-23T10:07:30+08:00",
    )
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        reduce_credit_short(state, regressed, binding)


def test_old_command_schema_and_rewritten_execution_history_fail_closed():
    binding, genesis = _binding()
    accept = _command(
        "ACCEPT_SHORT", "new-accept", 0, order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    old = dict(accept, schema="AQN-CREDIT-SHORT-REDUCER-COMMAND/2")
    with pytest.raises(CreditReducerError, match="COMMAND_SCHEMA_INVALID"):
        reduce_credit_short(genesis, old, binding)

    accepted, accept_receipt = reduce_credit_short(genesis, accept, binding)
    event = _event(binding, "2026-09-23", price="10.00", row="history")
    execute = _command(
        "EXECUTE_SHORT", "new-execute", 1, order_id="short-1", event_record=event,
    )
    _, execute_receipt = reduce_credit_short(accepted, execute, binding)
    rewritten = dict(execute, observed_at="2026-09-23T10:09:00+08:00")
    with pytest.raises(CreditReducerError, match="RECEIPT_REPLAY_MISMATCH"):
        replay_credit_short_commands(genesis, [
            {"command": accept, "receipt": accept_receipt},
            {"command": rewritten, "receipt": execute_receipt},
        ], binding)


def test_acceptance_cannot_reuse_inventory_before_an_earlier_version_observation():
    binding, genesis = _binding()
    state = genesis
    records = []

    def apply(command):
        nonlocal state
        state, receipt = reduce_credit_short(state, command, binding)
        records.append({"command": command, "receipt": receipt})

    accept_open = _command(
        "ACCEPT_SHORT", "timeline-open-accept", 0, order_id="short-1",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-23", decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis="LATEST_TRADE", price_floor_record=_floor_event(binding),
    )
    apply(accept_open)
    apply(_command(
        "EXECUTE_SHORT", "timeline-open-fill", 1, order_id="short-1",
        event_record=_event(binding, "2026-09-23", price="10.00", row="open"),
    ))
    apply(_command(
        "ACCEPT_RETURN", "timeline-return-accept", 2,
        order_id="return-1", debt_id="DEBT:short-1", quantity=100,
        limit_price="11.00", target_date="2026-09-24",
        decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
    ))
    apply(_command(
        "EXECUTE_RETURN", "timeline-return-fill", 3, order_id="return-1",
        event_record=_event(binding, "2026-09-24", price="8.00", row="return"),
    ))
    assert state["inventory"]["CN.SH.600000"]["available"] == 100

    backdated_accept = _command(
        "ACCEPT_SHORT", "reuse-before-observation", 4, order_id="short-2",
        instrument_id="CN.SH.600000", quantity=100, limit_price="9.00",
        target_date="2026-09-24", decision_at="2026-09-24T10:05:00+08:00",
        knowledge_cutoff="2026-09-24T10:04:00+08:00",
        accepted_at="2026-09-24T10:05:00+08:00",
        price_floor_basis="LATEST_TRADE",
        price_floor_record=_floor_event(binding, "2026-09-24"),
    )
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        reduce_credit_short(state, backdated_accept, binding)
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        replay_credit_short_commands(
            genesis, records + [{"command": backdated_accept, "receipt": {}}], binding,
        )

    valid_accept = dict(
        backdated_accept,
        command_key="reuse-after-observation",
        accepted_at="2026-09-24T10:08:00+08:00",
    )
    accepted, _ = reduce_credit_short(state, valid_accept, binding)
    forged = deepcopy(accepted)
    forged["orders"]["short-2"]["accepted_at"] = "2026-09-24T10:05:00+08:00"
    forged["applied_commands"]["reuse-after-observation"]["receipt"][
        "accepted_at"
    ] = "2026-09-24T10:05:00+08:00"
    with pytest.raises(CreditReducerError, match="COMMAND_ORDERING_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "probe-forged-combined-timeline", forged["version"],
            order_id="short-2", reason="USER_CANCELLED",
        ), binding)


def test_accept_before_another_orders_later_observation_remains_valid():
    binding, state = _binding(inventory_quantity=200)
    state, _ = _accept_short(binding, state, order="short-a")
    state, _ = _accept_short(binding, state, order="short-b")
    state, receipt = _execute_short(
        binding, state,
        _event(binding, "2026-09-23", price="10.00", row="later-observation"),
        order="short-a", key="fill-after-both-acceptances",
    )
    assert receipt["status"] == "FILLED"
    assert state["orders"]["short-b"]["status"] == "ACCEPTED"


def test_state_projection_rejects_cash_collateral_and_event_capacity_edits():
    binding, genesis = _binding()
    state, _ = _accept_short(binding, genesis)
    state, _ = _execute_short(
        binding, state, _event(binding, "2026-09-23", price="10.00", row="tamper-check"),
    )
    cash_edit = dict(state)
    cash_edit["cash_balance"] = "100995.49"
    with pytest.raises(CreditReducerError, match="CASH_REPLAY_INVALID"):
        reduce_credit_short(cash_edit, _command(
            "CANCEL", "probe-cash", cash_edit["version"], order_id="short-1",
            reason="USER_CANCELLED",
        ), binding)
    collateral_edit = dict(state)
    collateral_edit["debts"] = {
        key: dict(value, restricted_proceeds="0.00")
        for key, value in state["debts"].items()
    }
    with pytest.raises(CreditReducerError, match="DEBT_COLLATERAL_INVALID"):
        reduce_credit_short(collateral_edit, _command(
            "CANCEL", "probe-collateral", collateral_edit["version"],
            order_id="short-1", reason="USER_CANCELLED",
        ), binding)
    capacity_edit = dict(state)
    capacity_edit["event_capacity"] = {
        key: dict(value, used=0) for key, value in state["event_capacity"].items()
    }
    with pytest.raises(CreditReducerError, match="EVENT_CAPACITY_INVALID"):
        reduce_credit_short(capacity_edit, _command(
            "CANCEL", "probe-capacity", capacity_edit["version"],
            order_id="short-1", reason="USER_CANCELLED",
        ), binding)


def test_state_projection_requires_a_debt_for_every_filled_short_opening():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis)
    opened, _ = _execute_short(
        binding, accepted,
        _event(binding, "2026-09-23", price="10.00", row="missing-debt-check"),
    )
    forged = dict(opened, debts={})
    forged["inventory"] = {
        instrument: dict(row, available=row["total"], reserved=0, outstanding=0)
        for instrument, row in opened["inventory"].items()
    }
    with pytest.raises(CreditReducerError, match="DEBT_OPENING_BIJECTION_INVALID"):
        reduce_credit_short(forged, _command(
            "CANCEL", "probe-missing-debt", forged["version"],
            order_id="short-1", reason="USER_CANCELLED",
        ), binding)
    assert opened["debts"]["DEBT:short-1"]["status"] == "OPEN"
    assert opened["inventory"]["CN.SH.600000"]["outstanding"] == 100


def test_partial_return_is_rejected_until_contract_segment_minimum_is_defined():
    binding, genesis = _binding()
    accepted, _ = _accept_short(binding, genesis)
    opened, _ = _execute_short(
        binding, accepted,
        _event(binding, "2026-09-23", price="10.00", row="partial-return-check"),
    )
    with pytest.raises(CreditReducerError, match="PARTIAL_RETURN_UNSUPPORTED"):
        _accept_return(binding, opened, quantity=50)
    assert opened["version"] == 2
    assert opened["debts"]["DEBT:short-1"]["quantity"] == 100
    assert opened["debts"]["DEBT:short-1"]["reserved_quantity"] == 0


@pytest.mark.parametrize("floor_basis", [[], {}])
def test_accept_short_rejects_unhashable_price_floor_basis_without_mutation(floor_basis):
    binding, genesis = _binding()
    command = _command(
        "ACCEPT_SHORT", "bad-floor-basis", genesis["version"],
        order_id="short-1", instrument_id="CN.SH.600000", quantity=100,
        limit_price="9.00", target_date="2026-09-23",
        decision_at="2026-09-23T10:05:00+08:00",
        knowledge_cutoff="2026-09-23T10:04:00+08:00",
        price_floor_basis=floor_basis, price_floor_record=_floor_event(binding),
    )
    state_before = deepcopy(genesis)
    command_before = deepcopy(command)

    with pytest.raises(CreditReducerError, match="PRICE_FLOOR_BASIS_INVALID"):
        reduce_credit_short(genesis, command, binding)

    assert genesis == state_before
    assert command == command_before


def test_decimal_context_pollution_does_not_change_reservations_or_interest():
    binding, genesis = _binding()
    normal, _ = _accept_short(binding, genesis)
    with localcontext(Context(prec=2)):
        polluted, _ = _accept_short(binding, genesis)
    assert polluted == normal
    short_event = _event(binding, "2026-09-23", price="10.00", row="interest-context")
    opened, _ = _execute_short(binding, normal, short_event)
    with localcontext(Context(prec=2)):
        polluted_opened, _ = _execute_short(binding, normal, short_event)
    assert polluted_opened == opened
    normal_return, _ = _accept_return(binding, opened)
    with localcontext(Context(prec=2)):
        polluted_return, _ = _accept_return(binding, opened)
    assert polluted_return == normal_return
    buy_event = _event(binding, "2026-09-24", price="8.00", row="return-context")
    closed, _ = reduce_credit_short(normal_return, _command(
        "EXECUTE_RETURN", "return-context-fill", normal_return["version"],
        order_id="return-1", event_record=buy_event,
    ), binding)
    with localcontext(Context(prec=2)):
        polluted_closed, _ = reduce_credit_short(normal_return, _command(
            "EXECUTE_RETURN", "return-context-fill", normal_return["version"],
            order_id="return-1", event_record=buy_event,
        ), binding)
    assert polluted_closed == closed

    policy = _policy()  # Deliberately incomplete coverage from the controlled fixture.
    execution = paper_default_policy_from_config(
        policy_id="CONTROLLED-CREDIT-EXECUTION@1",
        known_at="2026-09-22T10:00:00+08:00",
        instruments=("600000.SH",), lower="0.01", upper="30.00",
    )
    incomplete = bind_registered_credit_execution(
        credit_policy=policy, execution_policy=execution,
        policy_registry={execution.policy_id: execution},
        calendar_id="CONTROLLED-CALENDAR@1",
        calendar_registry={"CONTROLLED-CALENDAR@1": ("2026-09-23", "2026-09-24")},
    )
    state = initial_credit_short_state(
        incomplete, initial_cash="100000.00", new_risk_enabled=True,
    )
    with pytest.raises(CreditReducerError, match="EQUITY_COVERAGE_INCOMPLETE"):
        _accept_short(incomplete, state)
