"""Controlled daily Ledger provenance for the natural-clock UAT detector."""
from copy import deepcopy
from dataclasses import replace
from decimal import Decimal
from importlib.util import module_from_spec, spec_from_file_location
import json
from pathlib import Path

from aq_next.daily_scope_lineage import read_daily_scope_lineage, root_daily_scope_version
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import _floor_participation_capacity
from test_daily_scope_account_holdings import (
    HELD_INSTRUMENT_ID,
    _create_held_lot,
    _daily_fill_evidence,
)
from test_daily_scope_exit_order import _accept_exit, _build_bind_exit
from test_daily_scope_order import (
    ROOT_DECISION,
    ROOT_TARGET,
    _publish_calendar_scope,
    scope_order_env,
)
from test_daily_scope_preparation import _calendar_proposal

_SPEC = spec_from_file_location(
    "daily_uat_trade_lot_driver",
    Path(__file__).resolve().parents[1] / "scripts" / "run_paper_user_uat.py",
)
assert _SPEC is not None and _SPEC.loader is not None
_DRIVER = module_from_spec(_SPEC)
_SPEC.loader.exec_module(_DRIVER)
_capture_sell_allocation_observations = _DRIVER._capture_sell_allocation_observations
_full_trade_cycle = _DRIVER._full_trade_cycle
_pending_order_ids = _DRIVER._pending_order_ids
_validate_ledger_continuity = _DRIVER._validate_ledger_continuity


SYMBOLS = (HELD_INSTRUMENT_ID,)


def _completed_daily_cycle(env):
    root, buy_order_id, *_ = _create_held_lot(env)
    assert root.scope_id == root_daily_scope_version(env.spec).scope_id
    exit_policy, binding = _build_bind_exit(
        env,
        origin_order_ids=(buy_order_id,),
        base_scope=root,
        original_daily_policy=root.policy,
        current_risk_policy=env.spec.policy,
        policy_id="controlled-daily-uat-registered-exit",
    )
    assert exit_policy.manifest()["implementation"] == "paper-default-policy/11"
    sell_order_id = _accept_exit(
        env,
        policy=exit_policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        key="controlled-daily-uat-sell",
    )

    accepted = env.ledger.snapshot()
    sell_before_fill = accepted["orders"][sell_order_id]
    assert sell_before_fill["state"] == "ACCEPTED"
    assert sell_before_fill["terms"]["policy_id"] == exit_policy.policy_id
    assert json.loads(accepted["policy_bindings"][exit_policy.policy_id])["implementation"] == "paper-default-policy/11"
    assert sell_before_fill["lot_allocations"] == [
        {"lot_id": f"{buy_order_id}:F1", "quantity": 100},
    ]
    allocation_observations = _capture_sell_allocation_observations(accepted)
    assert allocation_observations[sell_order_id]["lot_allocations"] == sell_before_fill["lot_allocations"]

    env.clock.value = "2026-11-05T16:00:00+08:00"
    sell_receipt = env.ledger.confirm(
        "controlled-daily-uat-sell-fill",
        env.ledger.snapshot()["version"],
        sell_order_id,
        _daily_fill_evidence(
            exit_policy,
            target_date="2026-11-05",
            received_at="2026-11-05T15:36:00+08:00",
        ),
    )
    assert sell_receipt["state"] == "FILLED"
    final_state = env.ledger.snapshot()
    assert final_state["orders"][buy_order_id]["state"] == "FILLED"
    assert final_state["orders"][buy_order_id]["fill_progress"]["fills"]
    assert final_state["orders"][buy_order_id]["result"]["evidence"]["daily_bar"]["daily_bar_complete"] is True
    assert final_state["orders"][sell_order_id]["result"]["evidence"]["daily_bar"]["daily_bar_complete"] is True
    assert final_state["orders"][buy_order_id]["result"]["fees"]
    assert final_state["orders"][sell_order_id]["result"]["fees"]
    assert not any(
        lot["instrument_id"] == HELD_INSTRUMENT_ID and lot["quantity"] > 0
        for lot in final_state["lots"]
    )
    assert binding.origin_order_ids == (buy_order_id,)
    return final_state, buy_order_id, sell_order_id, allocation_observations


def _daily_fill_evidence_with_capacity(policy, *, target_date, received_at, volume):
    evidence = _daily_fill_evidence(
        policy, target_date=target_date, received_at=received_at,
    )
    bar = DailyOpenBar.from_payload(evidence["daily_bar"])
    evidence["daily_bar"] = replace(
        bar,
        volume=volume,
        amount_cny=format(Decimal(bar.open) * volume, ".2f"),
    ).as_dict()
    evidence["simulation_quantity"] = _floor_participation_capacity(
        volume, Decimal(policy.participation_rate),
    )
    return evidence


def test_detects_actual_indexed_daily_buy_and_registered_t1_sell(scope_order_env):
    env = scope_order_env
    state, buy_order_id, sell_order_id, observations = _completed_daily_cycle(env)

    assert state["orders"][buy_order_id]["fill_progress"]["fills"][0]["quantity"] == 100
    assert state["orders"][buy_order_id]["result"]["filled_quantity"] == 100
    assert state["orders"][buy_order_id]["result"]["remaining_quantity"] == 0
    assert state["orders"][sell_order_id]["state"] == "FILLED"
    assert state["orders"][sell_order_id]["lot_allocations"] == []

    result = _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=observations,
    )
    assert result["status"] == "BUY_T1_SELL_FILLED"
    assert result["buy_order_ids"] == [buy_order_id]
    assert result["sell_order_ids"] == [sell_order_id]
    assert result["sellable_date"] == "2026-11-05"
    assert result["fees"] != "0.00"
    assert result["remaining_quantity"] == 0


def test_detects_two_sequential_registered_daily_sells_against_remaining_indexed_lot(scope_order_env):
    env = scope_order_env
    root = root_daily_scope_version(env.spec)
    assert root.scope_id == root_daily_scope_version(env.spec).scope_id
    buy_terms = daily_order_terms(
        root.policy,
        instrument_id=HELD_INSTRUMENT_ID,
        side="BUY",
        quantity=200,
        target_date=ROOT_TARGET,
        decision_at=ROOT_DECISION,
        knowledge_cutoff=ROOT_DECISION,
        trading_days=root.trading_days,
        calendar_id=root.calendar_id,
        strategy_id="controlled-daily-uat-split-sell-buy",
        limit_price="10.00",
    )
    buy_order_id = env.ledger.accept(
        "controlled-daily-uat-split-sell-buy",
        env.ledger.snapshot()["version"],
        buy_terms,
    )["order_id"]
    env.clock.value = "2026-11-04T16:00:00+08:00"
    buy_receipt = env.ledger.confirm(
        "controlled-daily-uat-split-sell-buy-fill",
        env.ledger.snapshot()["version"],
        buy_order_id,
        _daily_fill_evidence_with_capacity(
            root.policy,
            target_date=ROOT_TARGET,
            received_at="2026-11-04T15:36:00+08:00",
            volume=3000,
        ),
    )
    assert buy_receipt["state"] == "FILLED"

    _publish_calendar_scope(
        env,
        calendar=_calendar_proposal(
            current_id=root.calendar_id,
            items=("2026-11-04", "2026-11-05", "2026-11-06"),
            version_hex="e",
        ),
        command_key="controlled-daily-uat-split-sell-calendar",
    )
    base_scope = read_daily_scope_lineage(
        scheduler=env.scheduler,
        ledger=env.ledger,
        store=env.store,
        root_spec=env.spec,
    ).current
    assert base_scope.trading_days == ("2026-11-04", "2026-11-05", "2026-11-06")
    exit_policy, binding = _build_bind_exit(
        env,
        origin_order_ids=(buy_order_id,),
        base_scope=base_scope,
        original_daily_policy=root.policy,
        current_risk_policy=base_scope.policy,
        policy_id="controlled-daily-uat-split-sell-exit",
    )
    assert exit_policy.manifest()["implementation"] == "paper-default-policy/11"

    sell_one_id = _accept_exit(
        env,
        policy=exit_policy,
        calendar_id=base_scope.calendar_id,
        trading_days=base_scope.trading_days,
        key="controlled-daily-uat-split-sell-one",
    )
    first_accepted = env.ledger.snapshot()
    assert first_accepted["orders"][sell_one_id]["state"] == "ACCEPTED"
    assert first_accepted["orders"][sell_one_id]["lot_allocations"] == [
        {"lot_id": f"{buy_order_id}:F1", "quantity": 100},
    ]
    observations = _capture_sell_allocation_observations(first_accepted)
    assert observations[sell_one_id]["allocated_lots"][0]["quantity"] == 200

    env.clock.value = "2026-11-05T16:00:00+08:00"
    sell_one_receipt = env.ledger.confirm(
        "controlled-daily-uat-split-sell-one-fill",
        env.ledger.snapshot()["version"],
        sell_one_id,
        _daily_fill_evidence(
            exit_policy,
            target_date="2026-11-05",
            received_at="2026-11-05T15:36:00+08:00",
        ),
    )
    assert sell_one_receipt["state"] == "FILLED"

    second_decision = "2026-11-05T16:00:00+08:00"
    sell_two_terms = daily_order_terms(
        exit_policy,
        instrument_id=HELD_INSTRUMENT_ID,
        side="SELL",
        quantity=100,
        target_date="2026-11-06",
        decision_at=second_decision,
        knowledge_cutoff=second_decision,
        trading_days=base_scope.trading_days,
        calendar_id=base_scope.calendar_id,
        strategy_id="controlled-daily-uat-split-sell-two",
        limit_price="10.00",
    )
    sell_two_id = env.ledger.accept(
        "controlled-daily-uat-split-sell-two",
        env.ledger.snapshot()["version"],
        sell_two_terms,
    )["order_id"]
    second_accepted = env.ledger.snapshot()
    assert second_accepted["orders"][sell_two_id]["state"] == "ACCEPTED"
    assert second_accepted["orders"][sell_two_id]["lot_allocations"] == [
        {"lot_id": f"{buy_order_id}:F1", "quantity": 100},
    ]
    observations = _capture_sell_allocation_observations(second_accepted, observations)
    second_lot_snapshot = observations[sell_two_id]["allocated_lots"][0]
    assert second_lot_snapshot["quantity"] == 100
    assert Decimal(second_lot_snapshot["cost"]) > 0

    env.clock.value = "2026-11-06T16:00:00+08:00"
    sell_two_receipt = env.ledger.confirm(
        "controlled-daily-uat-split-sell-two-fill",
        env.ledger.snapshot()["version"],
        sell_two_id,
        _daily_fill_evidence(
            exit_policy,
            target_date="2026-11-06",
            received_at="2026-11-06T15:36:00+08:00",
        ),
    )
    assert sell_two_receipt["state"] == "FILLED"

    state = env.ledger.snapshot()
    assert state["orders"][buy_order_id]["terms"]["quantity"] == 200
    assert state["orders"][buy_order_id]["fill_progress"]["fills"][0]["quantity"] == 200
    assert state["orders"][buy_order_id]["result"]["evidence"]["daily_bar"]["daily_bar_complete"] is True
    assert state["orders"][buy_order_id]["result"]["fees"]
    assert state["orders"][sell_one_id]["result"]["fees"]
    assert state["orders"][sell_two_id]["result"]["fees"]
    assert state["orders"][sell_one_id]["result"]["evidence"]["daily_bar"]["daily_bar_complete"] is True
    assert state["orders"][sell_two_id]["result"]["evidence"]["daily_bar"]["daily_bar_complete"] is True
    assert state["orders"][sell_two_id]["result"]["evidence"]["target_date"] == "2026-11-06"
    assert state["orders"][sell_one_id]["terms"]["policy_id"] == exit_policy.policy_id
    assert state["orders"][sell_two_id]["terms"]["policy_id"] == exit_policy.policy_id
    assert json.loads(state["policy_bindings"][exit_policy.policy_id])["implementation"] == "paper-default-policy/11"
    assert binding.origin_order_ids == (buy_order_id,)
    assert not any(
        lot["instrument_id"] == HELD_INSTRUMENT_ID and lot["quantity"] > 0
        for lot in state["lots"]
    )

    result = _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=observations,
    )
    assert result["status"] == "BUY_T1_SELL_FILLED"
    assert result["buy_order_ids"] == [buy_order_id]
    assert set(result["sell_order_ids"]) == {sell_one_id, sell_two_id}
    assert result["fees"] != "0.00"
    assert result["remaining_quantity"] == 0

    wrong_remaining_cost = deepcopy(observations)
    wrong_remaining_cost[sell_two_id]["allocated_lots"][0]["cost"] = format(
        Decimal(second_lot_snapshot["cost"]) + Decimal("0.01"), ".2f",
    )
    assert _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=wrong_remaining_cost,
    )["status"] != "BUY_T1_SELL_FILLED"


def test_rejects_missing_misindexed_duplicate_or_fake_daily_lot_provenance(scope_order_env):
    env = scope_order_env
    state, buy_order_id, sell_order_id, observations = _completed_daily_cycle(env)

    altered_states = []
    missing = deepcopy(state)
    missing["lots"] = [lot for lot in missing["lots"] if lot["order_id"] != f"{buy_order_id}:F1"]
    altered_states.append(missing)

    misindexed = deepcopy(state)
    next(lot for lot in misindexed["lots"] if lot["order_id"] == f"{buy_order_id}:F1")["order_id"] = f"{buy_order_id}:F2"
    altered_states.append(misindexed)

    duplicate = deepcopy(state)
    duplicate["lots"].append(deepcopy(next(
        lot for lot in duplicate["lots"] if lot["order_id"] == f"{buy_order_id}:F1"
    )))
    altered_states.append(duplicate)

    wrong_quantity = deepcopy(state)
    next(lot for lot in wrong_quantity["lots"] if lot["order_id"] == f"{buy_order_id}:F1")["quantity"] = 1
    altered_states.append(wrong_quantity)

    wrong_instrument = deepcopy(state)
    next(lot for lot in wrong_instrument["lots"] if lot["order_id"] == f"{buy_order_id}:F1")["instrument_id"] = "CN.SZ.000001"
    altered_states.append(wrong_instrument)

    fake_fill = deepcopy(state)
    fake_fill["orders"][buy_order_id]["fill_progress"]["fills"][0]["quantity"] = 99
    altered_states.append(fake_fill)

    suffix_only = deepcopy(state)
    suffix_only["orders"][buy_order_id].pop("fill_progress")
    altered_states.append(suffix_only)

    terminal_partial_buy = deepcopy(state)
    terminal_partial_buy["orders"][buy_order_id]["state"] = "EXPIRED_PARTIAL"
    altered_states.append(terminal_partial_buy)
    assert _pending_order_ids(terminal_partial_buy) == []
    terminal_partial_sell = deepcopy(state)
    terminal_partial_sell["orders"][sell_order_id]["state"] = "EXPIRED_PARTIAL"
    altered_states.append(terminal_partial_sell)
    _validate_ledger_continuity(
        {
            "version": 1,
            "initial_cash": "100000.00",
            "orders": {"partial": {"state": "PARTIALLY_FILLED", "terms": {"quantity": 100}}},
        },
        {
            "version": 2,
            "initial_cash": "100000.00",
            "orders": {"partial": {"state": "EXPIRED_PARTIAL", "terms": {"quantity": 100}}},
        },
    )

    fake_allocation = deepcopy(observations)
    fake_allocation[sell_order_id]["lot_allocations"] = [
        {"lot_id": f"{buy_order_id}:F99", "quantity": 100},
    ]
    wrong_observed_quantity = deepcopy(observations)
    wrong_observed_quantity[sell_order_id]["allocated_lots"][0]["quantity"] = 99
    wrong_observed_instrument = deepcopy(observations)
    wrong_observed_instrument[sell_order_id]["allocated_lots"][0]["instrument_id"] = "CN.SZ.000001"

    for candidate in altered_states:
        assert _full_trade_cycle(
            candidate, SYMBOLS, sell_allocation_observations=observations,
        )["status"] != "BUY_T1_SELL_FILLED"
    assert _full_trade_cycle(state, SYMBOLS)["status"] != "BUY_T1_SELL_FILLED"
    assert _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=fake_allocation,
    )["status"] != "BUY_T1_SELL_FILLED"
    assert _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=wrong_observed_quantity,
    )["status"] != "BUY_T1_SELL_FILLED"
    assert _full_trade_cycle(
        state, SYMBOLS, sell_allocation_observations=wrong_observed_instrument,
    )["status"] != "BUY_T1_SELL_FILLED"
