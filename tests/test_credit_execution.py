"""Fail-closed tests for the offline, non-authoritative credit execution adapter."""
from __future__ import annotations

from copy import deepcopy
from dataclasses import replace

import pytest

from aq_next.execution.credit_execution import (
    QUALIFICATION, CreditExecutionError, bind_registered_credit_execution,
    credit_execution_event_from_record, credit_price_floor_from_record, digest,
    make_credit_execution_event, make_credit_price_floor_evidence,
    project_credit_execution,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import PAPER_SIMULATED_COMMIT_DEADLINE
from test_credit_account_genesis import _policy


def _binding(*, simulated=False):
    policy = _policy()
    policy = replace(policy, equity_coverage=replace(
        policy.equity_coverage, status="COMPLETE_FOR_NEW_RISK", unsupported_event_types=(),
    ))
    execution = paper_default_policy_from_config(
        policy_id="CONTROLLED-CREDIT-EXECUTION@1",
        known_at="2026-09-22T10:00:00+08:00",
        instruments=("600000.SH",), lower="0.01", upper="30.00",
        simulation_closeout_policy_id=(
            PAPER_SIMULATED_COMMIT_DEADLINE if simulated else None
        ),
    )
    return bind_registered_credit_execution(
        credit_policy=policy, execution_policy=execution,
        policy_registry={execution.policy_id: execution},
        calendar_id="CONTROLLED-CALENDAR@1",
        calendar_registry={"CONTROLLED-CALENDAR@1": (
            "2026-09-23", "2026-09-24", "2026-09-25", "2026-09-28",
        )},
    ), execution


def _event(binding, *, target_date="2026-09-23", price="10.00",
           occurred_at="2026-09-23T10:06:00+08:00",
           available_at="2026-09-23T10:07:00+08:00", quantity=100):
    return make_credit_execution_event(
        binding, source_provider="CONTROLLED-SOURCE@1",
        source_record_id="CONTROLLED-ROW-1",
        source_payload_sha256="a" * 64,
        instrument_id="CN.SH.600000", target_date=target_date,
        occurred_at=occurred_at, available_at=available_at, price=price,
        executable_quantity=quantity,
    ).record()


def test_binding_detaches_registered_policy_and_marks_projection_non_authoritative():
    binding, registered = _binding()
    assert binding.execution_policy is not registered
    assert binding.qualification == QUALIFICATION
    before = binding.execution_policy.manifest()
    object.__setattr__(registered, "known_at", "2026-09-23T10:00:00+08:00")
    assert binding.execution_policy.manifest() == before
    event = _event(binding)
    result = project_credit_execution(
        binding, business_type="SHORT_SELL", instrument_id="CN.SH.600000",
        quantity=100, limit_price="9.00",
        accepted_at="2026-09-23T10:05:00+08:00",
        observation_cutoff="2026-09-23T10:07:00+08:00",
        observed_at="2026-09-23T10:08:00+08:00", event_record=event,
    )
    assert result.gross_amount == "1000.00"
    assert result.capacity_key == digest({
        "source_provider": event["source_provider"],
        "source_record_id": event["source_record_id"],
        "source_payload_sha256": event["source_payload_sha256"],
        "instrument_id": event["instrument_id"],
        "target_date": event["target_date"],
    })
    decorated = _event(binding, available_at="2026-09-23T10:07:30+08:00")
    assert decorated["evidence_id"] != event["evidence_id"]
    assert project_credit_execution(
        binding, business_type="SHORT_SELL", instrument_id="CN.SH.600000",
        quantity=100, limit_price="9.00",
        accepted_at="2026-09-23T10:05:00+08:00",
        observation_cutoff="2026-09-23T10:07:30+08:00",
        observed_at="2026-09-23T10:08:00+08:00", event_record=decorated,
    ).capacity_key == result.capacity_key


@pytest.mark.parametrize("available,occurred,accepted,cutoff,observed", [
    ("2026-09-23T10:07:00+08:00", "2026-09-23T10:04:00+08:00",
     "2026-09-23T10:05:00+08:00", "2026-09-23T10:07:00+08:00",
     "2026-09-23T10:08:00+08:00"),
    ("2026-09-23T10:09:00+08:00", "2026-09-23T10:06:00+08:00",
     "2026-09-23T10:05:00+08:00", "2026-09-23T10:08:00+08:00",
     "2026-09-23T10:10:00+08:00"),
    ("2026-09-23T10:07:00+08:00", "2026-09-23T10:06:00+08:00",
     "2026-09-23T10:05:00+08:00", "2026-09-23T10:07:00+08:00",
     "2026-09-23T10:06:30+08:00"),
])
def test_project_rejects_invalid_observation_windows(
    available, occurred, accepted, cutoff, observed,
):
    binding, _ = _binding()
    event = _event(binding, available_at=available, occurred_at=occurred)
    with pytest.raises(CreditExecutionError, match="OBSERVATION_WINDOW_INVALID"):
        project_credit_execution(
            binding, business_type="SHORT_SELL", instrument_id="CN.SH.600000",
            quantity=100, limit_price="9.00", accepted_at=accepted,
            observation_cutoff=cutoff, observed_at=observed, event_record=event,
        )


def test_adapter_rejects_mutated_bound_policy_and_unknown_event_fields():
    binding, _ = _binding()
    event = _event(binding)
    object.__setattr__(binding.execution_policy, "known_at", "2026-09-23T10:00:00+08:00")
    with pytest.raises(CreditExecutionError, match="BINDING_INVALID"):
        credit_execution_event_from_record(event, binding)

    clean, _ = _binding()
    event = _event(clean)
    event["caller_fee"] = "0.00"
    with pytest.raises(CreditExecutionError, match="EVENT_SCHEMA_INVALID"):
        credit_execution_event_from_record(event, clean)


@pytest.mark.parametrize("liquidity_basis", [[], {}])
def test_event_rejects_unhashable_liquidity_basis_as_structured_error(liquidity_basis):
    binding, _ = _binding()
    event = _event(binding)
    event["liquidity_basis"] = liquidity_basis
    before = deepcopy(event)

    with pytest.raises(CreditExecutionError, match="LIQUIDITY_INVALID"):
        credit_execution_event_from_record(event, binding)

    assert event == before


def test_adapter_rejects_wrong_limit_and_wrong_business_type():
    binding, _ = _binding()
    event = _event(binding, price="10.00")
    with pytest.raises(CreditExecutionError, match="LIMIT_NOT_MET"):
        project_credit_execution(
            binding, business_type="BUY_TO_RETURN", instrument_id="CN.SH.600000",
            quantity=100, limit_price="9.00",
            accepted_at="2026-09-23T10:05:00+08:00",
            observation_cutoff="2026-09-23T10:07:00+08:00",
            observed_at="2026-09-23T10:08:00+08:00", event_record=event,
        )
    with pytest.raises(CreditExecutionError, match="BUSINESS_UNSUPPORTED"):
        project_credit_execution(
            binding, business_type="CASH_REPAY", instrument_id="CN.SH.600000",
            quantity=100, limit_price="9.00",
            accepted_at="2026-09-23T10:05:00+08:00",
            observation_cutoff="2026-09-23T10:07:00+08:00",
            observed_at="2026-09-23T10:08:00+08:00", event_record=event,
        )


def test_price_floor_evidence_is_capacity_free_and_binds_policy_calendar_and_source():
    binding, _ = _binding()
    floor = make_credit_price_floor_evidence(
        binding,
        source_provider="CONTROLLED-SOURCE@1",
        source_record_id="floor-row",
        source_payload_sha256="c" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:03:00+08:00",
        available_at="2026-09-23T10:04:00+08:00",
        price="8.00",
        basis="LATEST_TRADE",
    ).record()
    assert "executable_quantity" not in floor
    assert credit_price_floor_from_record(floor, binding).basis == "LATEST_TRADE"

    altered = deepcopy(floor)
    altered["source_payload_sha256"] = "d" * 64
    with pytest.raises(CreditExecutionError, match="ID_MISMATCH"):
        credit_price_floor_from_record(altered, binding)


def test_simulated_minute_price_floor_requires_explicit_bar_simulation_policy():
    binding, _ = _binding(simulated=True)
    floor = make_credit_price_floor_evidence(
        binding,
        source_provider="akshare-tencent-sina@1.18.95",
        source_record_id="minute-bar-20260923-1006",
        source_payload_sha256="e" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        occurred_at="2026-09-23T10:06:00+08:00",
        available_at="2026-09-23T10:07:00+08:00",
        price="10.00",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    ).record()
    assert credit_price_floor_from_record(floor, binding).basis == "PAPER_SIMULATED_BAR_CLOSE"

    ordinary_binding, _ = _binding()
    with pytest.raises(CreditExecutionError, match="SIMULATION_POLICY_REQUIRED"):
        make_credit_price_floor_evidence(
            ordinary_binding,
            source_provider="akshare-tencent-sina@1.18.95",
            source_record_id="minute-bar-20260923-1006",
            source_payload_sha256="e" * 64,
            instrument_id="CN.SH.600000",
            target_date="2026-09-23",
            occurred_at="2026-09-23T10:06:00+08:00",
            available_at="2026-09-23T10:07:00+08:00",
            price="10.00",
            basis="PAPER_SIMULATED_BAR_CLOSE",
        )


def test_simulated_price_floor_rejects_non_minute_and_non_shanghai_timestamps():
    binding, _ = _binding(simulated=True)
    common = dict(
        binding=binding,
        source_provider="CONTROLLED-SOURCE@1",
        source_record_id="floor-row",
        source_payload_sha256="f" * 64,
        instrument_id="CN.SH.600000",
        target_date="2026-09-23",
        available_at="2026-09-23T10:07:00+08:00",
        price="10.00",
        basis="PAPER_SIMULATED_BAR_CLOSE",
    )
    with pytest.raises(CreditExecutionError, match="BAR_TIME_INVALID"):
        make_credit_price_floor_evidence(
            **common, occurred_at="2026-09-23T10:06:01+08:00",
        )
    with pytest.raises(CreditExecutionError, match="TIMEZONE_INVALID"):
        make_credit_price_floor_evidence(
            **{**common, "available_at": "2026-09-23T02:07:00+00:00"},
            occurred_at="2026-09-23T02:06:00+00:00",
        )
