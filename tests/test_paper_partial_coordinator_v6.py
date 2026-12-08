from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import hashlib
import json
import sqlite3

import pytest

from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import (
    ClockReading,
    INTRADAY_MARKET_EVENT_TIMING,
    LedgerError,
    OrderTerms,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PaperLedgerStore,
    canonical,
)
from aq_next.research.decision_pipeline import ResearchIntent

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


DAY_1 = "2026-09-25"
DAY_2 = "2026-09-28"
SYMBOL = "688001.SH"
ALIAS = "CN.SH.688001"
CALENDAR_ID = "partial-coordinator-calendar@1"
POLICY_ID = "partial-coordinator-policy@1"


class ControlledClock:
    def __init__(self, value: str):
        self.set(value)

    def set(self, value: str):
        self.value = datetime.fromisoformat(value)

    def __call__(self):
        return ClockReading(self.value, self.value, "CONTROLLED_PARTIAL_CLOCK")

    def commit_reading(self):
        return self()


def _policy(*, cap=301, position_lots=8, upper="100000.00", instruments=(SYMBOL,)):
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{DAY_1}T00:00:00+08:00",
        instruments=instruments,
        lower="0.01",
        upper=upper,
        max_position_lots=position_lots,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=cap,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )


def _open(tmp_path, *, policy=None, cash="100000.00", clock=None, calendar=(DAY_1, DAY_2)):
    policy = policy or _policy()
    clock = clock or ControlledClock(f"{DAY_1}T10:00:00+08:00")
    ledger_path = tmp_path / "partial-coordinator-ledger.sqlite3"
    jobs_path = tmp_path / "partial-coordinator-jobs.sqlite3"
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    ledger.initialize("partial-coordinator-account", cash, origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "partial-coordinator-bind", ledger.snapshot()["version"],
        policy=policy, calendar_id=CALENDAR_ID, calendar_days=calendar,
    )
    ledger.control("partial-coordinator-resume", bound["version"], "resume")
    return policy, ledger, PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease), clock, calendar, ledger_path, jobs_path


def _valuation_resolver(ledger, clock, mark_price="10.00"):
    def resolve(instruments, target_date):
        state = ledger.snapshot()
        rows = [{
            "instrument_id": symbol,
            "price": mark_price,
            "provider_id": "CONTROLLED_PARTIAL_MARKS",
            "price_basis": "RAW",
            "event_time": clock().lower.isoformat(),
            "raw_row_digest": hashlib.sha256(symbol.encode()).hexdigest(),
        } for symbol in instruments]
        body = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": target_date,
            "provider_id": "CONTROLLED_PARTIAL_MARKS",
            "clock_origin": "CONTROLLED_PARTIAL_CLOCK",
            "observed_at": clock().upper.isoformat(),
            "instrument_ids": list(instruments),
            "marks": rows,
        }
        body["digest"] = hashlib.sha256(canonical(body).encode()).hexdigest()
        return body
    return resolve


def _coordinator(ledger, jobs_path, clock, mark_price="10.00"):
    return PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease,
        price_resolver=lambda *_: "10.00",
        valuation_resolver=_valuation_resolver(ledger, clock, mark_price),
    )


def _intent(*, task, action="BUY", version=1, bps=None, instrument=SYMBOL, day=DAY_1,
            expires=None):
    return ResearchIntent(
        task_id=task,
        snapshot_id="partial-coordinator-snapshot@1",
        strategy_version="partial-coordinator-strategy@1",
        instrument_id=instrument,
        action=action,
        rationale="controlled partial execution integration",
        evidence_refs=("controlled:partial-coordinator",),
        counter_evidence=("controlled fixture",),
        invalidation_conditions=("fixture ends",),
        expires_at=expires or f"{day}T10:05:00+08:00",
        response_hash="c" * 64,
        model_origin="CONTROLLED_TEST",
        data_origin="OBSERVED_FREE",
        decision_schema_version=version,
        target_weight_bps=bps,
    )


def _manual(coordinator, *, key, instrument=SYMBOL, side="BUY", quantity=201,
            limit="10.00", day=DAY_1):
    return coordinator.submit_manual_order(
        command_key=key, instrument_id=instrument, side=side,
        quantity=quantity, limit_price=limit, target_date=day,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )


def _bar(policy, order, *, volume, price, index, day=DAY_1):
    terms = order["terms"]
    start = datetime.fromisoformat(f"{day}T10:00:00+08:00") + timedelta(minutes=index)
    end = start + timedelta(minutes=1)
    rate = Decimal(policy.participation_rate)
    digits = int("".join(str(digit) for digit in rate.as_tuple().digits) or "0")
    exponent = rate.as_tuple().exponent
    numerator = digits * (-1 if rate.as_tuple().sign else 1)
    denominator = 1
    if exponent >= 0:
        numerator *= 10 ** exponent
    else:
        denominator = 10 ** (-exponent)
    capacity = volume * numerator // denominator
    end_text = end.isoformat()
    return {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": terms["instrument_id"],
        "target_date": terms["target_date"],
        "price_basis": "RAW",
        "policy_id": terms["policy_id"],
        "price": price,
        "available_at": end_text,
        "occurred_at": end_text,
        "event_reference": f"controlled-shared-bar@{end_text}",
        "timing_policy_id": terms["timing_policy_id"],
        "execution_policy_digest": order["execution_policy_digest"],
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": capacity,
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "participation_rate": policy.participation_rate,
        "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "source_provider": "CONTROLLED_PARTIAL_PROVIDER",
        "source_quote_hash": hashlib.sha256(end_text.encode()).hexdigest(),
        "source_quote_time": end_text,
        "fee_resolution": "DETERMINED",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "bar_start": start.isoformat(),
        "bar_end": end_text,
        "bar_timestamp_basis": "END",
    }


def _fill(coordinator, ledger, clock, policy, order_id, *, volume, price, index, day=DAY_1):
    order = ledger.snapshot()["orders"][order_id]
    evidence = _bar(policy, order, volume=volume, price=price, index=index, day=day)
    clock.set((datetime.fromisoformat(evidence["bar_end"]) + timedelta(minutes=1)).isoformat())
    return coordinator.confirm(
        f"partial-confirm-{order_id}-{day}-{index}", order_id, evidence,
    )


def _reopen(ledger_path, jobs_path, policy, calendar, clock):
    restored = paper_default_policy_from_manifest(json.loads(canonical(policy.manifest())))
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={restored.policy_id: restored},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    return restored, ledger, PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease)


@pytest.mark.parametrize("version", [1, 2])
def test_v6_v1_v2_buy_fill_and_partial_recovery_use_the_same_ledger(tmp_path, version):
    policy, ledger, _unused, clock, calendar, ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=301),
    )
    coordinator = _coordinator(ledger, jobs_path, clock)
    intent = _intent(
        task=f"partial-buy-v{version}", version=version,
        bps=10_000 if version == 2 else None,
    )
    original_version = ledger.snapshot()["version"]
    kwargs = dict(
        target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=original_version, decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    receipt = coordinator.submit_intent(intent, **kwargs)
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    quantity = order["terms"]["quantity"]
    assert receipt["state"] == "ACCEPTED"
    assert 200 < quantity <= 301
    assert order["terms"]["fill_policy_id"] == PAPER_PARTIAL_FILL

    first = _fill(
        coordinator, ledger, clock, policy, receipt["order_id"],
        volume=2_000, price="10.00", index=1,
    )
    assert first["state"] == "PARTIALLY_FILLED"
    progress = ledger.snapshot()["orders"][receipt["order_id"]]["fill_progress"]
    assert progress["filled_quantity"] == 200
    assert progress["remaining_quantity"] == quantity - 200

    restored, reopened, resumed = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert reopened.snapshot()["orders"][receipt["order_id"]]["fill_progress"] == progress
    assert resumed.reconcile_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID, expected_version=original_version,
        decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    ) == receipt
    final = _fill(
        resumed, reopened, clock, restored, receipt["order_id"],
        volume=(quantity - 200) * 10, price="10.00", index=2,
    )
    assert final["state"] == "FILLED"
    order_after = reopened.snapshot()["orders"][receipt["order_id"]]
    assert order_after["fill_progress"]["filled_quantity"] == quantity
    assert sum(lot["quantity"] for lot in reopened.snapshot()["lots"]) == quantity
    assert Decimal(order_after["fill_progress"]["cumulative_fees"]) > 0
    assert reopened.snapshot()["available_cash"] == reopened.snapshot()["cash"]


def test_v6_partial_sell_keeps_signed_proceeds_locked_across_rounded_fee_prefixes(tmp_path):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=301, position_lots=4), cash="10000.00",
    )
    bought = _manual(coordinator, key="sell-prefix-seed-buy")
    full_buy = _fill(
        coordinator, ledger, clock, policy, bought["order_id"],
        volume=2_010, price="10.00", index=1,
    )
    assert full_buy["state"] == "FILLED"
    with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
        _manual(
            coordinator, key="sell-prefix-same-day-t1", instrument=ALIAS,
            side="SELL", quantity=201, limit="0.01", day=DAY_1,
        )

    clock.set(f"{DAY_2}T10:00:00+08:00")
    sold = _manual(
        coordinator, key="sell-prefix-order", instrument=ALIAS,
        side="SELL", quantity=201, limit="0.01", day=DAY_2,
    )
    original = OrderTerms(**ledger.snapshot()["orders"][sold["order_id"]]["terms"])
    longer = replace(
        original,
        expires_at=f"{DAY_2}T10:20:00+08:00",
        settle_by=f"{DAY_2}T10:22:00+08:00",
    )
    replacement = coordinator.replace_order(
        "sell-prefix-extend-window", sold["order_id"], longer,
    )
    assert replacement["state"] == "ACCEPTED"
    order_id = replacement["order_id"]
    current = ledger.snapshot()["orders"][order_id]
    assert current["terms"]["instrument_id"] == ALIAS
    initial_certificate = Decimal(current["partial_resource_commitment"]["initial_cash"])
    assert initial_certificate > 0

    sequence = ("0.01", "999.99", "0.01", "999.99", "0.01", "999.99", "0.01")
    active_policy, active_ledger, active_coordinator = policy, ledger, coordinator
    for index, price in enumerate(sequence, 1):
        result = _fill(
            active_coordinator, active_ledger, clock, active_policy, order_id,
            volume=10, price=price, index=index, day=DAY_2,
        )
        assert result["state"] == "PARTIALLY_FILLED"
        order = active_ledger.snapshot()["orders"][order_id]
        progress = order["fill_progress"]
        expected_reserve = (
            initial_certificate + Decimal(progress["cumulative_gross"])
            - Decimal(progress["cumulative_fees"])
        )
        assert Decimal(order["reserved_cash"]) == expected_reserve
        assert Decimal(order["reserved_cash"]) >= 0
        if index == 3:
            restored, active_ledger, active_coordinator = _reopen(
                ledger_path, jobs_path, policy, calendar, clock,
            )
            active_policy = restored
            assert active_ledger.snapshot()["orders"][order_id]["fill_progress"] == progress

    partial_state = active_ledger.snapshot()
    assert partial_state["orders"][order_id]["fill_progress"]["filled_quantity"] == 7
    assert sum(lot["quantity"] for lot in partial_state["lots"]) == 194
    cancelled = active_coordinator.cancel_order("sell-prefix-cancel-tail", order_id)
    assert cancelled["state"] == "CANCELLED"
    final = active_ledger.snapshot()
    final_order = final["orders"][order_id]
    assert final_order["fill_progress"]["cancelled_quantity"] == 194
    assert final_order["fill_progress"]["filled_quantity"] == 7
    assert final_order["reserved_cash"] == "0.00"
    assert final["available_cash"] == final["cash"]
    _, recovered, _ = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert recovered.snapshot()["orders"][order_id] == final_order


def test_v6_alias_identity_protects_position_cap_pending_replace_t1_and_fifo_sell(tmp_path):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=301, position_lots=2),
    )
    accepted = _manual(coordinator, key="alias-pending-seed", quantity=201)
    partial = _fill(
        coordinator, ledger, clock, policy, accepted["order_id"],
        volume=2_000, price="10.00", index=1,
    )
    assert partial["state"] == "PARTIALLY_FILLED"
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
        _manual(
            coordinator, key="alias-cross-day-t1", instrument=ALIAS,
            side="SELL", quantity=200, limit="0.01", day=DAY_1,
        )
    assert ledger.snapshot() == before

    with pytest.raises(LedgerError, match="POSITION_RISK_LIMIT"):
        _manual(
            coordinator, key="alias-manual-over-cap", instrument=ALIAS,
            quantity=200,
        )
    assert ledger.snapshot() == before

    v1 = _intent(
        task="alias-v1-add", action="ADD", version=1, instrument=ALIAS,
        expires=f"{DAY_1}T10:20:00+08:00",
    )
    v1_coordinator = _coordinator(ledger, jobs_path, clock)
    with pytest.raises(LedgerError, match="NO_AFFORDABLE_QUANTITY"):
        v1_coordinator.submit_intent(
            v1, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
            expected_version=before["version"], decision_at=f"{DAY_1}T09:59:00+08:00",
            knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
        )
    v2 = _intent(
        task="alias-v2-add", action="ADD", version=2, bps=502,
        instrument=ALIAS, expires=f"{DAY_1}T10:20:00+08:00",
    )
    v2_outcome = v1_coordinator.submit_intent(
        v2, target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=before["version"], decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    assert v2_outcome["state"] == "NO_ORDER"
    assert v2_outcome["reason"] == "POSITION_LIMIT"
    assert ledger.snapshot() == before

    pending_terms = OrderTerms(**before["orders"][accepted["order_id"]]["terms"])
    invalid_replacement = replace(
        pending_terms, instrument_id=ALIAS, quantity=201,
        expires_at=f"{DAY_1}T10:20:00+08:00",
        settle_by=f"{DAY_1}T10:22:00+08:00",
    )
    with pytest.raises(LedgerError, match="POSITION_RISK_LIMIT"):
        coordinator.replace_order(
            "alias-replace-over-cap", accepted["order_id"], invalid_replacement,
        )
    assert ledger.snapshot() == before

    second = _fill(
        coordinator, ledger, clock, policy, accepted["order_id"],
        volume=10, price="10.00", index=2,
    )
    assert second["state"] == "FILLED"
    assert ledger.snapshot()["orders"][accepted["order_id"]]["terms"]["instrument_id"] == SYMBOL
    clock.set(f"{DAY_2}T10:00:00+08:00")
    sold = _manual(
        coordinator, key="alias-cross-day-sell", instrument=ALIAS,
        side="SELL", quantity=201, limit="11.00", day=DAY_2,
    )
    assert ledger.snapshot()["orders"][sold["order_id"]]["terms"]["instrument_id"] == ALIAS
    fill = _fill(
        coordinator, ledger, clock, policy, sold["order_id"],
        volume=2_010, price="11.00", index=1, day=DAY_2,
    )
    assert fill["state"] == "FILLED"
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 0
    _, reopened, _ = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    assert sum(lot["quantity"] for lot in reopened.snapshot()["lots"]) == 0


def test_v6_aliases_share_one_physical_minute_capacity(tmp_path):
    policy, ledger, coordinator, clock, _calendar, _ledger_path, _jobs_path = _open(
        tmp_path, policy=_policy(cap=301, position_lots=2),
    )
    first = _manual(coordinator, key="shared-bar-first", quantity=200, instrument=SYMBOL)
    second = _manual(coordinator, key="shared-bar-second", quantity=200, instrument=ALIAS)
    first_order = ledger.snapshot()["orders"][first["order_id"]]
    second_order = ledger.snapshot()["orders"][second["order_id"]]
    evidence_a = _bar(policy, first_order, volume=2_000, price="10.00", index=1)
    evidence_b = _bar(policy, second_order, volume=2_000, price="10.00", index=1)
    assert evidence_a["bar_start"] == evidence_b["bar_start"]
    clock.set(f"{DAY_1}T10:03:00+08:00")
    filled = coordinator.confirm("shared-bar-first-confirm", first["order_id"], evidence_a)
    exhausted = coordinator.confirm("shared-bar-second-confirm", second["order_id"], evidence_b)
    assert filled["state"] == "FILLED"
    assert exhausted["state"] == "ACCEPTED"
    assert exhausted["result"]["fill_quantity"] == 0
    assert exhausted["result"]["reason"] == "BAR_CAPACITY_EXHAUSTED"
    state = ledger.snapshot()
    first_identity = state["orders"][first["order_id"]]["fill_progress"]["fills"][0][
        "event_identity"
    ]
    second_identity = state["orders"][second["order_id"]]["fill_progress"][
        "event_observations"
    ][0]["event_identity"]
    assert first_identity == second_identity
    assert state["orders"][second["order_id"]]["terms"]["instrument_id"] == ALIAS


def test_v6_partial_policy_rejects_huge_volume_as_a_typed_boundary_error(tmp_path):
    policy, ledger, coordinator, _clock, _calendar, *_ = _open(
        tmp_path, policy=_policy(cap=301),
    )
    receipt = _manual(coordinator, key="large-volume-boundary", quantity=200)
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    evidence = _bar(
        policy, order, volume=10 ** 5_000, price="10.00", index=1,
    )
    with pytest.raises(LedgerError, match="PARTIAL_FILL_EVIDENCE_REQUIRED"):
        policy.validate_event(OrderTerms(**order["terms"]), evidence)


@pytest.mark.parametrize("version", [1, 2])
def test_v6_automation_does_not_turn_a_199_share_cash_bound_into_a_star_buy(tmp_path, version):
    policy, ledger, _unused, clock, _calendar, _ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=201), cash="2010.00",
    )
    coordinator = _coordinator(ledger, jobs_path, clock)
    intent = _intent(
        task=f"partial-fee-bound-v{version}", version=version,
        bps=10_000 if version == 2 else None,
    )
    before = ledger.snapshot()
    kwargs = dict(
        target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=before["version"], decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    if version == 1:
        with pytest.raises(LedgerError, match="NO_AFFORDABLE_QUANTITY"):
            coordinator.submit_intent(intent, **kwargs)
    else:
        outcome = coordinator.submit_intent(intent, **kwargs)
        assert outcome["state"] == "NO_ORDER"
        assert outcome["reason"] in {"FEE_LIMIT", "CASH_ALLOWANCE_LIMIT", "AVAILABLE_CASH_LIMIT"}
    assert ledger.snapshot() == before


@pytest.mark.parametrize("version", [1, 2])
def test_v6_automation_refuses_when_no_complete_postaccept_bar_fits_before_expiry(
    tmp_path, version,
):
    clock = ControlledClock(f"{DAY_1}T10:00:01+08:00")
    policy, ledger, _unused, _clock, _calendar, _ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=301), clock=clock,
    )
    coordinator = _coordinator(ledger, jobs_path, clock)
    intent = _intent(
        task=f"short-bar-window-v{version}", version=version,
        bps=10_000 if version == 2 else None,
        expires=f"{DAY_1}T10:01:50+08:00",
    )
    before = ledger.snapshot()
    kwargs = dict(
        target_date=DAY_1, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
        expected_version=before["version"], decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    with pytest.raises(LedgerError, match="NO_PARTIAL_REFERENCE_OPPORTUNITY"):
        coordinator.submit_intent(intent, **kwargs)
    assert ledger.snapshot() == before


def test_v6_v2_preview_expires_before_the_first_complete_reference_bar(tmp_path):
    clock = ControlledClock(f"{DAY_1}T10:00:01+08:00")
    policy, ledger, _unused, _clock, _calendar, _ledger_path, jobs_path = _open(
        tmp_path, policy=_policy(cap=301), clock=clock,
    )
    base_resolver = _valuation_resolver(ledger, clock)

    def aging_marks(instruments, target_date):
        marks = base_resolver(instruments, target_date)
        for row in marks["marks"]:
            row["event_time"] = f"{DAY_1}T09:57:00+08:00"
        body = {key: value for key, value in marks.items() if key != "digest"}
        marks["digest"] = hashlib.sha256(canonical(body).encode()).hexdigest()
        return marks

    coordinator = PaperCoordinator(
        ledger, jobs_path, profile_lease=ledger.profile_lease, price_resolver=lambda *_: "10.00",
        valuation_resolver=aging_marks,
    )
    intent = _intent(
        task="partial-v2-preview-expiry", version=2, bps=10_000,
        expires=f"{DAY_1}T10:05:00+08:00",
    )
    before = ledger.snapshot()
    outcome = coordinator.submit_intent(
        intent, target_date=DAY_1, policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID, expected_version=before["version"],
        decision_at=f"{DAY_1}T09:59:00+08:00",
        knowledge_cutoff=f"{DAY_1}T09:58:00+08:00",
    )
    assert outcome["state"] == "NO_ORDER"
    assert outcome["reason"] == "NO_PARTIAL_REFERENCE_OPPORTUNITY"
    assert ledger.snapshot() == before

def _add_rule(symbol, task, reason):
    rule = dict(account_id="partial-coordinator-account", instrument_id=symbol,
                strategy_id="partial-coordinator-strategy@1", task_id=task, reason=reason,
                target_date=DAY_2, target_weight_bps=550)
    if reason == "TREND_CONTINUATION":
        rule["trigger_price"] = "10.05"
    else:
        rule["eligible_from"] = f"{DAY_2}T09:55:00+08:00"
    return rule


@pytest.mark.parametrize(("reason", "mark", "expected"), [
    (None, "10.10", "ADD_APPROVED_RULE_REQUIRED"),
    ("TREND_CONTINUATION", "10.10", "ACCEPTED"),
    ("PLANNED_TRANCHE", "10.10", "ACCEPTED"),
    ("TREND_CONTINUATION", "10.04", "ADD_TREND_TRIGGER_NOT_MET"),
    ("PLANNED_TRANCHE", "9.90", "ADD_COST_BASIS_NOT_MET"),
    ("PLANNED_TRANCHE", "10.20", "ADD_TRANCHE_NOT_DUE"),
])
def test_explicit_add_admission(tmp_path, reason, mark, expected):
    symbol = "002023.SZ"
    policy = _policy(instruments=(symbol,))
    if reason:
        rule = _add_rule(symbol, "add", reason)
        if expected == "ADD_TRANCHE_NOT_DUE":
            rule["eligible_from"] = f"{DAY_2}T10:01:00+08:00"
        policy = paper_default_policy_from_manifest({**json.loads(canonical(policy.manifest())), "automatic_add_rules": [rule]})
    _, ledger, _, clock, _, _, jobs = _open(tmp_path, policy=policy)
    execution = _coordinator(ledger, jobs, clock)
    initial = _manual(execution, key="open", instrument=symbol, quantity=200)
    assert _fill(execution, ledger, clock, policy, initial["order_id"], volume=2000,
                 price="10.00", index=1)["state"] == "FILLED"
    clock.set(f"{DAY_2}T10:00:00+08:00")
    execution = _coordinator(ledger, jobs, clock, mark)
    before = ledger.snapshot()
    intent = _intent(task="add", instrument=symbol, day=DAY_2, version=2, action="ADD", bps=550)
    args = dict(target_date=DAY_2, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
                expected_version=before["version"], decision_at=f"{DAY_2}T09:59:00+08:00",
                knowledge_cutoff=f"{DAY_2}T09:58:00+08:00")
    receipt = execution.submit_intent(intent, **args)
    if expected != "ACCEPTED":
        assert (receipt["state"], receipt["reason"]) == ("NO_ORDER", expected)
        assert ledger.snapshot() == before
        return
    assert receipt["state"] == "ACCEPTED"
    accepted = ledger.snapshot()
    assert len(accepted["orders"]) == len(before["orders"]) + 1
    key = "intent-" + hashlib.sha256(f"add:{symbol}".encode()).hexdigest()
    request, plan = execution._existing_plan_record(key)
    assert request["intent"]["strategy_version"] == rule["strategy_id"]
    assert plan["sizing"]["add_rule"] == rule
    assert plan["sizing"]["valuation_digest"]
    assert execution.submit_intent(intent, **args) == receipt
    second = execution.submit_intent(replace(intent, task_id="add-again"), **{
        **args, "expected_version": accepted["version"]})
    assert (second["state"], second["reason"]) == ("NO_ORDER", "ADD_ALREADY_PENDING")
    assert ledger.snapshot() == accepted


def test_weighted_add_and_exit_only_settled_lots(tmp_path):
    """Controlled preselected reasons, not automatic strategy signals."""
    cases = (
        ("002023.SZ", "Trend continuation", "controlled:confirmed-breakout"),
        ("601899.SH", "Scheduled tranche", "controlled:approved-tranche-due"),
        ("603992.SH", "Trend continuation", "controlled:confirmed-breakout"),
    )
    day3 = "2026-09-29"
    policy = _policy(instruments=tuple(symbol for symbol, _, _ in cases))
    rules = [_add_rule(symbol, "increase" + symbol,
                       "PLANNED_TRANCHE" if reason == "Scheduled tranche" else "TREND_CONTINUATION")
             for symbol, reason, _ in cases]
    policy, ledger, _, clock, calendar, ledger_path, jobs_path = _open(
        tmp_path, policy=paper_default_policy_from_manifest({**json.loads(canonical(policy.manifest())), "automatic_add_rules": rules}),
        calendar=(DAY_1, DAY_2, day3, "2026-09-30"),
    )
    execution = _coordinator(ledger, jobs_path, clock)

    def submit(symbol, key, day, action, bps, rationale, evidence):
        intent = replace(
            _intent(task=key + symbol, instrument=symbol, day=day, action=action,
                    expires=f"{day}T10:30:00+08:00"),
            decision_schema_version=2, target_weight_bps=bps,
            rationale=rationale, evidence_refs=(evidence,),
        )
        args = dict(target_date=day, policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
                    expected_version=ledger.snapshot()["version"],
                    decision_at=f"{day}T09:59:00+08:00",
                    knowledge_cutoff=f"{day}T09:58:00+08:00")
        receipt = execution.submit_intent(intent, **args)
        assert receipt["state"] == "ACCEPTED"
        return intent, args, receipt

    def fill(receipt, day, index):
        oid = receipt["order_id"]
        qty = ledger.snapshot()["orders"][oid]["terms"]["quantity"]
        assert _fill(execution, ledger, clock, policy, oid, volume=qty * 10,
                     price="10.00", index=index, day=day)["state"] == "FILLED"
        return qty

    settled, locked, additions = {}, {}, {}
    for i, (symbol, _, _) in enumerate(cases):
        _, _, receipt = submit(symbol, "enter", DAY_1, "BUY", 201, "Initial holding", "controlled:entry")
        settled[symbol] = fill(receipt, DAY_1, i * 3 + 1)
    clock.set(f"{DAY_2}T10:00:00+08:00")
    execution = _coordinator(ledger, jobs_path, clock, "10.10")
    for i, (symbol, reason, source) in enumerate(cases):
        intent, args, receipt = submit(symbol, "increase", DAY_2, "ADD", 550, reason, source)
        additions[symbol] = intent, args, receipt
        locked[symbol] = fill(receipt, DAY_2, i * 3 + 1)
    execution = _coordinator(ledger, jobs_path, clock)
    for i, (symbol, _, _) in enumerate(cases):
        _, _, receipt = submit(symbol, "exit-settled", DAY_2, "EXIT", 0, "Exit position", "controlled:exit")
        assert fill(receipt, DAY_2, i * 3 + 11) == settled[symbol]
    before = ledger.snapshot()
    assert all(qty > 0 for qty in locked.values())
    assert sum(lot["quantity"] for lot in before["lots"]) == sum(locked.values())
    _, ledger, _ = _reopen(ledger_path, jobs_path, policy, calendar, clock)
    execution = _coordinator(ledger, jobs_path, clock)
    with sqlite3.connect(jobs_path.resolve().as_uri() + "?mode=ro", uri=True) as jobs:
        records = [json.loads(row[0]).get("intent", {}) for row in jobs.execute("SELECT input FROM jobs")]
    for symbol, reason, source in cases:
        intent, args, receipt = additions[symbol]
        stored, = [item for item in records if item.get("task_id") == "increase" + symbol]
        assert (stored["action"], stored["target_weight_bps"]) == ("ADD", 550)
        assert (stored["rationale"], stored["evidence_refs"]) == (reason, [source])
        assert execution.reconcile_intent(intent, **args) == receipt
    assert ledger.snapshot() == before
    clock.set(f"{day3}T10:00:00+08:00")
    reduced = {}
    for i, (symbol, _, _) in enumerate(cases):
        _, _, receipt = submit(symbol, "reduce", day3, "REDUCE", 150, "Reduce exposure", "controlled:reduce")
        reduced[symbol] = fill(receipt, day3, i * 3 + 1)
        assert 0 < reduced[symbol] < locked[symbol]
    for i, (symbol, _, _) in enumerate(cases):
        _, _, receipt = submit(symbol, "exit-tail", day3, "EXIT", 0, "Exit remainder", "controlled:exit")
        assert fill(receipt, day3, i * 3 + 11) == locked[symbol] - reduced[symbol]
    final = ledger.snapshot()
    assert sum(lot["quantity"] for lot in final["lots"]) == 0
    assert len(final["orders"]) == len(cases) * 5
    assert final["available_cash"] == final["cash"]
