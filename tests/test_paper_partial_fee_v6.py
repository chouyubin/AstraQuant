from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from itertools import product
import hashlib
import json

import pytest

from aq_next.core import (
    Charge,
    ComputationPolicy,
    FeeContext,
    PerShare,
    Rounding,
    Subject,
    bound_partial_sell_fee_shortfall,
    calculate_fee,
    calculate_fee_for_gross,
)
from aq_next.core.decimal_math import IRValidationError
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.fee_schedule import build_fee_profile, select_fee_schedule_version
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    ClockReading,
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


DAY = "2026-09-25"
INSTRUMENT = "688001.SH"
COMPUTATION = ComputationPolicy(100_000, 24, 10, 12)
POLICY_ID = "partial-policy@1"
CALENDAR_ID = "partial-calendar@1"


def _profile():
    version = select_fee_schedule_version(DAY)
    return build_fee_profile("SELL", version, f"{DAY}T00:00:00+08:00")


def _context(quantity: int) -> FeeContext:
    return FeeContext(
        context_ref="partial-fee-test@1",
        account_id="partial-fee-account",
        proposal_id="partial-fee-proposal",
        subject_ref="partial-fee-subject@1",
        subject=Subject(INSTRUMENT, "CN", "A_SHARE_EQUITY", "CNY", DAY),
        side="SELL",
        requested_quantity=str(quantity),
        currency="CNY",
        account_version="0",
        position_version="0",
        available_at=f"{DAY}T10:00:00+08:00",
        simulated_investor_class="PAPER_DEFAULT_ONLY",
        cash="100000.00",
        sellable_shares=str(quantity),
    )


def _policy(*, lower="0.01", upper="100000.00", participation="0.10"):
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{DAY}T00:00:00+08:00",
        instruments=(INSTRUMENT,),
        lower=lower,
        upper=upper,
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100_000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate=participation,
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )


def _terms(policy, *, side="SELL", quantity=1, limit="0.01"):
    manifest = policy.manifest()
    return OrderTerms(
        instrument_id=INSTRUMENT,
        side=side,
        quantity=quantity,
        target_date=DAY,
        decision_at=f"{DAY}T10:00:00+08:00",
        knowledge_cutoff=f"{DAY}T10:00:00+08:00",
        policy_id=POLICY_ID,
        calendar_id=CALENDAR_ID,
        strategy_id="partial-test@1",
        limit_price=limit,
        expires_at=f"{DAY}T10:05:00+08:00",
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start=f"{DAY}T09:30:00+08:00",
        market_session_end=f"{DAY}T11:30:00+08:00",
        event_allocation_policy_id="DECLARED_EVENT_CAPACITY_ALLOCATION@2",
        simulation_closeout_policy_id=manifest["simulation_closeout"]["policy_id"],
        reference_interval_seconds=60,
        settle_by=f"{DAY}T10:07:00+08:00",
        fill_policy_id=PAPER_PARTIAL_FILL,
    )


def _partial_event(policy, terms, *, volume=10, at=f"{DAY}T10:01:00+08:00"):
    return {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": terms.instrument_id,
        "target_date": terms.target_date,
        "price_basis": "RAW",
        "policy_id": terms.policy_id,
        "price": terms.limit_price if terms.side == "SELL" else "10.00",
        "available_at": at,
        "occurred_at": at,
        "event_reference": "controlled-partial@" + at,
        "timing_policy_id": terms.timing_policy_id,
        "execution_policy_digest": "a" * 64,
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": volume // 10,
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "participation_rate": policy.participation_rate,
        "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "source_provider": "CONTROLLED_PARTIAL_PROVIDER",
        "source_quote_hash": "b" * 64,
        "source_quote_time": at,
        "fee_resolution": "DETERMINED",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "bar_start": f"{DAY}T10:00:00+08:00",
        "bar_end": at,
        "bar_timestamp_basis": "END",
    }


class _Clock:
    def __init__(self, value: str):
        self.value = datetime.fromisoformat(value)

    def set(self, value: str):
        self.value = datetime.fromisoformat(value)

    def __call__(self):
        return ClockReading(self.value, self.value, "CONTROLLED_PARTIAL_CLOCK")

    def commit_reading(self):
        return self()


def _open(tmp_path, *, cash="100000.00", policy=None, clock=None):
    policy = policy or _policy()
    clock = clock or _Clock(f"{DAY}T10:00:00+08:00")
    calendar = (DAY, "2026-09-28")
    ledger_path = tmp_path / "partial-ledger.sqlite3"
    jobs_path = tmp_path / "partial-jobs.sqlite3"
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    ledger.initialize("partial-account", cash, origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy(
        "partial-policy-bind", ledger.snapshot()["version"],
        policy=policy, calendar_id=CALENDAR_ID, calendar_days=calendar,
    )
    ledger.control("partial-resume", bound["version"], "resume")
    coordinator = PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease)
    return policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path


def _bar(policy, order, *, volume, price, start, end):
    terms = order["terms"]
    evidence = {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "instrument_id": terms["instrument_id"],
        "target_date": terms["target_date"],
        "price_basis": "RAW",
        "policy_id": terms["policy_id"],
        "price": price,
        "available_at": end,
        "occurred_at": end,
        "event_reference": "controlled-partial-bar@" + end,
        "timing_policy_id": terms["timing_policy_id"],
        "execution_policy_digest": order["execution_policy_digest"],
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": int(Decimal(volume) * Decimal(policy.participation_rate)),
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "participation_rate": policy.participation_rate,
        "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "source_provider": "CONTROLLED_PARTIAL_PROVIDER",
        "source_quote_hash": hashlib.sha256(end.encode()).hexdigest(),
        "source_quote_time": end,
        "fee_resolution": "DETERMINED",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "simulation_closeout_policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "bar_start": start,
        "bar_end": end,
        "bar_timestamp_basis": "END",
    }
    return evidence


def _confirm_bar(coordinator, ledger, clock, policy, order_id, *, volume, price, index):
    start = datetime.fromisoformat(f"{DAY}T10:0{index}:00+08:00")
    end = start + timedelta(minutes=1)
    order = ledger.snapshot()["orders"][order_id]
    evidence = _bar(
        policy, order, volume=volume, price=price,
        start=start.isoformat(), end=end.isoformat(),
    )
    clock.set((end + timedelta(minutes=1)).isoformat())
    return coordinator.confirm(
        f"partial-confirm-{order_id}-{index}", order_id, evidence,
    )


def _reopen_v6(ledger_path, jobs_path, policy, calendar, clock):
    restored_policy = paper_default_policy_from_manifest(
        json.loads(canonical(policy.manifest()))
    )
    ledger = PaperLedgerStore(
        ledger_path, profile_lease=_lease_support.for_path(ledger_path), policies={restored_policy.policy_id: restored_policy},
        calendars={CALENDAR_ID: calendar}, clock=clock,
    )
    return restored_policy, ledger, PaperCoordinator(ledger, jobs_path, profile_lease=ledger.profile_lease)


def test_exact_cumulative_gross_avoids_average_price_repricing_at_fee_rounding_boundary():
    profile = _profile()
    exact = calculate_fee_for_gross(
        profile, _context(3), quantity="3", gross="20.00",
        parameter_values={}, policy=COMPUTATION,
    )
    rounded_average = calculate_fee(
        profile, _context(3), quantity="3", price="6.67",
        parameter_values={}, policy=COMPUTATION,
        gross_rounding=Rounding("0.01", "EXACT"),
    )
    exact_lines = dict((name, amount) for name, amount in exact.line_amounts)
    rounded_lines = dict((name, amount) for name, amount in rounded_average.line_amounts)
    assert exact_lines["stamp_duty"] == Decimal("0.01")
    assert rounded_lines["stamp_duty"] == Decimal("0.02")


def test_exact_gross_requires_currency_cents_and_zero_quantity_has_zero_fee_lines():
    profile = _profile()
    with pytest.raises(IRValidationError) as inexact:
        calculate_fee_for_gross(
            profile, _context(1), quantity="1", gross="10.001",
            parameter_values={}, policy=COMPUTATION,
        )
    assert inexact.value.code == "ROUNDING_INEXACT"

    zero = calculate_fee_for_gross(
        profile, _context(0), quantity="0", gross="0.00",
        parameter_values={}, policy=COMPUTATION,
    )
    assert zero.total == Decimal("0")
    assert all(amount == 0 for _line, amount in zero.line_amounts)


def test_partial_sell_envelope_covers_every_prefix_and_mixed_price_sequence():
    profile = _profile()
    maximum_quantity = 4
    bound = bound_partial_sell_fee_shortfall(
        profile, _context(maximum_quantity), maximum_quantity=maximum_quantity,
        sell_price_lower="0.01", sell_price_upper="100.00",
        parameter_values={}, policy=COMPUTATION,
    )
    assert bound.proof_policy_id == "PARTIAL_SELL_FEE_SHORTFALL_ENVELOPE@1"
    assert bound.profile_ref == profile.profile_ref
    assert len(bound.profile_digest) == 64
    assert bound.maximum_quantity == maximum_quantity
    assert len(bound.witnesses) == 4

    prices = tuple(Decimal(value) for value in ("0.01", "0.02", "9.99", "10.00", "10.01", "99.99", "100.00"))
    for prefix_length in range(1, maximum_quantity + 1):
        for sequence in product(prices, repeat=prefix_length):
            gross = sum(sequence, Decimal("0"))
            cumulative = calculate_fee_for_gross(
                profile, _context(prefix_length), quantity=str(prefix_length),
                gross=format(gross, "f"), parameter_values={}, policy=COMPUTATION,
            )
            assert cumulative.total - gross <= bound.cash_required


def test_one_share_tail_bound_handles_default_wide_price_domain_without_grid_enumeration():
    profile = _profile()
    bound = bound_partial_sell_fee_shortfall(
        profile, _context(100_000), maximum_quantity=100_000,
        sell_price_lower="0.01", sell_price_upper="100000.00",
        parameter_values={}, policy=COMPUTATION,
    )
    assert bound.cash_required > 0
    assert bound.sell_price_upper == Decimal("100000.00")
    assert len(bound.witnesses) == 4
    assert max(w.cash_shortfall_upper_bound for w in bound.witnesses) <= bound.cash_required


def test_partial_sell_envelope_fails_closed_for_unreviewed_fee_expression():
    profile = _profile()
    lines = list(profile.lines)
    first = lines[0]
    treatment = first.treatment
    assert isinstance(treatment, Charge)
    lines[0] = replace(first, treatment=replace(treatment, expression=PerShare("0.01")))
    unsupported = replace(profile, lines=tuple(lines))

    with pytest.raises(IRValidationError) as failure:
        bound_partial_sell_fee_shortfall(
            unsupported, _context(4), maximum_quantity=4,
            sell_price_lower="0.01", sell_price_upper="100.00",
            parameter_values={}, policy=COMPUTATION,
        )
    assert failure.value.code == "FEE_BOUND_UNPROVEN"


def test_v6_manifest_is_opt_in_exact_and_reconstructs_without_changing_old_versions():
    policy = _policy()
    manifest = policy.manifest()
    assert manifest["implementation"] == "paper-default-policy/6"
    assert manifest["partial_fill"] == {
        "policy_id": PAPER_PARTIAL_FILL,
        "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "participation_rate": "0.10",
        "fee_policy_id": ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    }
    assert manifest["simulation_closeout"] == {
        "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        "execution_mode": "PAPER_SIMULATION",
        "reference_interval_seconds": 60,
        "timestamp_alignment": "MINUTE",
        "settle_after_seconds": 120,
        "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
    }
    restored = paper_default_policy_from_manifest(json.loads(canonical(manifest)))
    assert canonical(restored.manifest()) == canonical(manifest)

    corrupted = json.loads(canonical(manifest))
    corrupted["partial_fill"]["participation_rate"] = "0.1234567890123456789012345"
    with pytest.raises(LedgerError):
        paper_default_policy_from_manifest(corrupted)


def test_v6_policy_checks_complete_share_bar_and_rejects_unbound_timestamp_only_events():
    policy = _policy(lower="0.01", upper="100.00")
    terms = _terms(policy, side="SELL", quantity=1, limit="9.00")
    evidence = _partial_event(policy, terms, volume=9)
    policy.validate_event(terms, evidence)

    for field, value in (
        ("source_volume_unit", None),
        ("bar_start", None),
        ("bar_timestamp_basis", "START"),
        ("simulation_quantity", 2),
        ("participation_rate", "0.2"),
    ):
        invalid = dict(evidence)
        if value is None:
            invalid.pop(field)
        else:
            invalid[field] = value
        with pytest.raises(LedgerError):
            policy.validate_event(terms, invalid)


def test_v6_fee_api_uses_cumulative_gross_and_enforces_cumulative_price_domain():
    policy = _policy(lower="0.01", upper="100.00")
    terms = _terms(policy, side="SELL", quantity=3, limit="0.01")
    evidence = _partial_event(policy, terms, volume=30)
    total, lines = policy.fee_breakdown_for_gross(
        terms, Decimal("20.00"), 3, evidence,
    )
    expected = calculate_fee_for_gross(
        _profile(), _context(3), quantity="3", gross="20.00",
        parameter_values={}, policy=COMPUTATION,
    )
    assert total == expected.total
    assert dict(lines) == {
        name: format(amount, "f") for name, amount in expected.line_amounts
    }
    with pytest.raises(LedgerError, match="CUMULATIVE_FEE_INPUT_INVALID"):
        policy.fee_breakdown_for_gross(terms, Decimal("300.01"), 3, evidence)


def test_v6_wide_domain_one_share_sell_reserves_fee_shortfall_with_proof_identity():
    policy = _policy()
    terms = _terms(policy, side="SELL", quantity=1, limit="0.01")
    account = {
        "origin": "PAPER_DEFAULT",
        "account_id": "partial-fee-account",
        "version": 3,
        "_read_at": f"{DAY}T10:00:00+08:00",
        "cash": "0.00",
        "initial_cash": "100000.00",
        "lots": [{
            "instrument_id": INSTRUMENT,
            "quantity": 1,
            "sellable_date": DAY,
            "cost": "10.00",
            "order_id": "buy-order",
        }],
        "orders": {},
    }
    resources = policy.resources(terms, account)
    assert resources.shares == 1
    assert resources.cash > 0
    assert resources.provenance.startswith(
        "PARTIAL_SELL_FEE_SHORTFALL_ENVELOPE@1:"
    )
    assert len(resources.provenance.split(":")[2]) == 64


def test_v6_manual_partial_buy_uses_whole_bars_and_recovers_each_fill(tmp_path):
    policy, ledger, coordinator, clock, calendar, ledger_path, jobs_path = _open(tmp_path)
    receipt = coordinator.submit_manual_order(
        command_key="v6-manual-partial-buy", instrument_id=INSTRUMENT,
        side="BUY", quantity=201, limit_price="10.00", target_date=DAY,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    accepted = ledger.snapshot()["orders"][receipt["order_id"]]
    assert accepted["terms"]["fill_policy_id"] == PAPER_PARTIAL_FILL
    assert receipt["state"] == "ACCEPTED"
    assert accepted["terms"]["quantity"] == 201

    first = _confirm_bar(
        coordinator, ledger, clock, policy, receipt["order_id"],
        volume=1_500, price="10.00", index=1,
    )
    assert first["state"] == "PARTIALLY_FILLED"
    progress = ledger.snapshot()["orders"][receipt["order_id"]]["fill_progress"]
    assert (progress["filled_quantity"], progress["remaining_quantity"]) == (150, 51)
    assert Decimal(progress["cumulative_fees"]) > 0
    assert sum(lot["quantity"] for lot in ledger.snapshot()["lots"]) == 150

    restored_policy, reopened, resumed = _reopen_v6(
        ledger_path, jobs_path, policy, calendar, clock,
    )
    recovered_before = reopened.snapshot()["orders"][receipt["order_id"]]
    assert recovered_before["state"] == "PARTIALLY_FILLED"
    assert recovered_before["fill_progress"] == progress
    second = _confirm_bar(
        resumed, reopened, clock, restored_policy, receipt["order_id"],
        volume=510, price="10.00", index=2,
    )
    assert second["state"] == "FILLED"
    final = reopened.snapshot()
    order = final["orders"][receipt["order_id"]]
    assert order["terms"]["quantity"] == 201
    assert order["fill_progress"]["filled_quantity"] == 201
    assert order["fill_progress"]["remaining_quantity"] == 0
    assert [fill["quantity"] for fill in order["fill_progress"]["fills"]] == [150, 51]
    assert final["available_cash"] == final["cash"]

    _policy_after, recovered, replay = _reopen_v6(
        ledger_path, jobs_path, policy, calendar, clock,
    )
    assert replay.reconcile_manual_order("v6-manual-partial-buy")["receipt"] == receipt
    assert recovered.snapshot()["orders"][receipt["order_id"]]["fill_progress"] == order[
        "fill_progress"
    ]


def test_v6_partial_bar_window_requires_a_complete_future_reference_before_expiry(tmp_path):
    policy = _policy()
    accepted = datetime.fromisoformat(f"{DAY}T10:00:01+08:00")
    assert PaperCoordinator._require_partial_bar_window(
        policy, _Clock(accepted.isoformat())(), f"{DAY}T10:05:00+08:00",
    ) is None
    with pytest.raises(LedgerError, match="NO_PARTIAL_REFERENCE_OPPORTUNITY"):
        PaperCoordinator._require_partial_bar_window(
            policy, _Clock(accepted.isoformat())(), f"{DAY}T10:01:50+08:00",
        )


def test_v6_manual_order_expiry_contains_a_complete_bar_after_clock_read(tmp_path):
    clock = _Clock(f"{DAY}T10:00:01+08:00")
    policy, ledger, coordinator, _clock, _calendar, *_ = _open(
        tmp_path, clock=clock,
    )
    receipt = coordinator.submit_manual_order(
        command_key="v6-window-manual", instrument_id=INSTRUMENT,
        side="BUY", quantity=201, limit_price="10.00", target_date=DAY,
        policy_id=POLICY_ID, calendar_id=CALENDAR_ID,
    )
    terms = ledger.snapshot()["orders"][receipt["order_id"]]["terms"]
    expires = datetime.fromisoformat(terms["expires_at"])
    assert expires > datetime.fromisoformat(f"{DAY}T10:02:00+08:00")
    assert receipt["state"] == "ACCEPTED"
