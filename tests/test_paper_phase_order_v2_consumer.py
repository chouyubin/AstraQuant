"""Controlled consumer tests for the typed `/9` phase Ledger path.

Every PRESENT event below is test-process-only.  The immutable production
phase catalog remains empty; these cases exercise the existing Ledger's
transaction, capacity, fee, cash, and recovery logic after replacing only the
unavailable module-owned capability revalidation boundary.
"""

from __future__ import annotations

import hashlib
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_market_data import (
    ObservedPaperMarketData,
    PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID,
    PhaseOrderResolutionV2,
    PaperMarketDataError,
)
from aq_next.data.paper_phase_evidence import (
    PhaseEvidenceProviderRegistry,
    PhaseEvidenceResult,
    QualifiedPhaseEvidenceCapability,
    RegisteredPhaseSourceCapability,
    validate_phase_evidence,
    validate_phase_manifest_block,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_phase_orders import validate_phase_order_submission
from aq_next.execution.paper_default_policy import (
    paper_default_policy_from_config,
    paper_default_policy_with_phase_execution,
)
from aq_next.execution.paper_risk_gate import PaperRiskGate
from aq_next.paper_application import _PolicyBoundGate
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_PHASE_EVIDENCE_CONTRACT_ID,
    PAPER_PHASE_ORDER_CONTRACT_ID,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    PAPER_SIMULATION_REFERENCE_SECONDS,
    PAPER_SIMULATION_SETTLE_SECONDS,
    ClockReading,
    LedgerError,
    OrderTerms,
    PaperLedgerStore,
    _sell_lot_allocations,
    canonical,
    canonical_instrument_identity,
    fixed_price_acceptance_windows,
)
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_phase_evidence_v1 import (
    TARGET,
    _at,
    _receipt,
    make_evidence,
    make_manifest,
)
import test_paper_phase_selection_source as selection_fixture


CALENDAR_ID = "phase-v2-calendar@1"
POLICY_ID = "phase-v2-policy@8"
INSTRUMENT = "600000.SH"


@pytest.fixture(autouse=True)
def _bind_existing_selection_fixture_date(monkeypatch):
    # The shared /11 factory defaults to another controlled date. Bind it to
    # this module's actual Lease/Ledger fixture date for each test invocation.
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")


class ControlledClock:
    def __init__(self, local_time: str):
        self.value = datetime.fromisoformat(f"{TARGET}T{local_time}+08:00")
        self.calls = 0

    def __call__(self):
        self.calls += 1
        return ClockReading(self.value, self.value, "CONTROLLED_PHASE_V2_CLOCK")

    def commit_reading(self):
        return self()

    def set(self, local_time: str):
        self.value = datetime.fromisoformat(f"{TARGET}T{local_time}+08:00")


def _policy_and_manifest(
    *, fixed_scope="FIXED_NONOVERLAP_INCREMENT_SHARE",
    instruments=("600000.SH", "000001.SZ", "300001.SZ", "688001.SH"),
):
    policy7 = paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{TARGET}T00:00:00+08:00",
        instruments=instruments,
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=1000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        minute_bar_source_provider_contract_ids=("minute.v7.contract",),
    )
    raw_phase = make_manifest()
    fixed = next(row for row in raw_phase["phases"] if row["phase_id"] == "FIXED_PRICE_MATCH")
    fixed["volume_scope"] = fixed_scope
    block = validate_phase_manifest_block(
        raw_phase,
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    return paper_default_policy_with_phase_execution(policy7, block), block


def _open_store(
    tmp_path, *, profile_lease, phase_id="OPEN_AUCTION",
    fixed_scope="FIXED_NONOVERLAP_INCREMENT_SHARE", instrument=INSTRUMENT,
):
    policy, block = _policy_and_manifest(fixed_scope=fixed_scope)
    start = {"OPEN_AUCTION": "09:18:00", "CLOSE_AUCTION": "14:58:00", "FIXED_PRICE_MATCH": "14:58:00"}[phase_id]
    clock = ControlledClock(start)
    store = PaperLedgerStore(
        tmp_path / f"phase-v2-{phase_id.lower()}.sqlite3",
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=profile_lease,
        clock=clock,
    )
    store.initialize("phase-v2-controlled-account", "100000.00", origin="PAPER_DEFAULT")
    assert store.control("phase-v2-resume", 0, "resume")["version"] == 1
    return store, clock, policy, block


def _terms(policy, block, phase_id, *, side="BUY", quantity=100, instrument=INSTRUMENT):
    if phase_id == "OPEN_AUCTION":
        accepted, start, end, expires = "09:18:00", "09:15:00", "09:25:00", "09:25:00"
        order_kind = "LIMIT"
    elif phase_id == "CLOSE_AUCTION":
        accepted, start, end, expires = "14:58:00", "14:57:00", "15:00:00", "15:00:00"
        order_kind = "LIMIT"
    else:
        accepted, start, end, expires = "14:58:00", "13:00:00", "15:30:00", "15:30:00"
        order_kind = "CLOSING_PRICE"
        decision_at = _at(TARGET, accepted)
        start_at, end_at = next(
            (start_at, end_at)
            for start_at, end_at in fixed_price_acceptance_windows(instrument, TARGET)
            if start_at <= decision_at < end_at
        )
        start, end, expires = (
            start_at.strftime("%H:%M:%S"),
            end_at.strftime("%H:%M:%S"),
            end_at.strftime("%H:%M:%S"),
        )
    freeze = "15:30:00" if phase_id == "FIXED_PRICE_MATCH" else end
    freeze_at = _at(TARGET, freeze)
    settle_by = (freeze_at + timedelta(seconds=PAPER_SIMULATION_SETTLE_SECONDS)).isoformat()
    return OrderTerms(
        instrument_id=instrument,
        side=side,
        quantity=quantity,
        target_date=TARGET,
        decision_at=_at(TARGET, accepted).isoformat(),
        knowledge_cutoff=(_at(TARGET, accepted) - timedelta(minutes=1)).isoformat(),
        policy_id=policy.policy_id,
        calendar_id=CALENDAR_ID,
        strategy_id="phase-v2-controlled@1",
        limit_price="10.00",
        expires_at=_at(TARGET, expires).isoformat(),
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start=_at(TARGET, start).isoformat(),
        market_session_end=_at(TARGET, end).isoformat(),
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        reference_interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
        settle_by=settle_by,
        fill_policy_id=PAPER_PARTIAL_FILL,
        phase_evidence_contract_id=PAPER_PHASE_EVIDENCE_CONTRACT_ID,
        phase_manifest_digest=block.manifest_digest,
        phase_order_contract_id=PAPER_PHASE_ORDER_CONTRACT_ID,
        phase_id=phase_id,
    )


def _accept(
    store, policy, block, phase_id, *, key, side="BUY", quantity=100,
    instrument=INSTRUMENT,
):
    terms = _terms(
        policy, block, phase_id, side=side, quantity=quantity, instrument=instrument,
    )
    gate, admission, selection = _risk_and_phase_selection(store, policy, terms, key)
    try:
        receipt = store.accept(
            key,
            store.snapshot()["version"],
            terms,
            risk_admission=admission,
            phase_selection=selection,
        )
    finally:
        gate.clear_admission_inputs()
    assert receipt["state"] == "ACCEPTED"
    return terms, receipt["order_id"]


def _risk_and_phase_selection(store, policy, terms, key):
    lease = store.profile_lease
    assert type(lease) is ProfileLease
    lease.assert_owner()
    gate = _PolicyBoundGate(
        PaperRiskGate(),
        SimpleNamespace(read=lambda _account: {
            "risk_policy_version": 1, "policy": {"rules": {}, "mode": "NORMAL"},
        }),
        store.snapshot()["account_id"],
        ledger=store,
        locks=SimpleNamespace(active=lambda: []),
    )
    store.require_current_risk_policy = True
    store.risk_admission_validator = gate.validate_admission
    from test_paper_phase_lifecycle_v2 import _selection as original_selection

    try:
        admission, selection, _registry = original_selection(
            store, store.clock, policy, gate, terms, key,
        )
    except BaseException:
        gate.clear_admission_inputs()
        raise
    return gate, admission, selection


def _market(store, clock, *, registry=None):
    source_clock_calls = []
    registry = registry or PhaseEvidenceProviderRegistry()
    market = ObservedPaperMarketData(
        (INSTRUMENT,),
        clock,
        phase_evidence_registry=registry,
        phase_source_clock=lambda: source_clock_calls.append("read"),
    )
    market.bind_runtime(SimpleNamespace(_ledger=store))
    return market, registry, source_clock_calls


def _resolve_empty(market, store, order_id, clock, phase_id):
    clock.set({"OPEN_AUCTION": "09:26:00", "CLOSE_AUCTION": "15:01:00", "FIXED_PRICE_MATCH": "15:07:00"}[phase_id])
    result = market.resolve_phase_order_v2(store.snapshot(), order_id)
    return result


def _assert_empty_production_phase_catalog(registry, source_clock_calls):
    """The controlled fill cases never promote their private fixture to SOURCE."""
    assert type(registry) is PhaseEvidenceProviderRegistry
    assert registry.contracts == ()
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    assert source_clock_calls == []


def _controlled_event(request, *, quantity):
    raw, parsed_request, provider, _pre, _post = make_evidence(
        request,
        provider_id="phase.provider",
        quantity=quantity,
    )
    event = raw["event"]
    event_at = event["event_at"]
    interval_end = event["interval_end"]
    acquired_base = interval_end or event_at
    acquired_at = datetime.fromisoformat(acquired_base.replace("Z", "+00:00")) + timedelta(seconds=5)
    acquired_local = acquired_at.astimezone(_at(TARGET, "00:00:00").tzinfo)
    acquired_text = acquired_local.isoformat()
    # The shared fixture's OPEN fields deliberately default to a later sample
    # for its unrelated CONTINUOUS cases. Keep this test's source as-of and
    # availability within the discrete 09:25 event's cutoff.
    if request.phase_id == "OPEN_AUCTION":
        raw["source_as_of"] = event_at
        raw["publisher_available_at"] = event_at
        raw["available_at"] = event_at
        price = event["price_evidence"]
        price["source_as_of"] = event_at
        price["available_at"] = event_at
        volume = event["volume_evidence"]
        volume["source_as_of"] = event_at
        volume["available_at"] = event_at
    raw["acquired_at"] = acquired_text
    refs = raw["source_evidence_refs"]
    pre_start = acquired_at - timedelta(seconds=4)
    pre_end = acquired_at - timedelta(seconds=3)
    post_start = acquired_at - timedelta(seconds=2)
    post_end = acquired_at
    pre = _receipt(
        refs["acquisition_pre_ref"], parsed_request,
        pre_start.astimezone(_at(TARGET, "00:00:00").tzinfo).isoformat(),
        pre_end.astimezone(_at(TARGET, "00:00:00").tzinfo).isoformat(),
        provider.provider_contract_id,
    )
    post = _receipt(
        refs["acquisition_post_ref"], parsed_request,
        post_start.astimezone(_at(TARGET, "00:00:00").tzinfo).isoformat(),
        post_end.astimezone(_at(TARGET, "00:00:00").tzinfo).isoformat(),
        provider.provider_contract_id,
    )
    evidence = validate_phase_evidence(
        raw,
        request=parsed_request,
        provider_contract=provider,
        pre_receipt=pre,
        post_receipt=post,
    )
    return evidence, parsed_request, provider


def _controlled_resolution(monkeypatch, authority, base_resolution, *, quantity=500, revoke_on_call=None):
    evidence, request, provider = _controlled_event(
        base_resolution.evidence_request,
        quantity=quantity,
    )
    registry = base_resolution.registry
    capability = object.__new__(QualifiedPhaseEvidenceCapability)
    object.__setattr__(capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(capability, "request_digest", request.request_digest)
    object.__setattr__(capability, "evidence_digest", evidence.evidence_digest)
    object.__setattr__(capability, "registry_identity", registry._identity)
    source_capability = object.__new__(RegisteredPhaseSourceCapability)
    object.__setattr__(source_capability, "provider_id", provider.provider_id)
    object.__setattr__(source_capability, "provider_contract_id", provider.provider_contract_id)
    object.__setattr__(source_capability, "registry_identity", registry._identity)
    object.__setattr__(source_capability, "_catalog_entry", object())
    object.__setattr__(capability, "_source_capability", source_capability)
    rights = {
        "registry": registry,
        "capability": capability,
        "request": request,
        "active": True,
        "calls": 0,
        "revoke_on_call": revoke_on_call,
    }
    authority[id(capability)] = rights

    def controlled_revalidate(self, candidate, candidate_request):
        owner = authority.get(id(candidate))
        if owner is None:
            raise phase.PhaseEvidenceError("PHASE_CAPABILITY_REVOKED", "controlled")
        owner["calls"] += 1
        if owner["revoke_on_call"] == owner["calls"]:
            owner["active"] = False
        if (
            self is not owner["registry"]
            or candidate is not owner["capability"]
            or candidate_request is not owner["request"]
            or candidate.registry_identity is not self._identity
            or not owner["active"]
            or candidate.request_digest != candidate_request.request_digest
            or candidate.evidence_digest != evidence.evidence_digest
        ):
            raise phase.PhaseEvidenceError("PHASE_CAPABILITY_REVOKED", "controlled")
        return candidate

    monkeypatch.setattr(PhaseEvidenceProviderRegistry, "revalidate_capability", controlled_revalidate)
    result = PhaseEvidenceResult(
        "PRESENT", request.request_digest, evidence, None, capability,
        "CONTROLLED_ONLY_AUTHORITY",
    )
    resolution = PhaseOrderResolutionV2(
        schema_id=PAPER_PHASE_ORDER_RESOLUTION_V2_SCHEMA_ID,
        order_id=base_resolution.order_id,
        ledger_version=base_resolution.ledger_version,
        terms_digest=base_resolution.terms_digest,
        execution_policy_digest=base_resolution.execution_policy_digest,
        phase_manifest_digest=base_resolution.phase_manifest_digest,
        phase_order_contract_id=base_resolution.phase_order_contract_id,
        phase_id=base_resolution.phase_id,
        submission_phase_id=base_resolution.submission_phase_id,
        evidence_request=request,
        evidence_result=result,
        registry=registry,
    )
    return resolution, rights


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"])
def test_typed_v2_fill_reuses_ledger_fee_cash_and_receipt_replay(
    tmp_path, monkeypatch, phase_id, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, phase_id=phase_id,
    )
    _terms_value, order_id = _accept(store, policy, block, phase_id, key="phase-v2-accept")
    market, registry, source_clock_calls = _market(store, clock)
    base = _resolve_empty(market, store, order_id, clock, phase_id)
    assert base.evidence_result.status == "NOT_READY"
    assert base.evidence_result.code == "PHASE_PROVIDER_NOT_READY"
    _assert_empty_production_phase_catalog(registry, source_clock_calls)

    authority = {}
    resolution, rights = _controlled_resolution(monkeypatch, authority, base, quantity=5000)
    before = store.snapshot()
    if phase_id == "OPEN_AUCTION":
        coordinator = PaperCoordinator(
            store, tmp_path / "jobs.sqlite3", profile_lease=store.profile_lease,
        )
        receipt = coordinator.confirm_phase_order_v2(
            "phase-v2-confirm", before["version"], order_id, resolution,
        )
    else:
        receipt = store.confirm_phase_order_v2(
            "phase-v2-confirm", before["version"], order_id, resolution,
        )
    assert receipt["state"] == "FILLED"
    assert receipt["result"]["fill_quantity"] == 100
    assert receipt["result"]["gross"] == "1000.00"
    assert receipt["result"]["fees"] == "5.01"
    assert receipt["result"]["fee_lines"] == {
        "commission": "5.00",
        "transfer_fee": "0.01",
    }
    after = store.snapshot()
    order = after["orders"][order_id]
    assert order["fill_progress"]["filled_quantity"] == 100
    assert order["fill_progress"]["phase_observations"][0]["phase_commit_v2"]["capacity_scope"] == (
        "AUCTION_TOTAL_SHARE" if phase_id != "FIXED_PRICE_MATCH" else "FIXED_NONOVERLAP_INCREMENT_SHARE"
    )
    assert after["cash"] == format(Decimal(before["cash"]) - 1000 - Decimal(receipt["result"]["fees"]), ".2f")
    assert after["cash"] == "98994.99"
    assert after["realized_pnl"] == "0.00"
    assert len(after["lots"]) == 1
    assert after["lots"][0]["quantity"] == 100
    assert after["lots"][0]["sellable_date"] == "2026-09-15"
    assert after["lots"][0]["cost"] == "1005.01"
    calls = rights["calls"]
    assert calls == 3  # preflight, mutation, and the final in-transaction guard

    # No fresh resolution, provider query, rights read, or clock read is needed
    # to recover the immutable same-key receipt after revocation.
    rights["active"] = False
    clock_calls = clock.calls
    replay = (
        coordinator.confirm_phase_order_v2(
            "phase-v2-confirm", before["version"], order_id, None,
        )
        if phase_id == "OPEN_AUCTION"
        else store.confirm_phase_order_v2(
            "phase-v2-confirm", before["version"], order_id, None,
        )
    )
    assert replay == receipt
    assert rights["calls"] == calls
    assert clock.calls == clock_calls
    assert store.snapshot() == after

    reopened = PaperLedgerStore(
        store.path,
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=store.profile_lease,
        clock=clock,
    )
    assert reopened.snapshot() == after

    if phase_id == "OPEN_AUCTION":
        # The original lot is same-day unsellable. Reusing the real resource
        # and lot owner rejects a later phase SELL before a new commitment.
        clock.set("14:58:00")
        sell_terms = _terms(policy, block, "CLOSE_AUCTION", side="SELL", quantity=100)
        sell_terms = replace(
            sell_terms,
            decision_at=_at(TARGET, "14:57:00").isoformat(),
            knowledge_cutoff=_at(TARGET, "14:56:00").isoformat(),
        )
        state_before_sell = reopened.snapshot()
        with pytest.raises(LedgerError, match="PHASE_SELECTION_NOT_QUALIFIED"):
            reopened.accept("phase-v2-tplus1-sell", state_before_sell["version"], sell_terms)
        assert reopened.snapshot() == state_before_sell
        with pytest.raises(phase.PhaseEvidenceError, match="PHASE_SELECTION_SELLABLE_QUANTITY_INVALID"):
            _risk_and_phase_selection(
                reopened, policy, sell_terms, "phase-v2-tplus1-sell",
            )
        assert reopened.snapshot() == state_before_sell
        # A truthfully issued /11 SELL selection cannot reach the Ledger for
        # same-day shares. Keep its original lower-level T+1 allocator guard
        # pinned independently without forging a sellable-quantity selection.
        with pytest.raises(LedgerError, match="INSUFFICIENT_SELLABLE"):
            _sell_lot_allocations(state_before_sell, sell_terms)


def test_confirm_revalidates_capability_in_final_guard_and_rolls_back(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, phase_id="OPEN_AUCTION",
    )
    _terms_value, order_id = _accept(store, policy, block, "OPEN_AUCTION", key="phase-v2-accept")
    market, registry, source_calls = _market(store, clock)
    base = _resolve_empty(market, store, order_id, clock, "OPEN_AUCTION")
    authority = {}
    resolution, rights = _controlled_resolution(
        monkeypatch, authority, base, quantity=500, revoke_on_call=3,
    )
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PHASE_CAPABILITY_REVOKED"):
        store.confirm_phase_order_v2("phase-v2-revoke-final", before["version"], order_id, resolution)
    assert rights["calls"] == 3
    assert source_calls == []
    assert store.snapshot() == before
    assert store.command_receipt("phase-v2-revoke-final")["status"] == "ABSENT"


def test_confirmed_auction_capacity_is_shared_and_unconfirmed_orders_do_not_fill(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, phase_id="OPEN_AUCTION",
    )
    _terms1, order1 = _accept(store, policy, block, "OPEN_AUCTION", key="phase-v2-accept-1")
    _terms2, order2 = _accept(store, policy, block, "OPEN_AUCTION", key="phase-v2-accept-2")
    market, registry, source_calls = _market(store, clock)
    base1 = _resolve_empty(market, store, order1, clock, "OPEN_AUCTION")
    authority = {}
    resolution1, rights1 = _controlled_resolution(monkeypatch, authority, base1, quantity=500)
    before = store.snapshot()
    receipt1 = store.confirm_phase_order_v2("phase-v2-confirm-1", before["version"], order1, resolution1)
    assert receipt1["result"]["fill_quantity"] == 50

    base2 = _resolve_empty(market, store, order2, clock, "OPEN_AUCTION")
    resolution2, rights2 = _controlled_resolution(monkeypatch, authority, base2, quantity=500)
    current = store.snapshot()
    receipt2 = store.confirm_phase_order_v2("phase-v2-confirm-2", current["version"], order2, resolution2)
    # The original /9 opportunity is unique and already closed at 09:25.
    # The second zero-fill order therefore closes its remainder instead of
    # staying ACCEPTED after the event capacity has been consumed.
    assert receipt2["state"] == "EXPIRED_UNFILLED"
    assert receipt2["result"]["fill_quantity"] == 0
    assert receipt2["result"]["reason"] == "PHASE_AUCTION_EVENT_REMAINDER_CLOSED"
    final = store.snapshot()
    first = final["orders"][order1]
    second = final["orders"][order2]
    first_progress = first["fill_progress"]
    second_progress = second["fill_progress"]
    assert first["state"] == "EXPIRED_PARTIAL"
    assert first_progress["filled_quantity"] == 50
    assert first_progress["remaining_quantity"] == 0
    assert first_progress["cancelled_quantity"] == 50
    assert first["reserved_cash"] == "0.00"
    assert second["state"] == "EXPIRED_UNFILLED"
    assert second_progress["filled_quantity"] == 0
    assert second_progress["remaining_quantity"] == 0
    assert second_progress["cancelled_quantity"] == 100
    assert second["reserved_cash"] == "0.00"
    first_observation = first_progress["phase_observations"][0]
    second_observation = second_progress["phase_observations"][0]
    first_commit = first_observation["phase_commit_v2"]
    second_commit = second_observation["phase_commit_v2"]
    assert first_observation["physical_identity"] == second_observation["physical_identity"]
    assert first_commit["event_capacity"] == second_commit["event_capacity"] == 50
    assert first_commit["fill_quantity"] + second_commit["fill_quantity"] == 50
    assert second_commit["fill_quantity"] == 0
    assert second_commit["allocated_capacity"] == 0
    assert first_progress["filled_quantity"] + second_progress["filled_quantity"] <= (
        first_commit["event_capacity"]
    )
    assert source_calls == []

    reopened = PaperLedgerStore(
        store.path,
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=store.profile_lease,
        clock=clock,
    )
    assert reopened.snapshot() == final


@pytest.mark.parametrize(
    ("instrument", "quantity", "board"),
    [
        ("600000.SH", 100, "SH_MAIN"),
        ("000001.SZ", 100, "SZ_MAIN"),
        ("300001.SZ", 100, "CHINEXT"),
        ("688001.SH", 200, "STAR"),
    ],
)
def test_phase_acceptance_reuses_original_dated_board_quantity_rules(
    tmp_path, instrument, quantity, board, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, instrument=instrument,
    )
    terms, order_id = _accept(
        store, policy, block, "OPEN_AUCTION", key=f"phase-board-{board}",
        quantity=quantity, instrument=instrument,
    )
    accepted = store.snapshot()["orders"][order_id]
    assert terms.quantity == quantity
    assert accepted["terms"]["phase_id"] == "OPEN_AUCTION"
    assert accepted["terms"]["quantity"] == quantity
    assert accepted["state"] == "ACCEPTED"


def test_phase_star_buy_rejects_nonlot_quantity_without_mutation(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, instrument="688001.SH",
    )
    terms = _terms(
        policy, block, "OPEN_AUCTION", quantity=199, instrument="688001.SH",
    )
    before = store.snapshot()
    with pytest.raises(phase.PhaseEvidenceError, match="ORDER_QUANTITY_BUY_LOT_INVALID"):
        _risk_and_phase_selection(store, policy, terms, "phase-star-off-lot")
    assert store.snapshot() == before
    assert store.command_receipt("phase-star-off-lot")["status"] == "ABSENT"

    # `/11` selection correctly fails before Ledger mutation. Pin the original
    # SOURCE lot rule independently with the same real dated market context;
    # this is rule evidence, not a qualified selection or ACCEPT flow.
    prep = phase.PhaseOrderSelectionPreparationRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind="MANUAL",
        account_id=before["account_id"],
        order_id="phase-star-off-lot-source-check",
        expected_ledger_version=before["version"],
        instrument_id=canonical_instrument_identity(terms.instrument_id),
        target_date=TARGET,
        candidate_phase_id="OPEN_AUCTION",
        order_kind="LIMIT",
        policy_digest=hashlib.sha256(canonical(policy.manifest()).encode("utf-8")).hexdigest(),
        phase_manifest_digest=block.manifest_digest,
        resources_scope_digest="3" * 64,
    )
    context = selection_fixture._context(
        prep, hhmmss=store.clock.value.strftime("%H:%M:%S"),
    )
    context = replace(
        context, market_context=replace(context.market_context, clock=store.clock()),
    )
    with pytest.raises(LedgerError, match="ORDER_QUANTITY_BUY_LOT_INVALID"):
        validate_phase_order_submission(
            context.market_context,
            phase_id="OPEN_AUCTION",
            order_kind="LIMIT",
            side="BUY",
            effect="INCREASE",
            quantity=199,
            remaining_sellable=0,
            limit_price="10.00",
            previous_close=context.previous_close,
            regime=context.regime,
            best_bid=context.best_bid,
            best_ask=context.best_ask,
            recent_trade=context.recent_trade,
            official_close=context.official_close,
            close_status_at_15_00=context.close_status_at_15_00,
        )
    assert store.snapshot() == before


def test_phase_fee_helper_reuses_original_cumulative_feeprofile_without_loosening_v8(
    monkeypatch,
):
    from test_paper_partial_fee_v6 import _partial_event, _policy as fee_policy, _terms as fee_terms

    policy = fee_policy()
    terms = fee_terms(policy, side="SELL", quantity=100, limit="0.01")
    minute_evidence = _partial_event(policy, terms, volume=100)
    old_total, old_lines = policy.fee_breakdown_for_gross(
        terms, Decimal("1000.00"), 100, minute_evidence,
    )
    phase_evidence = {
        "kind": "PHASE_EVENT",
        "available_at": minute_evidence["available_at"],
    }
    phase_total, phase_lines = policy.fee_breakdown_for_phase_gross(
        terms, Decimal("1000.00"), 100, phase_evidence,
    )
    assert old_total == phase_total == Decimal("5.51")
    assert dict(old_lines) == dict(phase_lines) == {
        "commission": "5.00",
        "transfer_fee": "0.01",
        "stamp_duty": "0.50",
    }
    with pytest.raises(LedgerError, match="EVENT_BINDING_INVALID"):
        policy.fee_breakdown_for_gross(
            terms, Decimal("1000.00"), 100, phase_evidence,
        )


def test_unknown_phase_commit_same_key_stays_receipt_first_and_recovers_without_source(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, phase_id="OPEN_AUCTION",
    )
    _terms_value, order_id = _accept(
        store, policy, block, "OPEN_AUCTION", key="phase-v2-unknown-accept",
    )
    market, _registry, source_calls = _market(store, clock)
    base = _resolve_empty(market, store, order_id, clock, "OPEN_AUCTION")
    authority = {}
    # 10% participation over 1,000 source shares yields the asserted 100 fill.
    resolution, rights = _controlled_resolution(monkeypatch, authority, base, quantity=1000)
    before = store.snapshot()

    def interrupt_after_commit(stage):
        if stage == "after_commit":
            raise OSError("CONTROLLED durability observation interruption")

    store.fault = interrupt_after_commit
    with pytest.raises(OSError, match="durability observation interruption"):
        store.confirm_phase_order_v2(
            "phase-v2-unknown-confirm", before["version"], order_id, resolution,
        )
    store.fault = lambda _stage: None
    pending = store.snapshot()
    assert pending["version"] == before["version"] + 1
    assert pending["timing_pending"] == ["phase-v2-unknown-confirm"]
    assert pending["orders"][order_id]["fill_progress"]["filled_quantity"] == 0
    assert pending["pending_changes"]["orders"][order_id]["fill_progress"]["filled_quantity"] == 100
    assert store.command_receipt("phase-v2-unknown-confirm")["status"] == "PENDING"
    calls, clock_calls = rights["calls"], clock.calls
    with pytest.raises(LedgerError, match="CONFIRM_RESULT_UNKNOWN"):
        store.confirm_phase_order_v2(
            "phase-v2-unknown-confirm", before["version"], order_id, None,
        )
    assert rights["calls"] == calls
    assert clock.calls == clock_calls
    assert source_calls == []

    repaired = store.recover_pending_durability()
    assert repaired["timing_status"] == "VERIFIED"
    rights["active"] = False
    receipt = store.confirm_phase_order_v2(
        "phase-v2-unknown-confirm", before["version"], order_id, None,
    )
    assert receipt["timing_status"] == "VERIFIED"
    assert rights["calls"] == calls
    assert source_calls == []
    assert store.command_receipt("phase-v2-unknown-confirm")["status"] == "COMMITTED"


def test_cumulative_paf_and_exact_1530_remain_not_ready_without_source_reads(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path,
        profile_lease=lease,
        phase_id="FIXED_PRICE_MATCH",
        fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    _terms_value, order_id = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key="phase-v2-cumulative-accept",
    )
    market, registry, source_calls = _market(store, clock)
    cumulative = _resolve_empty(market, store, order_id, clock, "FIXED_PRICE_MATCH")
    assert cumulative.evidence_result.status == "NOT_READY"
    assert cumulative.evidence_result.code == "PHASE_PROVIDER_NOT_READY"
    _assert_empty_production_phase_catalog(registry, source_calls)
    assert store.snapshot()["orders"][order_id]["state"] == "ACCEPTED"

    clock.set("15:30:00")
    before = store.snapshot()
    with pytest.raises(PaperMarketDataError, match="FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"):
        market.resolve_phase_order_v2(before, order_id)
    assert source_calls == []
    assert store.snapshot() == before


def test_v2_cancel_replace_and_clock_only_expiry_preserve_order_reservation(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path, profile_lease=lease, phase_id="OPEN_AUCTION",
    )
    terms, order_id = _accept(store, policy, block, "OPEN_AUCTION", key="phase-v2-terminal-accept")
    initial = store.snapshot()
    before = store.control("phase-v2-pause", initial["version"], "pause")
    before = store.control("phase-v2-stop", before["version"], "stop")
    retained = store.snapshot()
    assert retained["orders"][order_id]["state"] == "ACCEPTED"
    assert Decimal(retained["orders"][order_id]["reserved_cash"]) > 0
    with pytest.raises(LedgerError, match="PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED"):
        store.cancel("phase-v2-cancel", before["version"], order_id)
    assert store.snapshot() == retained
    with pytest.raises(LedgerError, match="PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED"):
        store.replace("phase-v2-replace", before["version"], order_id, terms)
    assert store.snapshot() == retained

    clock.set("09:27:00")
    with pytest.raises(LedgerError, match="PHASE_TERMINAL_AUTHORITY_NOT_QUALIFIED"):
        store.expire_unfilled("phase-v2-expire", before["version"], order_id)
    assert store.snapshot() == retained
    for key in ("phase-v2-cancel", "phase-v2-replace", "phase-v2-expire"):
        assert store.command_receipt(key)["status"] == "ABSENT"
