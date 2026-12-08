from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_evidence import (
    AUTO_PHASE_ROUTE_POLICY_ID,
    MANUAL_PHASE_ROUTE_POLICY_ID,
    PHASE_ORDER_SELECTION_CONTEXT_SCHEMA,
    PHASE_ORDER_SELECTION_CONTRACT_ID,
    PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
    PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
    PhaseEvidenceError,
    PhaseEvidenceProviderContract,
    PhaseEvidenceProviderRegistry,
    PhaseOrderSelectionContext,
    PhaseOrderSelectionPreparationRequest,
    PhaseOrderSelectionRequest,
    PhaseOrderSelectionResolution,
    plan_auto_phase_order_route,
    plan_manual_phase_order_route,
)
from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    PriceEvidence,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
)
from aq_next.persistence.ledger import ClockReading


DAY = "2026-10-05"
PREVIOUS = "2026-10-02"
HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
HASH_D = "d" * 64
HASH_E = "e" * 64
HASH_F = "f" * 64
HASH_G = "1" * 64


def _at(day: str, value: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{value}+08:00")


def _clock(value: str, *, upper: str | None = None) -> ClockReading:
    return ClockReading(
        _at(DAY, value), _at(DAY, upper or value), "CONTROLLED_TRUSTED_CLOCK",
    )


def _security(instrument_id: str = "CN.SH.600000") -> SecurityMarketEvidence:
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    return SecurityMarketEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        status="NORMAL",
        status_source_id="controlled.security",
        status_source_as_of=_at(PREVIOUS, "15:00:00"),
        status_available_at=_at(PREVIOUS, "15:00:01"),
        status_effective_from=_at(DAY, "00:00:00"),
        status_effective_until=_at(next_day, "00:00:00"),
        listing_date="2020-01-02",
        listing_source_id="controlled.listing",
        listing_source_as_of=_at(PREVIOUS, "15:00:00"),
        listing_available_at=_at(PREVIOUS, "15:00:01"),
        listing_effective_at=_at("2020-01-02", "00:00:00"),
        listing_trading_days=1000,
        listing_calendar_id="controlled.calendar",
        listing_calendar_source_id="controlled.calendar.source",
        listing_calendar_source_as_of=_at(PREVIOUS, "15:00:00"),
        listing_calendar_available_at=_at(PREVIOUS, "15:00:01"),
        listing_calendar_effective_from=_at(DAY, "00:00:00"),
        listing_calendar_effective_until=_at(next_day, "00:00:00"),
    )


def _market_context(clock: ClockReading, instrument_id: str = "CN.SH.600000") -> MarketContext:
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    return MarketContext(
        instrument_id=instrument_id,
        target_date=DAY,
        clock=clock,
        knowledge_cutoff=clock.lower,
        calendar=CalendarEvidence(
            target_date=DAY,
            is_trading_day=True,
            calendar_id="controlled.calendar",
            source_id="controlled.calendar.source",
            source_as_of=_at(PREVIOUS, "15:00:00"),
            available_at=_at(PREVIOUS, "15:00:01"),
            effective_from=_at(DAY, "00:00:00"),
            effective_until=_at(next_day, "00:00:00"),
        ),
        security=_security(instrument_id),
        min_listing_trading_days=20,
        quote_max_age_s=300,
    )


def _previous_close(instrument_id: str = "CN.SH.600000") -> PriceEvidence:
    return PriceEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        kind="PREVIOUS_CLOSE",
        price=Decimal("10.00"),
        raw_value="10.00",
        price_basis="RAW",
        source_id="controlled.close",
        source_as_of=_at(PREVIOUS, "15:00:00"),
        source_quote_time=_at(PREVIOUS, "15:00:00"),
        available_at=_at(PREVIOUS, "15:00:01"),
        reference_date=PREVIOUS,
    )


def _regime(instrument_id: str = "CN.SH.600000") -> PriceRegimeEvidence:
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    return PriceRegimeEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        regime="NORMAL_LIMIT",
        reason=None,
        source_id="controlled.regime",
        source_as_of=_at(PREVIOUS, "15:00:00"),
        available_at=_at(PREVIOUS, "15:00:01"),
        effective_from=_at(DAY, "00:00:00"),
        effective_until=_at(next_day, "00:00:00"),
    )


def _official_close(instrument_id: str = "CN.SH.600000") -> PriceEvidence:
    return PriceEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        kind="OFFICIAL_CLOSE",
        price=Decimal("10.00"),
        raw_value="10.00",
        price_basis="RAW",
        source_id="controlled.official-close",
        source_as_of=_at(DAY, "15:00:00"),
        source_quote_time=_at(DAY, "15:00:00"),
        available_at=_at(DAY, "15:00:01"),
        reference_date=DAY,
    )


def _prep(
    *, phase_id: str = "OPEN_AUCTION", action: str = "MANUAL",
    hhmmss: str = "09:16:00", instrument_id: str = "CN.SH.600000",
) -> PhaseOrderSelectionPreparationRequest:
    order_kind = "CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
    return PhaseOrderSelectionPreparationRequest(
        schema_id=PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind=action,
        account_id="account.paper.1",
        order_id="order.controlled.1",
        expected_ledger_version=7,
        instrument_id=instrument_id,
        target_date=DAY,
        candidate_phase_id=phase_id,
        order_kind=order_kind,
        policy_digest=HASH_A,
        phase_manifest_digest=HASH_B,
        resources_scope_digest=HASH_C,
    )


def _context(
    prep: PhaseOrderSelectionPreparationRequest,
    *,
    hhmmss: str = "09:16:00",
    upper: str | None = None,
    official_close: PriceEvidence | None = None,
    close_status: SecurityMarketEvidence | None = None,
) -> PhaseOrderSelectionContext:
    instrument_id = prep.instrument_id
    return PhaseOrderSelectionContext(
        schema_id=PHASE_ORDER_SELECTION_CONTEXT_SCHEMA,
        request_digest=prep.request_digest,
        market_context=_market_context(_clock(hhmmss, upper=upper), instrument_id),
        previous_close=_previous_close(instrument_id),
        regime=_regime(instrument_id),
        best_bid=None,
        best_ask=None,
        recent_trade=None,
        official_close=official_close,
        close_status_at_15_00=close_status,
        source_context_digest=HASH_D,
        source_use_rights_digest=HASH_E,
        provider_contract_id="controlled.phase.provider.contract",
        owner_generation=3,
    )


def _full_request(
    prep: PhaseOrderSelectionPreparationRequest,
    *, quantity: int = 100, limit_price: str = "10.50",
) -> PhaseOrderSelectionRequest:
    return PhaseOrderSelectionRequest(
        schema_id=PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
        selection_contract_id=PHASE_ORDER_SELECTION_CONTRACT_ID,
        action_kind=prep.action_kind,
        account_id=prep.account_id,
        order_id=prep.order_id,
        expected_ledger_version=prep.expected_ledger_version,
        instrument_id=prep.instrument_id,
        target_date=prep.target_date,
        order_kind=prep.order_kind,
        side="BUY",
        position_effect="INCREASE",
        quantity=quantity,
        remaining_sellable=0,
        limit_price=limit_price,
        candidate_phase_id=prep.candidate_phase_id,
        policy_digest=prep.policy_digest,
        phase_manifest_digest=prep.phase_manifest_digest,
        acceptance_binding_digest=HASH_F,
    )


class _Counter:
    def __init__(self) -> None:
        self.reader = 0
        self.preflight = 0
        self.revalidate = 0
        self.revoke = 0


def _state(
    prep: PhaseOrderSelectionPreparationRequest,
    *,
    owner_identity: object,
    clock: ClockReading,
    source_context_digest: str | None = None,
    source_generation: int = 2,
    rights_generation: int = 4,
    revocation_generation: int = 5,
) -> phase._PhaseSelectionOwnerState:
    return phase._controlled_phase_selection_owner_state_for_tests(
        preparation_request_digest=prep.request_digest,
        owner_identity=owner_identity,
        resources_owner_identity=owner_identity,
        clock_owner_identity=owner_identity,
        configuration_digest=HASH_G,
        resources_scope_digest=prep.resources_scope_digest,
        policy_digest=prep.policy_digest,
        phase_manifest_digest=prep.phase_manifest_digest,
        source_use_rights_digest=HASH_E,
        source_context_digest=source_context_digest,
        clock=clock,
        trusted_clock_digest=phase._phase_selection_clock_digest(clock),
        clock_binding_digest=HASH_F,
        calibration_generation=2,
        source_generation=source_generation,
        provider_generation=2,
        owner_generation=3,
        rights_generation=rights_generation,
        revocation_generation=revocation_generation,
        valid_from=f"{DAY}T00:00:00+08:00",
        valid_until=f"{(date.fromisoformat(DAY) + timedelta(days=1)).isoformat()}T00:00:00+08:00",
    )


def _contract(
    reader,
    *,
    instrument_id: str = "CN.SH.600000",
) -> PhaseEvidenceProviderContract:
    exchange = "SSE" if instrument_id.startswith("CN.SH.") else "SZSE"
    adapter = object()
    return PhaseEvidenceProviderContract(
        provider_id="controlled.phase.provider",
        provider_contract_id="controlled.phase.provider.contract",
        adapter_type=object,
        adapter=adapter,
        exchanges=(exchange,),
        phase_ids=("CLOSE_AUCTION", "CONTINUOUS", "FIXED_PRICE_MATCH", "OPEN_AUCTION"),
        issuer_resolver_contract_id="controlled.phase.issuer",
        evidence_schema_id=phase.PHASE_EVIDENCE_SCHEMA,
        source_evidence_contract_id=phase.PHASE_CONTRACT_ID,
        rights_contract_id="controlled.phase.rights",
        revision_contract_id="controlled.phase.revisions",
        volume_semantics=(
            "AUCTION_TOTAL_SHARE",
            "FIXED_NONOVERLAP_INCREMENT_SHARE",
            "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
            "NONOVERLAP_60S_SHARE",
        ),
        read_evidence=lambda request: {},
        read_artifact=lambda ref, digest: None,
        acquisition_authority=object(),
        read_phase_selection_context=reader,
    )


def _registry(prep, ctx, counters: _Counter | None = None, *, revalidate_state=None):
    counters = counters or _Counter()
    owner_identity = object()

    def reader(request):
        counters.reader += 1
        return ctx

    contract = _contract(reader, instrument_id=prep.instrument_id)
    # Provider identity must be the same exact id embedded in the context.
    if ctx.provider_contract_id != contract.provider_contract_id:
        ctx = replace(ctx, provider_contract_id=contract.provider_contract_id)

    def preflight(request):
        counters.preflight += 1
        return _state(request, owner_identity=owner_identity, clock=ctx.market_context.clock)

    def revalidate(preparation, request, source_context, issued_state):
        counters.revalidate += 1
        if revalidate_state is not None:
            return revalidate_state(preparation, request, source_context, issued_state, owner_identity)
        return issued_state

    def revoke(capability):
        counters.revoke += 1

    registry = phase._controlled_phase_selection_registry_for_tests(
        contract,
        owner_identity=owner_identity,
        preflight=preflight,
        revalidate=revalidate,
        revoke=revoke,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    return registry, counters, ctx


def test_public_empty_registry_rejects_before_descriptive_reader_or_clock():
    calls = []
    contract = _contract(lambda request: calls.append(request))
    registry = PhaseEvidenceProviderRegistry((contract,))
    preparation = _prep()

    with pytest.raises(PhaseEvidenceError) as exc:
        registry.prepare_phase_order_selection_context(preparation)

    assert exc.value.code == "PHASE_SUBMISSION_SOURCE_NOT_READY"
    assert calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_controlled_owner_issues_context_and_exact_request_once():
    preparation = _prep()
    context = _context(preparation)
    registry, calls, _ = _registry(preparation, context)

    prepared = registry.prepare_phase_order_selection_context(preparation)
    assert registry.prepare_phase_order_selection_context(preparation) is prepared
    assert calls.preflight == 1
    assert calls.reader == 1

    request = _full_request(preparation)
    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)
    assert type(resolution) is PhaseOrderSelectionResolution
    assert resolution.status == "QUALIFIED"
    assert resolution.context.request_digest == request.request_digest
    assert registry.request_for_resolution(resolution) is request
    assert calls.reader == 1
    assert calls.revalidate == 1

    assert registry.revalidate_phase_order_selection(
        resolution.capability, request, resolution.context.context_digest,
    ) is resolution.capability
    assert calls.reader == 1
    assert calls.revalidate == 2


def test_exact_handle_is_consumed_on_first_full_issue_attempt():
    preparation = _prep()
    registry, calls, _ = _registry(preparation, _context(preparation))
    prepared = registry.prepare_phase_order_selection_context(preparation)
    request = _full_request(preparation, limit_price="11.01")

    with pytest.raises(PhaseEvidenceError):
        registry.issue_phase_order_selection(request, prepared_context=prepared)

    assert calls.reader == 1
    with pytest.raises(PhaseEvidenceError) as exc:
        registry.issue_phase_order_selection(_full_request(preparation), prepared_context=prepared)
    assert exc.value.code == "PHASE_SELECTION_PREPARED_CONTEXT_NOT_ISSUED"
    with pytest.raises(PhaseEvidenceError) as exc:
        registry.prepare_phase_order_selection_context(preparation)
    assert exc.value.code == "PHASE_SELECTION_PREPARED_CONTEXT_ALREADY_USED"
    assert calls.reader == 1


def test_foreign_registry_and_copied_resolution_cannot_replay_capability():
    preparation = _prep()
    registry, _, _ = _registry(preparation, _context(preparation))
    prepared = registry.prepare_phase_order_selection_context(preparation)
    request = _full_request(preparation)
    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)
    foreign = phase._controlled_phase_selection_registry_for_tests(
        registry.contracts[0], owner_identity=object(),
        preflight=lambda request: _state(request, owner_identity=object(), clock=_clock("09:16:00")),
        revalidate=lambda *args: args[-1], revoke=lambda cap: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )

    with pytest.raises(PhaseEvidenceError):
        foreign.request_for_resolution(resolution)
    with pytest.raises(PhaseEvidenceError):
        registry.request_for_resolution(replace(resolution))


def test_revoked_capability_is_denied_and_owner_callback_only_revokes():
    preparation = _prep()
    registry, calls, _ = _registry(preparation, _context(preparation))
    prepared = registry.prepare_phase_order_selection_context(preparation)
    request = _full_request(preparation)
    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)

    registry.revoke_phase_order_selection(resolution.capability)
    assert calls.revoke == 1
    with pytest.raises(PhaseEvidenceError):
        registry.revalidate_phase_order_selection(
            resolution.capability, request, resolution.context.context_digest,
        )
    with pytest.raises(PhaseEvidenceError):
        registry.request_for_resolution(resolution)


@pytest.mark.parametrize(
    ("phase_id", "action", "hhmmss"),
    [
        ("OPEN_AUCTION", "AUTOMATIC", "09:16:00"),
        ("CLOSE_AUCTION", "AUTOMATIC", "14:58:00"),
        ("FIXED_PRICE_MATCH", "AUTOMATIC", "15:06:00"),
        ("FIXED_PRICE_MATCH", "MANUAL", "15:00:00"),
    ],
)
def test_frozen_route_windows_are_planning_only_and_manual_paf_keeps_submit_window(phase_id, action, hhmmss):
    clock = _clock(hhmmss)
    if action == "AUTOMATIC":
        decision = plan_auto_phase_order_route(clock, target_date=DAY)
        assert decision.qualification == "PLANNING_ONLY"
        assert decision.status == "ROUTE"
        assert decision.route_id == phase_id
    else:
        decision = plan_manual_phase_order_route(
            clock, target_date=DAY, instrument_id="CN.SH.600000",
            order_kind="CLOSING_PRICE", candidate_phase_id=phase_id,
        )
        assert decision.status == "ROUTE"
        assert decision.route_id == phase_id


def test_auto_route_mismatch_rejects_before_owner_reader():
    preparation = _prep(phase_id="OPEN_AUCTION", action="AUTOMATIC", hhmmss="14:58:00")
    context = _context(preparation, hhmmss="14:58:00")
    registry, calls, _ = _registry(preparation, context)

    with pytest.raises(PhaseEvidenceError) as exc:
        registry.prepare_phase_order_selection_context(preparation)

    assert exc.value.code == "PHASE_SELECTION_ROUTE_CANDIDATE_MISMATCH"
    assert calls.preflight == 1
    assert calls.reader == 0


def test_15_30_exact_or_crossing_is_unknown_and_rejected():
    for lower, upper in (("15:30:00", None), ("15:29:59", "15:30:00")):
        clock = _clock(lower, upper=upper)
        decision = plan_auto_phase_order_route(clock, target_date=DAY)
        assert decision.status == "UNKNOWN"
        assert decision.code == "FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"


def test_auto_paf_requires_exact_official_close_and_15_00_status():
    preparation = _prep(phase_id="FIXED_PRICE_MATCH", action="AUTOMATIC", hhmmss="15:06:00")
    context = _context(preparation, hhmmss="15:06:00")
    registry, calls, _ = _registry(preparation, context)
    prepared = registry.prepare_phase_order_selection_context(preparation)

    with pytest.raises(PhaseEvidenceError) as exc:
        registry.issue_phase_order_selection(
            _full_request(preparation), prepared_context=prepared,
        )

    assert exc.value.code == "FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN"
    assert calls.reader == 1
    assert calls.revalidate == 0


def test_auto_paf_qualifies_only_with_same_source_close_and_status_context():
    preparation = _prep(phase_id="FIXED_PRICE_MATCH", action="AUTOMATIC", hhmmss="15:06:00")
    security = _security()
    context = _context(
        preparation,
        hhmmss="15:06:00",
        official_close=_official_close(),
        close_status=security,
    )
    # The exact same status object must be in the market context.
    context = replace(context, market_context=replace(context.market_context, security=security))
    registry, calls, _ = _registry(preparation, context)
    prepared = registry.prepare_phase_order_selection_context(preparation)
    resolution = registry.issue_phase_order_selection(
        _full_request(preparation, limit_price="10.00"), prepared_context=prepared,
    )

    assert resolution.status == "QUALIFIED"
    assert calls.reader == 1


def test_paf_pre_match_manual_submission_does_not_require_future_close():
    preparation = _prep(phase_id="FIXED_PRICE_MATCH", action="MANUAL", hhmmss="14:59:00")
    context = _context(preparation, hhmmss="14:59:00")
    registry, calls, _ = _registry(preparation, context)
    prepared = registry.prepare_phase_order_selection_context(preparation)
    resolution = registry.issue_phase_order_selection(
        _full_request(preparation, limit_price="10.00"), prepared_context=prepared,
    )

    assert resolution.status == "QUALIFIED"
    assert resolution.context.official_close is None
    assert resolution.context.close_status_at_15_00 is None
    assert calls.reader == 1


def test_changed_owner_or_rights_generation_revokes_original_capability():
    preparation = _prep()
    context = _context(preparation)
    current = {"rights_generation": 4}
    owner_id = object()
    counters = _Counter()

    def reader(request):
        counters.reader += 1
        return context

    contract = _contract(reader)

    def preflight(request):
        counters.preflight += 1
        return _state(request, owner_identity=owner_id, clock=context.market_context.clock)

    def revalidate(prep_request, request, market_context, issued_state):
        counters.revalidate += 1
        return _state(
            prep_request,
            owner_identity=owner_id,
            clock=context.market_context.clock,
            source_context_digest=market_context.source_context_digest,
            rights_generation=current["rights_generation"],
        )

    registry = phase._controlled_phase_selection_registry_for_tests(
        contract,
        owner_identity=owner_id,
        preflight=preflight,
        revalidate=revalidate,
        revoke=lambda cap: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    prepared = registry.prepare_phase_order_selection_context(preparation)
    request = _full_request(preparation)
    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)
    current["rights_generation"] = 99

    with pytest.raises(PhaseEvidenceError) as exc:
        registry.revalidate_phase_order_selection(
            resolution.capability, request, resolution.context.context_digest,
        )

    assert exc.value.code == "PHASE_SELECTION_SOURCE_OWNER_GENERATION_CHANGED"
    with pytest.raises(PhaseEvidenceError):
        registry.request_for_resolution(resolution)
    assert counters.reader == 1


def test_stale_or_realigning_owner_refusal_is_before_reader():
    preparation = _prep()
    context = _context(preparation)
    counters = _Counter()
    owner_identity = object()
    contract = _contract(lambda request: counters.__setattr__("reader", counters.reader + 1) or context)

    def preflight(request):
        counters.preflight += 1
        raise PhaseEvidenceError("PHASE_SELECTION_TRUSTED_CLOCK_NOT_READY", "clock")

    registry = phase._controlled_phase_selection_registry_for_tests(
        contract,
        owner_identity=owner_identity,
        preflight=preflight,
        revalidate=lambda *args: args[-1],
        revoke=lambda cap: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )

    with pytest.raises(PhaseEvidenceError) as exc:
        registry.prepare_phase_order_selection_context(preparation)
    assert exc.value.code == "PHASE_SELECTION_TRUSTED_CLOCK_NOT_READY"
    assert counters.reader == 0


def test_public_resolution_or_public_context_cannot_replace_issued_handle():
    preparation = _prep()
    registry, _, _ = _registry(preparation, _context(preparation))
    request = _full_request(preparation)
    fake = PhaseOrderSelectionResolution(
        "NOT_READY", request.request_digest, None, None, "PHASE_SUBMISSION_SOURCE_NOT_READY",
    )
    with pytest.raises(PhaseEvidenceError):
        registry.request_for_resolution(fake)
    with pytest.raises(PhaseEvidenceError):
        registry.issue_phase_order_selection(request, prepared_context=_context(preparation))


def test_local_market_rule_rejection_happens_after_handle_consumption():
    preparation = _prep()
    registry, calls, _ = _registry(preparation, _context(preparation))
    prepared = registry.prepare_phase_order_selection_context(preparation)
    request = _full_request(preparation, limit_price="100.00")

    with pytest.raises(PhaseEvidenceError):
        registry.issue_phase_order_selection(request, prepared_context=prepared)

    assert calls.reader == 1
    with pytest.raises(PhaseEvidenceError) as exc:
        registry.issue_phase_order_selection(_full_request(preparation), prepared_context=prepared)
    assert exc.value.code == "PHASE_SELECTION_PREPARED_CONTEXT_NOT_ISSUED"


def test_request_route_policy_ids_remain_explicit_and_unqualified():
    assert AUTO_PHASE_ROUTE_POLICY_ID == "AQN-PAPER-AUTO-PHASE-ROUTE/1"
    assert MANUAL_PHASE_ROUTE_POLICY_ID == "AQN-PAPER-MANUAL-PHASE-ROUTE/1"
    decision = plan_manual_phase_order_route(
        _clock("11:45:00"), target_date=DAY, instrument_id="CN.SH.600000",
        order_kind="CLOSING_PRICE", candidate_phase_id="FIXED_PRICE_MATCH",
    )
    assert decision.status == "NOT_READY"
    assert decision.qualification == "PLANNING_ONLY"
