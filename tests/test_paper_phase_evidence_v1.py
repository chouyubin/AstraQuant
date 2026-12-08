from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta
from decimal import Decimal
import hashlib

import pytest

from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt
import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_evidence import (
    PHASE_BASELINE_SCHEMA,
    PHASE_EVIDENCE_SCHEMA,
    PHASE_MANIFEST_SCHEMA,
    PHASE_REQUEST_SCHEMA,
    CanonicalPhaseCounterBaseline,
    PhaseEvidenceError,
    PhaseEvidenceProviderContract,
    PhaseEvidenceProviderRegistry,
    PhaseEvidenceRequest,
    canonical_phase_physical_identity,
    validate_phase_counter_baseline,
    validate_phase_evidence,
    validate_phase_manifest_block,
    validate_phase_physical_overlap,
)
from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    PriceEvidence,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
)
from aq_next.execution.paper_phase_orders import (
    build_phase_request,
    phase_order_spec_from_manifest,
    phase_order_window,
)
from aq_next.persistence.ledger import ClockReading


TARGET = "2026-09-14"
ACQUIRED = "2026-10-04T09:00:02+08:00"
PRE_LOWER = "2026-10-04T08:59:59+08:00"
PRE_UPPER = "2026-10-04T09:00:00+08:00"
POST_LOWER = "2026-10-04T09:00:01+08:00"
POST_UPPER = ACQUIRED
HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
HASH_D = "d" * 64


def _at(day: str, hhmmss: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{hhmmss}+08:00")


def _iso(day: str, hhmmss: str) -> str:
    if "T" in hhmmss:
        return hhmmss
    return _at(day, hhmmss).isoformat()


def make_request(
    phase_id: str = "CLOSE_AUCTION",
    *,
    order_id: str = "order.1",
    instrument_id: str = "CN.SH.600000",
    exchange: str | None = None,
    requested_time: str | None = None,
    scope: str | None = None,
    accepted_time: str | None = None,
) -> PhaseEvidenceRequest:
    table = {
        "OPEN_AUCTION": ("LIMIT", "DISCRETE_09:25", "AUCTION_TOTAL_SHARE", "09:25:00", "09:15:00", "09:15:00", "09:25:00", "09:25:00"),
        "CLOSE_AUCTION": ("LIMIT", "DISCRETE_15:00", "AUCTION_TOTAL_SHARE", "15:00:00", "14:57:00", "14:57:00", "15:00:00", "15:00:00"),
        "CONTINUOUS": ("LIMIT", "VERIFIED_60S_INTERVAL", "NONOVERLAP_60S_SHARE", "09:32:00", "09:30:00", "09:30:00", "09:32:00", "09:31:00"),
        "FIXED_PRICE_ACCEPTANCE": ("CLOSING_PRICE", "SUBMISSION_ONLY", "NONE", "14:57:00", "13:00:00", "13:00:00", "14:57:00", "14:57:00"),
        "FIXED_PRICE_MATCH": ("CLOSING_PRICE", "FIXED_PRICE_SESSION", "FIXED_NONOVERLAP_INCREMENT_SHARE", "15:30:00", "09:30:00", "15:05:00", "15:30:00", "15:06:00"),
    }
    order_kind, event_model, default_scope, phase_end, default_accepted, query_start, query_end, default_requested = table[phase_id]
    accepted = accepted_time or default_accepted
    requested = requested_time or default_requested
    query_end = requested
    cutoff = requested
    close_status = _iso(TARGET, "15:00:00") if phase_id.startswith("FIXED_PRICE") else None
    if exchange is None:
        exchange = next((
            value for value, prefix in (
                ("SSE", "CN.SH."), ("SZSE", "CN.SZ."), ("BSE", "CN.BJ."),
            ) if instrument_id.startswith(prefix)
        ), "SSE")
    return PhaseEvidenceRequest(
        schema_id=PHASE_REQUEST_SCHEMA,
        order_id=order_id,
        execution_policy_digest=HASH_A,
        phase_id=phase_id,
        exchange=exchange,
        instrument_id=instrument_id,
        target_date=TARGET,
        order_kind=order_kind,
        accepted_at=_iso(TARGET, accepted),
        phase_opportunity_end_at=_iso(TARGET, phase_end),
        knowledge_cutoff=_iso(TARGET, cutoff),
        query_window_start=_iso(TARGET, query_start),
        query_window_end=_iso(TARGET, query_end),
        event_model=event_model,
        required_volume_scope=scope or default_scope,
        close_status_time=close_status,
        requested_at=ClockReading(_at(TARGET, requested), _at(TARGET, requested), "SYSTEM_CLOCK_UNVERIFIED"),
    )


class FakeAdapter:
    def __init__(self) -> None:
        self.calls: list[str] = []
        self.rights = True
        self.contract: dict[str, object] = {}
        self.result: dict[str, object] | None = None

    def phase_source_contract(self):
        self.calls.append("contract")
        return dict(self.contract)

    def assert_phase_source_rights(self, request, reading):
        self.calls.append("rights")
        if not self.rights:
            raise RuntimeError("rights unavailable")

    def query_phase_evidence(self, request):
        self.calls.append("query")
        return self.result


def make_provider(
    adapter: FakeAdapter | None = None,
    *,
    provider_id: str = "phase.provider",
    phase_id: str = "CLOSE_AUCTION",
    exchange: str = "SSE",
    phase_ids: tuple[str, ...] = (
        "CLOSE_AUCTION", "CONTINUOUS", "FIXED_PRICE_MATCH", "OPEN_AUCTION",
    ),
) -> PhaseEvidenceProviderContract:
    adapter = adapter or FakeAdapter()
    minute_contract = phase_id == "CONTINUOUS"
    return PhaseEvidenceProviderContract(
        provider_id=provider_id,
        provider_contract_id=f"{provider_id}.contract",
        adapter_type=FakeAdapter,
        adapter=adapter,
        exchanges=(exchange,),
        phase_ids=phase_ids,
        issuer_resolver_contract_id=f"{provider_id}.issuer-resolver",
        evidence_schema_id="AQN-PAPER-MINUTE-BAR-SHARE/1" if minute_contract else PHASE_EVIDENCE_SCHEMA,
        source_evidence_contract_id="AQN-PAPER-MINUTE-BAR-SHARE/1" if minute_contract else phase.PHASE_CONTRACT_ID,
        rights_contract_id=f"{provider_id}.rights",
        revision_contract_id=f"{provider_id}.revisions",
        volume_semantics=("AUCTION_TOTAL_SHARE", "FIXED_NONOVERLAP_INCREMENT_SHARE", "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE", "NONOVERLAP_60S_SHARE"),
        read_evidence=lambda request: {
            "schema_id": phase.PHYSICAL_OBSERVATIONS_SCHEMA,
            "instrument_id": request.instrument_id,
            "target_date": request.target_date,
            "phase_id": request.phase_id,
            "complete": True,
            "reader_revision_digest": HASH_A,
            "observation_refs": ["row.1"],
        },
        read_artifact=lambda ref, digest: b"controlled only",
        acquisition_authority=object(),
    )


def _receipt(reference: str, request: PhaseEvidenceRequest, lower: str, upper: str, provider_contract_id: str) -> DisclosureEvidenceReceipt:
    return DisclosureEvidenceReceipt.from_payload(
        reference,
        provider_contract_id,
        "ACQUISITION",
        {
            "query_digest": request.request_digest,
            "lower": lower,
            "upper": upper,
            "origin": "CONTROLLED_FAKE_CLOCK",
        },
    )


def _refs(prefix: str = "row") -> dict[str, object]:
    return {
        "raw_artifact_ref": f"{prefix}.raw",
        "issuer_mapping_ref": f"{prefix}.issuer",
        "revision_ledger_ref": f"{prefix}.revision",
        "publisher_availability_ref": f"{prefix}.published",
        "rights_ref": f"{prefix}.rights",
        "query_page_refs": [f"{prefix}.page.1"],
        "acquisition_pre_ref": f"{prefix}.pre",
        "acquisition_post_ref": f"{prefix}.post",
    }


def make_evidence(
    request: PhaseEvidenceRequest | None = None,
    *,
    provider: PhaseEvidenceProviderContract | None = None,
    outcome: str = "PRESENT",
    record_id: str = "row.1",
    provider_id: str = "phase.provider",
    event_start: str | None = None,
    event_end: str | None = None,
    quantity: int = 50,
    source_revision_id: str = "revision.1",
    raw_hash: str = HASH_B,
    session_id: str = "session.1",
    scope: str | None = None,
    previous_value: int = 1000,
    previous_acquired: str = "2026-10-04T09:00:00+08:00",
) -> tuple[dict[str, object], PhaseEvidenceRequest, PhaseEvidenceProviderContract, DisclosureEvidenceReceipt, DisclosureEvidenceReceipt]:
    request = request or make_request()
    if provider is None:
        phase_ids = (
            ("CLOSE_AUCTION", "CONTINUOUS", "OPEN_AUCTION")
            if request.exchange == "BSE"
            else ("CLOSE_AUCTION", "CONTINUOUS", "FIXED_PRICE_MATCH", "OPEN_AUCTION")
        )
        provider = make_provider(
            provider_id=provider_id,
            phase_id=request.phase_id,
            exchange=request.exchange,
            phase_ids=phase_ids,
        )
    request_digest = request.request_digest
    refs = _refs(record_id)
    current_time = "15:00:00" if request.phase_id in {"CLOSE_AUCTION", "FIXED_PRICE_MATCH"} else "09:31:00"
    if request.phase_id == "FIXED_PRICE_MATCH":
        event_start = event_start or _iso(TARGET, "15:05:00")
        event_end = event_end or _iso(TARGET, "15:06:00")
        event_at = event_end
        price_kind = "OFFICIAL_CLOSE"
        volume_scope = scope or request.required_volume_scope
        volume_start, volume_end = event_start, event_end
        price_quote = _iso(TARGET, "15:00:00")
        source_time = event_end
    elif request.phase_id == "CLOSE_AUCTION":
        event_at = _iso(TARGET, "15:00:00")
        event_start = event_end = None
        price_kind = "CLOSE_AUCTION_MATCH"
        volume_scope = request.required_volume_scope
        volume_start = volume_end = None
        price_quote = event_at
        source_time = event_at
    elif request.phase_id == "OPEN_AUCTION":
        event_at = _iso(TARGET, "09:25:00")
        event_start = event_end = None
        price_kind = "OPEN_AUCTION_MATCH"
        volume_scope = request.required_volume_scope
        volume_start = volume_end = None
        price_quote = event_at
        source_time = event_at
    elif request.phase_id == "CONTINUOUS":
        event_start = event_start or _iso(TARGET, "09:30:00")
        event_end = event_end or _iso(TARGET, "09:31:00")
        event_at = event_end
        price_kind = "RAW_BAR_CLOSE"
        volume_scope = request.required_volume_scope
        volume_start, volume_end = event_start, event_end
        price_quote = event_end
        source_time = event_end
    else:
        raise AssertionError(f"test evidence builder does not cover {request.phase_id}")
    current_time = source_time
    price = {
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "kind": price_kind,
        "price": "10.00",
        "raw_value": "10.00",
        "price_basis": "RAW",
        "source_id": "source.price",
        "source_as_of": _iso(TARGET, "15:00:00") if request.phase_id == "FIXED_PRICE_MATCH" else price_quote,
        "source_quote_time": price_quote,
        "available_at": _iso(TARGET, "15:00:00") if request.phase_id == "FIXED_PRICE_MATCH" else price_quote,
        "reference_date": TARGET,
        "valid_until": None,
        "snapshot_semantics": "RAW_BAR_CLOSE" if request.phase_id == "CONTINUOUS" else None,
    }
    if request.phase_id == "FIXED_PRICE_MATCH":
        current_value = int(quantity) if volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE" else previous_value + quantity
        volume_raw = str(current_value)
        counter = None
        if volume_scope == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE":
            counter = {
                "session_id": session_id,
                "previous_observation_id": "previous.row",
                "previous_revision_id": "revision.previous",
                "previous_raw_value": previous_value,
                "previous_raw_payload_sha256": HASH_A,
                "previous_source_as_of": _iso(TARGET, "15:05:00"),
                "previous_publisher_available_at": _iso(TARGET, "15:05:00"),
                "previous_acquired_at": previous_acquired,
            }
    else:
        volume_raw = str(quantity)
        counter = None
    volume = {
        "quantity": quantity,
        "raw_value": volume_raw,
        "unit": "SHARE",
        "scope_kind": volume_scope,
        "scope_start": volume_start,
        "scope_end": volume_end,
        "source_record_id": record_id,
        "source_as_of": _iso(TARGET, current_time),
        "available_at": _iso(TARGET, current_time),
        "counter": counter,
    }
    status = None
    if request.phase_id == "FIXED_PRICE_MATCH":
        status = {
            "instrument_id": request.instrument_id,
            "target_date": request.target_date,
            "status": "NORMAL",
            "status_source_id": "source.security-state",
            "status_source_as_of": _iso(TARGET, "15:00:00"),
            "status_available_at": _iso(TARGET, "15:00:00"),
            "status_effective_from": _iso(TARGET, "09:30:00"),
            "status_effective_until": _iso(TARGET, "15:30:00"),
            "listing_date": None,
            "listing_source_id": None,
            "listing_source_as_of": None,
            "listing_available_at": None,
            "listing_effective_at": None,
            "listing_trading_days": None,
            "listing_calendar_id": None,
            "listing_calendar_source_id": None,
            "listing_calendar_source_as_of": None,
            "listing_calendar_available_at": None,
            "listing_calendar_effective_from": None,
            "listing_calendar_effective_until": None,
            "reported_status": "NORMAL",
        }
    event = {
        "event_at": event_at,
        "interval_start": event_start,
        "interval_end": event_end,
        "price_evidence": price,
        "volume_evidence": volume,
        "status_at_15_00": status,
    }
    evidence: dict[str, object] = {
        "schema_id": PHASE_EVIDENCE_SCHEMA,
        "outcome": outcome,
        "provider_id": provider.provider_id,
        "provider_contract_id": provider.provider_contract_id,
        "issuer_id": "issuer.market",
        "exchange": request.exchange,
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "phase_id": request.phase_id,
        "request_digest": request_digest,
        "source_record_id": record_id,
        "source_revision_id": source_revision_id,
        "source_revision_parent_sha256": None,
        "raw_payload_sha256": raw_hash,
        "source_as_of": _iso(TARGET, current_time),
        "publisher_available_at": _iso(TARGET, current_time),
        "acquired_at": ACQUIRED,
        "available_at": _iso(TARGET, current_time),
        "rights_evidence_id": refs["rights_ref"],
        "source_evidence_refs": refs,
        "event": event if outcome == "PRESENT" else None,
        "coverage": None,
    }
    if outcome == "NO_EVENT":
        evidence["coverage"] = {
            "coverage_start": request.query_window_start,
            "coverage_end": request.query_window_end,
            "complete": True,
            "page_count": 1,
            "cursor_chain_sha256": HASH_A,
            "revision_ledger_through": request.query_window_end,
            "publisher_available_at": request.knowledge_cutoff,
        }
    pre = _receipt(refs["acquisition_pre_ref"], request, PRE_LOWER, PRE_UPPER, provider.provider_contract_id)
    post = _receipt(refs["acquisition_post_ref"], request, POST_LOWER, POST_UPPER, provider.provider_contract_id)
    return evidence, request, provider, pre, post


def validate(evidence, request, provider, pre, post):
    return validate_phase_evidence(
        evidence,
        request=request,
        provider_contract=provider,
        pre_receipt=pre,
        post_receipt=post,
    )


def make_manifest():
    phase_specs = [
        ("OPEN_AUCTION", "LIMIT", "DISCRETE_09:25", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "OPEN_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
        ("CONTINUOUS", "LIMIT", "VERIFIED_60S_INTERVAL", "AQN-PAPER-MINUTE-BAR-SHARE/1", "AQN-PAPER-MINUTE-BAR-SHARE/1", "RAW_BAR_CLOSE", "NONOVERLAP_60S_SHARE", "PAPER_MINUTE_PARTICIPATION@1", ["minute.v7.contract"]),
        ("CLOSE_AUCTION", "LIMIT", "DISCRETE_15:00", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "CLOSE_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
        ("FIXED_PRICE_ACCEPTANCE", "CLOSING_PRICE", "SUBMISSION_ONLY", "AQN-PAPER-MARKET-CONTEXT/1", "AQN-PAPER-MARKET-CONTEXT/1", "NONE", "NONE", "NONE", []),
        ("FIXED_PRICE_MATCH", "CLOSING_PRICE", "FIXED_PRICE_SESSION", "AQN-PAPER-PHASE-EVIDENCE/1", "AQN-PAPER-PHASE-EVIDENCE/1", "OFFICIAL_CLOSE", "FIXED_NONOVERLAP_INCREMENT_SHARE", "PAPER_PHASE_POOL@1", ["phase.provider.contract"]),
    ]
    phases = []
    for phase_id, order_kind, event_model, schema_id, source_contract, price, volume, capacity, provider_ids in phase_specs:
        phases.append({
            "phase_id": phase_id,
            "order_kind": order_kind,
            "event_model": event_model,
            "evidence_schema_id": schema_id,
            "source_provider_contract_ids": provider_ids,
            "source_evidence_contract_id": source_contract,
            "price_kind": price,
            "volume_scope": volume,
            "capacity_policy_id": capacity,
        })
    return {
        "schema_id": PHASE_MANIFEST_SCHEMA,
        "exchange_rule_version": "CN-A-SHARE-2026-07-06",
        "market_context_source_provider_contract_ids": ["context.provider.contract"],
        "phases": phases,
        "capacity": {
            "policy_id": "PAPER_PHASE_POOL@1",
            "participation_rate": "0.10",
            "rounding": "FLOOR",
            "allocation_order_id": "SAME_LEDGER_ACCEPT_SEQUENCE_THEN_LIMIT_CROSSING",
            "physical_identity_policy_id": "PAPER-PHYSICAL-PHASE-INTERVAL@1",
            "exchange_queue_priority_claim": "NONE",
        },
        "commit_leeway_seconds": 120,
    }


def _bse_selection_fixture(*, missing: frozenset[str] = frozenset()):
    instrument_id = "CN.BJ.430047"
    next_date = (date.fromisoformat(TARGET) + timedelta(days=1)).isoformat()
    prior_date = "2026-09-11"
    clock = ClockReading(
        _at(TARGET, "09:16:00"), _at(TARGET, "09:16:00"), "CONTROLLED_TRUSTED_CLOCK",
    )
    preparation = phase.PhaseOrderSelectionPreparationRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind="MANUAL",
        account_id="account.paper.bse",
        order_id="order.bse.open.1",
        expected_ledger_version=7,
        instrument_id=instrument_id,
        target_date=TARGET,
        candidate_phase_id="OPEN_AUCTION",
        order_kind="LIMIT",
        policy_digest=HASH_A,
        phase_manifest_digest=HASH_B,
        resources_scope_digest=HASH_C,
    )
    market_context = MarketContext(
        instrument_id=instrument_id,
        target_date=TARGET,
        clock=clock,
        knowledge_cutoff=clock.lower,
        calendar=CalendarEvidence(
            target_date=TARGET,
            is_trading_day=True,
            calendar_id="controlled.bse.calendar",
            source_id="controlled.bse.calendar.source",
            source_as_of=_at(prior_date, "15:00:00"),
            available_at=_at(prior_date, "15:00:01"),
            effective_from=_at(TARGET, "00:00:00"),
            effective_until=_at(next_date, "00:00:00"),
        ),
        security=SecurityMarketEvidence(
            instrument_id=instrument_id,
            target_date=TARGET,
            status="NORMAL",
            status_source_id="controlled.bse.security",
            status_source_as_of=_at(prior_date, "15:00:00"),
            status_available_at=_at(prior_date, "15:00:01"),
            status_effective_from=_at(TARGET, "00:00:00"),
            status_effective_until=_at(next_date, "00:00:00"),
            listing_date="2020-01-02",
            listing_source_id="controlled.bse.listing",
            listing_source_as_of=_at(prior_date, "15:00:00"),
            listing_available_at=_at(prior_date, "15:00:01"),
            listing_effective_at=_at("2020-01-02", "00:00:00"),
            listing_trading_days=1000,
            listing_calendar_id="controlled.bse.calendar",
            listing_calendar_source_id="controlled.bse.calendar.source",
            listing_calendar_source_as_of=_at(prior_date, "15:00:00"),
            listing_calendar_available_at=_at(prior_date, "15:00:01"),
            listing_calendar_effective_from=_at(TARGET, "00:00:00"),
            listing_calendar_effective_until=_at(next_date, "00:00:00"),
        ),
        min_listing_trading_days=20,
        quote_max_age_s=300,
    )
    previous_close = PriceEvidence(
        instrument_id=instrument_id,
        target_date=TARGET,
        kind="PREVIOUS_CLOSE",
        price=Decimal("10.00"),
        raw_value="10.00",
        price_basis="RAW",
        source_id="controlled.bse.previous-close",
        source_as_of=_at(prior_date, "15:00:00"),
        source_quote_time=_at(prior_date, "15:00:00"),
        available_at=_at(prior_date, "15:00:01"),
        reference_date=prior_date,
    )
    regime = PriceRegimeEvidence(
        instrument_id=instrument_id,
        target_date=TARGET,
        regime="NORMAL_LIMIT",
        reason=None,
        source_id="controlled.bse.regime",
        source_as_of=_at(prior_date, "15:00:00"),
        available_at=_at(prior_date, "15:00:01"),
        effective_from=_at(TARGET, "00:00:00"),
        effective_until=_at(next_date, "00:00:00"),
    )
    context = phase.PhaseOrderSelectionContext(
        schema_id=phase.PHASE_ORDER_SELECTION_CONTEXT_SCHEMA,
        request_digest=preparation.request_digest,
        market_context=market_context,
        previous_close=None if "previous_close" in missing else previous_close,
        regime=None if "regime" in missing else regime,
        best_bid=None,
        best_ask=None,
        recent_trade=None,
        official_close=None,
        close_status_at_15_00=None,
        source_context_digest=HASH_D,
        source_use_rights_digest=HASH_A,
        provider_contract_id="controlled.bse.phase.contract",
        owner_generation=3,
    )
    owner_identity = object()
    provider_contract = PhaseEvidenceProviderContract(
        provider_id="controlled.bse.phase",
        provider_contract_id="controlled.bse.phase.contract",
        adapter_type=object,
        adapter=object(),
        exchanges=("BSE",),
        phase_ids=("OPEN_AUCTION",),
        issuer_resolver_contract_id="controlled.bse.issuer",
        evidence_schema_id=PHASE_EVIDENCE_SCHEMA,
        source_evidence_contract_id=phase.PHASE_CONTRACT_ID,
        rights_contract_id="controlled.bse.rights",
        revision_contract_id="controlled.bse.revisions",
        volume_semantics=("AUCTION_TOTAL_SHARE",),
        read_evidence=lambda request: {},
        read_artifact=lambda ref, digest: None,
        acquisition_authority=object(),
        read_phase_selection_context=lambda request: context,
    )

    def owner_state(request):
        return phase._controlled_phase_selection_owner_state_for_tests(
            preparation_request_digest=request.request_digest,
            owner_identity=owner_identity,
            resources_owner_identity=owner_identity,
            clock_owner_identity=owner_identity,
            configuration_digest=HASH_B,
            resources_scope_digest=request.resources_scope_digest,
            policy_digest=request.policy_digest,
            phase_manifest_digest=request.phase_manifest_digest,
            source_use_rights_digest=context.source_use_rights_digest,
            source_context_digest=None,
            clock=context.market_context.clock,
            trusted_clock_digest=phase._phase_selection_clock_digest(context.market_context.clock),
            clock_binding_digest=HASH_A,
            calibration_generation=2,
            source_generation=2,
            provider_generation=2,
            owner_generation=3,
            rights_generation=4,
            revocation_generation=5,
            valid_from=f"{TARGET}T00:00:00+08:00",
            valid_until=f"{next_date}T00:00:00+08:00",
        )

    registry = phase._controlled_phase_selection_registry_for_tests(
        provider_contract,
        owner_identity=owner_identity,
        preflight=owner_state,
        revalidate=lambda preparation_request, request, source_context, issued_state: issued_state,
        revoke=lambda capability: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    selection_request = phase.PhaseOrderSelectionRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
        selection_contract_id=phase.PHASE_ORDER_SELECTION_CONTRACT_ID,
        action_kind=preparation.action_kind,
        account_id=preparation.account_id,
        order_id=preparation.order_id,
        expected_ledger_version=preparation.expected_ledger_version,
        instrument_id=preparation.instrument_id,
        target_date=preparation.target_date,
        order_kind=preparation.order_kind,
        side="BUY",
        position_effect="INCREASE",
        quantity=100,
        remaining_sellable=0,
        limit_price="10.50",
        candidate_phase_id=preparation.candidate_phase_id,
        policy_digest=preparation.policy_digest,
        phase_manifest_digest=preparation.phase_manifest_digest,
        acceptance_binding_digest=HASH_C,
    )
    return preparation, context, registry, selection_request


def test_manifest_exact_fixed_rows_and_detached_unqualified_parse():
    raw = make_manifest()
    parsed = validate_phase_manifest_block(
        raw,
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    assert parsed.qualification == "UNQUALIFIED"
    assert parsed.manifest_digest == hashlib.sha256(parsed.canonical_json.encode()).hexdigest()
    raw["phases"][0]["source_provider_contract_ids"].append("mutated")
    returned = parsed.as_dict()
    returned["phases"][0]["source_provider_contract_ids"].append("also-mutated")
    assert parsed.as_dict()["phases"][0]["source_provider_contract_ids"] == ["phase.provider.contract"]
    with pytest.raises(PhaseEvidenceError):
        validate_phase_manifest_block(
            make_manifest(),
            expected_minute_source_ids=("other.minute.provider",),
            expected_minute_participation_rate="0.10",
        )


@pytest.mark.parametrize(
    "mutator,code",
    [
        (lambda doc: doc.update(extra=True), "PHASE_STRUCTURE_INVALID"),
        (lambda doc: doc.__setitem__("commit_leeway_seconds", True), "PHASE_MANIFEST_LEEWAY_INVALID"),
        (lambda doc: doc["phases"].reverse(), "PHASE_MANIFEST_PHASE_ORDER_INVALID"),
        (lambda doc: doc["capacity"].update(participation_rate="0.100"), "PHASE_MANIFEST_CAPACITY_INVALID"),
    ],
)
def test_manifest_rejects_unknown_wrong_order_and_noncanonical_values(mutator, code):
    raw = make_manifest()
    mutator(raw)
    with pytest.raises(PhaseEvidenceError) as caught:
        validate_phase_manifest_block(
            raw,
            expected_minute_source_ids=("minute.v7.contract",),
            expected_minute_participation_rate="0.10",
        )
    assert caught.value.code == code


def test_canonical_dto_construction_and_consumption_recheck_exact_schema():
    manifest_dto = validate_phase_manifest_block(
        make_manifest(),
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    evidence_value, request, provider, pre, post = make_evidence()
    evidence_dto = validate(evidence_value, request, provider, pre, post)
    baseline_request = make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE")
    baseline_provider = make_provider()
    baseline_value = {
        "schema_id": PHASE_BASELINE_SCHEMA,
        "outcome": "BASELINE_ONLY",
        "provider_id": baseline_provider.provider_id,
        "provider_contract_id": baseline_provider.provider_contract_id,
        "issuer_id": "issuer.market",
        "exchange": baseline_request.exchange,
        "instrument_id": baseline_request.instrument_id,
        "target_date": baseline_request.target_date,
        "phase_id": baseline_request.phase_id,
        "request_digest": baseline_request.request_digest,
        "session_id": "session.1",
        "source_record_id": "row.baseline",
        "source_revision_id": "revision.baseline",
        "source_revision_parent_sha256": None,
        "raw_payload_sha256": HASH_A,
        "source_as_of": _iso(TARGET, "15:05:00"),
        "publisher_available_at": _iso(TARGET, "15:05:00"),
        "acquired_at": ACQUIRED,
        "available_at": _iso(TARGET, "15:05:00"),
        "cumulative_shares": 1000,
        "unit": "SHARE",
        "rights_evidence_id": "row.baseline.rights",
        "source_evidence_refs": _refs("row.baseline"),
    }
    baseline_dto = validate_phase_counter_baseline(
        baseline_value,
        request=baseline_request,
        provider_contract=baseline_provider,
    )
    rows = (
        (
            manifest_dto,
            "manifest_digest",
            None,
            lambda raw: phase.CanonicalPhaseManifestBlock(raw, phase._sha(raw)),
        ),
        (
            evidence_dto,
            "evidence_digest",
            request.request_digest,
            lambda raw: phase.CanonicalPhaseEvidence(raw, phase._sha(raw), request.request_digest),
        ),
        (
            baseline_dto,
            "baseline_digest",
            baseline_request.request_digest,
            lambda raw: phase.CanonicalPhaseCounterBaseline(raw, phase._sha(raw), baseline_request.request_digest),
        ),
    )
    for valid, digest_field, request_digest, construct in rows:
        copied = construct(valid.canonical_json)
        assert copied.as_dict() == valid.as_dict()
        malformed = phase._canonical({"request_digest": request_digest, "unknown": 1}) if request_digest else phase._canonical({"unknown": 1})
        with pytest.raises(PhaseEvidenceError) as caught:
            construct(malformed)
        assert caught.value.code == "PHASE_STRUCTURE_INVALID"
        object.__setattr__(valid, "canonical_json", malformed)
        object.__setattr__(valid, digest_field, phase._sha(malformed))
        with pytest.raises(PhaseEvidenceError) as caught:
            valid.as_dict()
        assert caught.value.code == "PHASE_STRUCTURE_INVALID"


def test_request_binds_clock_shape_cutoff_and_target_date_but_origin_is_not_authority():
    request = make_request()
    value = request.as_dict()
    assert value["requested_at"] == {
        "lower": "2026-09-14T07:00:00Z",
        "upper": "2026-09-14T07:00:00Z",
        "origin": "SYSTEM_CLOCK_UNVERIFIED",
    }
    assert request.request_digest == hashlib.sha256(
        __import__("json").dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    with pytest.raises(PhaseEvidenceError) as caught:
        replace(request, knowledge_cutoff=_iso(TARGET, "15:01:00"))
    assert caught.value.code == "PHASE_EXECUTION_CUTOFF_UNBOUNDED"
    with pytest.raises(PhaseEvidenceError) as caught:
        PhaseEvidenceRequest(
            **{
                **request.as_dict(),
                "requested_at": ClockReading(_at("2026-10-04", "15:00:00"), _at("2026-10-04", "15:00:00"), "SYSTEM_CLOCK"),
            }
        )
    assert caught.value.code == "PHASE_EXECUTION_CLOCK_DATE_MISMATCH"


def test_bse_request_builder_and_validator_keep_cn_bj_bound_to_bse():
    manifest = validate_phase_manifest_block(
        make_manifest(),
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    spec = phase_order_spec_from_manifest(manifest, "OPEN_AUCTION")
    reading = ClockReading(
        _at(TARGET, "09:25:30"), _at(TARGET, "09:25:30"), "SYSTEM_CLOCK_UNVERIFIED",
    )
    window = phase_order_window(
        "OPEN_AUCTION", TARGET, reading,
        order_kind="LIMIT", instrument_id="CN.BJ.430047",
    )
    request = build_phase_request(
        spec=spec,
        window=window,
        order_id="order.bse.open.1",
        execution_policy_digest=HASH_A,
        instrument_id="CN.BJ.430047",
        target_date=TARGET,
        accepted_at=_iso(TARGET, "09:18:00"),
        freeze_at=_iso(TARGET, "09:25:00"),
        knowledge_cutoff=_iso(TARGET, "09:25:00"),
        requested_at=reading,
    )

    assert request.exchange == "BSE"
    assert request.as_dict()["instrument_id"] == "CN.BJ.430047"
    assert request.as_dict()["exchange"] == "BSE"


def test_bse_phase_evidence_is_exchange_bound_and_remains_unqualified():
    request = make_request(
        "OPEN_AUCTION", instrument_id="CN.BJ.430047", requested_time="09:25:00",
    )
    value, request, provider, pre, post = make_evidence(request, quantity=100)

    parsed = validate(value, request, provider, pre, post)
    assert parsed.qualification == "UNQUALIFIED"
    assert parsed.as_dict()["exchange"] == "BSE"
    assert parsed.as_dict()["instrument_id"] == "CN.BJ.430047"

    wrong_exchange = dict(value)
    wrong_exchange["exchange"] = "SSE"
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(wrong_exchange, request, provider, pre, post)
    assert caught.value.code == "PHASE_EXCHANGE_MISMATCH"

    wrong_pair = dict(value)
    wrong_pair["instrument_id"] = "CN.SH.600000"
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(wrong_pair, request, provider, pre, post)
    assert caught.value.code == "PHASE_INSTRUMENT_MISMATCH"


def test_bse_request_contract_and_manual_route_reject_deferred_paf():
    bse_request = make_request(
        "OPEN_AUCTION", instrument_id="CN.BJ.430047", requested_time="09:25:00",
    )
    with pytest.raises(PhaseEvidenceError) as caught:
        replace(bse_request, exchange="SSE")
    assert caught.value.code == "PHASE_REQUEST_EXCHANGE_MISMATCH"

    with pytest.raises(PhaseEvidenceError) as caught:
        make_request("FIXED_PRICE_MATCH", instrument_id="CN.BJ.430047")
    assert caught.value.code == "PHASE_REQUEST_EXCHANGE_UNSUPPORTED"

    with pytest.raises(PhaseEvidenceError) as caught:
        make_provider(exchange="BSE")
    assert caught.value.code == "PHASE_PROVIDER_EXCHANGES_INVALID"

    route = phase.plan_manual_phase_order_route(
        ClockReading(_at(TARGET, "09:16:00"), _at(TARGET, "09:16:00"), "CONTROLLED"),
        target_date=TARGET,
        instrument_id="CN.BJ.430047",
        order_kind="LIMIT",
        candidate_phase_id="OPEN_AUCTION",
    )
    assert route.status == "ROUTE"
    assert route.route_id == "OPEN_AUCTION"

    with pytest.raises(PhaseEvidenceError) as caught:
        phase.plan_manual_phase_order_route(
            ClockReading(_at(TARGET, "15:06:00"), _at(TARGET, "15:06:00"), "CONTROLLED"),
            target_date=TARGET,
            instrument_id="CN.BJ.430047",
            order_kind="CLOSING_PRICE",
            candidate_phase_id="FIXED_PRICE_MATCH",
        )
    assert caught.value.code == "PHASE_SELECTION_EXCHANGE_UNSUPPORTED"


def test_controlled_bse_context_qualifies_through_original_selection_api():
    preparation, context, registry, request = _bse_selection_fixture()
    prepared = registry.prepare_phase_order_selection_context(preparation)

    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)

    assert resolution.status == "QUALIFIED"
    assert resolution.context.market_context.instrument_id == "CN.BJ.430047"
    assert resolution.context.market_context.security.instrument_id == "CN.BJ.430047"
    assert registry.request_for_resolution(resolution) is request


@pytest.mark.parametrize(
    ("missing", "expected_code"),
    [
        (frozenset({"regime"}), "PRICE_BAND_EVIDENCE_MISSING"),
        (frozenset({"previous_close"}), "PREVIOUS_CLOSE_REQUIRED_FOR_DAILY_BAND"),
    ],
)
def test_bse_selection_preserves_original_missing_market_fact_reason(missing, expected_code):
    preparation, _context, registry, request = _bse_selection_fixture(missing=missing)
    prepared = registry.prepare_phase_order_selection_context(preparation)

    with pytest.raises(PhaseEvidenceError) as caught:
        registry.issue_phase_order_selection(request, prepared_context=prepared)

    assert caught.value.code == expected_code


def test_public_bse_selection_stays_blocked_by_empty_production_catalog():
    preparation, _context, controlled_registry, _request = _bse_selection_fixture()
    calls: list[object] = []
    contract = replace(
        controlled_registry.contracts[0],
        read_phase_selection_context=lambda request: calls.append(request),
    )
    registry = PhaseEvidenceProviderRegistry((contract,))

    with pytest.raises(PhaseEvidenceError) as caught:
        registry.prepare_phase_order_selection_context(preparation)

    assert caught.value.code == "PHASE_SUBMISSION_SOURCE_NOT_READY"
    assert calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_empty_public_registry_never_calls_clock_adapter_or_fake_provider():
    adapter = FakeAdapter()
    contract = make_provider(adapter)
    clock_calls: list[int] = []
    request = make_request()
    registry = PhaseEvidenceProviderRegistry((contract,))
    result = registry.issue_phase_evidence(
        contract.provider_contract_id,
        request,
        source_clock=lambda: clock_calls.append(1),
    )
    assert result.as_dict() == {
        "status": "NOT_READY",
        "request_digest": request.request_digest,
        "evidence": None,
        "baseline": None,
        "capability": None,
        "code": "PHASE_PROVIDER_NOT_READY",
    }
    assert clock_calls == []
    assert adapter.calls == []


@pytest.mark.parametrize("catalog_entry", [None, object()])
def test_caller_registry_and_unregistered_catalog_entry_cannot_mint_source_capability(catalog_entry):
    request = make_request()
    registry = PhaseEvidenceProviderRegistry((make_provider(),))
    assert registry.contracts[0].provider_contract_id == "phase.provider.contract"
    with pytest.raises(PhaseEvidenceError) as caught:
        phase.RegisteredPhaseSourceCapability(
            provider_id="phase.provider",
            provider_contract_id="phase.provider.contract",
            registry=registry,
            registry_identity=phase._PRODUCTION_REGISTRY_ID,
            catalog_entry=catalog_entry,
            _token=phase._CAPABILITY_TOKEN,
        )
    assert caught.value.code == "PHASE_CAPABILITY_NOT_REGISTERED"


def test_closed_no_event_is_canonical_unqualified_and_records_actual_acquisition_date():
    request = make_request("CLOSE_AUCTION")
    evidence, request, provider, pre, post = make_evidence(request, outcome="NO_EVENT")
    parsed = validate(evidence, request, provider, pre, post)
    assert parsed.qualification == "UNQUALIFIED"
    assert parsed.as_dict()["outcome"] == "NO_EVENT"
    assert parsed.as_dict()["acquired_at"] == "2026-10-04T01:00:02Z"
    value = parsed.as_dict()
    value["source_evidence_refs"]["query_page_refs"].append("tampered")
    assert parsed.as_dict()["source_evidence_refs"]["query_page_refs"] == ["row.1.page.1"]


@pytest.mark.parametrize(
    "patch,code",
    [
        (lambda value: value["coverage"].update(complete=False), "PHASE_COVERAGE_UNCLOSED"),
        (lambda value: value["coverage"].update(page_count=True), "PHASE_INTEGER_INVALID"),
        (lambda value: value.update(publisher_available_at="2026-09-14T15:01:00+08:00"), "PHASE_REVISION_NOT_AVAILABLE_BY_CUTOFF"),
        (lambda value: value["source_evidence_refs"].update(rights_ref=value["source_evidence_refs"]["raw_artifact_ref"]), "PHASE_SOURCE_REFERENCES_DUPLICATE"),
    ],
)
def test_no_event_requires_closed_pages_rights_and_asof_revision(patch, code):
    evidence, request, provider, pre, post = make_evidence(outcome="NO_EVENT")
    patch(evidence)
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence, request, provider, pre, post)
    assert caught.value.code == code


@pytest.mark.parametrize(
    "patch,code",
    [
        (lambda value: value["event"]["price_evidence"].update(price_basis="ADJUSTED"), "PHASE_PRICE_RAW_IDENTITY_INVALID"),
        (lambda value: value["event"]["volume_evidence"].update(quantity=True), "PHASE_INTEGER_INVALID"),
        (lambda value: value["event"]["volume_evidence"].update(unit="LOT"), "PHASE_VOLUME_UNIT_INVALID"),
        (lambda value: value["event"].update(extra="unknown"), "PHASE_STRUCTURE_INVALID"),
        (lambda value: value.update(request_digest=HASH_A), "PHASE_REQUEST_DIGEST_MISMATCH"),
        (lambda value: value.update(acquired_at="2026-09-14T15:00:00+08:00"), "PHASE_ACQUIRED_AT_MISMATCH"),
    ],
)
def test_present_event_requires_exact_raw_share_and_request_binding(patch, code):
    evidence, request, provider, pre, post = make_evidence()
    patch(evidence)
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence, request, provider, pre, post)
    assert caught.value.code == code


def test_fixed_price_match_requires_known_source_bound_1500_state_interval():
    evidence, request, provider, pre, post = make_evidence(make_request("FIXED_PRICE_MATCH"))
    parsed = validate(evidence, request, provider, pre, post)
    assert parsed.as_dict()["event"]["status_at_15_00"]["status"] == "NORMAL"
    evidence2, request2, provider2, pre2, post2 = make_evidence(make_request("FIXED_PRICE_MATCH"))
    evidence2["event"]["status_at_15_00"]["status"] = "UNKNOWN"
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence2, request2, provider2, pre2, post2)
    assert caught.value.code == "PHASE_CLOSE_STATUS_UNKNOWN"
    evidence3, request3, provider3, pre3, post3 = make_evidence(make_request("FIXED_PRICE_MATCH"))
    evidence3["event"]["status_at_15_00"]["status_effective_until"] = _iso(TARGET, "15:05:00")
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence3, request3, provider3, pre3, post3)
    assert caught.value.code == "PHASE_CLOSE_STATUS_INTERVAL_INVALID"


def test_first_cumulative_observation_is_baseline_only_without_event_or_capacity():
    request = make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE")
    provider = make_provider()
    baseline = {
        "schema_id": PHASE_BASELINE_SCHEMA,
        "outcome": "BASELINE_ONLY",
        "provider_id": provider.provider_id,
        "provider_contract_id": provider.provider_contract_id,
        "issuer_id": "issuer.market",
        "exchange": request.exchange,
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "phase_id": request.phase_id,
        "request_digest": request.request_digest,
        "session_id": "session.1",
        "source_record_id": "row.baseline",
        "source_revision_id": "revision.baseline",
        "source_revision_parent_sha256": None,
        "raw_payload_sha256": HASH_A,
        "source_as_of": _iso(TARGET, "15:05:00"),
        "publisher_available_at": _iso(TARGET, "15:05:00"),
        "acquired_at": ACQUIRED,
        "available_at": _iso(TARGET, "15:05:00"),
        "cumulative_shares": 1000,
        "unit": "SHARE",
        "rights_evidence_id": "row.baseline.rights",
        "source_evidence_refs": _refs("row.baseline"),
    }
    parsed = validate_phase_counter_baseline(baseline, request=request, provider_contract=provider)
    assert parsed.qualification == "UNQUALIFIED"
    assert parsed.as_dict()["outcome"] == "BASELINE_ONLY"
    assert "event" not in parsed.as_dict()
    assert "quantity" not in parsed.as_dict()
    result = phase.PhaseEvidenceResult("BASELINE_ONLY", request.request_digest, None, parsed, None, "COUNTER_BASELINE_ONLY")
    assert result.as_dict()["evidence"] is None and result.as_dict()["capability"] is None
    wrong_scope = make_request("CLOSE_AUCTION")
    baseline["request_digest"] = wrong_scope.request_digest
    baseline["phase_id"] = wrong_scope.phase_id
    baseline["exchange"] = wrong_scope.exchange
    baseline["instrument_id"] = wrong_scope.instrument_id
    baseline["target_date"] = wrong_scope.target_date
    with pytest.raises(PhaseEvidenceError) as caught:
        validate_phase_counter_baseline(baseline, request=wrong_scope, provider_contract=provider)
    assert caught.value.code == "PHASE_BASELINE_SCOPE_INVALID"


def test_cumulative_delta_uses_current_minus_previous_and_checks_observation_times():
    request = make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE")
    evidence, request, provider, pre, post = make_evidence(
        request,
        quantity=100,
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
        previous_value=1000,
    )
    parsed = validate(evidence, request, provider, pre, post)
    assert parsed.as_dict()["event"]["volume_evidence"]["raw_value"] == "1100"
    assert parsed.as_dict()["event"]["volume_evidence"]["quantity"] == 100
    evidence_bad, request_bad, provider_bad, pre_bad, post_bad = make_evidence(
        make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"),
        quantity=100,
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
        previous_value=1000,
        previous_acquired="2026-10-04T09:00:03+08:00",
    )
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence_bad, request_bad, provider_bad, pre_bad, post_bad)
    assert caught.value.code == "PHASE_COUNTER_CHAIN_INVALID"
    evidence_equal, request_equal, provider_equal, pre_equal, post_equal = make_evidence(
        make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE", accepted_time="15:05:00"),
        quantity=100,
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
        previous_value=1000,
    )
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence_equal, request_equal, provider_equal, pre_equal, post_equal)
    assert caught.value.code == "PHASE_COUNTER_ORDER_CUTOFF_INVALID"


@pytest.mark.parametrize(
    "patch,code",
    [
        (lambda value: value["event"]["volume_evidence"].update(raw_value="01100"), "PHASE_VOLUME_RAW_VALUE_INVALID"),
        (
            lambda value: value["event"]["volume_evidence"]["counter"].update(previous_publisher_available_at=_iso(TARGET, "15:05:01")),
            "PHASE_COUNTER_CHAIN_INVALID",
        ),
        (
            lambda value: value["event"]["volume_evidence"]["counter"].update(previous_acquired_at="2026-10-04T09:00:03+08:00"),
            "PHASE_COUNTER_CHAIN_INVALID",
        ),
        (
            lambda value: value["event"]["price_evidence"].update(available_at="2026-10-04T09:00:03+08:00"),
            "PHASE_PRICE_NOT_YET_ACQUIRED",
        ),
        (
            lambda value: value["event"]["volume_evidence"].update(available_at="2026-10-04T09:00:03+08:00"),
            "PHASE_VOLUME_TIME_INVALID",
        ),
    ],
)
def test_current_observations_cannot_claim_noncanonical_counters_or_future_acquisition(patch, code):
    evidence, request, provider, pre, post = make_evidence(
        make_request("FIXED_PRICE_MATCH", scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"),
        quantity=100,
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
        previous_value=1000,
    )
    patch(evidence)
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence, request, provider, pre, post)
    assert caught.value.code == code


def test_continuous_raw_bar_close_is_phase_local_and_requires_exact_interval_end():
    assert "RAW_BAR_CLOSE" not in {item.value for item in phase.PriceKind}
    evidence, request, provider, pre, post = make_evidence(make_request("CONTINUOUS", accepted_time="09:15:00"))
    parsed = validate(evidence, request, provider, pre, post)
    assert parsed.as_dict()["event"]["price_evidence"]["kind"] == "RAW_BAR_CLOSE"
    assert parsed.as_dict()["event"]["price_evidence"]["snapshot_semantics"] == "RAW_BAR_CLOSE"
    evidence["event"]["price_evidence"]["source_quote_time"] = _iso(TARGET, "09:30:59")
    with pytest.raises(PhaseEvidenceError) as caught:
        validate(evidence, request, provider, pre, post)
    assert caught.value.code == "PHASE_CONTINUOUS_PRICE_TIME_INVALID"


def test_physical_identity_ignores_provider_revision_and_instrument_alias():
    request_a = make_request("FIXED_PRICE_MATCH", order_id="order.a")
    evidence_a, request_a, provider_a, pre_a, post_a = make_evidence(request_a, record_id="row.a")
    first = validate(evidence_a, request_a, provider_a, pre_a, post_a)
    request_b = make_request("FIXED_PRICE_MATCH", order_id="order.b")
    evidence_b, request_b, provider_b, pre_b, post_b = make_evidence(
        request_b,
        provider_id="second.provider",
        provider=make_provider(provider_id="second.provider"),
        record_id="row.b",
        source_revision_id="revision.other",
        raw_hash=HASH_A,
    )
    evidence_b["instrument_id"] = "600000.SH"
    evidence_b["event"]["price_evidence"]["instrument_id"] = "600000.SH"
    evidence_b["event"]["status_at_15_00"]["instrument_id"] = "600000.SH"
    second = validate(evidence_b, request_b, provider_b, pre_b, post_b)
    assert canonical_phase_physical_identity(first) == canonical_phase_physical_identity(second)
    observation_set = phase._controlled_observation_set_for_tests(
        instrument_id="CN.SH.600000",
        target_date=TARGET,
        phase_id="FIXED_PRICE_MATCH",
        observations=(first,),
        complete=True,
        reader_revision_digest=HASH_A,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    decision = validate_phase_physical_overlap(second, observation_set)
    assert decision.decision == "IDEMPOTENT"
    assert decision.existing_physical_facts_digest is not None


def test_distinct_overlapping_fixed_intervals_are_refused_and_conflicting_facts_rejected():
    evidence_a, request_a, provider_a, pre_a, post_a = make_evidence(
        make_request("FIXED_PRICE_MATCH", order_id="order.a"),
        event_start=_iso(TARGET, "15:05:00"),
        event_end=_iso(TARGET, "15:06:00"),
        record_id="row.a",
    )
    first = validate(evidence_a, request_a, provider_a, pre_a, post_a)
    set_a = phase._controlled_observation_set_for_tests(
        instrument_id="CN.SH.600000", target_date=TARGET, phase_id="FIXED_PRICE_MATCH",
        observations=(first,), complete=True, reader_revision_digest=HASH_A,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    evidence_b, request_b, provider_b, pre_b, post_b = make_evidence(
        make_request("FIXED_PRICE_MATCH", order_id="order.b", requested_time="15:07:00"),
        event_start=_iso(TARGET, "15:05:30"),
        event_end=_iso(TARGET, "15:06:30"),
        record_id="row.b",
    )
    second = validate(evidence_b, request_b, provider_b, pre_b, post_b)
    assert validate_phase_physical_overlap(second, set_a).decision == "OVERLAP_REJECTED"
    evidence_conflict, request_conflict, provider_conflict, pre_conflict, post_conflict = make_evidence(
        make_request("FIXED_PRICE_MATCH", order_id="order.c"),
        quantity=51,
        record_id="row.c",
    )
    conflict = validate(evidence_conflict, request_conflict, provider_conflict, pre_conflict, post_conflict)
    assert validate_phase_physical_overlap(conflict, set_a).decision == "FACT_CONFLICT"


def test_incomplete_or_wrong_scope_physical_reader_set_never_declares_new_scope():
    evidence, request, provider, pre, post = make_evidence()
    parsed = validate(evidence, request, provider, pre, post)
    incomplete = phase._controlled_observation_set_for_tests(
        instrument_id=request.instrument_id, target_date=TARGET, phase_id=request.phase_id,
        observations=(), complete=False, reader_revision_digest=HASH_A,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    assert validate_phase_physical_overlap(parsed, incomplete).decision == "OBSERVATION_SET_INCOMPLETE"
    with pytest.raises(PhaseEvidenceError):
        phase.PhasePhysicalObservationSet(
            instrument_id=request.instrument_id, target_date=TARGET, phase_id=request.phase_id,
            observations=(), complete=True, reader_revision_digest=HASH_A, _token=object(),
        )


def test_duplicate_json_keys_and_unbounded_values_are_stable_rejections():
    with pytest.raises(PhaseEvidenceError) as caught:
        phase._parse_canonical_json('{"x":1,"x":2}')
    assert caught.value.code == "PHASE_JSON_DUPLICATE_KEY"
    large = "é" * 200_000
    with pytest.raises(PhaseEvidenceError) as caught:
        phase._canonical({"body": large, "aliases": [large] * 50})
    assert caught.value.code == "PHASE_INPUT_LIMIT_EXCEEDED"
    with pytest.raises(PhaseEvidenceError) as caught:
        phase._canonical({"x": float("nan")})
    assert caught.value.code == "PHASE_JSON_VALUE_INVALID"

