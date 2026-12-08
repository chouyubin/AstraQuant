from __future__ import annotations

from datetime import date, datetime, time, timedelta
import pytest

from aq_next.data.paper_phase_evidence import (
    PHASE_CONTRACT_ID,
    PHASE_EVIDENCE_SCHEMA,
    PHASE_MANIFEST_SCHEMA,
    CanonicalPhaseManifestBlock,
    validate_phase_manifest_block,
)
from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    SecurityMarketEvidence,
)
from aq_next.execution.paper_phase_orders import (
    build_phase_request,
    cumulative_paf_readiness,
    phase_order_spec_from_manifest,
    phase_order_window,
    validate_phase_order_cancellation,
    validate_phase_order_submission,
)
from aq_next.persistence.ledger import ClockReading, LedgerError


DAY = "2026-07-06"
PREVIOUS_DAY = "2026-07-03"


def at(day: str, hhmmss: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{hhmmss}+08:00")


def clock(day: str, lower: str, upper: str | None = None) -> ClockReading:
    return ClockReading(at(day, lower), at(day, upper or lower), "UNTRUSTED_TEST_CLOCK")


def context(instrument_id: str, hhmmss: str = "14:00:00") -> MarketContext:
    next_day = (date.fromisoformat(DAY) + timedelta(days=1)).isoformat()
    now = at(DAY, hhmmss)
    calendar = CalendarEvidence(
        target_date=DAY,
        is_trading_day=True,
        calendar_id="fixture.calendar.v1",
        source_id="fixture.calendar.source",
        source_as_of=at(PREVIOUS_DAY, "16:00:00"),
        available_at=at(PREVIOUS_DAY, "16:01:00"),
        effective_from=at(DAY, "00:00:00"),
        effective_until=at(next_day, "00:00:00"),
    )
    security = SecurityMarketEvidence(
        instrument_id=instrument_id,
        target_date=DAY,
        status="NORMAL",
        status_source_id="fixture.security.source",
        status_source_as_of=at(PREVIOUS_DAY, "16:00:00"),
        status_available_at=at(PREVIOUS_DAY, "16:01:00"),
        status_effective_from=at(DAY, "00:00:00"),
        status_effective_until=at(next_day, "00:00:00"),
        listing_date="2026-06-01",
        listing_source_id="fixture.listing.source",
        listing_source_as_of=at("2026-06-01", "09:00:00"),
        listing_available_at=at("2026-06-01", "09:01:00"),
        listing_effective_at=at("2026-06-01", "09:00:00"),
        listing_trading_days=25,
        listing_calendar_id="fixture.calendar.v1",
        listing_calendar_source_id="fixture.calendar.source",
        listing_calendar_source_as_of=at(PREVIOUS_DAY, "16:00:00"),
        listing_calendar_available_at=at(PREVIOUS_DAY, "16:01:00"),
        listing_calendar_effective_from=at(DAY, "00:00:00"),
        listing_calendar_effective_until=at(next_day, "00:00:00"),
    )
    return MarketContext(
        instrument_id=instrument_id,
        target_date=DAY,
        clock=ClockReading(now, now, "UNTRUSTED_TEST_CLOCK"),
        knowledge_cutoff=now,
        calendar=calendar,
        security=security,
        min_listing_trading_days=20,
        quote_max_age_s=300,
    )


def manifest(*, fixed_scope: str = "FIXED_NONOVERLAP_INCREMENT_SHARE") -> dict:
    rows = [
        ("OPEN_AUCTION", "LIMIT", "DISCRETE_09:25", PHASE_EVIDENCE_SCHEMA,
         PHASE_CONTRACT_ID, "OPEN_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.source@1"]),
        ("CONTINUOUS", "LIMIT", "VERIFIED_60S_INTERVAL", "AQN-PAPER-MINUTE-BAR-SHARE/1",
         "AQN-PAPER-MINUTE-BAR-SHARE/1", "RAW_BAR_CLOSE", "NONOVERLAP_60S_SHARE", "PAPER_MINUTE_PARTICIPATION@1", ["minute.source@1"]),
        ("CLOSE_AUCTION", "LIMIT", "DISCRETE_15:00", PHASE_EVIDENCE_SCHEMA,
         PHASE_CONTRACT_ID, "CLOSE_AUCTION_MATCH", "AUCTION_TOTAL_SHARE", "PAPER_PHASE_POOL@1", ["phase.source@1"]),
        ("FIXED_PRICE_ACCEPTANCE", "CLOSING_PRICE", "SUBMISSION_ONLY", "AQN-PAPER-MARKET-CONTEXT/1",
         "AQN-PAPER-MARKET-CONTEXT/1", "NONE", "NONE", "NONE", []),
        ("FIXED_PRICE_MATCH", "CLOSING_PRICE", "FIXED_PRICE_SESSION", PHASE_EVIDENCE_SCHEMA,
         PHASE_CONTRACT_ID, "OFFICIAL_CLOSE", fixed_scope, "PAPER_PHASE_POOL@1", ["phase.source@1"]),
    ]
    phases = [
        {
            "phase_id": phase,
            "order_kind": kind,
            "event_model": event_model,
            "evidence_schema_id": schema,
            "source_provider_contract_ids": providers,
            "source_evidence_contract_id": contract,
            "price_kind": price,
            "volume_scope": scope,
            "capacity_policy_id": capacity,
        }
        for phase, kind, event_model, schema, contract, price, scope, capacity, providers in rows
    ]
    return {
        "schema_id": PHASE_MANIFEST_SCHEMA,
        "exchange_rule_version": "CN-A-SHARE-2026-07-06",
        "market_context_source_provider_contract_ids": ["market.context@1"],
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


def validated_manifest(*, fixed_scope: str = "FIXED_NONOVERLAP_INCREMENT_SHARE") -> CanonicalPhaseManifestBlock:
    return validate_phase_manifest_block(
        manifest(fixed_scope=fixed_scope),
        expected_minute_source_ids=("minute.source@1",),
        expected_minute_participation_rate="0.10",
    )


@pytest.mark.parametrize(
    "instrument_id,quantity,expected_board",
    [
        ("600000.SH", 100, "SH_MAIN"),
        ("000001.SZ", 100, "SZ_MAIN"),
        ("300001.SZ", 100, "CHINEXT"),
        ("688001.SH", 200, "STAR"),
    ],
)
def test_paf_submission_preserves_board_rules_and_acceptance_phase(
    instrument_id: str, quantity: int, expected_board: str,
) -> None:
    qualified = validate_phase_order_submission(
        context(instrument_id),
        phase_id="FIXED_PRICE_MATCH",
        order_kind="CLOSING_PRICE",
        side="BUY",
        effect="INCREASE",
        quantity=quantity,
        remaining_sellable=0,
        limit_price="10.00",
    )
    assert qualified.board == expected_board
    assert qualified.phase_id == "FIXED_PRICE_MATCH"
    assert qualified.submission_phase_id == "FIXED_PRICE_ACCEPTANCE"
    assert qualified.match_phase_id == "FIXED_PRICE_MATCH"
    assert qualified.qualification == "SOURCE_RULES_ONLY"


def test_star_paf_minimum_and_final_odd_balance_are_distinct() -> None:
    with pytest.raises(LedgerError, match="ORDER_QUANTITY_BUY_LOT_INVALID"):
        validate_phase_order_submission(
            context("688001.SH"), phase_id="FIXED_PRICE_MATCH", order_kind="CLOSING_PRICE",
            side="BUY", effect="INCREASE", quantity=199, remaining_sellable=0,
            limit_price="10.00",
        )
    sold = validate_phase_order_submission(
        context("688001.SH"), phase_id="FIXED_PRICE_MATCH", order_kind="CLOSING_PRICE",
        side="SELL", effect="REDUCE", quantity=199, remaining_sellable=199,
        limit_price="10.00",
    )
    assert sold.quantity == 199


def test_fixed_price_cancellation_remains_in_acceptance_phase() -> None:
    result = validate_phase_order_cancellation(
        context("300001.SZ", "14:30:00"), order_kind="CLOSING_PRICE",
    )
    assert result.acceptance_phase_id == "FIXED_PRICE_ACCEPTANCE"


def test_open_auction_request_binds_manifest_window_and_immutable_order_terms() -> None:
    spec = phase_order_spec_from_manifest(validated_manifest(), "OPEN_AUCTION")
    planned = phase_order_window(
        "OPEN_AUCTION", DAY, clock(DAY, "09:25:30"),
        order_kind="LIMIT", instrument_id="600000.SH",
    )
    request = build_phase_request(
        spec=spec,
        window=planned,
        order_id="order.open.1",
        execution_policy_digest="a" * 64,
        instrument_id="CN.SH.600000",
        target_date=DAY,
        accepted_at=at(DAY, "09:18:00"),
        freeze_at=at(DAY, "09:25:00"),
        knowledge_cutoff=at(DAY, "09:25:00"),
        requested_at=clock(DAY, "09:25:30"),
    )
    assert request.phase_id == "OPEN_AUCTION"
    assert request.accepted_at == "2026-07-06T01:18:00.000000Z"
    assert request.phase_opportunity_end_at == "2026-07-06T01:25:00.000000Z"
    assert request.query_window_end == "2026-07-06T01:25:00.000000Z"
    assert request.order_kind == "LIMIT"
    assert spec.qualification == "UNQUALIFIED"


def test_manifest_does_not_register_acceptance_as_a_match_event() -> None:
    with pytest.raises(LedgerError, match="PAPER_PHASE_NOT_REGISTERED"):
        phase_order_spec_from_manifest(validated_manifest(), "FIXED_PRICE_ACCEPTANCE")


def test_auction_clock_crossing_discrete_event_stays_not_ready() -> None:
    open_plan = phase_order_window(
        "OPEN_AUCTION", DAY, clock(DAY, "09:24:59", "09:25:01"),
        order_kind="LIMIT", instrument_id="600000.SH",
    )
    close_plan = phase_order_window(
        "CLOSE_AUCTION", DAY, clock(DAY, "14:59:59", "15:00:01"),
        order_kind="LIMIT", instrument_id="300001.SZ",
    )
    assert open_plan.status == close_plan.status == "NOT_READY"
    assert open_plan.code == close_plan.code == "CLOCK_PHASE_UNCERTAIN"


def test_bounded_clock_touching_1530_is_blocked_and_never_half_open_inferred() -> None:
    plan = phase_order_window(
        "FIXED_PRICE_MATCH", DAY, clock(DAY, "15:29:59", "15:30:00"),
        order_kind="CLOSING_PRICE", instrument_id="688001.SH",
    )
    assert plan.status == "NOT_READY"
    assert plan.code == "FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"
    assert plan.qualification == "PLANNING_ONLY"


def test_fixed_price_request_cannot_claim_1530_as_the_last_frozen_event() -> None:
    spec = phase_order_spec_from_manifest(validated_manifest(), "FIXED_PRICE_MATCH")
    plan = phase_order_window(
        "FIXED_PRICE_MATCH", DAY, clock(DAY, "15:20:00"),
        order_kind="CLOSING_PRICE", instrument_id="CN.SH.688001",
    )
    with pytest.raises(LedgerError, match="FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"):
        build_phase_request(
            spec=spec,
            window=plan,
            order_id="order.paf.1",
            execution_policy_digest="b" * 64,
            instrument_id="CN.SH.688001",
            target_date=DAY,
            accepted_at=at(DAY, "15:10:00"),
            freeze_at=at(DAY, "15:30:00"),
            knowledge_cutoff=at(DAY, "15:29:59"),
            requested_at=clock(DAY, "15:30:01"),
        )


def test_paf_request_for_daytime_order_starts_match_query_at_1505() -> None:
    spec = phase_order_spec_from_manifest(validated_manifest(), "FIXED_PRICE_MATCH")
    plan = phase_order_window(
        "FIXED_PRICE_MATCH", DAY, clock(DAY, "15:20:00"),
        order_kind="CLOSING_PRICE", instrument_id="CN.SH.688001",
    )
    request = build_phase_request(
        spec=spec,
        window=plan,
        order_id="order.paf.daytime.accepted",
        execution_policy_digest="d" * 64,
        instrument_id="CN.SH.688001",
        target_date=DAY,
        accepted_at=at(DAY, "09:30:00"),
        freeze_at=at(DAY, "15:29:00"),
        knowledge_cutoff=at(DAY, "15:29:00"),
        requested_at=clock(DAY, "15:29:30"),
    )
    assert request.accepted_at == "2026-07-06T01:30:00.000000Z"
    assert request.query_window_start == "2026-07-06T07:05:00.000000Z"
    assert request.close_status_time == "2026-07-06T07:00:00.000000Z"


def test_cumulative_paf_without_qualified_counter_baseline_is_not_ready() -> None:
    spec = phase_order_spec_from_manifest(
        validated_manifest(fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"),
        "FIXED_PRICE_MATCH",
    )
    plan = phase_order_window(
        "FIXED_PRICE_MATCH", DAY, clock(DAY, "15:20:00"),
        order_kind="CLOSING_PRICE", instrument_id="CN.SH.688001",
    )
    request = build_phase_request(
        spec=spec,
        window=plan,
        order_id="order.paf.cumulative",
        execution_policy_digest="c" * 64,
        instrument_id="CN.SH.688001",
        target_date=DAY,
        accepted_at=at(DAY, "15:10:00"),
        freeze_at=at(DAY, "15:29:00"),
        knowledge_cutoff=at(DAY, "15:29:00"),
        requested_at=clock(DAY, "15:29:30"),
    )
    decision = cumulative_paf_readiness(request=request, baseline=None, result=None)
    assert decision.status == "NOT_READY"
    assert decision.code == "PAF_COUNTER_BASELINE_REQUIRED"
    assert decision.increment_shares is None

