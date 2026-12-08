from __future__ import annotations

from aq_next.data.akshare_free_market_data import (
    AKSHARE_SINA_MINUTE_CONTRACT_ID,
    AkshareAshareProvider,
)
from aq_next.data.configured_phase_source import inspect_configured_phase_source
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry


def test_sina_descriptor_preserves_only_fields_the_endpoint_returns():
    descriptor = AkshareAshareProvider.sina_minute_source_descriptor()

    assert descriptor["provider_contract_id"] == AKSHARE_SINA_MINUTE_CONTRACT_ID
    assert descriptor["raw_fields"] == (
        "day", "open", "high", "low", "close", "volume", "amount",
    )
    assert descriptor["timestamp_basis"] is None
    assert descriptor["volume_unit"] is None
    assert descriptor["publisher_available_at_field"] is None
    assert descriptor["trade_events"] is False
    assert descriptor["best_bid_ask"] is False
    assert descriptor["security_status"] is False
    assert descriptor["calendar_evidence"] is False
    assert descriptor["executable_capacity"] is False
    assert descriptor["paper_confirmation"] is False


def test_configured_source_inspection_is_no_io_and_reports_empty_owner_catalog():
    clock_calls = []
    market_data = ObservedPaperMarketData(
        ("600519.SH",),
        lambda: clock_calls.append("clock") or None,
        provider_factories=(AkshareAshareProvider,),
        phase_evidence_registry=PhaseEvidenceProviderRegistry(),
    )

    assessment = inspect_configured_phase_source(market_data)

    assert market_data.provider is None
    assert clock_calls == []
    assert assessment.state == "NOT_READY"
    assert assessment.provider_contract_id == AKSHARE_SINA_MINUTE_CONTRACT_ID
    assert assessment.selection_context_ready is False
    assert assessment.minute_bar_consumer_ready is False
    assert market_data.partial_simulation_closeout_contract() is None
    assert market_data.minute_bar_source_contract() is None
    assert assessment.phase_catalog_status["source_catalog_entry_count"] == 0
    assert assessment.phase_catalog_status["factory_catalog_entry_count"] == 0
    assert "PHASE_SUBMISSION_SOURCE_NOT_READY" in assessment.blockers
    assert "PAPER_PARTIAL_SOURCE_NOT_READY" in assessment.blockers
    assert "PHASE_MINUTE_TIMESTAMP_BASIS_UNVERIFIED" in assessment.blockers
    assert "PHASE_MINUTE_VOLUME_UNIT_UNVERIFIED" in assessment.blockers
    assert "PAPER_MINUTE_SOURCE_NOT_QUALIFIED" in assessment.blockers
    assert "SINA_TRADE_EVENTS_UNAVAILABLE" in assessment.source_gaps
    assert "SINA_ORDER_BOOK_UNAVAILABLE" in assessment.source_gaps
    assert "SINA_SECURITY_STATUS_UNAVAILABLE" in assessment.source_gaps
    assert "SINA_CALENDAR_EVIDENCE_UNAVAILABLE" in assessment.source_gaps


def test_auction_phase_is_explicitly_unavailable_without_provider_or_clock_calls():
    calls = []

    def provider_factory():
        calls.append("provider")
        raise AssertionError("inspection must not construct the provider")

    market_data = ObservedPaperMarketData(
        ("600519.SH",),
        lambda: calls.append("clock") or None,
        provider_factories=(provider_factory,),
        phase_evidence_registry=PhaseEvidenceProviderRegistry(),
    )

    assessment = inspect_configured_phase_source(
        market_data, phase_id="OPEN_AUCTION",
    )

    assert assessment.state == "NOT_READY"
    assert assessment.blockers == ("PHASE_SOURCE_PHASE_UNSUPPORTED",)
    assert assessment.minute_source_descriptor is None
    assert calls == []
