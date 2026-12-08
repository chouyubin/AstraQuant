"""Controlled slow responses must never acquire a request-start timestamp."""
from datetime import date, datetime, timedelta
from decimal import Decimal
import json
from types import SimpleNamespace

import pytest

from aq_next.data.free_market_data import DailyQuote, EfinanceAshareProvider
from aq_next.data.observed_financials import FinancialDataError
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.persistence.ledger import (
    LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE,
    PAPER_SIMULATED_BAR_VOLUME_BUDGET,
    PAPER_SIMULATED_COMMIT_DEADLINE,
    ClockReading,
)


def at(value):
    return datetime.fromisoformat(f"2026-09-22T{value}+08:00")


class SlowMinuteProvider(EfinanceAshareProvider):
    provider_id = "controlled-observation-time"

    def __init__(self, clock, *, event_at="14:59:00"):
        self.clock = clock
        self.event_at = event_at

    def fetch_intraday(self, *args, **kwargs):
        self.clock[0] = ClockReading(at("15:02:01"), at("15:02:02"), "TEST_CONTROLLED")
        return ({"instrument_id": "CN.SH.600000", "event_time": at(self.event_at).isoformat(),
                 "open": "9.00", "high": "9.00", "low": "9.00", "close": "9.00",
                 "volume": 1000, "amount": "9000.00", "symbol": "600000.SH"},)


def order(*, new=False, closeout_policy_id=LEGACY_PAPER_SIMULATED_COMMIT_DEADLINE):
    terms = {"instrument_id": "CN.SH.600000", "target_date": "2026-09-22",
             "quantity": 100, "policy_id": "CONTROLLED-POLICY"}
    if new:
        terms.update(simulation_closeout_policy_id=closeout_policy_id,
                     reference_interval_seconds=60)
    return dict(order_id="controlled-order", accepted_at=at("14:58:00").isoformat(),
                freeze_at=at("15:00:00").isoformat(), execution_policy_digest="d" * 64, terms=terms)


def test_slow_fill_response_uses_post_response_upper_bound():
    clock = [ClockReading(at("15:01:58"), at("15:01:59"), "TEST_CONTROLLED")]
    market = ObservedPaperMarketData(("600000.SH",), lambda: clock[0])
    market.provider = SlowMinuteProvider(clock)
    event = market.resolve_order(order(new=True))
    assert event["occurred_at"] == at("14:59:00").isoformat()
    assert event["available_at"] == at("15:02:02").isoformat()
    assert event["simulation_closeout_policy_id"] == "PAPER_SIMULATED_COMMIT_DEADLINE@1"
    assert event["simulation_quantity"] == 100
    assert "simulation_capacity_policy_id" not in event


def test_v2_closeout_uses_a_versioned_bar_volume_simulation_budget():
    clock = [ClockReading(at("15:01:58"), at("15:01:59"), "TEST_CONTROLLED")]
    market = ObservedPaperMarketData(("600000.SH",), lambda: clock[0])
    market.provider = SlowMinuteProvider(clock)
    event = market.resolve_order(
        order(new=True, closeout_policy_id=PAPER_SIMULATED_COMMIT_DEADLINE)
    )
    assert event["simulation_closeout_policy_id"] == PAPER_SIMULATED_COMMIT_DEADLINE
    assert event["simulation_quantity"] == event["source_volume"] == 1000
    assert event["simulation_capacity_policy_id"] == PAPER_SIMULATED_BAR_VOLUME_BUDGET


def test_new_reference_contract_rejects_non_minute_timestamp_without_reinterpreting_legacy():
    clock = [ClockReading(at("15:01:58"), at("15:01:59"), "TEST_CONTROLLED")]
    market = ObservedPaperMarketData(("600000.SH",), lambda: clock[0])
    market.provider = SlowMinuteProvider(clock, event_at="14:59:12")
    assert market.resolve_order(order(new=True)) is None
    legacy = market.resolve_order(order())
    assert legacy["occurred_at"] == at("14:59:12").isoformat()
    assert "simulation_closeout_policy_id" not in legacy


def test_unbound_or_unrecognized_adapter_has_no_reference_capability():
    market = ObservedPaperMarketData(("600000.SH",), lambda: ClockReading(at("15:02:00"), at("15:02:00")))
    assert market.simulation_closeout_contract() is None
    market.provider = SimpleNamespace(provider_id="unknown", fetch_intraday=lambda *args, **kwargs: ())
    assert market.simulation_closeout_contract() is None
    with pytest.raises(PaperMarketDataError, match="PAPER_REFERENCE_CONTRACT_UNAVAILABLE"):
        market.resolve_order(order(new=True))


def test_slow_research_response_binds_observation_and_cutoff_after_fetch():
    clock = [ClockReading(at("10:00:00"), at("10:00:01"), "TEST_CONTROLLED")]
    quote = DailyQuote("CN.SH.600000", "600000", "浦发银行", date(2026, 9, 21),
                       Decimal("9.00"), Decimal("9.00"), Decimal("9.00"), Decimal("9.00"), 1000, "RAW")

    class Provider:
        provider_id = "controlled-daily"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, *args, **kwargs):
            clock[0] = ClockReading(at("10:00:09"), at("10:00:10"), "TEST_CONTROLLED")
            return (quote,)

    seen = {}

    def import_snapshot(document, **kwargs):
        seen.update(document=json.loads(document), **kwargs)
        return seen

    market = ObservedPaperMarketData(("600000.SH",), lambda: clock[0])
    market.provider = Provider()
    market.bind_runtime(SimpleNamespace(import_snapshot=import_snapshot))
    market.snapshot(SimpleNamespace(task_key="slow-research"))
    assert seen["document"]["snapshot_at"] == at("10:00:10").isoformat()
    assert seen["document"]["calendar"][0]["available_at"] == at("10:00:10").isoformat()
    assert seen["cutoff"] == at("10:00:10")


def test_post_response_clock_failure_cannot_emit_backdated_evidence():
    readings = iter((ClockReading(at("15:01:58"), at("15:01:59"), "TEST_CONTROLLED"), None))
    market = ObservedPaperMarketData(("600000.SH",), lambda: next(readings))
    market.provider = SlowMinuteProvider([None])
    with pytest.raises(PaperMarketDataError, match="PAPER_CLOCK_READING_INVALID"):
        market.resolve_order(order())


def test_clock_provider_error_code_is_preserved_for_recovery_diagnostics():
    failure = RuntimeError("details are intentionally not persisted")
    failure.code = "PAPER_TRUSTED_CLOCK_STALE"

    def clock():
        raise failure

    market = ObservedPaperMarketData(("600000.SH",), clock)
    with pytest.raises(PaperMarketDataError, match="PAPER_TRUSTED_CLOCK_STALE") as caught:
        market._reading()
    assert caught.value.code == "PAPER_TRUSTED_CLOCK_STALE"


def test_provider_wide_financial_failure_rejects_outer_clock_regression():
    readings = iter((
        ClockReading(at("10:00:00"), at("10:00:00"), "TEST_CONTROLLED"),
        ClockReading(at("10:05:00"), at("10:05:00"), "TEST_CONTROLLED"),
        ClockReading(at("10:04:00"), at("10:04:00"), "TEST_CONTROLLED"),
    ))

    class Financials:
        def fetch(self, _symbols):
            raise FinancialDataError("FINANCIAL_CLOCK_REGRESSION")

    class DailyProvider:
        provider_id = "CONTROLLED_DAILY"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def fetch_daily(self, *_args, adjusted=False, **_kwargs):
            return (DailyQuote(
                "CN.SH.600000", "600000", "CONTROLLED", date(2026, 9, 21),
                Decimal("9"), Decimal("9"), Decimal("9"), Decimal("9"), 1000,
                "QFQ" if adjusted else "RAW",
            ),)

    market = ObservedPaperMarketData(
        ("600000.SH",), lambda: next(readings), financials_provider=Financials()
    )
    market.provider = DailyProvider()
    market.bind_runtime(SimpleNamespace(import_snapshot=lambda *_args, **_kwargs: None))

    with pytest.raises(PaperMarketDataError, match="PAPER_FINANCIAL_CLOCK_REGRESSION"):
        market.snapshot(SimpleNamespace(task_key="regressed-financial-failure"))
