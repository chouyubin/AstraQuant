"""PIT regression tests at the observed-market-data replay boundary."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import json
from pathlib import Path
from types import SimpleNamespace

from aq_next.backtest_replay import ReplayBacktestClock
from aq_next.data.free_market_data import DailyQuote, EfinanceAshareProvider
from aq_next.data.observed_financials import ENDPOINT, FinancialHttpResponse
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotStore
from aq_next.data.trading_calendar import GRADE_SYNTHETIC_TEST, build_calendar
from aq_next.persistence.ledger import ClockReading


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
INSTRUMENT_ID = "CN.SH.600519"
SYMBOL = "600519.SH"
TRADE_DATE = date(2026, 9, 21)
LOGICAL_AS_OF = datetime(2026, 9, 22, 10, 0, tzinfo=SHANGHAI)
CURRENT_RESPONSE_AT = datetime(2026, 10, 4, 12, 0, tzinfo=SHANGHAI)


def _calendar():
    return build_calendar(
        days=("2026-09-21", "2026-09-22", "2026-09-23"),
        market="CN-SH-SZ",
        calendar_id="pit-replay-financial-clock-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-04T12:00:00+08:00",
    )


def _quote(*, adjusted: bool) -> DailyQuote:
    return DailyQuote(
        instrument_id=INSTRUMENT_ID,
        symbol=SYMBOL,
        name="fixture",
        trade_date=TRADE_DATE,
        open=Decimal("10.00"),
        high=Decimal("10.50"),
        low=Decimal("9.50"),
        close=Decimal("10.25"),
        volume=100_000,
        adjustment="EFINANCE_FQT1" if adjusted else "RAW_EFINANCE_FQT0",
    )


class _DailyProvider:
    provider_id = "CONTROLLED-DAILY"
    snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

    def fetch_daily(self, _symbols, *, adjusted=False, **_kwargs):
        return (_quote(adjusted=adjusted),)

    def fetch_intraday(self, _symbols, **_kwargs):
        return ({
            "instrument_id": INSTRUMENT_ID,
            "event_time": "2026-09-22 10:00:00",
            "open": "10.00",
            "high": "10.00",
            "low": "10.00",
            "close": "10.00",
            "volume": 100,
        },)


class _CurrentOctoberTransport:
    """Return a valid current response while recording its actual fetch time."""

    def __init__(self):
        self.calls: list[datetime] = []

    def __call__(self, url, _params, *, deadline_monotonic):
        del deadline_monotonic
        assert url == ENDPOINT
        self.calls.append(CURRENT_RESPONSE_AT)
        row = {
            "SECUCODE": SYMBOL,
            "SECURITY_CODE": "600519",
            "REPORT_DATE": "2026-06-30 00:00:00",
            "NOTICE_DATE": "2026-08-30 00:00:00",
            "UPDATE_DATE": "2026-08-30 00:00:00",
            "TOTALOPERATEREVE": "1000.00",
            "PARENTNETPROFIT": "100.00",
        }
        body = json.dumps({
            "success": True,
            "code": 0,
            "result": {"data": [row]},
        }).encode("utf-8")
        return FinancialHttpResponse(200, {}, body, url)


def test_replay_consumer_never_stamps_current_financial_response_with_logical_time(
    tmp_path: Path, monkeypatch, isolated_profile_lease_factory,
):
    """A Sep replay cutoff cannot make an Oct F10 response historically known."""
    import aq_next.data.observed_financials as financials_module

    current_transport = _CurrentOctoberTransport()
    monkeypatch.setattr(
        financials_module,
        "RequestsFinancialTransport",
        lambda **_kwargs: current_transport,
    )
    replay_clock = ReplayBacktestClock(
        start=LOGICAL_AS_OF,
        calendar=_calendar(),
        clock_speed=1,
        time_source=lambda: 1.0,
    )
    market = ObservedPaperMarketData(
        (SYMBOL,), replay_clock, provider_factories=(_DailyProvider,),
    )

    assert market.probe()
    assert market._financials_provider is None
    assert current_transport.calls == []

    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "snapshots", profile_lease=profile_lease)
    market.bind_runtime(SimpleNamespace(
        import_snapshot=lambda raw, *, cutoff, **kwargs: store.import_json(
            raw, knowledge_cutoff=cutoff, **kwargs
        ),
    ))
    snapshot = market.snapshot(SimpleNamespace(task_key="replay-pit-wall-clock"))

    assert snapshot.knowledge_cutoff.date() == LOGICAL_AS_OF.date()
    assert snapshot.financials == ()
    assert current_transport.calls == []
    assert "FINANCIALS_MISSING" in snapshot.source.research_input_issues
    assert any(issue.code == "FINANCIALS_MISSING" for issue in snapshot.issues)


def test_trusted_current_path_still_fetches_financials(
    tmp_path: Path, monkeypatch, isolated_profile_lease_factory,
):
    """A non-replay clock retains normal current-response collection."""
    import aq_next.data.observed_financials as financials_module

    current_transport = _CurrentOctoberTransport()
    monkeypatch.setattr(
        financials_module,
        "RequestsFinancialTransport",
        lambda **_kwargs: current_transport,
    )
    current = CURRENT_RESPONSE_AT
    market = ObservedPaperMarketData(
        (SYMBOL,),
        lambda: ClockReading(current, current, "TEST_TRUSTED_CLOCK"),
        provider_factories=(_DailyProvider,),
    )
    assert market.probe()
    assert market._financials_provider is not None

    profile_lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "snapshots", profile_lease=profile_lease)
    market.bind_runtime(SimpleNamespace(
        import_snapshot=lambda raw, *, cutoff, **kwargs: store.import_json(
            raw, knowledge_cutoff=cutoff, **kwargs
        ),
    ))
    snapshot = market.snapshot(SimpleNamespace(task_key="current-financial-fetch"))

    assert current_transport.calls == [CURRENT_RESPONSE_AT]
    assert len(snapshot.financials) == 1
    assert snapshot.financials[0].available_at == CURRENT_RESPONSE_AT
