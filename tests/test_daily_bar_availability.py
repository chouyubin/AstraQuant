"""A daily bar must not be knowable before its own session has closed.

The REAL BUY evidence used a snapshot whose run-day row read
``trade_date 2026-09-17 ... close 9.06 ... available_at 2026-09-17T14:50``: the
day's closing price, stamped as knowable at 14:50, before the 15:00 close.  The
provider stamped every price row with the snapshot instant, so the knowledge
cutoff -- which compares ``available_at`` against the cutoff -- could never fire
for the one row it most needed to catch.

These tests hold the corrected semantics: a bar carries its own publication
time, the cutoff guard actually excludes an unclosed session, and the research
path does not request one in the first place.
"""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

import pytest

from aq_next.data.free_market_data import (
    DAILY_PUBLICATION_TIME,
    DailyQuote,
    EfinanceAshareProvider,
    daily_bar_available_at,
    latest_available_trade_date,
)
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.snapshots import SnapshotStatus, SnapshotStore, SourceOrigin
from aq_next.persistence.ledger import ClockReading

SHANGHAI = timezone(timedelta(hours=8))
RUN_DAY = date(2026, 9, 17)
PRIOR_DAY = date(2026, 9, 16)


def _instant(text: str) -> datetime:
    return datetime.fromisoformat(text)


def test_a_daily_bar_is_available_from_its_own_publication_time():
    assert daily_bar_available_at(RUN_DAY) == _instant("2026-09-17T15:05:00+08:00")
    assert DAILY_PUBLICATION_TIME.hour == 15


def test_only_a_closed_session_counts_as_published():
    # Before the close the run day's bar is not out; from publication it is.
    assert latest_available_trade_date(_instant("2026-09-17T14:50:00+08:00")) == PRIOR_DAY
    assert latest_available_trade_date(_instant("2026-09-17T15:04:59+08:00")) == PRIOR_DAY
    assert latest_available_trade_date(_instant("2026-09-17T15:05:00+08:00")) == RUN_DAY
    assert latest_available_trade_date(_instant("2026-09-17T18:00:00+08:00")) == RUN_DAY


def _quote(trade_date: date) -> DailyQuote:
    return DailyQuote(
        instrument_id="CN.SH.600000", symbol="600000", name="浦发银行",
        trade_date=trade_date, open=Decimal("9.00"), high=Decimal("9.20"),
        low=Decimal("8.90"), close=Decimal("9.06"), volume=1000,
        adjustment="RAW_EFINANCE_FQT0",
    )


def _document(trade_dates, *, observed_at: datetime) -> bytes:
    quotes = tuple(_quote(day) for day in trade_dates)
    return EfinanceAshareProvider.snapshot_document(
        quotes, quotes,
        snapshot_id="availability-test", revision_id="r1",
        snapshot_at=observed_at, observed_at=observed_at,
    )


def test_a_price_row_carries_its_own_availability_not_the_snapshot_instant():
    import json

    observed_at = _instant("2026-09-17T18:00:00+08:00")
    document = json.loads(_document([RUN_DAY], observed_at=observed_at))
    rows = document["prices"]["raw"]
    assert [row["available_at"] for row in rows] == ["2026-09-17T15:05:00+08:00"]
    assert document["snapshot_at"] == observed_at.isoformat()


def test_explicit_research_scope_bounds_real_provider_requests_and_import(tmp_path, *, isolated_profile_lease_factory):
    """A 129-symbol authority can fetch/import evidence for only the picked pair."""
    from types import SimpleNamespace

    at = _instant("2026-09-17T18:00:00+08:00")
    authorized = tuple(f"{600000 + index:06d}.SH" for index in range(129))
    selected = (authorized[127], authorized[128])

    class RecordingProvider:
        provider_id = "CONTROLLED_SCOPE"
        snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

        def __init__(self):
            self.requests = []

        def fetch_daily(self, symbols, *, begin, end, adjusted=False):
            self.requests.append((tuple(symbols), adjusted))
            return tuple(
                DailyQuote(
                    instrument_id=f"CN.SH.{symbol[:6]}", symbol=symbol,
                    name=f"controlled-{symbol[:6]}", trade_date=PRIOR_DAY,
                    open=Decimal("9.00"), high=Decimal("9.20"),
                    low=Decimal("8.90"), close=Decimal("9.06"),
                    volume=1000,
                    adjustment="EFINANCE_FQT1" if adjusted else "RAW_EFINANCE_FQT0",
                )
                for symbol in symbols
            )

    provider = RecordingProvider()
    store = SnapshotStore(tmp_path / "scoped-snapshots", profile_lease=isolated_profile_lease_factory(tmp_path))
    market = ObservedPaperMarketData(
        authorized, lambda: ClockReading(at, at, "TEST_CONTROLLED"),
        scoped_snapshots=True,
    )
    market.provider = provider
    market.bind_runtime(SimpleNamespace(import_snapshot=lambda raw, *, cutoff, **kwargs:
        store.import_json(raw, knowledge_cutoff=cutoff, **kwargs)))

    snapshot = market.snapshot(SimpleNamespace(task_key="bounded-scope"), symbols=selected)

    assert provider.requests == [(selected, False), (selected, True)]
    assert {row.instrument_id for row in snapshot.raw_prices} == {
        "CN.SH." + symbol[:6] for symbol in selected
    }
    assert len(snapshot.raw_prices) == 2


@pytest.mark.parametrize("scope", [(), ("600000.SH",) * 2,
                                    tuple(f"{600000 + index:06d}.SH" for index in range(9)),
                                    ("600999.SH",)])
def test_explicit_research_scope_rejects_empty_duplicate_oversized_or_unauthorized(scope):
    at = _instant("2026-09-17T18:00:00+08:00")
    market = ObservedPaperMarketData(
        ("600000.SH",), lambda: ClockReading(at, at, "TEST_CONTROLLED"),
        scoped_snapshots=True,
    )
    expected = "PAPER_DATA_SYMBOL_SCOPE_UNAUTHORIZED" if scope == ("600999.SH",) else "PAPER_DATA_SYMBOL_SCOPE_INVALID"
    with pytest.raises(Exception) as error:
        market._request_symbols(scope)
    assert getattr(error.value, "code", None) == expected


def test_the_cutoff_guard_now_excludes_a_session_that_had_not_closed(tmp_path, *, isolated_profile_lease_factory):
    """The row is refused rather than quietly admitted.

    A snapshot is BLOCKED when it carries any issue, so an unclosed row is not
    something a caller can accidentally keep -- which is why the research path
    clamps its request instead of relying on this to be forgiving.
    """
    observed_at = _instant("2026-09-17T18:00:00+08:00")
    document = _document([PRIOR_DAY, RUN_DAY], observed_at=observed_at)
    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(
        document,
        knowledge_cutoff=_instant("2026-09-17T14:50:00+08:00"),
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    assert snapshot.status is SnapshotStatus.BLOCKED
    codes = {issue.code for issue in snapshot.issues}
    assert "FUTURE_DATA_EXCLUDED" in codes
    assert all(row.trade_date != RUN_DAY for row in snapshot.raw_prices)
    assert any(row.trade_date == PRIOR_DAY for row in snapshot.raw_prices)

    # The same document at a cutoff after publication carries no availability
    # issue and does keep the row.  The snapshot is still BLOCKED, because the
    # free provider ships no equity-event responses -- a separate, pre-existing
    # condition that tests/test_free_market_data.py already pins.
    later = SnapshotStore(tmp_path / "imports2", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(
        document,
        knowledge_cutoff=_instant("2026-09-17T18:00:00+08:00"),
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    later_codes = {issue.code for issue in later.issues}
    assert "FUTURE_DATA_EXCLUDED" not in later_codes, later_codes
    assert any(row.trade_date == RUN_DAY for row in later.raw_prices)


class _RecordingProvider:
    """Serves any requested range and records what was asked for."""

    provider_id = "recording@test"
    snapshot_document = staticmethod(EfinanceAshareProvider.snapshot_document)

    def __init__(self, available: tuple[date, ...]) -> None:
        self.available = available
        self.requests: list[tuple[str, str]] = []

    def fetch_daily(self, symbols, *, begin, end, adjusted=False):
        del symbols, adjusted
        self.requests.append((str(begin), str(end)))
        return tuple(_quote(day) for day in self.available if str(begin) <= day.isoformat() <= str(end))


def _market(provider, at: datetime) -> ObservedPaperMarketData:
    reading = ClockReading(at, at + timedelta(seconds=1), "TEST_CONTROLLED")
    market = ObservedPaperMarketData(("600000.SH",), lambda: reading)
    market.provider = provider
    return market


def test_research_before_the_close_never_requests_the_unclosed_session():
    provider = _RecordingProvider((PRIOR_DAY, RUN_DAY))
    market = _market(provider, _instant("2026-09-17T14:50:00+08:00"))

    raw, adjusted = market._daily(_instant("2026-09-17T14:50:00+08:00"))

    assert provider.requests, "the provider must be asked for daily data"
    assert all(end == "2026-09-16" for _begin, end in provider.requests), provider.requests
    assert {row.trade_date for row in raw} == {PRIOR_DAY}
    assert {row.trade_date for row in adjusted} == {PRIOR_DAY}


def test_research_after_publication_does_include_the_closed_session():
    provider = _RecordingProvider((PRIOR_DAY, RUN_DAY))
    market = _market(provider, _instant("2026-09-17T18:00:00+08:00"))

    raw, _adjusted = market._daily(_instant("2026-09-17T18:00:00+08:00"))

    assert all(end == "2026-09-17" for _begin, end in provider.requests), provider.requests
    assert {row.trade_date for row in raw} == {PRIOR_DAY, RUN_DAY}


def test_a_weekend_request_simply_yields_no_extra_rows():
    """The clamp does not consult a calendar, so a non-trading day must be harmless."""
    provider = _RecordingProvider((PRIOR_DAY,))
    market = _market(provider, _instant("2026-09-19T10:00:00+08:00"))

    raw, _adjusted = market._daily(_instant("2026-09-19T10:00:00+08:00"))

    assert {row.trade_date for row in raw} == {PRIOR_DAY}


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(pytest.main([__file__, "-q"]))
