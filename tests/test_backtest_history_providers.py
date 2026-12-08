"""Tests for the backtest history provider (contract C2 provider layer).

Fully offline: fake transports simulate online success / failure / timeout
and fake provider rows are injected directly; no test touches the network
and every cache file lives in tmp_path, isolated from data/profile.
"""

from __future__ import annotations

from datetime import date, datetime
import json
from pathlib import Path
import sqlite3
from types import SimpleNamespace

import pytest

import _lease_support

from aq_next.data import free_market_data as fmd
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BACKTEST_DATA_GAP,
    PAPER_DATA_FUTURE_LEAK,
    BacktestHistoryDataGapError,
    BacktestHistoryProvider,
    FutureLeakMarker,
    is_future_leak,
)


SYMBOL = "600519.SH"
BEGIN = "2026-08-03"
END = "2026-08-07"


@pytest.fixture(autouse=True)
def _clear_profile_leases():
    yield
    _lease_support.clear()


def _cache(path, **kwargs):
    cache = BacktestHistoryCache(
        path, profile_lease=_lease_support.for_path(path), **kwargs
    )
    if not cache.read_only:
        cache.initialize_storage()
    return cache


def _clock(stamps: list[str]):
    it = iter(stamps)
    def _now() -> datetime:
        value = next(it, stamps[-1])
        return datetime.fromisoformat(value)
    return _now


def _fake_transport(dates: list[str] | None = None, *, fail: Exception | None = None):
    """Deterministic efinance-shaped transport (no network); records calls."""
    class _Stock:
        def __init__(self) -> None:
            self.calls = []
        def get_quote_history(self, quote_id, *, beg, end, klt, fqt,
                              suppress_error, use_id_cache, quote_id_mode):
            self.calls.append(quote_id)
            assert quote_id_mode is True
            assert quote_id == "1.600519"
            assert beg == "20260803" and end == "20260807"
            if fail is not None:
                raise fail
            return tuple({
                "日期": day, "开盘": "10.0", "最高": "11.0", "最低": "9.5",
                "收盘": "10.5", "成交量": "1000", "成交额": "10500",
                "股票名称": "Kweichow", "股票代码": "600519",
            } for day in (dates or [BEGIN, "2026-08-04", "2026-08-05",
                                    "2026-08-06", END]))
    class _Transport:
        def __init__(self) -> None:
            self.stock = _Stock()
    return _Transport()


def _fake_akshare_transport(dates: list[str] | None = None, *, close: float = 10.5):
    """Deterministic AKShare Tencent-daily-shaped transport (no network)."""
    import pandas as pd
    class _FakeAkshareTx:
        def __init__(self) -> None:
            self.calls = []
        def __call__(self, *, symbol, start_date, end_date, adjust, timeout):
            self.calls.append((symbol, start_date, end_date, adjust))
            assert start_date == "20260803" and end_date == "20260807"
            assert adjust in ("", "qfq")
            frame = pd.DataFrame([
                {"date": day, "open": 10.0, "close": close, "high": 11.0,
                 "low": 9.5, "volume": 1000.0, "amount": 10500.0}
                for day in (dates or [BEGIN, "2026-08-04", "2026-08-05",
                                      "2026-08-06", END])
            ])
            return frame if adjust == "" else frame
    return _FakeAkshareTx()


def _fake_provider(tmp_path: Path, transport, source: str = "EFINANCE",
                   stamps: list[str] | None = None) -> BacktestHistoryProvider:
    cache = _cache(tmp_path / "history-cache.sqlite3", provider_id=source)
    return BacktestHistoryProvider(
        cache, source=source,
        transport=transport,
        clock=_clock(stamps or ["2026-10-01T09:00:00+08:00"]),
    )


def _inject_rows(cache: BacktestHistoryCache, symbol: str, adjust: str,
                 dates: list[str], fetched_at: str = "2026-10-01T09:00:00+08:00") -> None:
    cache.write_daily_bars(symbol, adjust, [
        {
            "date": day, "open": 10.0, "high": 11.0, "low": 9.5, "close": 10.5,
            "volume": 1000.0, "amount": 10500.0,
            "provider_id": "EFINANCE", "fetched_at": fetched_at,
        }
        for day in dates
    ])


# -- online success: rows land in cache, second fetch hits cache ---------------


def test_online_success_writes_cache_then_cache_hit_without_repeat_request(tmp_path):
    transport = _fake_transport()
    provider = _fake_provider(tmp_path, transport)
    result = provider.fetch_daily(SYMBOL, BEGIN, END, "raw",
                                  expected_dates=["2026-08-03", "2026-08-04", END])
    assert result["source"] == "NETWORK"
    assert result["fallback"] is False
    assert result["covered"] is True and result["cache_empty"] is False
    assert result["gaps"] == []
    assert [row["date"] for row in result["rows"]] == [
        "2026-08-03", "2026-08-04", "2026-08-05", "2026-08-06", END]
    assert all(row["provider_id"] == "EFINANCE" for row in result["rows"])
    assert all(row["fetched_at"] == "2026-10-01T09:00:00+08:00"
               for row in result["rows"])
    assert result["write"] == {"written": 5, "duplicates": 0, "rejected": [], "total": 5}
    assert result["source_receipt"]["receipt_sequence"] == 1
    receipt = provider._cache.read_historical_source_receipts()[0]
    assert receipt["receipt"]["outcome"] == "SUCCESS"
    assert receipt["receipt"]["evidence_kind"] == "SDK_CANONICAL_ROW_BYTES"
    assert receipt["receipt"]["source_available_at_status"] == "UNKNOWN"
    assert receipt["receipt"]["rights_status"] == "RIGHTS_UNKNOWN"

    # Second identical fetch: served from cache, transport never re-queried.
    calls_after_first = len(transport.stock.calls)
    second = provider.fetch_daily(SYMBOL, BEGIN, END, "raw",
                                  expected_dates=["2026-08-03", END])
    assert len(transport.stock.calls) == calls_after_first  # no duplicate request
    assert second["source"] == "CACHE_ONLY"
    assert second["fallback"] is False
    assert [row["date"] for row in second["rows"]] == [r["date"] for r in result["rows"]]
    assert second["gaps"] == []


def test_replay_view_reads_same_rows_written_online(tmp_path):
    provider = _fake_provider(tmp_path, _fake_transport())
    provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    view = provider.replay_view(SYMBOL, END)
    assert [row["date"] for row in view["rows"]] == [
        "2026-08-03", "2026-08-04", "2026-08-05", "2026-08-06", END]
    assert view["from_cache"] is True and view["gap"] is False
    assert view["future_leak"] is None
    assert view["source_receipts"]["status"] == "VERIFIED"
    assert view["source_receipts"]["count"] == 1


def test_legacy_date_only_view_remains_compatible_but_strict_view_requires_receipt(
    tmp_path,
):
    provider = _fake_provider(tmp_path, _fake_transport())
    _inject_rows(provider._cache, SYMBOL, "raw", [BEGIN])

    legacy = provider.replay_view(SYMBOL, END, window=(BEGIN, END))
    strict = provider.replay_view_as_known_at(
        SYMBOL, "2026-10-01T12:00:00+08:00", window=(BEGIN, END),
        expected_dates=[BEGIN],
    )

    assert [row["date"] for row in legacy["rows"]] == [BEGIN]
    assert strict["rows"] == []
    assert strict["source_lineage"]["receipt_chain"]["status"] == "VERIFIED"
    assert strict["gaps"] == [{
        "symbol": SYMBOL, "date": BEGIN, "reason": "UNCOVERED",
    }]


def test_strict_replay_respects_bound_source_in_a_shared_cache(tmp_path):
    cache = _cache(tmp_path / "shared-history-cache.sqlite3")
    akshare = BacktestHistoryProvider(
        cache, source="AKSHARE", transport=_fake_akshare_transport([BEGIN]),
        clock=_clock(["2026-10-01T09:00:00+08:00"]),
    )
    akshare.fetch_daily(SYMBOL, BEGIN, END, "raw")

    efinance_view = BacktestHistoryProvider(cache, source="EFINANCE").replay_view_as_known_at(
        SYMBOL, "2026-10-01T12:00:00+08:00", window=(BEGIN, END),
    )
    akshare_view = akshare.replay_view_as_known_at(
        SYMBOL, "2026-10-01T12:00:00+08:00", window=(BEGIN, END),
    )

    assert efinance_view["rows"] == []
    assert [row["date"] for row in akshare_view["rows"]] == [BEGIN]


def test_strict_replay_does_not_mix_a_later_other_source_conflict(tmp_path):
    cache = _cache(tmp_path / "shared-history-cache.sqlite3")
    efinance = BacktestHistoryProvider(
        cache, source="EFINANCE", transport=_fake_transport([BEGIN]),
        clock=_clock(["2026-10-01T09:00:00+08:00"]),
    )
    akshare = BacktestHistoryProvider(
        cache, source="AKSHARE",
        transport=_fake_akshare_transport([BEGIN], close=99.5),
        clock=_clock(["2026-10-01T10:00:00+08:00"]),
    )
    efinance.fetch_daily(SYMBOL, BEGIN, END, "raw", refresh=True)
    akshare.fetch_daily(SYMBOL, BEGIN, END, "raw", refresh=True)

    stored, = cache.read_daily_bars(SYMBOL, BEGIN, BEGIN, "raw")
    efinance_view = efinance.replay_view_as_known_at(
        SYMBOL, "2026-10-01T12:00:00+08:00", window=(BEGIN, END),
    )
    akshare_view = akshare.replay_view_as_known_at(
        SYMBOL, "2026-10-01T12:00:00+08:00", window=(BEGIN, END),
    )

    assert stored["provider_id"] == "EFINANCE"
    assert stored["close"] == 10.5
    assert [row["close"] for row in efinance_view["rows"]] == [10.5]
    assert akshare_view["rows"] == []


def test_replay_view_as_known_at_requires_a_receipt_received_by_cutoff(tmp_path):
    provider = _fake_provider(
        tmp_path, _fake_transport(),
        stamps=["2026-10-01T09:00:00+08:00"],
    )
    provider.fetch_daily(SYMBOL, BEGIN, END, "raw")

    verification_calls = 0
    verify_chain = provider._cache._verify_source_receipt_chain

    def counted_verification(conn):
        nonlocal verification_calls
        verification_calls += 1
        return verify_chain(conn)

    provider._cache._verify_source_receipt_chain = counted_verification

    before_receipt = provider.replay_view_as_known_at(
        SYMBOL, "2026-09-30T23:59:59+08:00", window=(BEGIN, END),
    )
    assert verification_calls == 1
    assert before_receipt["rows"] == []
    assert before_receipt["knowledge_cutoff"] == "2026-09-30T15:59:59+00:00"

    verification_calls = 0
    after_receipt = provider.replay_view_as_known_at(
        SYMBOL, "2026-10-01T09:00:00+08:00", window=(BEGIN, END),
    )
    assert verification_calls == 1
    assert [row["date"] for row in after_receipt["rows"]] == [
        "2026-08-03", "2026-08-04", "2026-08-05", "2026-08-06", END,
    ]
    assert after_receipt["replay_identity"] == "FIRST_RECEIVED/REPLAY"
    assert (
        after_receipt["source_lineage"]["qualification_status"]
        == "NOT_ESTABLISHED"
    )
    assert after_receipt["paper_data_eligible"] is False
    assert (
        after_receipt["source_lineage"]["rows"][0]["receipt"]["rights_status"]
        == "RIGHTS_UNKNOWN"
    )


def test_replay_view_as_known_at_enforces_daily_publication_time(tmp_path):
    provider = _fake_provider(
        tmp_path, _fake_akshare_transport(), source="AKSHARE",
        stamps=["2026-08-03T09:00:00+08:00"],
    )
    provider.fetch_daily(SYMBOL, BEGIN, END, "raw")

    before_publication = provider.replay_view_as_known_at(
        SYMBOL, "2026-08-03T10:00:00+08:00", window=(BEGIN, END),
        expected_dates=[BEGIN, END],
    )
    assert before_publication["rows"] == []
    assert before_publication["gaps"] == []

    after_publication = provider.replay_view_as_known_at(
        SYMBOL, "2026-08-03T16:00:00+08:00", window=(BEGIN, END),
    )
    assert [row["date"] for row in after_publication["rows"]] == [BEGIN]
    assert after_publication["rows"][0]["volume"] == 1000.0
    assert after_publication["rows"][0]["amount"] == 10500.0


def test_real_eastmoney_response_bytes_are_kept_verbatim_in_receipt(tmp_path):
    body = {
        "rc": 0,
        "data": {
            "code": "600519", "market": 1, "name": "Kweichow",
            "klines": ["2026-08-03,10.0,10.5,11.0,9.5,1000,10500,15,5,0.5,0.2"],
        },
    }
    body_bytes = json.dumps(body, separators=(",", ":")).encode("utf-8")
    calls = []
    def get(url, **kwargs):
        calls.append((url, kwargs))
        return SimpleNamespace(
            status_code=200,
            content=body_bytes,
            raise_for_status=lambda: None,
            json=lambda: json.loads(body_bytes),
        )
    transport = fmd._VerifiedEastmoneyHistoryClient(get=get)
    provider = _fake_provider(tmp_path, transport)
    result = provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    assert result["write"]["written"] == 1
    record = provider._cache.read_historical_source_receipts()[0]
    assert record["evidence"] == body_bytes
    assert record["receipt"]["evidence_kind"] == "HTTP_RESPONSE_BYTES"
    assert record["receipt"]["http_status"] == 200
    assert record["receipt"]["query"]["url"] == fmd._EASTMONEY_HISTORY_URL
    assert record["receipt"]["query"]["params"]["secid"] == "1.600519"
    assert record["receipt"]["source_available_at"] is None
    assert calls[0][1]["verify"] is True


# -- offline fallback: same-shape rows + gaps (A2 semantics) -------------------


def test_offline_fallback_returns_same_shape_rows_and_gaps(tmp_path):
    # Round 1: online replenish succeeds and rows are durable.
    online = _fake_provider(tmp_path, _fake_transport())
    first = online.fetch_daily(SYMBOL, BEGIN, END, "raw")
    online._cache.close()

    # Round 2: fresh provider on the same cache file, network down.
    class _Down:
        class stock:
            def get_quote_history(self, *args, **kwargs):
                raise fmd.FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE", "simulated outage")
    offline = _fake_provider(tmp_path, _Down())
    second = offline.fetch_daily(SYMBOL, BEGIN, END, "raw",
                                 expected_dates=["2026-08-03", "2026-08-04", END],
                                 refresh=True)
    assert second["fallback"] is True
    assert second["source"] == "CACHE_ONLY"
    assert second["provider_error"] == "FREE_DATA_UPSTREAM_UNAVAILABLE"
    # Same-shape rows as the online round (A2: offline round is isomorphic).
    assert [r["date"] for r in second["rows"]] == [r["date"] for r in first["rows"]]
    for online_row, offline_row in zip(first["rows"], second["rows"]):
        for field in ("date", "open", "high", "low", "close", "volume",
                      "amount", "provider_id"):
            assert online_row[field] == offline_row[field]
    assert second["gaps"] == []  # full coverage: no fabricated gap day
    assert second["source_receipt"]["receipt_sequence"] == 2
    receipts = offline._cache.read_historical_source_receipts()
    assert receipts[-1]["receipt"]["outcome"] == "TRANSPORT_ERROR"
    assert receipts[-1]["evidence"] is None
    assert receipts[-1]["receipt"]["coverage_observation"] == "TRANSPORT_OUTCOME_UNOBSERVED"


def test_offline_fallback_annotates_cache_fallback_holes(tmp_path):
    # Cache holds only part of the range; network is down.
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-04", "2026-08-05"])
    cache.close()
    class _Down:
        class stock:
            def get_quote_history(self, *args, **kwargs):
                raise TimeoutError("simulated timeout")
    offline = _fake_provider(tmp_path, _Down())
    result = offline.fetch_daily(
        SYMBOL, BEGIN, END, "raw",
        expected_dates=["2026-08-03", "2026-08-04", "2026-08-05",
                        "2026-08-06", END],
        refresh=True,
    )
    assert result["fallback"] is True
    assert result["provider_error"] == "TimeoutError"
    reasons = {gap["date"]: gap["reason"] for gap in result["gaps"]}
    # No hole inside the cached span; trailing days beyond the span are
    # UNCOVERED (not fabricated), matching the B1 read_view semantics.
    assert reasons == {"2026-08-06": "UNCOVERED", END: "UNCOVERED"}
    # Successful cached rows are returned as-is; no price fabrication.
    assert [r["date"] for r in result["rows"]] == [BEGIN, "2026-08-04", "2026-08-05"]
    assert all(r["close"] == pytest.approx(10.5) for r in result["rows"])


def test_offline_fallback_hole_inside_span_marked_cache_fallback(tmp_path):
    # A hole strictly inside the cached span: NO_EVENT_CANDIDATE online,
    # CACHE_FALLBACK when the read is a fallback.
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-05"])
    cache.close()
    class _Down:
        class stock:
            def get_quote_history(self, *args, **kwargs):
                raise ConnectionError("simulated outage")
    offline = _fake_provider(tmp_path, _Down())
    result = offline.fetch_daily(
        SYMBOL, BEGIN, "2026-08-05", "raw",
        expected_dates=[BEGIN, "2026-08-04", "2026-08-05"],
        refresh=True,
    )
    reasons = {gap["date"]: gap["reason"] for gap in result["gaps"]}
    assert reasons["2026-08-04"] == "CACHE_FALLBACK"


# -- whole segment missing + empty cache: BACKTEST_DATA_GAP --------------------


def test_whole_range_missing_and_cache_empty_raises_backtest_data_gap(tmp_path):
    provider = _fake_provider(tmp_path, _fake_transport())
    empty_cache = _cache(tmp_path / "history-cache.sqlite3")
    assert empty_cache.daily_bar_count(SYMBOL, "raw") == 0
    class _NoRows:
        class stock:
            def get_quote_history(self, *args, **kwargs):
                raise fmd.FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE", "simulated outage")
    offline = _fake_provider(tmp_path, _NoRows())
    with pytest.raises(BacktestHistoryDataGapError) as excinfo:
        offline.fetch_daily(SYMBOL, BEGIN, END, "raw",
                            expected_dates=[BEGIN, END], refresh=True)
    assert excinfo.value.code == BACKTEST_DATA_GAP


def test_online_empty_response_with_empty_cache_raises_backtest_data_gap(tmp_path):
    # Source answers an empty-but-valid response: no rows, cache stays empty.
    transport = _fake_transport()
    transport.stock.get_quote_history = lambda *a, **k: ()
    provider = _fake_provider(tmp_path, transport)
    with pytest.raises(BacktestHistoryDataGapError):
        provider.fetch_daily(SYMBOL, BEGIN, END, "raw",
                             expected_dates=[BEGIN, END])
    receipt = provider._cache.read_historical_source_receipts()[0]["receipt"]
    assert receipt["outcome"] == "EMPTY_RESPONSE"
    assert receipt["coverage_observation"] == "EMPTY_RESPONSE_OBSERVED"


def test_out_of_range_response_receipt_is_retained_and_not_accepted_as_coverage(tmp_path):
    provider = _fake_provider(tmp_path, _fake_transport(dates=["2026-08-02"]))
    with pytest.raises(BacktestHistoryDataGapError):
        provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    records = provider._cache.read_historical_source_receipts()
    assert records[-1]["receipt"]["outcome"] == "OUT_OF_RANGE_RESPONSE"
    assert records[-1]["receipt"]["row_dates"] == []
    assert provider._cache.daily_bar_count(SYMBOL, "raw") == 0


# -- partial gap: successful rows + faithful gaps (no fabricated prices) ------


def test_partial_gap_returns_rows_and_gaps_faithfully(tmp_path):
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-04", "2026-08-05"])
    cache.close()
    class _Down:
        class stock:
            def get_quote_history(self, *args, **kwargs):
                raise fmd.FreeMarketDataError(
                    "FREE_DATA_UPSTREAM_UNAVAILABLE", "simulated outage")
    provider = _fake_provider(tmp_path, _Down())
    result = provider.fetch_daily(
        SYMBOL, BEGIN, END, "raw",
        expected_dates=[BEGIN, "2026-08-04", "2026-08-05", "2026-08-06", END],
        refresh=True,
    )
    assert result["covered"] is True and result["cache_empty"] is False
    assert [r["date"] for r in result["rows"]] == [BEGIN, "2026-08-04", "2026-08-05"]
    gap_days = {gap["date"] for gap in result["gaps"]}
    assert gap_days == {"2026-08-06", END}
    # Every gap carries a contract reason; no row invented for those days.
    reasons = {gap["date"]: gap["reason"] for gap in result["gaps"]}
    assert set(reasons.values()) <= {"UNCOVERED", "CACHE_FALLBACK",
                                     "NO_EVENT_CANDIDATE"}


# -- replay_view point-in-time slicing ------------------------------------------


def test_replay_view_cutoff_equals_t_contains_history_only(tmp_path):
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-04", "2026-08-05"])
    cache.close()
    provider = _fake_provider(tmp_path, _fake_transport())
    view = provider.replay_view(SYMBOL, "2026-08-04")
    assert [row["date"] for row in view["rows"]] == [BEGIN, "2026-08-04"]
    expected_cutoff = fmd.daily_bar_available_at(date(2026, 8, 4)).isoformat()
    assert view["cutoff"] == expected_cutoff
    assert is_future_leak(view) is False


def test_replay_view_window_contains_t_only_and_t_plus_one_invisible(tmp_path):
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-04", "2026-08-05", END])
    cache.close()
    provider = _fake_provider(tmp_path, _fake_transport())
    view = provider.replay_view(SYMBOL, "2026-08-04",
                                window=(BEGIN, "2026-08-04"))
    assert [row["date"] for row in view["rows"]] == [BEGIN, "2026-08-04"]
    # The in-bounds window stops at t: no leak.
    assert is_future_leak(view) is False

    # t+1 row (2026-08-05) exists in the cache but is invisible in any view
    # anchored at t, even when the window happens to name it.
    anchored = provider.replay_view(SYMBOL, "2026-08-04",
                                    window=(BEGIN, "2026-08-05"))
    assert "2026-08-05" not in {row["date"] for row in anchored["rows"]}


def test_replay_view_out_of_bounds_window_returns_decidable_marker(tmp_path):
    cache = _cache(tmp_path / "history-cache.sqlite3")
    _inject_rows(cache, SYMBOL, "raw", [BEGIN, "2026-08-04", "2026-08-05"])
    cache.close()
    provider = _fake_provider(tmp_path, _fake_transport())
    view = provider.replay_view(SYMBOL, "2026-08-04",
                                window=(BEGIN, "2026-08-05"))
    marker = view["future_leak"]
    assert isinstance(marker, FutureLeakMarker)
    assert marker.code == PAPER_DATA_FUTURE_LEAK
    assert marker.as_of_date == "2026-08-04"
    assert marker.requested_end_date == "2026-08-05"
    # Rows are still hard-sliced: the t+1 row never leaks into the payload.
    assert [row["date"] for row in view["rows"]] == [BEGIN, "2026-08-04"]
    # The marker is decidable at this layer; the HTTP refusal is B6's job.
    assert is_future_leak(view) is True
    with pytest.raises(ValueError) as excinfo:
        if is_future_leak(view):
            raise ValueError(PAPER_DATA_FUTURE_LEAK)
    assert PAPER_DATA_FUTURE_LEAK in str(excinfo.value)


def test_replay_view_begin_after_t_marks_future_leak(tmp_path):
    provider = _fake_provider(tmp_path, _fake_transport())
    view = provider.replay_view(SYMBOL, BEGIN, window=(END, END))
    assert view["future_leak"] is not None
    assert view["rows"] == []
    assert is_future_leak(view) is True


def test_is_future_leak_rejects_malformed_view(tmp_path):
    from aq_next.data.backtest_history_providers import (
        BacktestHistoryProviderError,
    )
    with pytest.raises(BacktestHistoryProviderError):
        is_future_leak(["not", "a", "mapping"])


# -- enum fail-closed: provider_id and adjust -----------------------------------


def test_source_enum_fail_closed(tmp_path):
    cache = _cache(tmp_path / "history-cache.sqlite3")
    with pytest.raises(Exception) as excinfo:
        BacktestHistoryProvider(cache, source="YAHOO")
    assert "BACKTEST_HISTORY_PROVIDER_SOURCE_INVALID" in str(excinfo.value)
    cache.close()


def test_adjust_enum_fail_closed(tmp_path):
    provider = _fake_provider(tmp_path, _fake_transport())
    with pytest.raises(Exception) as excinfo:
        provider.fetch_daily(SYMBOL, BEGIN, END, "hfq")
    assert "ADJUST_INVALID" in str(excinfo.value)
    with pytest.raises(Exception) as excinfo:
        provider.replay_view(SYMBOL, END, adjust="hfq")
    assert "ADJUST_INVALID" in str(excinfo.value)


def test_provider_id_stamped_from_source_not_transport(tmp_path):
    # The stamp comes from the configured source binding: an AKSHARE-bound
    # provider stamps AKSHARE even over a transport whose rows look identical.
    transport = _fake_akshare_transport()
    provider = _fake_provider(tmp_path, transport, source="AKSHARE")
    result = provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    assert result["source"] == "NETWORK"
    assert all(row["provider_id"] == "AKSHARE" for row in result["rows"])
    assert provider.provider_id == "AKSHARE"


def test_akshare_adjust_passthrough_into_cache_key(tmp_path):
    # adjust raw and qfq are distinct cache keys for the same symbol, and
    # both enum values pass through verbatim into the source request.
    transport = _fake_akshare_transport()
    provider = _fake_provider(tmp_path, transport, source="AKSHARE")
    provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    provider.fetch_daily(SYMBOL, BEGIN, END, "qfq")
    assert ("sh600519", "20260803", "20260807", "") in transport.calls
    assert ("sh600519", "20260803", "20260807", "qfq") in transport.calls
    cache = provider._cache
    assert cache.daily_bar_count(SYMBOL, "raw") == 5
    assert cache.daily_bar_count(SYMBOL, "qfq") == 5
    # A third same-adjust fetch is served from the in-session cache without
    # invoking the transport again.
    calls_before = len(transport.calls)
    provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    assert len(transport.calls) == calls_before


def test_bad_row_from_transport_is_rejected_not_written(tmp_path):
    transport = _fake_transport()
    def _broken(*args, **kwargs):
        return ({
            "日期": BEGIN, "开盘": "10.0", "最高": "11.0", "最低": "9.5",
            "收盘": "10.5", "成交量": "1000", "成交额": "10500",
            "股票名称": "Kweichow", "股票代码": "600519",
        }, {
            "日期": "2026-08-04", "开盘": "10.0", "最高": "11.0", "最低": "9.5",
            "收盘": "0", "成交量": "1000", "成交额": "10500",
            "股票名称": "Kweichow", "股票代码": "600519",
        })
    transport.stock.get_quote_history = _broken
    provider = _fake_provider(tmp_path, transport)
    result = provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
    # The bad row (close=0) is explicitly rejected; the good row is kept.
    assert result["write"]["written"] == 1
    assert result["write"]["rejected"] == [
        {"index": 1, "reason": "FREE_DATA_VALUE_INVALID:2026-08-04"}]
    assert [r["date"] for r in result["rows"]] == [BEGIN]


def test_write_failure_on_read_only_cache_surfaces_not_swallowed(tmp_path):
    path = tmp_path / "history-cache.sqlite3"
    initialized = _cache(path)
    initialized.close()
    cache = _cache(path, read_only=True)
    provider = BacktestHistoryProvider(
        cache,
        source="EFINANCE",
        transport=_fake_transport(),
        clock=_clock(["2026-10-01T09:00:00+08:00"]),
    )
    # A broken storage is not silently turned into a fallback: the error
    # propagates (no swallowing) and carries the storage code.
    with pytest.raises(Exception):
        provider.fetch_daily(SYMBOL, BEGIN, END, "raw")
