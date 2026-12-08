from datetime import datetime, timedelta, timezone

import pytest
import _lease_support

from aq_next.backtest_runner import ReplayCacheMarketProvider
from aq_next.data import free_market_data as fmd
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryProvider,
    BacktestHistoryProviderError,
    is_future_leak,
)
from aq_next.data.trading_calendar import SHANGHAI


SYMBOL = "600519.SH"


@pytest.fixture(autouse=True)
def _clear_test_leases():
    yield
    _lease_support.clear()


def _row(day, fetched_at=None):
    value = {
        "date": day,
        "open": 10.0,
        "high": 11.0,
        "low": 9.5,
        "close": 10.5,
        "volume": 1000.0,
        "amount": 10500.0,
        "provider_id": "EFINANCE",
    }
    if fetched_at is not None:
        value["fetched_at"] = fetched_at
    return value


def _cache(tmp_path):
    cache = BacktestHistoryCache(
        tmp_path / "history-cache.sqlite3",
        profile_lease=_lease_support.at(tmp_path),
        provider_id="EFINANCE",
    )
    cache.initialize_storage()
    return cache


def _seed_receipt(cache, day, acquired_at, *, adjust="raw"):
    class _Stock:
        def get_quote_history(self, _quote_id, *, beg, end, **_kwargs):
            return tuple({
                "日期": selected,
                "开盘": "10.0", "最高": "11.0", "最低": "9.5",
                "收盘": "10.5", "成交量": "1000", "成交额": "10500",
                "股票名称": "Kweichow", "股票代码": "600519",
            } for selected in (day,)
                if beg <= selected.replace("-", "") <= end)

    class _Transport:
        stock = _Stock()

    source = BacktestHistoryProvider(
        cache,
        source="EFINANCE",
        transport=_Transport(),
        clock=lambda: datetime.fromisoformat(acquired_at),
    )
    source.fetch_daily("600519", day, day, adjust, refresh=True)


def _provider(cache, at):
    return ReplayCacheMarketProvider(
        cache,
        (SYMBOL,),
        lambda: datetime.fromisoformat(at),
    )


@pytest.mark.parametrize("adjustment", ["raw", "qfq"])
def test_replay_withholds_receipts_acquired_after_its_clock_cutoff(tmp_path, adjustment):
    cache = _cache(tmp_path)
    _seed_receipt(cache, "2026-09-30", "2026-10-11T09:00:00+08:00", adjust=adjustment)
    provider = _provider(cache, "2026-10-01T10:00:00+08:00")

    quotes, as_of = provider._quote_rows((SYMBOL,), adjusted=adjustment == "qfq")

    assert as_of == "2026-10-01"
    assert quotes == ()


def test_runner_replay_does_not_treat_unreceipted_legacy_rows_as_visible(tmp_path):
    cache = _cache(tmp_path)
    cache.write_daily_bars("600519", "raw", [_row("2026-09-30")])
    provider = _provider(cache, "2026-10-01T10:00:00+08:00")

    with pytest.raises(fmd.FreeMarketDataError) as caught:
        provider.fetch_daily((SYMBOL,), begin="2026-09-30", end="2026-09-30")

    assert caught.value.code == "FREE_DATA_EMPTY"


def test_replay_refuses_same_day_daily_bar_before_policy_publication_time():
    cutoff = datetime(2026, 10, 1, 15, 4, 59, 999999, tzinfo=SHANGHAI).isoformat()
    view = {
        "future_leak": None,
        "as_of_date": "2026-10-01",
        "cutoff": fmd.daily_bar_available_at(datetime(2026, 10, 1).date()).isoformat(),
        "knowledge_cutoff": cutoff,
        "rows": [_row("2026-10-01", "2026-10-01T09:00:00+08:00")],
    }

    assert is_future_leak(view) is True


def test_replay_withholds_same_day_bar_until_daily_publication_policy(tmp_path):
    cache = _cache(tmp_path)
    _seed_receipt(cache, "2026-09-30", "2026-10-01T08:00:00+08:00")
    _seed_receipt(cache, "2026-10-01", "2026-10-01T09:00:00+08:00")
    provider = _provider(cache, "2026-10-01T10:00:00+08:00")

    quotes, as_of = provider._quote_rows((SYMBOL,), adjusted=False)

    assert as_of == "2026-10-01"
    assert [quote.trade_date.isoformat() for quote in quotes] == ["2026-09-30"]


def test_daily_bar_at_exact_publication_boundary_is_available():
    boundary = fmd.daily_bar_available_at(datetime(2026, 10, 1).date())

    assert is_future_leak({
        "as_of_date": "2026-10-01",
        "cutoff": boundary.isoformat(),
        "knowledge_cutoff": boundary.isoformat(),
        "rows": [_row("2026-10-01", "2026-10-11T09:00:00+08:00")],
    }) is False


def test_replay_view_requires_timezone_on_knowledge_cutoff():
    with pytest.raises(BacktestHistoryProviderError) as caught:
        is_future_leak({
            "as_of_date": "2026-10-01",
            "knowledge_cutoff": "2026-10-01T10:00:00",
            "rows": [],
        })

    assert caught.value.code == "BACKTEST_HISTORY_PROVIDER_KNOWLEDGE_TIME_INVALID"


def test_replay_view_with_rows_or_time_control_requires_as_of_date():
    with pytest.raises(BacktestHistoryProviderError) as caught:
        is_future_leak({
            "knowledge_cutoff": "2026-10-01T10:00:00+08:00",
            "rows": [_row("2026-09-30", "2026-09-30T16:00:00+08:00")],
        })

    assert caught.value.code == "BACKTEST_HISTORY_PROVIDER_VIEW_INVALID"


def test_daily_cutoff_uses_timezone_normalized_instant_comparison():
    boundary = fmd.daily_bar_available_at(datetime(2026, 10, 1).date())
    same_instant_other_offset = boundary.astimezone(
        timezone(timedelta(hours=9))
    ).isoformat()

    assert is_future_leak({
        "as_of_date": "2026-10-01",
        "cutoff": same_instant_other_offset,
        "rows": [],
    }) is False


