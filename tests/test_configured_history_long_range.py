from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import pytest

from aq_next.backtest_runner import _freeze_tushare_adjustment_factors
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.backtest_history_providers import (
    BacktestHistoryProvider,
    BacktestHistoryProviderError,
)
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    MAX_RANGE_DAYS,
    MAX_ROWS,
    configured_history_cache_path,
    fetch_configured_history_rows,
)
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore


_SYMBOL = "600000"
_FETCHED_AT = "2026-10-20T00:00:00+00:00"
_DAILY_SOURCE = {
    "provider_id": "TUSHARE",
    "upstream": "TUSHARE_PRO",
    "provider_contract_id": "tushare_daily_history",
    "api_name": "daily",
}
_FACTOR_SOURCE = {
    "provider_id": "TUSHARE",
    "upstream": "TUSHARE_PRO",
    "api_name": "adj_factor",
    "contract_id": "tushare_adj_factor",
    "provider_contract_id": "tushare_adj_factor",
    "retrieved_at": _FETCHED_AT,
}


@pytest.fixture
def protected_history(tmp_path, monkeypatch):
    values = {}

    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-long-range-test-store")

    def read(store):
        return values.get(str(store.path), "")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", read)
    monkeypatch.delenv("TUSHARE_TOKEN", raising=False)
    lease = ProfileLease.acquire(tmp_path)
    try:
        settings = DataSourceSettings(tmp_path, profile_lease=lease)
        settings.save({
            "provider_id": "TUSHARE",
            "credentials": {"token": "synthetic-long-range-token"},
        })
        yield tmp_path, settings, lease
    finally:
        lease.close()


def _weekdays(start: str, end: str):
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    current = first
    while current <= last:
        if current.weekday() < 5:
            yield current.isoformat()
        current += timedelta(days=1)


def _daily_row(day: str) -> dict:
    return {
        "date": day,
        "open": Decimal("10.0"),
        "high": Decimal("10.5"),
        "low": Decimal("9.5"),
        "close": Decimal("10.0"),
        "volume": Decimal("1000"),
        "amount": Decimal("10000"),
        "provider_id": "TUSHARE",
        "fetched_at": _FETCHED_AT,
    }


def _daily_factory(captured, *, failure=None):
    class Adapter:
        def fetch_daily(self, symbol, start, end, *, adjust="raw"):
            captured.append((start, end))
            assert symbol == "600000.SH"
            assert adjust == "raw"
            call_number = len(captured)
            if failure and call_number == 2:
                if failure == "timeout":
                    error = RuntimeError("synthetic transport failure")
                    error.code = "TUSHARE_TIMEOUT"
                    raise error
            dates = list(_weekdays(start, end))
            source = {
                **_DAILY_SOURCE,
                "symbol": symbol,
                "requested_start": start,
                "requested_end": end,
            }
            if failure == "wrong_symbol" and call_number == 2:
                source["symbol"] = "000001.SZ"
            if failure == "wrong_source" and call_number == 2:
                source["upstream"] = "OTHER_SOURCE"
            if failure == "wrong_date" and call_number == 2:
                dates = [date.fromisoformat(start).replace(day=1).isoformat()]
            return {
                "rows": [_daily_row(day) for day in dates],
                "source": source,
                "missing": [],
            }

    return lambda _provider, _config, _credentials: Adapter()


def _factor_factory(captured, *, omit_dates=()):
    omitted = set(omit_dates)

    class Adapter:
        def fetch_adjustment_factors(self, symbol, start, end):
            captured.append((start, end))
            assert symbol == "600000.SH"
            rows = [
                {
                    "date": day,
                    "adj_factor": Decimal("1.25"),
                    "provider_id": "TUSHARE",
                    "fetched_at": _FETCHED_AT,
                }
                for day in _weekdays(start, end)
                if day not in omitted
            ]
            return {
                "rows": rows,
                "source": {
                    **_FACTOR_SOURCE,
                    "symbol": symbol,
                    "requested_start": start,
                    "requested_end": end,
                },
                "missing": [],
            }

    return lambda _provider, _config, _credentials: Adapter()


def _caches(root, lease):
    run_cache = BacktestHistoryCache(
        root / "data" / "backtest" / "long-range-run" / "history-cache.sqlite3",
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    source_cache = BacktestHistoryCache(
        configured_history_cache_path(root, "TUSHARE"),
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    run_cache.initialize_storage()
    source_cache.initialize_storage()
    return run_cache, source_cache


def test_runner_replenishment_splits_year_plus_lookback_then_freezes_same_factor_spans(
    protected_history,
):
    root, settings, lease = protected_history
    start, end = "2023-11-17", "2024-12-31"  # 2024-01-01 minus 45 days
    daily_calls, factor_calls = [], []
    run_cache, source_cache = _caches(root, lease)
    try:
        provider = BacktestHistoryProvider(
            run_cache,
            source="TUSHARE",
            configured_settings=settings,
            configured_adapter_factory=_daily_factory(daily_calls),
        )
        result = provider.fetch_daily(
            _SYMBOL, start, end, "raw", expected_dates=(),
        )
        assert daily_calls == [
            (start, "2024-11-16"),
            ("2024-11-17", end),
        ]
        assert result["rows"]
        assert len(result["rows"]) == len(list(_weekdays(start, end)))
        assert run_cache.daily_bar_count(_SYMBOL, "raw") == len(result["rows"])

        frozen = _freeze_tushare_adjustment_factors(
            source_cache,
            run_cache,
            _SYMBOL,
            start,
            end,
            (row["date"] for row in result["rows"]),
            settings=settings,
            adapter_factory=_factor_factory(factor_calls),
        )
        assert factor_calls == daily_calls
        assert len(frozen) == len(result["rows"])
        assert len(source_cache.read_adjustment_factors(_SYMBOL, start, end)) == len(frozen)
        assert len(run_cache.read_adjustment_factors(_SYMBOL, start, end)) == len(frozen)
    finally:
        source_cache.close()
        run_cache.close()


def test_long_factor_batch_missing_a_required_day_is_not_published(protected_history):
    root, settings, lease = protected_history
    start, end = "2023-11-17", "2024-12-31"
    daily_calls, factor_calls = [], []
    run_cache, source_cache = _caches(root, lease)
    try:
        provider = BacktestHistoryProvider(
            run_cache,
            source="TUSHARE",
            configured_settings=settings,
            configured_adapter_factory=_daily_factory(daily_calls),
        )
        result = provider.fetch_daily(
            _SYMBOL, start, end, "raw", expected_dates=(),
        )
        missing_day = result["rows"][0]["date"]
        with pytest.raises(BacktestHistoryProviderError) as caught:
            _freeze_tushare_adjustment_factors(
                source_cache,
                run_cache,
                _SYMBOL,
                start,
                end,
                (row["date"] for row in result["rows"]),
                settings=settings,
                adapter_factory=_factor_factory(
                    factor_calls, omit_dates=(missing_day,),
                ),
            )
        assert caught.value.code == "TUSHARE_ADJUSTMENT_FACTOR_MISSING"
        assert factor_calls == daily_calls
        assert source_cache.read_adjustment_factors(_SYMBOL, start, end) == ()
        assert run_cache.read_adjustment_factors(_SYMBOL, start, end) == ()
    finally:
        source_cache.close()
        run_cache.close()


@pytest.mark.parametrize("failure", ["timeout", "wrong_symbol", "wrong_source", "wrong_date"])
def test_failed_second_segment_publishes_no_partial_daily_batch(
    protected_history, failure,
):
    root, settings, lease = protected_history
    start, end = "2023-11-17", "2024-12-31"
    calls = []
    run_cache, source_cache = _caches(root, lease)
    try:
        provider = BacktestHistoryProvider(
            run_cache,
            source="TUSHARE",
            configured_settings=settings,
            configured_adapter_factory=_daily_factory(calls, failure=failure),
        )
        result = provider.fetch_daily(_SYMBOL, start, end, "raw", expected_dates=())
        # Configured-source failures retain the original explicit empty-cache
        # fallback, so an ordered later source can still fill this range.
        assert result["fallback"] is True and result["source"] == "CACHE_ONLY"
        assert result["rows"] == [] and result["write"] is None
        assert result["provider_error"] == {
            "timeout": "TUSHARE_TIMEOUT",
            "wrong_symbol": "CONFIGURED_HISTORY_SOURCE_MISMATCH",
            "wrong_source": "CONFIGURED_HISTORY_SOURCE_MISMATCH",
            "wrong_date": "CONFIGURED_HISTORY_RESPONSE_INVALID",
        }[failure]
        assert len(calls) == 2
        assert run_cache.daily_bar_count(_SYMBOL, "raw") == 0
    finally:
        source_cache.close()
        run_cache.close()


def test_total_internal_range_cap_rejects_before_owner_call(protected_history):
    root, settings, lease = protected_history
    calls = []
    run_cache, source_cache = _caches(root, lease)
    try:
        provider = BacktestHistoryProvider(
            run_cache,
            source="TUSHARE",
            configured_settings=settings,
            configured_adapter_factory=_daily_factory(calls),
        )
        # The over-cap range is rejected inside the configured helper before
        # any owner call; the Runner surface reports that refusal as the same
        # explicit empty-cache fallback envelope used for the other
        # configured-source failures in this file, with the stable code kept.
        result = provider.fetch_daily(
            _SYMBOL,
            "2020-01-01",
            (date(2020, 1, 1) + timedelta(days=366 * 6)).isoformat(),
            "raw",
            expected_dates=(),
        )
        assert result["fallback"] is True
        assert result["source"] == "CACHE_ONLY"
        assert result["provider_error"] == "CONFIGURED_HISTORY_DATE_RANGE_INVALID"
        assert result["rows"] == []
        assert result["write"] is None
        assert calls == []
        assert run_cache.daily_bar_count(_SYMBOL, "raw") == 0
    finally:
        source_cache.close()
        run_cache.close()


def test_settings_preview_keeps_single_segment_limit(protected_history):
    _root, settings, _lease = protected_history
    assert MAX_RANGE_DAYS == 366
    assert MAX_ROWS == 1000
    with pytest.raises(ConfiguredHistoryError) as caught:
        fetch_configured_history_rows(
            provider_id="TUSHARE",
            symbol=_SYMBOL,
            start="2023-01-01",
            end="2024-01-02",
            settings=settings,
            adapter_factory=lambda *_args: pytest.fail("preview range must fail before I/O"),
        )
    assert caught.value.code == "CONFIGURED_HISTORY_DATE_RANGE_INVALID"
