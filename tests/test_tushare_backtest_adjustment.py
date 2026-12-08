from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import sqlite3

import pytest

from aq_next.backtest_runner import (
    ReplayCacheMarketProvider,
    _freeze_tushare_adjustment_factors,
)
from aq_next.data.backtest_history_cache import BacktestHistoryCache
from aq_next.data.configured_history import (
    ConfiguredHistoryError,
    configured_history_cache_path,
    fetch_configured_history_adjustment_factors,
)
from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.source_settings import DataSourceSettings
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore


_SYMBOL = "600000"
_FETCHED_AT = "2026-10-20T00:00:00+00:00"
_SOURCE = {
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
        store.path.write_bytes(b"controlled-protected-test-store")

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
            "credentials": {"token": "controlled-test-token"},
        })
        yield tmp_path, settings, lease
    finally:
        lease.close()


def _factor(day: str, value: str) -> dict:
    return {
        "date": day,
        "adj_factor": Decimal(value),
        "provider_id": "TUSHARE",
        "fetched_at": _FETCHED_AT,
    }


def _adapter_factory(factors):
    class Adapter:
        def fetch_adjustment_factors(self, symbol, start, end):
            assert symbol == "600000.SH"
            assert start == "2026-01-04"
            assert end == "2026-01-06"
            return {
                "rows": [dict(row) for row in factors],
                "source": dict(_SOURCE),
                "missing": [],
            }

    return lambda _provider_id, _config, _credentials: Adapter()


def _bar(day: str, price: str, volume: int) -> dict:
    value = float(price)
    return {
        "date": day,
        "open": value,
        "high": value + 0.5,
        "low": value - 0.5,
        "close": value,
        "volume": volume,
        "amount": value * volume,
        "provider_id": "TUSHARE",
        "fetched_at": _FETCHED_AT,
    }


def _run_and_source_caches(root, lease):
    source_cache = BacktestHistoryCache(
        configured_history_cache_path(root, "TUSHARE"),
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    run_cache = BacktestHistoryCache(
        root / "data" / "backtest" / "adjustment-run" / "history-cache.sqlite3",
        profile_lease=lease,
        provider_id="TUSHARE",
    )
    source_cache.initialize_storage()
    run_cache.initialize_storage()
    bars = [
        _bar("2026-01-04", "20", 100),
        _bar("2026-01-05", "10", 200),
        _bar("2026-01-06", "5", 300),
    ]
    source_cache.write_daily_bars(_SYMBOL, "raw", bars)
    run_cache.write_daily_bars(_SYMBOL, "raw", bars)
    return source_cache, run_cache, bars


def _freeze_factors(root, settings, lease, factors):
    source_cache, run_cache, bars = _run_and_source_caches(root, lease)
    frozen = _freeze_tushare_adjustment_factors(
        source_cache,
        run_cache,
        _SYMBOL,
        "2026-01-04",
        "2026-01-06",
        (row["date"] for row in bars),
        settings=settings,
        adapter_factory=_adapter_factory(factors),
    )
    return source_cache, run_cache, bars, frozen


def _provider(cache, moment):
    return ReplayCacheMarketProvider(
        cache,
        (_SYMBOL,),
        lambda: moment,
    )


def test_original_replay_freezes_raw_factors_and_adjusts_research_prices_only(
    protected_history,
):
    root, settings, lease = protected_history
    source_cache, run_cache, bars, frozen = _freeze_factors(
        root,
        settings,
        lease,
        [_factor("2026-01-04", "1"), _factor("2026-01-05", "2"), _factor("2026-01-06", "4")],
    )
    try:
        assert [row["adj_factor"] for row in frozen] == ["1", "2", "4"]
        assert [row["contract_id"] for row in run_cache.read_adjustment_factors(
            _SYMBOL, "2026-01-04", "2026-01-06",
        )] == ["tushare_adj_factor"] * 3
        with sqlite3.connect(run_cache.path) as connection:
            schema = BacktestHistoryCache.verify_readonly_connection(connection)
        assert schema["schema_variant"] == (
            "V1_ADDITIVE_SOURCE_RECEIPTS_AND_ADJUSTMENT_FACTORS"
        )

        moment = datetime.fromisoformat("2026-01-06T15:30:00+08:00")
        provider = _provider(run_cache, moment)
        raw = provider.fetch_daily(
            (_SYMBOL,), begin="2026-01-04", end="2026-01-06", adjusted=False,
        )
        research = provider.fetch_daily(
            (_SYMBOL,), begin="2026-01-04", end="2026-01-06", adjusted=True,
        )
        assert [quote.close for quote in raw] == [Decimal("20.0"), Decimal("10.0"), Decimal("5.0")]
        assert [
            (quote.open, quote.high, quote.low, quote.close)
            for quote in research
        ] == [
            (Decimal("5.0"), Decimal("5.125"), Decimal("4.875"), Decimal("5.0")),
            (Decimal("5.00"), Decimal("5.25"), Decimal("4.75"), Decimal("5.00")),
            (Decimal("5.0"), Decimal("5.5"), Decimal("4.5"), Decimal("5.0")),
        ]
        assert [quote.volume for quote in raw] == [100, 200, 300]
        assert [quote.volume for quote in research] == [100, 200, 300]
        stored_raw = run_cache.read_daily_bars(_SYMBOL, "2026-01-04", "2026-01-06", "raw")
        assert [row["amount"] for row in stored_raw] == [2000.0, 2000.0, 1500.0]
        assert run_cache.read_daily_bars(_SYMBOL, "2026-01-04", "2026-01-06", "qfq") == ()
    finally:
        source_cache.close()
        run_cache.close()


def test_later_factor_does_not_change_an_earlier_replay_cutoff(protected_history):
    root, settings, lease = protected_history
    source_cache, run_cache, _bars, _frozen = _freeze_factors(
        root,
        settings,
        lease,
        [_factor("2026-01-04", "1"), _factor("2026-01-05", "2"), _factor("2026-01-06", "40")],
    )
    try:
        provider = _provider(
            run_cache,
            datetime.fromisoformat("2026-01-05T15:30:00+08:00"),
        )
        research = provider.fetch_daily(
            (_SYMBOL,), begin="2026-01-04", end="2026-01-05", adjusted=True,
        )
        assert [quote.close for quote in research] == [Decimal("10.0"), Decimal("10.0")]
    finally:
        source_cache.close()
        run_cache.close()


def test_missing_factor_for_visible_raw_row_fails_closed(protected_history):
    root, settings, lease = protected_history
    source_cache, run_cache, bars = _run_and_source_caches(root, lease)
    try:
        source_cache.write_adjustment_factors(
            _SYMBOL,
            [dict(_factor("2026-01-04", "1"), **{
                "upstream": _SOURCE["upstream"],
                "api_name": _SOURCE["api_name"],
                "contract_id": _SOURCE["contract_id"],
                "provider_contract_id": _SOURCE["provider_contract_id"],
                "retrieved_at": _SOURCE["retrieved_at"],
            })],
        )
        run_cache.write_adjustment_factors(
            _SYMBOL,
            source_cache.read_adjustment_factors(_SYMBOL, "2026-01-04", "2026-01-04"),
        )
        provider = _provider(
            run_cache,
            datetime.fromisoformat("2026-01-05T15:30:00+08:00"),
        )
        with pytest.raises(FreeMarketDataError) as caught:
            provider.fetch_daily(
                (_SYMBOL,), begin="2026-01-04", end="2026-01-05", adjusted=True,
            )
        assert getattr(caught.value, "code", None) == "TUSHARE_ADJUSTMENT_FACTOR_MISSING"
    finally:
        source_cache.close()
        run_cache.close()


@pytest.mark.parametrize(
    "factors,code",
    [
        ([_factor("2026-01-04", "1"), _factor("2026-01-04", "2")], "TUSHARE_ADJUSTMENT_FACTOR_DUPLICATE"),
        ([_factor("2026-01-04", "0")], "CONFIGURED_HISTORY_ADJUSTMENT_FACTOR_RESPONSE_INVALID"),
    ],
)
def test_duplicate_or_nonpositive_factor_response_fails_closed(
    protected_history, factors, code,
):
    _root, settings, _lease = protected_history
    with pytest.raises(ConfiguredHistoryError) as caught:
        fetch_configured_history_adjustment_factors(
            provider_id="TUSHARE",
            symbol=_SYMBOL,
            start="2026-01-04",
            end="2026-01-06",
            settings=settings,
            adapter_factory=_adapter_factory(factors),
        )
    assert caught.value.code == code
