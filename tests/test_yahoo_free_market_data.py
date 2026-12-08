from __future__ import annotations

from datetime import date, datetime, timezone

import pandas as pd
import pytest

from aq_next.data.free_market_data import FreeMarketDataError
from aq_next.data.yahoo_free_market_data import (
    AUTO_ADJUSTMENT,
    RAW_ADJUSTMENT,
    YAHOO_FINANCE_SOURCE,
    YFINANCE_PROVIDER_CONTRACT_ID,
    YFINANCE_PROVIDER_ID,
    YahooFinanceAshareProvider,
)


class _FakeYfinance:
    def __init__(self, responses):
        self.responses = responses
        self.calls = []

    def download(self, **kwargs):
        self.calls.append(kwargs)
        response = self.responses[kwargs["tickers"]]
        if isinstance(response, BaseException):
            raise response
        return response


def _frame(
    *,
    index=None,
    open_price=10.0,
    high=11.0,
    low=9.0,
    close=10.5,
    volume=12345,
    dividends=0.0,
    splits=0.0,
    include_actions=True,
):
    if index is None:
        index = [date(2026, 9, 16)]
    data = {
        "Open": [open_price] * len(index),
        "High": [high] * len(index),
        "Low": [low] * len(index),
        "Close": [close] * len(index),
        "Adj Close": [close - 0.25] * len(index),
        "Volume": [volume] * len(index),
    }
    if include_actions:
        data["Dividends"] = [dividends] * len(index)
        data["Stock Splits"] = [splits] * len(index)
    return pd.DataFrame(data, index=index)


def _provider(response, ticker="600519.SS"):
    return YahooFinanceAshareProvider(_FakeYfinance({ticker: response}))


def test_raw_daily_request_is_explicit_about_basis_actions_and_provider_scope():
    client = _FakeYfinance({"600519.SS": _frame(dividends=0.2, splits=2.0)})
    provider = YahooFinanceAshareProvider(client)

    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-16",
        end="2026-09-17",
    )

    assert len(rows) == 1
    row = rows[0]
    call = client.calls[0]
    assert call["tickers"] == "600519.SS"
    assert call["start"] == "2026-09-16"
    assert call["end"] == "2026-09-18"  # public end is inclusive; yfinance end is exclusive
    assert call["interval"] == "1d"
    assert call["auto_adjust"] is False
    assert call["actions"] is True
    assert call["threads"] is False
    assert call["progress"] is False
    assert call["timeout"] == 10.0
    assert row.adjustment == RAW_ADJUSTMENT
    assert row.source == YAHOO_FINANCE_SOURCE
    assert row.provider_id == YFINANCE_PROVIDER_ID
    assert row.provider_contract_id == YFINANCE_PROVIDER_CONTRACT_ID
    assert row.upstream == YAHOO_FINANCE_SOURCE
    assert row.instrument_id == "CN.SH.600519"
    assert row.symbol == "600519"
    assert row.volume == 12345  # shares, not lots multiplied by 100
    assert row.source_available_at is None
    assert len(row.raw_row_sha256) == 64


def test_adjusted_prices_use_a_distinct_explicit_adjustment_label():
    client = _FakeYfinance({"000001.SZ": _frame(close=9.75)})
    provider = YahooFinanceAshareProvider(client)

    rows = provider.fetch_daily(
        ["000001.SZ"],
        begin="2026-09-16",
        end="2026-09-17",
        adjusted=True,
    )

    assert client.calls[0]["auto_adjust"] is True
    assert client.calls[0]["actions"] is True
    assert rows[0].adjustment == AUTO_ADJUSTMENT
    assert str(rows[0].close) == "9.75"


def test_shanghai_and_shenzhen_codes_map_to_yahoo_suffixes():
    client = _FakeYfinance({
        "600519.SS": _frame(),
        "000001.SZ": _frame(index=[date(2026, 9, 16)], high=13.0, close=12.5),
    })
    provider = YahooFinanceAshareProvider(client)

    rows = provider.fetch_daily(
        ("600519.SH", "000001.SZ"),
        begin="2026-09-16",
        end="2026-09-17",
    )

    assert [call["tickers"] for call in client.calls] == ["600519.SS", "000001.SZ"]
    assert {row.instrument_id for row in rows} == {"CN.SH.600519", "CN.SZ.000001"}


def test_capability_is_research_and_display_only_with_delayed_quotes():
    provider = _provider(_frame())

    assert provider.capabilities.display is True
    assert provider.capabilities.research is True
    assert provider.capabilities.paper_confirmation is False
    assert provider.capabilities.delay_label == "DELAYED_30M"
    assert "daily_ohlcv" in provider.capabilities.data_domains
    assert any("corporate_actions" in item for item in provider.capabilities.reasons)


def test_daily_datetime_index_is_converted_to_shanghai_trade_date_without_availability_time():
    utc_index = [datetime(2026, 9, 16, 17, 0, tzinfo=timezone.utc)]
    provider = _provider(_frame(index=utc_index))

    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-17",
        end="2026-09-18",
    )

    assert rows[0].trade_date == date(2026, 9, 17)
    assert rows[0].source_available_at is None


def test_public_end_date_is_inclusive_and_is_advanced_for_yfinance():
    client = _FakeYfinance({"600519.SS": _frame(index=[date(2026, 9, 17)])})
    provider = YahooFinanceAshareProvider(client)

    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-16",
        end="2026-09-17",
    )

    assert rows[0].trade_date == date(2026, 9, 17)
    assert client.calls[0]["end"] == "2026-09-18"


def test_same_day_inclusive_range_is_valid():
    client = _FakeYfinance({"600519.SS": _frame(index=[date(2026, 9, 16)])})
    provider = YahooFinanceAshareProvider(client)

    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-16",
        end="2026-09-16",
    )

    assert len(rows) == 1
    assert client.calls[0]["start"] == "2026-09-16"
    assert client.calls[0]["end"] == "2026-09-17"


def test_missing_action_columns_fail_closed():
    provider = _provider(_frame(include_actions=False))

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(
            ("600519.SH",),
            begin="2026-09-16",
            end="2026-09-17",
        )

    assert failure.value.code == "FREE_DATA_SCHEMA_CHANGED"


def test_duplicate_symbols_and_unsupported_exchange_are_rejected_before_fetch():
    client = _FakeYfinance({"600519.SS": _frame()})
    provider = YahooFinanceAshareProvider(client)

    with pytest.raises(FreeMarketDataError) as duplicate:
        provider.fetch_daily(
            ("600519.SH", "600519"),
            begin="2026-09-16",
            end="2026-09-17",
        )
    assert duplicate.value.code == "SECURITY_SCOPE_INVALID"
    assert client.calls == []

    with pytest.raises(FreeMarketDataError) as unsupported:
        provider.fetch_daily(
            ("830799.BJ",),
            begin="2026-09-16",
            end="2026-09-17",
        )
    assert unsupported.value.code == "SECURITY_ID_UNSUPPORTED"
    assert client.calls == []


@pytest.mark.parametrize(
    ("begin", "end", "expected"),
    [
        ("20260916", "2026-09-17", "FREE_DATA_DATE_INVALID"),
        ("2026-02-30", "2026-03-01", "FREE_DATA_DATE_INVALID"),
        ("2026-09-18", "2026-09-17", "FREE_DATA_DATE_RANGE_INVALID"),
        ("9999-12-30", "9999-12-31", "FREE_DATA_DATE_RANGE_INVALID"),
    ],
)
def test_dates_are_validated_before_upstream_request(begin, end, expected):
    client = _FakeYfinance({"600519.SS": _frame()})
    provider = YahooFinanceAshareProvider(client)

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(("600519.SH",), begin=begin, end=end)

    assert failure.value.code == expected
    assert client.calls == []


def test_download_exception_is_reported_without_fallback():
    client = _FakeYfinance({"600519.SS": RuntimeError("network detail")})
    provider = YahooFinanceAshareProvider(client)

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(
            ("600519.SH",),
            begin="2026-09-16",
            end="2026-09-17",
        )

    assert failure.value.code == "FREE_DATA_UPSTREAM_UNAVAILABLE"
    assert len(client.calls) == 1


def test_duplicate_daily_dates_are_rejected():
    provider = _provider(_frame(index=[date(2026, 9, 16), date(2026, 9, 16)]))

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(
            ("600519.SH",),
            begin="2026-09-16",
            end="2026-09-17",
        )

    assert failure.value.code == "FREE_DATA_DUPLICATE_ROW"


def test_fractional_share_volume_is_rejected():
    provider = _provider(_frame(volume=12345.5))

    with pytest.raises(FreeMarketDataError) as failure:
        provider.fetch_daily(
            ("600519.SH",),
            begin="2026-09-16",
            end="2026-09-17",
        )

    assert failure.value.code == "FREE_DATA_VOLUME_INVALID"


def test_injected_client_avoids_importing_optional_yfinance_package(monkeypatch):
    from aq_next.data import yahoo_free_market_data

    def unexpected_import(*_args, **_kwargs):
        pytest.fail("injected client should not import yfinance")

    monkeypatch.setattr(yahoo_free_market_data.metadata, "version", unexpected_import)
    monkeypatch.setattr(yahoo_free_market_data.importlib, "import_module", unexpected_import)
    provider = _provider(_frame())

    assert str(provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-16",
        end="2026-09-17",
    )[0].close) == "10.5"


def test_default_client_load_is_deferred_until_fetch(monkeypatch):
    from aq_next.data import yahoo_free_market_data

    loaded = []

    def unexpected_import(*_args, **_kwargs):
        loaded.append(True)
        pytest.fail("construction must not load yfinance")

    monkeypatch.setattr(yahoo_free_market_data.metadata, "version", unexpected_import)
    monkeypatch.setattr(yahoo_free_market_data.importlib, "import_module", unexpected_import)
    provider = YahooFinanceAshareProvider()

    assert provider.provider_id == YFINANCE_PROVIDER_ID
    assert loaded == []


def test_default_worker_json_row_is_revalidated_and_reconstructed(monkeypatch):
    from aq_next.data import yahoo_free_market_data

    monkeypatch.setattr(yahoo_free_market_data.metadata, "version", lambda name: "1.4.1")
    monkeypatch.setattr(
        yahoo_free_market_data,
        "_run_yahoo_worker",
        lambda request, timeout: {
            "protocol": 1,
            "status": "ok",
            "rows": [
                {
                    "instrument_id": "CN.SH.600519",
                    "symbol": "600519",
                    "name": "",
                    "trade_date": "2026-09-16",
                    "open": "10.0",
                    "high": "11.0",
                    "low": "9.0",
                    "close": "10.5",
                    "volume": 12345,
                    "adjustment": RAW_ADJUSTMENT,
                    "source": YAHOO_FINANCE_SOURCE,
                    "provider_id": YFINANCE_PROVIDER_ID,
                    "provider_contract_id": YFINANCE_PROVIDER_CONTRACT_ID,
                    "upstream": YAHOO_FINANCE_SOURCE,
                    "source_available_at": None,
                    "raw_row_sha256": "a" * 64,
                }
            ],
            "trace": {"by_ticker": {}},
        },
    )

    provider = YahooFinanceAshareProvider()
    rows = provider.fetch_daily(
        ("600519.SH",),
        begin="2026-09-16",
        end="2026-09-16",
        adjusted=False,
    )

    assert len(rows) == 1
    assert rows[0].trade_date == date(2026, 9, 16)
    assert rows[0].source_available_at is None
    assert rows[0].raw_row_sha256 == "a" * 64
    assert rows[0].adjustment == RAW_ADJUSTMENT
    assert rows[0].volume == 12345
