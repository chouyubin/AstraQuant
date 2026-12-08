"""Controlled SDK row retention; no external requests or source-rights claims."""

from contextlib import nullcontext
from datetime import date, datetime
from decimal import Decimal
import hashlib
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.baostock_free_market_data import BaoStockAshareProvider, _BAOSTOCK_FIELDS
from aq_next.data.free_market_data import FreeMarketDataError, canonical_row_sha256
from aq_next.data.hithink_contract import HistoricalPriceBar, HistoricalPriceResponse
from aq_next.data.hithink_free_market_data import HithinkAshareProvider
from aq_next.data.yahoo_free_market_data import YahooFinanceAshareProvider, _worker_quote_payload


@pytest.mark.parametrize("eastmoney", [False, True])
def test_akshare_retains_original_whitelisted_row_and_actual_upstream(eastmoney):
    source = (
        {"股票代码": "920001", "股票名称": "fixture", "日期": "2026-10-08",
         "开盘": 10, "最高": 12, "最低": 9, "收盘": 11, "成交量": 23,
         "成交额": 25300, "换手率": 0.5}
        if eastmoney else
        {"date": "2026-10-08", "open": 10, "high": 12, "low": 9, "close": 11,
         "volume": 2300, "amount": 25300, "turnover": 0.005}
    )
    # Unexpected SDK metadata must never be archived with market fields.
    source["authorization"] = "controlled-secret-sentinel"
    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace(
        stock_zh_a_hist=lambda **kwargs: pd.DataFrame([source]),
        stock_zh_a_hist_tx=lambda **kwargs: pd.DataFrame([source]),
    )
    quote, = provider.fetch_daily(
        ("920001.BJ" if eastmoney else "600519.SH",), begin="20261008", end="20261008",
    )
    retained = json.loads(quote.source_row_json)
    assert retained == {key: value for key, value in source.items() if key != "authorization"}
    assert "controlled-secret-sentinel" not in quote.source_row_json
    assert quote.raw_row_sha256 == canonical_row_sha256(source)
    assert quote.upstream == ("EASTMONEY" if eastmoney else "TENCENT")
    assert quote.volume == 2300
    assert quote.turnover_rate_pct == Decimal("0.5")
    assert retained["成交量" if eastmoney else "volume"] == (23 if eastmoney else 2300)
    assert quote.source_response is None


def test_baostock_retains_original_selected_sdk_fields_without_synthetic_body():
    source = dict(zip(_BAOSTOCK_FIELDS, (
        "2026-10-08", "sh.600519", "10", "12", "9", "11", "9.5", "2300",
        "25300", "3", "0.5", "1", "1.2", "0",
    )))
    iterator = iter([list(source.values())])
    result = SimpleNamespace(fields=list(_BAOSTOCK_FIELDS), error_code="0")

    def next_row():
        result.current = next(iterator, None)
        return result.current is not None

    result.next = next_row
    result.get_row_data = lambda: result.current
    client = SimpleNamespace(
        login=lambda: SimpleNamespace(error_code="0"),
        logout=lambda: SimpleNamespace(error_code="0"),
        query_history_k_data_plus=lambda *args, **kwargs: result,
    )
    budget = SimpleNamespace(session=lambda **kwargs: nullcontext(SimpleNamespace(
        before_network_call=lambda **kwargs: None, finish=lambda: None,
    )))
    quote, = BaoStockAshareProvider(client=client, _request_budget=budget).fetch_daily(
        ("600519.SH",), begin="2026-10-08", end="2026-10-08",
    )
    assert json.loads(quote.source_row_json) == source
    assert hashlib.sha256(quote.source_row_json.encode()).hexdigest() == quote.raw_row_sha256
    assert quote.volume == 2300
    assert quote.source_response is None


def _yahoo_quote(*, adjusted=False):
    frame = pd.DataFrame({
        "Open": [10.0], "High": [12.0], "Low": [9.0], "Close": [11.0],
        "Adj Close": [10.5], "Volume": [2300], "Dividends": [0.25], "Stock Splits": [0.0],
        "authorization": ["controlled-secret-sentinel"],
    }, index=[date(2026, 10, 8)])
    provider = YahooFinanceAshareProvider(SimpleNamespace(download=lambda **kwargs: frame))
    quote, = provider.fetch_daily(
        ("600519.SH",), begin="2026-10-08", end="2026-10-08", adjusted=adjusted,
    )
    return provider, quote


def _decode_yahoo(provider, payload, *, adjusted=False):
    return provider._decode_worker_rows(
        [payload], (("600519", "SH"),), begin_date=date(2026, 10, 8),
        end_date=date(2026, 10, 8), adjusted=adjusted,
    )[0]


def test_yahoo_raw_row_survives_production_worker_ipc_and_rejects_tampering():
    provider, quote = _yahoo_quote()
    source = json.loads(quote.source_row_json)
    assert source["Adj Close"] == 10.5 and source["Dividends"] == 0.25
    assert "authorization" not in source
    assert "controlled-secret-sentinel" not in quote.source_row_json
    payload = _worker_quote_payload(quote)
    restored = _decode_yahoo(provider, payload)
    assert restored.source_row_json == quote.source_row_json
    assert restored.raw_row_sha256 == canonical_row_sha256(source)
    assert restored.source_response is None
    source["Close"] = 999
    payload["source_row_json"] = json.dumps(source)
    with pytest.raises(FreeMarketDataError, match="Yahoo worker source row is invalid"):
        _decode_yahoo(provider, payload)


def test_yahoo_adjusted_sdk_prices_are_not_mislabelled_original_source_rows():
    provider, quote = _yahoo_quote(adjusted=True)
    assert quote.source_row_json is None
    assert quote.source_response is None
    assert _decode_yahoo(provider, _worker_quote_payload(quote), adjusted=True).close == quote.close


def test_yahoo_worker_rejects_duplicate_field_hiding_unretained_metadata():
    provider, quote = _yahoo_quote()
    payload = _worker_quote_payload(quote)
    # json.loads would discard the first duplicate field, while retaining its
    # secret bytes in the archived JSON. Canonical IPC comparison rejects it.
    payload["source_row_json"] = '{"Open":"controlled-secret-sentinel",' + quote.source_row_json[1:]
    with pytest.raises(FreeMarketDataError, match="Yahoo worker source row is invalid"):
        _decode_yahoo(provider, payload)


def test_hithink_parsed_bar_is_not_reserialized_as_original_source_evidence():
    stamp = int(datetime.fromisoformat("2026-10-08T00:00:00+08:00").timestamp() * 1000)
    bar = HistoricalPriceBar(stamp, Decimal(10), Decimal(12), Decimal(9), Decimal(11), 2300, Decimal(25300))
    client = SimpleNamespace(
        ready=True,
        fetch_historical=lambda request: (
            HistoricalPriceResponse(request.digest, "controlled", stamp, "a" * 64, (bar,)), None,
        ),
    )
    quote, = HithinkAshareProvider(client).fetch_daily(
        ("600519.SH",), begin="2026-10-08", end="2026-10-08",
    )
    assert quote.raw_row_sha256 is None
    assert quote.source_row_json is None
    assert quote.source_response is None
    assert quote.close == Decimal(11)
