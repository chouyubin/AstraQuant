from __future__ import annotations

import ast
import builtins
from concurrent.futures import ThreadPoolExecutor
import importlib.metadata
from types import SimpleNamespace

import requests
import pytest

from aq_next.data.free_market_data import (
    EFINANCE_VERSION,
    EfinanceAshareProvider,
    FreeMarketDataError,
    _VerifiedEastmoneyHistoryClient,
    _instrument_id,
    _plain_symbol,
    _quote_id,
    _verified_https_get,
)


class _Response:
    """Minimal stand-in for the streaming response the client now consumes.

    ``_verified_https_get`` streams the body so it can enforce the 2 MiB cap and
    the deadline while reading, then hands back a response whose ``_content`` is
    already populated.  A stub therefore has to expose ``headers``,
    ``iter_content`` and ``close``; the assertions below never look at them.
    """

    def __init__(self, body=None) -> None:
        self._body = body or {}
        self.headers = {}
        self._content = b"{}"
        self._content_consumed = True
        self.closed = False

    def raise_for_status(self) -> None:
        return None

    def json(self):
        return self._body

    def iter_content(self, chunk_size=65536):
        yield self._content

    def close(self) -> None:
        self.closed = True


class _History:
    def __init__(self, rows) -> None:
        self.rows = tuple(rows)
        self.calls = []

    def get_quote_history(self, quote_id, **kwargs):
        self.calls.append((quote_id, kwargs))
        return self.rows


def _provider(rows):
    provider = object.__new__(EfinanceAshareProvider)
    provider._client = SimpleNamespace(stock=_History(rows))
    return provider


def _row(*, code="600519", timestamp="2026-09-21", open_price="10", high="11", low="9", close="10", volume=1000,
         amount="10000", turnover="0.01"):
    # Eastmoney's kline payload always carries the turnover columns; the parser
    # reads them unconditionally so a truncated payload fails closed as
    # FREE_DATA_SCHEMA_CHANGED instead of silently reporting a zero turnover.
    return {
        "股票名称": "fixture",
        "股票代码": code,
        "日期": timestamp,
        "开盘": open_price,
        "最高": high,
        "最低": low,
        "收盘": close,
        "成交量": volume,
        "成交额": amount,
        "换手率": turnover,
    }


def test_provider_initialization_does_not_import_efinance_global_side_effects(monkeypatch) -> None:
    original_import = builtins.__import__

    def guarded_import(name, *args, **kwargs):
        if name == "efinance" or name.startswith("efinance."):
            raise AssertionError("the provider must not import efinance's global warning hook")
        return original_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", guarded_import)
    provider = EfinanceAshareProvider()

    assert isinstance(provider._client, _VerifiedEastmoneyHistoryClient)


def test_eastmoney_history_client_requires_verified_tls_and_a_bounded_timeout() -> None:
    calls = []

    def get(url, **kwargs):
        calls.append((url, kwargs))
        return _Response({
            "rc": 0,
            "data": {
                "code": "600519",
                "market": 1,
                "name": "贵州茅台",
                "klines": ["2026-09-21,1800,1801,1802,1799,1000,1,2,3,4,5"],
            }
        })

    rows = _VerifiedEastmoneyHistoryClient(get).get_quote_history(
        "1.600519",
        beg="20260921",
        end="20260921",
        klt=1,
        fqt=0,
        suppress_error=False,
        use_id_cache=True,
        quote_id_mode=True,
    )

    assert rows[0]["股票代码"] == "600519"
    assert rows[0]["日期"] == "2026-09-21"
    assert len(calls) == 1
    url, kwargs = calls[0]
    assert url == "https://push2his.eastmoney.com/api/qt/stock/kline/get"
    assert kwargs["verify"] is True
    assert kwargs["timeout"] == 10.0


@pytest.mark.parametrize(
    ("response_code", "response_market"),
    (("000001", 1), ("600519", 0)),
)
def test_eastmoney_history_client_rejects_response_identity_mismatch(
    response_code: str, response_market: int,
) -> None:
    client = _VerifiedEastmoneyHistoryClient(lambda *_args, **_kwargs: _Response({
        "rc": 0,
        "data": {
            "code": response_code,
            "market": response_market,
            "name": "fixture",
            "klines": ["2026-09-21,10,10,10,10,1,1,0,0,0,0"],
        },
    }))

    with pytest.raises(ValueError, match="identity"):
        client.get_quote_history(
            "1.600519", beg="20260921", end="20260921", klt=101, fqt=0,
            suppress_error=False, use_id_cache=True, quote_id_mode=True,
        )


@pytest.mark.parametrize(
    ("symbol", "code"),
    (
        ("920099", "920099"),
        ("920002.BJ", "920002"),
        ("430047", "430047"),
        ("830799", "830799"),
        ("870001", "870001"),
        ("880001", "880001"),
    ),
)
def test_beijing_exchange_symbols_keep_bse_identity_and_never_become_shenzhen(
    symbol: str, code: str
) -> None:
    # BSE codes share Eastmoney's market 0 with Shenzhen, so the transport id is
    # ambiguous by construction.  The instrument identity must still resolve to
    # CN.BJ: persisting SZSE for a Beijing listing would silently retarget the
    # paper ledger at a different exchange.
    assert _plain_symbol(symbol) == code
    assert _instrument_id(symbol) == f"CN.BJ.{code}"
    assert _quote_id(symbol) == f"0.{code}"


@pytest.mark.parametrize("symbol", ("600519.SZ", "000001.SH", "920099.SZ"))
def test_explicit_exchange_suffix_must_match_the_code_prefix(symbol: str) -> None:
    with pytest.raises(FreeMarketDataError) as caught:
        _plain_symbol(symbol)

    assert caught.value.code == "SECURITY_ID_INVALID"


@pytest.mark.parametrize(
    "symbol",
    ("127089.SZ", "510300.SH", "900901.SH", "200012.SZ", "399001.SZ"),
)
def test_non_ashare_security_classes_fail_closed_before_volume_conversion(symbol: str) -> None:
    with pytest.raises(FreeMarketDataError) as caught:
        _plain_symbol(symbol)

    assert caught.value.code == "SECURITY_ID_UNSUPPORTED"


def test_normalized_duplicate_symbols_are_rejected_before_daily_or_intraday_io() -> None:
    provider = _provider((_row(),))

    for call in (
        lambda: provider.fetch_daily(("600519", "600519.SH"), begin="20260921", end="20260922"),
        lambda: provider.fetch_intraday(("600519", "600519.SH"), begin="20260921", end="20260922"),
    ):
        with pytest.raises(FreeMarketDataError) as caught:
            call()
        assert caught.value.code == "SECURITY_SCOPE_INVALID"
    assert provider._client.stock.calls == []


def test_daily_rows_are_date_bounded_and_volume_is_converted_from_lots_to_shares() -> None:
    provider = _provider((_row(timestamp="2026-09-21", volume=1000),))

    quote = provider.fetch_daily(("600519.SH",), begin="20260921", end="20260922")[0]

    assert quote.instrument_id == "CN.SH.600519"
    assert quote.volume == 100_000

    provider = _provider((_row(timestamp="2026-09-20"),))
    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_daily(("600519.SH",), begin="20260921", end="20260922")
    assert caught.value.code == "FREE_DATA_DATE_OUT_OF_RANGE"

    provider = _provider((_row(timestamp="2026-09-21junk"),))
    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_daily(("600519.SH",), begin="20260921", end="20260922")
    assert caught.value.code == "FREE_DATA_DATE_INVALID"


def test_intraday_rows_bind_identity_validate_time_and_convert_lots_to_shares() -> None:
    provider = _provider((_row(timestamp="2026-09-21 14:55:00", volume=1000),))

    quote = provider.fetch_intraday(
        ("600519.SH",), begin="20260921", end="20260922", minutes=5,
    )[0]

    assert quote["instrument_id"] == "CN.SH.600519"
    assert quote["event_time"] == "2026-09-21 14:55:00"
    assert quote["volume"] == 100_000
    assert quote["open"] == "10"


@pytest.mark.parametrize(
    ("rows", "code"),
    (
        ((_row(code="000001", timestamp="2026-09-21 14:55:00"),), "FREE_DATA_SECURITY_MISMATCH"),
        ((_row(timestamp="2026-09-20 25:61"),), "FREE_DATA_EVENT_TIME_INVALID"),
        ((_row(timestamp="2026-09-20 14:55:00"),), "FREE_DATA_DATE_OUT_OF_RANGE"),
        (
            (
                _row(timestamp="2026-09-21 14:55:00"),
                _row(timestamp="2026-09-21 14:55:00"),
            ),
            "FREE_DATA_DUPLICATE_ROW",
        ),
        (
            (_row(timestamp="2026-09-21 14:55:00", open_price="12", high="11", low="9", close="10"),),
            "FREE_DATA_OHLC_INVALID",
        ),
    ),
)
def test_intraday_rows_reject_wrong_identity_time_duplicates_and_ohlc(rows, code: str) -> None:
    provider = _provider(rows)

    with pytest.raises(FreeMarketDataError) as caught:
        provider.fetch_intraday(
            ("600519.SH",), begin="20260921", end="20260922", minutes=5,
        )

    assert caught.value.code == code


def test_verified_get_uses_a_fresh_session_per_concurrent_request(monkeypatch) -> None:
    sessions = []

    class Session:
        def __init__(self) -> None:
            self.calls = []
            sessions.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def get(self, url, **kwargs):
            self.calls.append((url, kwargs))
            return _Response()

    monkeypatch.setattr(requests, "Session", Session)
    with ThreadPoolExecutor(max_workers=4) as pool:
        results = tuple(pool.map(
            lambda _: _verified_https_get("https://example.test/data", verify=True, timeout=10.0),
            range(8),
        ))

    assert len(results) == 8
    assert len(sessions) == 8
    assert all(session.calls[0][1]["verify"] is True for session in sessions)


def test_akshare_tencent_daily_path_does_not_disable_tls_verification() -> None:
    distribution = importlib.metadata.distribution("akshare")
    assert distribution.version == "1.18.95"
    sources = (
        ("akshare/stock_feature/stock_hist_tx.py", "stock_zh_a_hist_tx"),
    )
    for relative, function_name in sources:
        path = distribution.locate_file(relative)
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        function = next(
            node for node in tree.body
            if isinstance(node, ast.FunctionDef) and node.name == function_name
        )
        requests_calls = [
            node for node in ast.walk(function)
            if isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and isinstance(node.func.value, ast.Name)
            and node.func.value.id == "requests"
            and node.func.attr in {"get", "post"}
        ]
        assert requests_calls
        for call in requests_calls:
            verify = next((keyword.value for keyword in call.keywords if keyword.arg == "verify"), None)
            assert not (isinstance(verify, ast.Constant) and verify.value is False)


def test_pinned_efinance_distribution_remains_the_qualified_wire_version() -> None:
    assert importlib.metadata.version("efinance") == EFINANCE_VERSION
