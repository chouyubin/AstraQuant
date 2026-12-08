from __future__ import annotations

from datetime import date, timedelta
import json
from decimal import Decimal

import pytest

import aq_next.data.tushare_history as _tushare_history
from aq_next.data.tushare_history import (
    API_ENDPOINT,
    API_FIELDS,
    ADJ_FACTOR_API_NAME,
    ADJ_FACTOR_CONTRACT_ID,
    ADJ_FACTOR_FIELDS,
    MAX_ROWS_PER_REQUEST,
    TushareHistoryAdapter,
    TushareHistoryError,
    TushareTransportResponse,
)


_TOKEN = "controlled-synthetic-token"
_CONFIG = {
    "provider_id": "TUSHARE",
    "base_url": API_ENDPOINT,
    "connection_mode": "http",
    "auth_mode": "token",
    "timeout": 20,
}
_CREDENTIALS = {"token": _TOKEN}


def _row(
    symbol: str = "600000.SH",
    trade_date: str = "20261016",
    *,
    open_price: str = "10.123456789123",
    high_price: str = "11.000000000001",
    low_price: str = "9.500000000009",
    close_price: str = "10.500000000007",
    volume_lots: str = "12.34",
    amount_thousand_yuan: str = "123.456",
) -> bytes:
    values = (
        json.dumps(symbol).encode(),
        json.dumps(trade_date).encode(),
        open_price.encode(),
        high_price.encode(),
        low_price.encode(),
        close_price.encode(),
        volume_lots.encode(),
        amount_thousand_yuan.encode(),
    )
    return b"[" + b",".join(values) + b"]"


def _success(*rows: bytes) -> bytes:
    return (
        b'{"code":0,"msg":null,"data":{"fields":'
        + json.dumps(list(API_FIELDS), separators=(",", ":")).encode()
        + b',"items":[' + b",".join(rows) + b"]}}"
    )


def _provider_error(code: int, message: str) -> bytes:
    return json.dumps({"code": code, "msg": message, "data": None}).encode()


def _factor_row(
    symbol: str = "600000.SH",
    trade_date: str = "20261016",
    *,
    factor_json: bytes = b"1.25",
) -> bytes:
    return (
        b"["
        + json.dumps(symbol).encode()
        + b"," + json.dumps(trade_date).encode()
        + b"," + factor_json
        + b"]"
    )


def _factor_success(*rows: bytes, fields=ADJ_FACTOR_FIELDS) -> bytes:
    return (
        b'{"code":0,"msg":null,"data":{"fields":'
        + json.dumps(list(fields), separators=(",", ":")).encode()
        + b',"items":[' + b",".join(rows) + b"]}}"
    )


class StubTransport:
    def __init__(self, responses=(), *, on_request=None):
        self.responses = list(responses)
        self.on_request = on_request
        self.calls = []

    def __call__(self, url, body, timeout):
        self.calls.append((url, body, timeout))
        if self.on_request is not None:
            return self.on_request(url, body, timeout)
        return self.responses.pop(0)


def _adapter(transport):
    return TushareHistoryAdapter(_CONFIG, _CREDENTIALS, transport=transport)


def test_raw_daily_response_preserves_decimal_prices_and_normalizes_units():
    transport = StubTransport([TushareTransportResponse(200, {}, _success(_row()))])
    result = _adapter(transport).fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    assert result["missing"] == []
    assert result["rows"] == [{
        "date": "2026-10-16",
        "open": Decimal("10.123456789123"),
        "high": Decimal("11.000000000001"),
        "low": Decimal("9.500000000009"),
        "close": Decimal("10.500000000007"),
        "volume": Decimal("1234.00"),
        "amount": Decimal("123456.000"),
        "provider_id": "TUSHARE",
        "fetched_at": result["rows"][0]["fetched_at"],
    }]
    assert result["source"]["provider_id"] == "TUSHARE"
    assert result["source"]["upstream"] == "TUSHARE_PRO"
    assert result["source"]["provider_contract_id"] == "tushare_daily_history"
    assert result["source"]["adjust"] == "raw"
    assert result["source"]["volume_unit"] == "shares"
    assert result["source"]["amount_unit"] == "CNY"
    assert result["source"]["paper_data_eligible"] is False
    assert result["source"]["execution_authority"] is False

    url, body, timeout = transport.calls[0]
    request = json.loads(body)
    assert url == API_ENDPOINT
    assert timeout == 20
    assert request == {
        "api_name": "daily",
        "token": _TOKEN,
        "params": {"ts_code": "600000.SH", "start_date": "20261016", "end_date": "20261016"},
        "fields": ",".join(API_FIELDS),
    }


@pytest.mark.parametrize("symbol", ["600000.SH", "300001.SZ", "688001.SH", "830799.BJ"])
def test_supported_a_share_code_suffixes_are_sent_unchanged(symbol):
    row = _row(symbol=symbol)
    transport = StubTransport([TushareTransportResponse(200, {}, _success(row))])
    result = _adapter(transport).fetch_daily(symbol, "2026-10-16", "2026-10-16")
    sent = json.loads(transport.calls[0][1])
    assert sent["params"]["ts_code"] == symbol
    assert result["rows"][0]["provider_id"] == "TUSHARE"


def test_long_range_is_split_into_non_overlapping_bounded_requests():
    observed = []

    def respond(_url, body, _timeout):
        params = json.loads(body)["params"]
        observed.append(params)
        return TushareTransportResponse(
            200,
            {},
            _success(_row(trade_date=params["start_date"])),
        )

    result = _adapter(StubTransport(on_request=respond)).fetch_daily(
        "600000.SH", "2010-01-01", "2021-01-01",
    )
    assert len(observed) == 3
    assert result["source"]["request_segments"] == [
        {
            "start": f"{params['start_date'][:4]}-{params['start_date'][4:6]}-{params['start_date'][6:]}",
            "end": f"{params['end_date'][:4]}-{params['end_date'][4:6]}-{params['end_date'][6:]}",
            "row_count": 1,
        }
        for params in observed
    ]
    for previous, current in zip(observed, observed[1:]):
        from datetime import date, timedelta

        previous_end = date.fromisoformat(
            f"{previous['end_date'][:4]}-{previous['end_date'][4:6]}-{previous['end_date'][6:]}"
        )
        current_start = date.fromisoformat(
            f"{current['start_date'][:4]}-{current['start_date'][4:6]}-{current['start_date'][6:]}"
        )
        assert current_start == previous_end + timedelta(days=1)
    assert len(result["rows"]) == 3


@pytest.mark.parametrize("symbol", ["600000", "600000.SS", "ABCDEF.SZ", "600000.SH.extra"])
def test_invalid_symbol_fails_before_transport(symbol):
    transport = StubTransport()
    with pytest.raises(TushareHistoryError, match="TUSHARE_SYMBOL_INVALID"):
        _adapter(transport).fetch_daily(symbol, "2026-10-16", "2026-10-16")
    assert transport.calls == []


@pytest.mark.parametrize(
    ("start", "end", "adjust", "expected_code"),
    [
        ("20261016", "2026-10-16", "raw", "TUSHARE_DATE_RANGE_INVALID"),
        ("2026-10-17", "2026-10-16", "raw", "TUSHARE_DATE_RANGE_INVALID"),
        ("2026-10-16", "2026-10-16", "qfq", "TUSHARE_ADJUST_UNSUPPORTED"),
    ],
)
def test_date_and_adjustment_contract_is_explicit(start, end, adjust, expected_code):
    transport = StubTransport()
    with pytest.raises(TushareHistoryError, match=expected_code):
        _adapter(transport).fetch_daily("600000.SH", start, end, adjust=adjust)
    assert transport.calls == []


def test_constructor_requires_protected_runtime_token_and_official_tls_endpoint():
    with pytest.raises(TushareHistoryError, match="TUSHARE_CREDENTIALS_MISSING"):
        TushareHistoryAdapter(_CONFIG, {})
    with pytest.raises(TushareHistoryError, match="TUSHARE_CONFIG_INVALID"):
        TushareHistoryAdapter({**_CONFIG, "base_url": "http://api.tushare.pro"}, _CREDENTIALS)
    with pytest.raises(TushareHistoryError, match="TUSHARE_CONFIG_INVALID"):
        TushareHistoryAdapter({**_CONFIG, "base_url": "https://attacker.example"}, _CREDENTIALS)


def test_provider_refusal_rate_limit_empty_coverage_and_redirect_are_distinct():
    refused = _adapter(StubTransport([
        TushareTransportResponse(200, {}, _provider_error(2002, "permission denied")),
    ]))
    with pytest.raises(TushareHistoryError, match="TUSHARE_PROVIDER_REJECTED"):
        refused.fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    limited = _adapter(StubTransport([
        TushareTransportResponse(200, {}, _provider_error(2002, "请求频次超出限制")),
    ]))
    with pytest.raises(TushareHistoryError, match="TUSHARE_RATE_LIMITED"):
        limited.fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    empty = _adapter(StubTransport([TushareTransportResponse(200, {}, _success())]))
    with pytest.raises(TushareHistoryError, match="TUSHARE_DATA_EMPTY"):
        empty.fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    redirected = StubTransport([TushareTransportResponse(307, {}, b"")])
    with pytest.raises(TushareHistoryError, match="TUSHARE_REDIRECT_REFUSED"):
        _adapter(redirected).fetch_daily("600000.SH", "2026-10-16", "2026-10-16")
    assert len(redirected.calls) == 1

    http_limited = _adapter(StubTransport([TushareTransportResponse(429, {}, b"")]))
    with pytest.raises(TushareHistoryError, match="TUSHARE_RATE_LIMITED"):
        http_limited.fetch_daily("600000.SH", "2026-10-16", "2026-10-16")


def test_response_and_total_row_limits_fail_closed():
    over_cap = b"[" + b",".join([_row()] * MAX_ROWS_PER_REQUEST) + b"]"
    response = (
        b'{"code":0,"msg":null,"data":{"fields":'
        + json.dumps(list(API_FIELDS), separators=(",", ":")).encode()
        + b',"items":' + over_cap + b"}}"
    )
    transport = StubTransport([TushareTransportResponse(200, {}, response)])
    with pytest.raises(TushareHistoryError, match="TUSHARE_ROW_LIMIT_EXCEEDED"):
        _adapter(transport).fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    too_large = StubTransport([TushareTransportResponse(200, {}, b" " * (4 * 1024 * 1024 + 1))])
    with pytest.raises(TushareHistoryError, match="TUSHARE_RESPONSE_INVALID"):
        _adapter(too_large).fetch_daily("600000.SH", "2026-10-16", "2026-10-16")

    def large_segment(_url, body, _timeout):
        params = json.loads(body)["params"]
        segment_start = date.fromisoformat(
            f"{params['start_date'][:4]}-{params['start_date'][4:6]}-{params['start_date'][6:]}"
        )
        rows = [
            _row(trade_date=(segment_start + timedelta(days=index)).strftime("%Y%m%d"))
            for index in range(1501)
        ]
        return TushareTransportResponse(200, {}, _success(*rows))

    total_limited = StubTransport(on_request=large_segment)
    with pytest.raises(TushareHistoryError, match="TUSHARE_ROW_LIMIT_EXCEEDED"):
        _adapter(total_limited).fetch_daily("600000.SH", "1996-01-01", "2026-01-01")
    assert len(total_limited.calls) == 6


def test_transport_errors_do_not_echo_token_or_provider_text():
    def timeout(_url, _body, _timeout):
        raise TimeoutError(f"sensitive token {_TOKEN}")

    with pytest.raises(TushareHistoryError) as caught:
        _adapter(StubTransport(on_request=timeout)).fetch_daily(
            "600000.SH", "2026-10-16", "2026-10-16",
        )
    assert caught.value.code == "TUSHARE_TIMEOUT"
    assert _TOKEN not in str(caught.value)

    rejected = _adapter(StubTransport([
        TushareTransportResponse(200, {}, _provider_error(2002, f"denied {_TOKEN}")),
    ]))
    with pytest.raises(TushareHistoryError) as provider_error:
        rejected.fetch_daily("600000.SH", "2026-10-16", "2026-10-16")
    assert provider_error.value.code == "TUSHARE_PROVIDER_REJECTED"
    assert _TOKEN not in str(provider_error.value)


def test_local_rolling_call_budget_fails_without_waiting(monkeypatch):
    prior_calls = list(_tushare_history._RATE_LIMIT_CALLS)
    _tushare_history._RATE_LIMIT_CALLS.clear()
    now = [100.0]
    monkeypatch.setattr(_tushare_history, "monotonic", lambda: now[0])
    try:
        for _ in range(_tushare_history.MAX_LOCAL_CALLS_PER_MINUTE):
            _tushare_history._reserve_api_call()
        with pytest.raises(TushareHistoryError, match="TUSHARE_RATE_LIMITED"):
            _tushare_history._reserve_api_call()
        now[0] += 60
        _tushare_history._reserve_api_call()
    finally:
        _tushare_history._RATE_LIMIT_CALLS.clear()
        _tushare_history._RATE_LIMIT_CALLS.extend(prior_calls)


def test_adj_factor_returns_decimal_rows_and_official_request_contract():
    transport = StubTransport([
        TushareTransportResponse(200, {}, _factor_success(
            _factor_row(trade_date="20261017", factor_json=b"1.234567890123"),
            _factor_row(trade_date="20261016", factor_json=b"0.987654321012"),
        )),
    ])
    result = _adapter(transport).fetch_adjustment_factors(
        "600000.SH", "2026-10-16", "2026-10-17",
    )

    assert result["rows"] == [
        {
            "date": "2026-10-16",
            "adj_factor": Decimal("0.987654321012"),
            "provider_id": "TUSHARE",
            "fetched_at": result["rows"][0]["fetched_at"],
        },
        {
            "date": "2026-10-17",
            "adj_factor": Decimal("1.234567890123"),
            "provider_id": "TUSHARE",
            "fetched_at": result["rows"][1]["fetched_at"],
        },
    ]
    assert result["source"]["provider_id"] == "TUSHARE"
    assert result["source"]["upstream"] == "TUSHARE_PRO"
    assert result["source"]["contract_id"] == ADJ_FACTOR_CONTRACT_ID
    assert result["source"]["provider_contract_id"] == ADJ_FACTOR_CONTRACT_ID
    assert result["source"]["retrieved_at"].endswith("Z")
    assert result["source"]["api_name"] == ADJ_FACTOR_API_NAME
    assert result["missing"] == []

    url, body, timeout = transport.calls[0]
    request = json.loads(body)
    assert url == API_ENDPOINT
    assert timeout == 20
    assert request == {
        "api_name": "adj_factor",
        "token": _TOKEN,
        "params": {"ts_code": "600000.SH", "start_date": "20261016", "end_date": "20261017"},
        "fields": ",".join(ADJ_FACTOR_FIELDS),
    }


def test_adj_factor_segments_ranges_and_reserves_one_local_call_per_segment(monkeypatch):
    observed = []
    reservations = []
    reserve = _tushare_history._reserve_api_call

    def track_reservation():
        reservations.append(True)
        reserve()

    def respond(_url, body, _timeout):
        params = json.loads(body)["params"]
        observed.append(params)
        return TushareTransportResponse(
            200,
            {},
            _factor_success(_factor_row(trade_date=params["start_date"])),
        )

    monkeypatch.setattr(_tushare_history, "_reserve_api_call", track_reservation)
    transport = StubTransport(on_request=respond)
    result = _adapter(transport).fetch_adjustment_factors(
        "600000.SH", "2010-01-01", "2021-01-01",
    )

    assert len(observed) == len(reservations) == len(transport.calls) == 3
    for previous, current in zip(observed, observed[1:]):
        previous_end = date.fromisoformat(
            f"{previous['end_date'][:4]}-{previous['end_date'][4:6]}-{previous['end_date'][6:]}"
        )
        current_start = date.fromisoformat(
            f"{current['start_date'][:4]}-{current['start_date'][4:6]}-{current['start_date'][6:]}"
        )
        assert current_start == previous_end + timedelta(days=1)
    assert len(result["rows"]) == 3


@pytest.mark.parametrize(
    "row",
    [
        _factor_row(symbol="000001.SZ"),
        _factor_row(trade_date="20261015"),
        _factor_row(trade_date="20260230"),
    ],
    ids=["wrong-security", "out-of-range", "invalid-date"],
)
def test_adj_factor_rejects_wrong_security_and_invalid_dates(row):
    transport = StubTransport([TushareTransportResponse(200, {}, _factor_success(row))])
    with pytest.raises(TushareHistoryError, match="TUSHARE_RESPONSE_INVALID"):
        _adapter(transport).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-17")


def test_adj_factor_rejects_duplicate_dates_and_missing_fields():
    duplicate = StubTransport([TushareTransportResponse(
        200, {}, _factor_success(_factor_row(), _factor_row()),
    )])
    with pytest.raises(TushareHistoryError, match="TUSHARE_RESPONSE_INVALID"):
        _adapter(duplicate).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-16")

    missing_field = StubTransport([TushareTransportResponse(
        200, {}, _factor_success(_factor_row(), fields=("ts_code", "trade_date")),
    )])
    with pytest.raises(TushareHistoryError, match="TUSHARE_RESPONSE_INVALID"):
        _adapter(missing_field).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-16")


@pytest.mark.parametrize(
    "factor_json",
    [b"0", b"-1", b"true", b"null", b'"NaN"', b"1e999"],
    ids=["zero", "negative", "boolean", "null", "non-numeric-text", "non-finite-range"],
)
def test_adj_factor_rejects_nonpositive_or_invalid_decimal_values(factor_json):
    transport = StubTransport([TushareTransportResponse(
        200, {}, _factor_success(_factor_row(factor_json=factor_json)),
    )])
    with pytest.raises(TushareHistoryError, match="TUSHARE_RESPONSE_INVALID"):
        _adapter(transport).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-16")


def test_adj_factor_refusal_empty_response_and_exact_row_cap_fail_closed(monkeypatch):
    refused = StubTransport([TushareTransportResponse(
        200, {}, _provider_error(2002, "permission denied"),
    )])
    with pytest.raises(TushareHistoryError, match="TUSHARE_PROVIDER_REJECTED"):
        _adapter(refused).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-16")

    empty = StubTransport([TushareTransportResponse(200, {}, _factor_success())])
    with pytest.raises(TushareHistoryError, match="TUSHARE_DATA_EMPTY"):
        _adapter(empty).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-16")

    monkeypatch.setattr(_tushare_history, "MAX_ROWS_PER_REQUEST", 2)
    capped = StubTransport([TushareTransportResponse(
        200,
        {},
        _factor_success(
            _factor_row(trade_date="20261016"),
            _factor_row(trade_date="20261017"),
        ),
    )])
    with pytest.raises(TushareHistoryError, match="TUSHARE_ROW_LIMIT_EXCEEDED"):
        _adapter(capped).fetch_adjustment_factors("600000.SH", "2026-10-16", "2026-10-17")


def test_adj_factor_partial_coverage_returns_only_provider_rows_without_filling():
    transport = StubTransport([TushareTransportResponse(
        200,
        {},
        _factor_success(
            _factor_row(trade_date="20261016", factor_json=b"2.5"),
            _factor_row(trade_date="20261018", factor_json=b"2.7"),
        ),
    )])
    result = _adapter(transport).fetch_adjustment_factors(
        "600000.SH", "2026-10-16", "2026-10-18",
    )

    assert [row["date"] for row in result["rows"]] == ["2026-10-16", "2026-10-18"]
    assert [row["adj_factor"] for row in result["rows"]] == [Decimal("2.5"), Decimal("2.7")]
    assert result["missing"] == []
    assert result["source"]["coverage_policy"].endswith("no factors are synthesized or filled")
    assert result["source"]["point_in_time_claim"] is False
