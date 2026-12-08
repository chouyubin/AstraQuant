from datetime import datetime
from decimal import Decimal
import json
from zoneinfo import ZoneInfo

import pytest

from aq_next.data.hithink_contract import (
    CONTRACT_ID,
    HithinkContractError,
    HistoricalPriceRequest,
    parse_historical_price_response,
)


def _request(**changes):
    values = {
        "thscode": "600519.SH",
        "start": datetime.fromisoformat("2025-01-01T00:00:00+08:00"),
        "end": datetime.fromisoformat("2025-01-03T00:00:00+08:00"),
        "adjust": "none",
    }
    values.update(changes)
    return HistoricalPriceRequest(**values)


def _payload(**changes):
    document = {
        "code": 0,
        "message": "ok",
        "request_id": "request-1",
        "data": {
            "timestamp": 1735833600000,
            "item": [
                {
                    "date_ms": 1735747200000,
                    "open_price": 10,
                    "high_price": 12,
                    "low_price": 9,
                    "close_price": 11,
                    "volume": 100,
                    "turnover": 1100,
                }
            ],
        },
    }
    document.update(changes)
    return json.dumps(document, separators=(",", ":")).encode()


def test_request_is_timezone_bound_and_canonical():
    request = _request()
    assert request.path_and_query == (
        "/api/a-share/prices/historical?thscode=600519.SH&interval=1d&"
        "start=1735660800000&end=1735833600000&adjust=none&offset=0"
    )
    assert len(request.digest) == 64
    assert "4144c664" in CONTRACT_ID
    assert "ba5d28a3078c63c7bbc46e8c96e84bef" in CONTRACT_ID


def test_decimal_constructor_overflow_is_a_contract_error():
    payload = _payload().replace(b'"close_price":11', b'"close_price":1e999999999999999999999')
    with pytest.raises(HithinkContractError, match="HITHINK_JSON_INVALID"):
        parse_historical_price_response(_request(), payload)


@pytest.mark.parametrize(
    "changes,code",
    [
        ({"thscode": "600519"}, "HITHINK_THSCODE_INVALID"),
        ({"adjust": "raw"}, "HITHINK_ADJUST_INVALID"),
        ({"start": datetime(2025, 1, 1)}, "HITHINK_TIME_INVALID"),
        ({"start": datetime.fromisoformat("2025-01-04T00:00:00+08:00")}, "HITHINK_WINDOW_INVALID"),
        ({"end": datetime.fromisoformat("2035-01-02T00:00:00+08:00")}, "HITHINK_WINDOW_TOO_LARGE"),
    ],
)
def test_request_rejects_ambiguous_or_unbounded_inputs(changes, code):
    with pytest.raises(HithinkContractError) as error:
        _request(**changes)
    assert error.value.code == code


def test_response_retains_exact_request_and_payload_evidence_without_authority():
    request = _request()
    response = parse_historical_price_response(request, _payload())
    assert response.request_digest == request.digest
    assert response.request_id == "request-1"
    assert response.bars[0].close_price == Decimal("11")
    assert response.series_latest_effective_ms == 1735833600000
    assert response.completeness == "UNKNOWN"
    assert response.empty is False
    assert response.paper_data_eligible is False


def test_response_accepts_request_echo_fields_when_consistent():
    request = _request()
    body = json.loads(_payload())
    body["data"].update(
        thscode=request.thscode,
        interval=request.canonical()["interval"],
        adjust=request.adjust,
    )

    response = parse_historical_price_response(
        request,
        json.dumps(body, separators=(",", ":")).encode(),
    )

    assert response.bars[0].close_price == Decimal("11")
    assert response.paper_data_eligible is False


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("thscode", "000001.SZ"),
        ("interval", "1m"),
        ("adjust", "forward"),
    ],
)
def test_response_rejects_mismatched_request_echo_fields(field, value):
    request = _request()
    body = json.loads(_payload())
    body["data"][field] = value

    with pytest.raises(HithinkContractError) as error:
        parse_historical_price_response(
            request,
            json.dumps(body, separators=(",", ":")).encode(),
        )

    assert error.value.code == "HITHINK_REQUEST_ECHO_MISMATCH"

@pytest.mark.parametrize(
    "mutate,code",
    [
        (lambda body: body.update(code=1), "HITHINK_UPSTREAM_ERROR"),
        (lambda body: body.update(request_id="bad id"), "HITHINK_REQUEST_ID_INVALID"),
        (lambda body: body["data"].update(timestamp=0), "HITHINK_INTEGER_INVALID"),
        (lambda body: body["data"]["item"][0].update(high_price=10), "HITHINK_OHLC_INVALID"),
        (lambda body: body["data"]["item"][0].update(volume=1.5), "HITHINK_VOLUME_INVALID"),
        (lambda body: body["data"]["item"][0].update(date_ms=body["data"]["timestamp"] + 1), "HITHINK_BAR_TIME_INVALID"),
        (lambda body: body["data"].update(extra=True), "HITHINK_STRUCTURE_INVALID"),
    ],
)
def test_response_rejects_contract_and_financial_counterexamples(mutate, code):
    body = json.loads(_payload())
    mutate(body)
    with pytest.raises(HithinkContractError) as error:
        parse_historical_price_response(_request(), json.dumps(body).encode())
    assert error.value.code == code


def test_response_rejects_duplicate_keys_and_nonfinite_numbers():
    duplicate = _payload().replace(b'"code":0', b'"code":0,"code":0')
    with pytest.raises(HithinkContractError) as duplicate_error:
        parse_historical_price_response(_request(), duplicate)
    assert duplicate_error.value.code == "HITHINK_DUPLICATE_JSON_KEY"

    invalid = _payload().replace(b'"open_price":10', b'"open_price":NaN')
    with pytest.raises(HithinkContractError) as invalid_error:
        parse_historical_price_response(_request(), invalid)
    assert invalid_error.value.code == "HITHINK_NUMBER_INVALID"

    huge = _payload().replace(b'"open_price":10', b'"open_price":1e1000000')
    with pytest.raises(HithinkContractError) as huge_error:
        parse_historical_price_response(_request(), huge)
    assert huge_error.value.code == "HITHINK_NUMBER_INVALID"


def test_response_binds_bars_to_request_window_and_shanghai_midnight():
    body = json.loads(_payload())
    body["data"]["item"][0]["date_ms"] = 1577808000000
    with pytest.raises(HithinkContractError) as outside:
        parse_historical_price_response(_request(), json.dumps(body).encode())
    assert outside.value.code == "HITHINK_BAR_TIME_INVALID"

    body = json.loads(_payload())
    body["data"]["item"].append(dict(body["data"]["item"][0]))
    body["data"]["item"][1]["date_ms"] += 1
    with pytest.raises(HithinkContractError) as same_day:
        parse_historical_price_response(_request(), json.dumps(body).encode())
    assert same_day.value.code == "HITHINK_BAR_TIME_INVALID"


def test_response_preserves_source_order_and_represents_empty_as_unknown():
    body = json.loads(_payload())
    earlier = dict(body["data"]["item"][0])
    earlier["date_ms"] = 1735660800000
    body["data"]["item"].append(earlier)
    response = parse_historical_price_response(_request(), json.dumps(body).encode())
    assert [bar.date_ms for bar in response.bars] == [1735747200000, 1735660800000]

    body["data"]["item"] = []
    empty = parse_historical_price_response(_request(), json.dumps(body).encode())
    assert empty.empty is True
    assert empty.completeness == "UNKNOWN"
    assert empty.paper_data_eligible is False


def test_year_9999_window_does_not_leak_a_raw_value_error():
    request = _request(
        start=datetime.fromisoformat("9999-01-01T00:00:00+08:00"),
        end=datetime.fromisoformat("9999-01-02T00:00:00+08:00"),
    )
    assert len(request.digest) == 64


def test_historical_shanghai_dst_midnight_is_not_treated_as_fixed_utc_plus_eight():
    shanghai = ZoneInfo("Asia/Shanghai")
    request = _request(
        start=datetime(1990, 7, 1, tzinfo=shanghai),
        end=datetime(1990, 7, 2, tzinfo=shanghai),
    )
    midnight_ms = int(datetime(1990, 7, 1, tzinfo=shanghai).timestamp() * 1000)
    body = json.loads(_payload())
    body["data"]["timestamp"] = midnight_ms
    body["data"]["item"][0]["date_ms"] = midnight_ms
    response = parse_historical_price_response(request, json.dumps(body).encode())
    assert response.bars[0].date_ms == midnight_ms
