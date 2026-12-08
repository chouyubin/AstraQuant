"""CONTROLLED official-shape fixtures; no network or market qualification."""
import hashlib
import json
from decimal import Decimal

import pytest

from aq_next.data.hithink_contract import HithinkContractError
from aq_next.data.hithink_snapshot_contract import PriceSnapshotRequest, parse_price_snapshot_response


def document():
    return {"code": 0, "message": "ok", "request_id": "fixture-1", "data": {
        "timestamp": None, "total": 1, "item": [{"thscode": "600519.SH", "ticker": "600519",
        "last_price": 10, "price_change": -1, "price_change_ratio_pct": -9.09,
        "open_price": 11, "high_price": 12, "low_price": 9, "prev_price": 11,
        "volume": 100, "turnover": 1000}]}}


def parse(body, request=None):
    return parse_price_snapshot_response(request or PriceSnapshotRequest(("600519.SH",)),
                                         json.dumps(body, separators=(",", ":")).encode())


def test_batch_time_is_unknown_and_negative_changes_preserved():
    response = parse(document())
    assert response.quotes[0].price_change == Decimal("-1")
    assert response.quotes[0].event_time_ms is None
    assert response.page_latest_effective_ms is None
    assert response.pagination_terminal_hint is None
    assert response.completeness == "UNKNOWN"
    assert not response.paper_data_eligible and not response.execution_evidence_eligible


def test_page_time_never_becomes_symbol_time_or_completeness():
    body = document()
    body["data"]["timestamp"] = 1789459200000
    response = parse(body, PriceSnapshotRequest(limit=100, offset=0))
    assert response.page_latest_effective_ms == 1789459200000
    assert response.quotes[0].event_time_ms is None
    assert response.pagination_terminal_hint is True
    assert response.completeness == "UNKNOWN"
    assert not response.execution_evidence_eligible


def test_exact_request_payload_binding_and_null_preservation():
    request = PriceSnapshotRequest(("600519.SH",))
    body = document()
    body["data"]["item"][0]["last_price"] = None
    payload = json.dumps(body).encode()
    response = parse_price_snapshot_response(request, payload)
    assert response.payload_hash == hashlib.sha256(payload).hexdigest()
    assert response.request_digest == request.digest
    assert response.quotes[0].last_price is None
    assert request.digest != PriceSnapshotRequest(("000001.SZ",)).digest
    assert request.path_and_query.endswith("thscodes=600519.SH")


@pytest.mark.parametrize("kwargs", [{}, {"thscodes": ()}, {"thscodes": ["600519.SH"]},
    {"thscodes": ("600519.SH",), "limit": 1}, {"thscodes": ("600519.SH", "600519.SH")},
    {"limit": True, "offset": 0}, {"limit": 1, "offset": -1}, {"thscodes": ("600519",)}])
def test_no_implicit_all_market_or_ambiguous_request(kwargs):
    with pytest.raises(HithinkContractError):
        PriceSnapshotRequest(**kwargs)


@pytest.mark.parametrize("field,value", [("volume", 1.5), ("volume", -1), ("last_price", True),
    ("high_price", 8), ("ticker", "000001"), ("thscode", "000001.SZ"),
    ("price_change", "-1"), ("turnover", float("inf")), ("last_price", 1e100)])
def test_invalid_quote_rejected(field, value):
    body = document()
    body["data"]["item"][0][field] = value
    with pytest.raises(HithinkContractError):
        parse(body)


def test_duplicate_keys_symbols_errors_and_false_timestamp_rejected():
    request = PriceSnapshotRequest(("600519.SH", "000001.SZ"))
    body = document()
    body["data"]["item"] *= 2
    body["data"]["total"] = 2
    with pytest.raises(HithinkContractError, match="SYMBOL_INVALID"):
        parse(body, request)
    body = document()
    body["data"]["timestamp"] = 1789459200000
    with pytest.raises(HithinkContractError, match="BATCH_TIMESTAMP"):
        parse(body)
    body["code"] = 1001
    body["data"] = None
    with pytest.raises(HithinkContractError, match="UPSTREAM_ERROR"):
        parse(body)
    with pytest.raises(HithinkContractError, match="DUPLICATE_JSON_KEY"):
        parse_price_snapshot_response(request, b'{"code":0,"code":0}')


def test_empty_is_not_complete_or_qualified():
    body = document()
    body["data"]["item"] = []
    body["data"]["total"] = 0
    response = parse(body)
    assert response.quotes == () and response.completeness == "UNKNOWN"
    assert not response.paper_data_eligible


def test_decimal_constructor_overflow_is_a_contract_error():
    payload = json.dumps(document()).replace('"last_price": 10', '"last_price": 1e999999999999999999999').encode()
    with pytest.raises(HithinkContractError, match="HITHINK_JSON_INVALID"):
        parse_price_snapshot_response(PriceSnapshotRequest(("600519.SH",)), payload)


def test_nonempty_page_cannot_extend_past_reported_total():
    with pytest.raises(HithinkContractError, match="HITHINK_PAGE_RANGE_INVALID"):
        parse(document(), PriceSnapshotRequest(limit=2, offset=999))
