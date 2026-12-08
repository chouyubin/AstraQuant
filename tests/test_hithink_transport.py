"""HiThink transport: key binding, host pinning, bounds and honest evidence.

Every test here runs offline.  The network call is injected, so what is under
test is the guard logic, not the upstream service.
"""

from __future__ import annotations

from datetime import datetime, timedelta
import json
from typing import Any, Mapping

import pytest

from aq_next.data.hithink_contract import (
    BASE_URL,
    HISTORICAL_PRICE_PATH,
    MAX_RESPONSE_BYTES,
    HistoricalPriceRequest,
)
from aq_next.data.hithink_snapshot_contract import PriceSnapshotRequest
from aq_next.data.hithink_transport import (
    AUTH_ENV,
    HithinkTransport,
    HithinkTransportError,
    HttpResponse,
)


SHANGHAI = "+08:00"


def _clock():
    return datetime.fromisoformat("2026-09-19T10:00:00" + SHANGHAI)


class FakeTransport:
    """Records the exact request and returns a canned response."""

    def __init__(self, *, body: bytes | None = None, status: int = 200) -> None:
        self.body = body if body is not None else _payload()
        self.status = status
        self.calls: list[dict[str, Any]] = []

    def __call__(self, *, url, headers, timeout, max_bytes) -> HttpResponse:
        self.calls.append(
            {"url": url, "headers": dict(headers), "timeout": timeout, "max_bytes": max_bytes}
        )
        return HttpResponse(self.status, {"content-type": "application/json"}, self.body)


def _request(**changes) -> HistoricalPriceRequest:
    values = {
        "thscode": "600519.SH",
        "start": datetime.fromisoformat("2025-01-01T00:00:00+08:00"),
        "end": datetime.fromisoformat("2025-01-03T00:00:00+08:00"),
        "adjust": "none",
    }
    values.update(changes)
    return HistoricalPriceRequest(**values)


def _payload() -> bytes:
    document = {
        "code": 0,
        "message": "ok",
        "request_id": "request-1",
        "data": {
            "timestamp": 1735833600000,
            "item": [
                {"date_ms": 1735747200000, "open_price": 10, "high_price": 12,
                 "low_price": 9, "close_price": 11, "volume": 100, "turnover": 1100}
            ],
        },
    }
    return json.dumps(document, separators=(",", ":")).encode()


# --- key handling ------------------------------------------------------------


def test_a_missing_key_blocks_dispatch_and_says_so() -> None:
    transport = FakeTransport()
    client = HithinkTransport(api_key=None, clock=_clock, transport=transport)

    assert client.ready is False
    with pytest.raises(HithinkTransportError, match="HITHINK_API_KEY_MISSING"):
        client.fetch_historical(_request())
    # nothing was dispatched, so the upstream was never contacted
    assert transport.calls == []


def test_from_environment_reads_the_declared_variable() -> None:
    absent = HithinkTransport.from_environment(clock=_clock, environ={}, transport=FakeTransport())
    assert absent.ready is False

    present = HithinkTransport.from_environment(
        clock=_clock, environ={AUTH_ENV: "secret-key"}, transport=FakeTransport()
    )
    assert present.ready is True


def test_an_empty_key_is_rejected_rather_than_treated_as_configured() -> None:
    with pytest.raises(HithinkTransportError, match="HITHINK_API_KEY_INVALID"):
        HithinkTransport(api_key="   ", clock=_clock, transport=FakeTransport())


def test_the_key_never_appears_in_evidence_or_status() -> None:
    secret = "super-secret-token-value"
    client = HithinkTransport(api_key=secret, clock=_clock, transport=FakeTransport())

    _response, evidence = client.fetch_historical(_request())

    blob = json.dumps(evidence.as_dict())
    assert secret not in blob
    assert secret not in json.dumps(client.status())
    # ...but the key is still identifiable by a non-reversible handle
    assert evidence.key_ref and evidence.key_ref.startswith("sha256:")
    assert evidence.key_ref != secret


# --- host pinning and request shape -----------------------------------------


def test_dispatch_targets_the_pinned_official_host_over_https() -> None:
    transport = FakeTransport()
    client = HithinkTransport(api_key="k", clock=_clock, transport=transport)

    _response, evidence = client.fetch_historical(_request())

    call = transport.calls[0]
    assert call["url"].startswith(BASE_URL + HISTORICAL_PRICE_PATH)
    assert call["url"].startswith("https://")
    assert evidence.host == "fuyao.aicubes.cn"
    assert evidence.path == HISTORICAL_PRICE_PATH
    assert evidence.method == "GET"


def test_the_key_is_sent_in_the_official_header_not_in_the_url() -> None:
    """``X-api-key`` is the documented carrier.

    Verified against the live endpoint on 2026-09-19: the pinned host answers an
    unauthenticated GET with ``{"code":2003,"message":"Missing X-api-key"}``, so
    a transport that used ``Authorization: Bearer`` would fail against the real
    service even with a perfectly valid key.
    """
    transport = FakeTransport()
    client = HithinkTransport(api_key="abc123", clock=_clock, transport=transport)

    client.fetch_historical(_request())

    call = transport.calls[0]
    assert call["headers"]["X-api-key"] == "abc123"
    assert "Authorization" not in call["headers"]
    assert "abc123" not in call["url"]


def test_redirects_are_refused_outright() -> None:
    """A 3xx must not be followed: it could move a key-bearing request elsewhere."""
    from aq_next.data.hithink_transport import _RefuseRedirects

    handler = _RefuseRedirects()
    assert handler.redirect_request(None, None, 302, "Found", {}, "https://evil.example/x") is None


# --- bounds and failure modes ------------------------------------------------


def test_a_response_larger_than_the_bound_fails_closed() -> None:
    oversized = b"{" + b" " * (MAX_RESPONSE_BYTES + 10)
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport(body=oversized))

    with pytest.raises(HithinkTransportError, match="HITHINK_RESPONSE_TOO_LARGE"):
        client.fetch_historical(_request())


def test_a_non_2xx_status_fails_closed() -> None:
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport(status=503))

    with pytest.raises(HithinkTransportError, match="HITHINK_HTTP_STATUS"):
        client.fetch_historical(_request())


def test_a_body_the_parser_rejects_is_reported_as_a_rejected_response() -> None:
    """The live host answers auth failures with HTTP 200 and an error envelope.

    Observed against the real endpoint on 2026-09-19:
    ``{"code":2003,"message":"Missing X-api-key","request_id":"...","data":null}``
    with status 200.  A status-only check would treat that as success, so the
    envelope code must be what fails the call.
    """
    envelope = json.dumps({
        "code": 2003,
        "message": "Missing X-api-key",
        "request_id": "5f8f2e6f36c1401e8b3d7bb946b03ec9",
        "data": None,
    }).encode()
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport(body=envelope))

    with pytest.raises(HithinkTransportError, match="HITHINK_RESPONSE_REJECTED"):
        client.fetch_historical(_request())


def test_an_invalid_clock_fails_closed_before_dispatch() -> None:
    transport = FakeTransport()
    client = HithinkTransport(
        api_key="k", clock=lambda: "not-a-datetime", transport=transport
    )

    with pytest.raises(HithinkTransportError, match="HITHINK_CLOCK_INVALID"):
        client.fetch_historical(_request())
    assert transport.calls == []


def test_timeout_and_byte_bounds_are_validated_at_construction() -> None:
    with pytest.raises(HithinkTransportError, match="HITHINK_TIMEOUT_INVALID"):
        HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport(), timeout=0)
    with pytest.raises(HithinkTransportError, match="HITHINK_MAX_BYTES_INVALID"):
        HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport(), max_bytes=0)
    with pytest.raises(HithinkTransportError, match="HITHINK_MAX_BYTES_INVALID"):
        HithinkTransport(
            api_key="k", clock=_clock, transport=FakeTransport(), max_bytes=MAX_RESPONSE_BYTES + 1
        )


# --- success path and the authority boundary ---------------------------------


def test_a_valid_response_parses_and_records_dispatch_evidence() -> None:
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport())

    response, evidence = client.fetch_historical(_request())

    assert [bar.close_price for bar in response.bars] == [11]
    assert evidence.status == 200
    assert evidence.payload_bytes == len(_payload())
    assert evidence.request_digest == _request().digest
    assert evidence.contract_id.endswith(
        "ba5d28a3078c63c7bbc46e8c96e84befbb9be720c1d0673aa5dfefc1ed6eaff9"
    )
    assert evidence.dispatched_at.startswith("2026-09-19T02:00:00")


def test_cost_is_reported_as_unknown_rather_than_a_fabricated_zero() -> None:
    """An unmeasured cost must not be written as 0."""
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport())
    _response, evidence = client.fetch_historical(_request())
    assert evidence.cost_units is None

    priced = HithinkTransport(
        api_key="k", clock=_clock, transport=FakeTransport(), cost_units="1.0"
    )
    _response, priced_evidence = priced.fetch_historical(_request())
    assert priced_evidence.cost_units == "1.0"


def test_a_fetched_response_still_grants_no_paper_authority() -> None:
    """The transport must not promote what the contract refuses to claim."""
    client = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport())

    response, _evidence = client.fetch_historical(_request())

    assert response.paper_data_eligible is False
    assert client.status()["paper_data_eligible"] is False


def test_snapshot_requests_go_through_the_same_pinned_transport() -> None:
    transport = FakeTransport(body=json.dumps({
        "code": 0, "message": "ok", "request_id": "r1",
        "data": {"timestamp": None, "total": 0, "item": []},
    }, separators=(",", ":")).encode())
    client = HithinkTransport(api_key="k", clock=_clock, transport=transport)

    response, evidence = client.fetch_snapshot(PriceSnapshotRequest(thscodes=("600519.SH",)))

    assert response.paper_data_eligible is False
    assert evidence.path == "/api/a-share/prices/snapshot"
    assert transport.calls[0]["url"].startswith(BASE_URL)


def test_status_reports_the_key_state_without_claiming_eligibility() -> None:
    report = HithinkTransport(api_key="k", clock=_clock, transport=FakeTransport()).status()

    assert report["key_configured"] is True
    assert report["auth_env"] == AUTH_ENV
    assert report["paper_data_eligible"] is False
    assert any("no Paper execution authority" in note for note in report["notes"])


def test_workbench_surfaces_the_builtin_hithink_source(tmp_path, monkeypatch) -> None:
    """The source is built in; its state is reported, and the key is never echoed."""
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.workbench import Workbench

    # The workbench is profile-lease gated; use a real lease on this test
    # profile rather than bypassing the gate.
    lease = ProfileLease.acquire(tmp_path)
    try:
        monkeypatch.delenv(AUTH_ENV, raising=False)
        absent = Workbench(tmp_path, profile_lease=lease).status()["hithink_transport"]
        assert absent["status"] == "KEY_NOT_CONFIGURED"
        assert absent["key_configured"] is False
        assert absent["key_ref"] is None

        monkeypatch.setenv(AUTH_ENV, "env-secret-value")
        present = Workbench(tmp_path, profile_lease=lease).status()["hithink_transport"]
        assert present["status"] == "KEY_CONFIGURED"
        assert present["key_configured"] is True
        assert "env-secret-value" not in json.dumps(present)
        assert present["paper_data_eligible"] is False
    finally:
        lease.close()
