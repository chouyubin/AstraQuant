import json

import pytest
import requests

from aq_next.data import tickflow_quotes


FIXTURE_KEY = "fixture-key-must-never-escape"
ACCOUNT_ID = "paper-fixture-001"
REVISION = "dsr_0123456789abcdef0123456789abcdef"


class FakeResponse:
    def __init__(self, status_code=200, payload=None, chunks=None):
        self.status_code = status_code
        self.payload = payload
        self.chunks = chunks

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def iter_content(self, _size):
        if self.chunks is not None:
            yield from self.chunks
        elif self.payload is not None:
            yield json.dumps(self.payload).encode("utf-8")


class FakeSession:
    def __init__(self, response):
        self.response = response
        self.trust_env = True
        self.calls = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def request(self, *args, **kwargs):
        self.calls.append((args, kwargs))
        return self.response


def run_with_response(monkeypatch, response):
    session = FakeSession(response)
    monkeypatch.setattr(requests, "Session", lambda: session)
    result = tickflow_quotes.query_tickflow_quotes(
        api_key=FIXTURE_KEY,
        account_id=ACCOUNT_ID,
        source_revision=REVISION,
    )
    return session, result


def test_posts_one_fixed_three_symbol_batch_and_returns_account_bound_raw_rows(monkeypatch):
    fixture = {"data": [
        {"symbol": "002023.SZ", "last_price": 12.34, "timestamp": 1_770_000_000_000,
         "volume": 123, "amount": 4567, "session": "pre_market"},
        {"symbol": "603992.SH", "last_price": 7.5, "timestamp": 1_770_000_000_100},
    ]}
    session, result = run_with_response(monkeypatch, FakeResponse(payload=fixture))

    assert len(session.calls) == 1
    (method, url), kwargs = session.calls[0]
    assert method == "POST"
    assert url == tickflow_quotes.TICKFLOW_API_URL
    assert kwargs["json"] == {"symbols": ["002023.SZ", "601899.SH", "603992.SH"]}
    assert kwargs["headers"]["x-api-key"] == FIXTURE_KEY
    assert kwargs["timeout"] == 10
    assert kwargs["verify"] is True
    assert kwargs["allow_redirects"] is False
    assert kwargs["stream"] is True
    assert session.trust_env is False

    assert result["status"] == "DATA_AVAILABLE"
    assert result["row_count"] == 2
    rows = {row["symbol"]: row for row in result["quotes"]}
    assert list(rows) == ["002023.SZ", "601899.SH", "603992.SH"]
    assert rows["002023.SZ"]["account_id"] == ACCOUNT_ID
    assert rows["002023.SZ"]["source"] == "TICKFLOW"
    assert rows["002023.SZ"]["source_revision"] == REVISION
    assert rows["002023.SZ"]["adjustment_mode"] == "RAW"
    assert rows["002023.SZ"]["quote_time"].endswith("Z")
    assert rows["002023.SZ"]["first_received"].endswith("Z")
    assert rows["002023.SZ"]["first_received_clock_status"] == "LOCAL_CLOCK_UNVERIFIED"
    assert rows["002023.SZ"]["price_unit"] == "UNKNOWN"
    assert rows["002023.SZ"]["volume_unit"] == "UNKNOWN"
    assert rows["002023.SZ"]["amount_unit"] == "UNKNOWN"
    assert rows["002023.SZ"]["market_session"] == "pre_market"
    assert rows["002023.SZ"]["after_hours_status"] == "UNKNOWN"
    assert rows["002023.SZ"]["depth_status"] == "NOT_REQUESTED"
    assert rows["002023.SZ"]["depth_authorization"] == "UNKNOWN"
    assert rows["002023.SZ"]["purpose_authorization"] == "UNKNOWN"
    assert rows["002023.SZ"]["model_use_authorization"] == "UNKNOWN"
    assert rows["002023.SZ"]["execution_authority"] is False
    assert rows["002023.SZ"]["paper_data_eligible"] is False
    assert rows["601899.SH"]["status"] == "NO_QUOTE_RETURNED"
    serialized = json.dumps(result, ensure_ascii=False)
    assert FIXTURE_KEY not in serialized
    assert "amount_unit" in serialized


@pytest.mark.parametrize(("http_status", "expected"), [
    (401, "AUTH_INVALID"), (403, "ACCESS_DENIED"), (429, "RATE_LIMITED"),
])
def test_auth_access_and_rate_errors_are_distinct_and_body_is_not_returned(monkeypatch, http_status, expected):
    session, result = run_with_response(
        monkeypatch,
        FakeResponse(status_code=http_status, chunks=[b"fixture body must not escape"]),
    )
    assert len(session.calls) == 1
    assert result["status"] == expected
    assert result["http_status"] == http_status
    assert "fixture body" not in json.dumps(result)
    assert FIXTURE_KEY not in json.dumps(result)
    assert result["paper_data_eligible"] is False
    assert result["execution_authority"] is False


def test_redirect_is_blocked_without_following_location(monkeypatch):
    session, result = run_with_response(monkeypatch, FakeResponse(status_code=302))
    assert len(session.calls) == 1
    assert session.calls[0][1]["allow_redirects"] is False
    assert result["status"] == "REDIRECT_BLOCKED"
    assert result["quotes"] == []


@pytest.mark.parametrize(("api_key", "account_id", "source_revision", "expected"), [
    ("", ACCOUNT_ID, REVISION, "CREDENTIAL_REQUIRED"),
    (FIXTURE_KEY, "", REVISION, "ACCOUNT_NOT_INITIALIZED"),
    (FIXTURE_KEY, ACCOUNT_ID, "", "SOURCE_REVISION_REQUIRED"),
])
def test_missing_binding_stops_before_transport(monkeypatch, api_key, account_id, source_revision, expected):
    def forbidden_session():
        pytest.fail("transport must not be opened without complete bindings")

    monkeypatch.setattr(requests, "Session", forbidden_session)
    result = tickflow_quotes.query_tickflow_quotes(
        api_key=api_key, account_id=account_id, source_revision=source_revision,
    )
    assert result["status"] == expected
    assert result["quotes"] == []


def test_bad_price_or_timestamp_stays_non_actionable(monkeypatch):
    _, result = run_with_response(monkeypatch, FakeResponse(payload={"data": [
        {"symbol": "002023.SZ", "last_price": 0, "timestamp": 1_770_000_000_000},
        {"symbol": "601899.SH", "last_price": 10, "timestamp": "not-a-timestamp"},
        {"symbol": "603992.SH", "last_price": 10, "timestamp": 1_770_000_000_000},
        {"symbol": "603992.SH", "last_price": 11, "timestamp": 1_770_000_000_100},
    ]}))
    rows = {row["symbol"]: row for row in result["quotes"]}
    assert rows["002023.SZ"]["status"] == "PRICE_MISSING"
    assert rows["601899.SH"]["status"] == "QUOTE_TIME_MISSING"
    assert rows["603992.SH"]["status"] == "DUPLICATE_SYMBOL"
    assert result["row_count"] == 0
    assert result["paper_data_eligible"] is False
