from __future__ import annotations

from datetime import date, datetime, timezone
from decimal import Decimal
import json

import pytest

from aq_next.data.ifind_history import (
    IfindHistoryAdapter,
    IfindHistoryError,
    _HttpReply,
)


class _SyntheticTransport:
    def __init__(self, *replies):
        self.replies = list(replies)
        self.calls = []

    def post(self, url, *, headers, json_body, timeout):
        self.calls.append({
            "url": url,
            "headers": dict(headers),
            "json": dict(json_body),
            "timeout": timeout,
        })
        if not self.replies:
            raise AssertionError("unexpected synthetic transport call")
        return self.replies.pop(0)


def _config(auth_mode="access_token"):
    return {
        "provider_id": "IFIND",
        "connection_mode": "http",
        "base_url": "https://quantapi.51ifind.com/api/v1",
        "auth_mode": auth_mode,
        "timeout": 20,
    }


def _history(symbol, *, times=None):
    dates = times or ["2024-01-02", "2024-01-03"]
    return {
        "errorcode": 0,
        "errmsg": "success",
        "tables": [{
            "thscode": symbol,
            "time": dates,
            "table": {
                "open": ["10.00"] * len(dates),
                "high": ["11.00"] * len(dates),
                "low": ["9.00"] * len(dates),
                "close": ["10.50"] * len(dates),
            },
        }],
    }


def _adapter(transport, *, auth_mode="access_token", credential="synthetic-access-token"):
    return IfindHistoryAdapter(
        _config(auth_mode), {auth_mode: credential},
        transport=transport,
        clock=lambda: datetime(2024, 1, 4, 2, 0, tzinfo=timezone.utc),
    )


def test_fetches_raw_daily_ohlc_with_documented_quantapi_request():
    symbol = "600000.SH"
    transport = _SyntheticTransport(_history(symbol))
    result = _adapter(transport).fetch_daily(symbol, "2024-01-01", "2024-01-05")

    request, = transport.calls
    assert request["url"] == "https://quantapi.51ifind.com/api/v1/cmd_history_quotation"
    assert request["headers"]["access_token"] == "synthetic-access-token"
    assert request["json"] == {
        "codes": symbol,
        "indicators": "open,high,low,close",
        "startdate": "2024-01-01",
        "enddate": "2024-01-05",
        "functionpara": {
            "Interval": "D", "CPS": 1, "Fill": "Omit", "Currency": "YSHB",
        },
    }
    assert [row["date"] for row in result["rows"]] == ["2024-01-02", "2024-01-03"]
    assert result["rows"][0]["open"] == Decimal("10.00")
    assert result["rows"][0]["high"] == Decimal("11.00")
    assert result["rows"][0]["volume"] is None
    assert result["rows"][0]["amount"] is None
    assert result["rows"][0]["provider_id"] == "IFIND"
    assert result["rows"][0]["fetched_at"] == "2024-01-04T02:00:00Z"
    assert result["source"]["adjust"] == "raw"
    assert result["source"]["adjust_parameter"] == {"CPS": 1}
    assert result["source"]["volume_unit"] == "UNVERIFIED"
    assert result["source"]["amount_unit"] == "UNVERIFIED"
    assert {item["field"] for item in result["missing"]} == {"volume", "amount"}
    assert result["source"]["paper_data_eligible"] is False


@pytest.mark.parametrize("symbol", [
    "600000.SH",  # official manual exchange-suffix form
    "000001.SZ",  # official manual exchange-suffix form
    "300033.SZ",  # official history example
    "688001.SH",  # caller-supplied Shanghai code; no market code is rewritten
])
def test_documented_sh_sz_suffixes_are_sent_verbatim(symbol):
    transport = _SyntheticTransport(_history(symbol, times=["2024-01-02"]))
    result = _adapter(transport).fetch_daily(symbol, "2024-01-02", "2024-01-02")
    assert transport.calls[0]["json"]["codes"] == symbol
    assert result["rows"][0]["date"] == "2024-01-02"


def test_refresh_token_uses_existing_get_access_token_flow_without_persisting_it():
    refresh = "synthetic-refresh-token"
    access = "synthetic-issued-access-token"
    symbol = "300033.SZ"
    transport = _SyntheticTransport(
        {"errorcode": 0, "data": {"access_token": access}},
        _history(symbol, times=["2024-01-02"]),
    )
    result = _adapter(
        transport, auth_mode="refresh_token", credential=refresh,
    ).fetch_daily(symbol, "2024-01-02", "2024-01-02")

    token_call, history_call = transport.calls
    assert token_call["url"].endswith("/get_access_token")
    assert token_call["headers"]["refresh_token"] == refresh
    assert token_call["json"] == {}
    assert history_call["headers"]["access_token"] == access
    assert "refresh_token" not in history_call["headers"]
    assert not any("update" in call["url"] for call in transport.calls)
    rendered = json.dumps({"source": result["source"], "missing": result["missing"]})
    assert refresh not in rendered
    assert access not in rendered


def test_provider_permission_error_and_empty_data_are_distinct():
    denied = _SyntheticTransport({
        "errorcode": 1007,
        "errmsg": "权限不足",
        "tables": [],
    })
    denied_result = _adapter(denied).fetch_daily("600000.SH", "2024-01-02", "2024-01-02")
    assert denied_result["rows"] == []
    assert denied_result["source"]["status"] == "IFIND_PERMISSION_DENIED"
    assert any(row["code"] == "IFIND_PERMISSION_DENIED" for row in denied_result["missing"])
    assert "权限不足" not in str(denied_result)

    empty = _SyntheticTransport({"errorcode": 0, "tables": []})
    empty_result = _adapter(empty).fetch_daily("600000.SH", "2024-01-02", "2024-01-02")
    assert empty_result["source"]["status"] == "NO_DATA"
    assert any(row["code"] == "IFIND_NO_DATA" for row in empty_result["missing"])
    assert not any(row["code"] == "IFIND_PERMISSION_DENIED" for row in empty_result["missing"])


def test_redirect_is_rejected_and_bse_mapping_is_not_guessed():
    redirected = _SyntheticTransport(_HttpReply(302, None))
    redirect_result = _adapter(redirected).fetch_daily(
        "600000.SH", "2024-01-02", "2024-01-02",
    )
    assert redirect_result["source"]["status"] == "IFIND_REDIRECT_REJECTED"
    assert any(row.get("http_status") == 302 for row in redirect_result["missing"])

    bse = _SyntheticTransport()
    bse_result = _adapter(bse).fetch_daily("920001.BJ", "2024-01-02", "2024-01-02")
    assert bse.calls == []
    assert bse_result["source"]["status"] == "UNSUPPORTED_CODE_MAPPING"
    assert any(row["code"] == "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED" for row in bse_result["missing"])


def test_unsupported_adjustment_and_bad_credentials_fail_before_transport():
    transport = _SyntheticTransport()
    adapter = _adapter(transport)
    with pytest.raises(IfindHistoryError) as exc_info:
        adapter.fetch_daily("600000.SH", "2024-01-02", "2024-01-02", adjust="forward")
    assert exc_info.value.code == "IFIND_ADJUSTMENT_UNSUPPORTED"
    assert transport.calls == []

    with pytest.raises(IfindHistoryError) as bad_credentials:
        IfindHistoryAdapter(_config(), {"access_token": "dummy", "refresh_token": "extra"}, transport=transport)
    assert bad_credentials.value.code == "IFIND_CREDENTIALS_INVALID"


def test_row_count_limit_is_checked_before_materializing_rows():
    symbol = "600000.SH"
    count = 5_001
    dates = [date.fromordinal(date(2000, 1, 1).toordinal() + offset).isoformat() for offset in range(count)]
    payload = _history(symbol, times=dates)
    transport = _SyntheticTransport(payload)
    result = _adapter(transport).fetch_daily(symbol, dates[0], dates[-1])
    assert result["rows"] == []
    assert result["source"]["status"] == "IFIND_ROW_LIMIT_EXCEEDED"
    assert any(row["code"] == "IFIND_ROW_LIMIT_EXCEEDED" for row in result["missing"])
