import hashlib
import json

import pytest

from aq_next.data.configured_history import ConfiguredHistoryError, configured_history_fetch
from aq_next.data.ifind_history import IfindHistoryAdapter, IfindHistoryError, _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore


START = "2026-10-30T09:30:00+08:00"
END = "2026-10-30T15:00:00+08:00"


def reply(times=None):
    stamps = times or ["2026-10-30 09:31:00", "2026-10-30 14:59:00"]
    return {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": stamps,
            "table": {"open": ["10"] * len(stamps), "high": ["11"] * len(stamps),
                      "low": ["9"] * len(stamps), "close": ["10.5"] * len(stamps)}}]}


def adapter(body):
    class Transport:
        calls = []
        def post(self, url, **kwargs):
            self.calls.append((url, kwargs))
            raw = json.dumps(body).encode()
            return _HttpReply(200, body, raw)
    transport = Transport()
    return IfindHistoryAdapter({"provider_id": "IFIND", "auth_mode": "access_token"},
                               {"access_token": "controlled-minute-token"}, transport=transport), transport


def test_original_configured_action_fetches_minutes_without_daily_cache(tmp_path, monkeypatch, isolated_profile_lease_factory):
    values = {}
    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-store")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: values.get(str(store.path), ""))
    lease = isolated_profile_lease_factory(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)
    settings.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "",
                   "credentials": {"access_token": "controlled-minute-token"}})
    calls = []
    body = reply()
    raw = json.dumps(body).encode()
    def transport(_self, url, **kwargs):
        calls.append((url, kwargs))
        return _HttpReply(200, body, raw)
    monkeypatch.setattr(_RequestsTransport, "post", transport)
    result = configured_history_fetch(
        {"provider_id": "IFIND", "symbol": "600000.SH", "start": START, "end": END,
         "adjust": "raw", "interval": "1m"}, profile_root=tmp_path, profile_lease=lease)
    assert len(calls) == 1
    url, request = calls[0]
    assert url.endswith("/high_frequency")
    assert request["json_body"] == {
        "codes": "600000.SH", "indicators": "open,high,low,close",
        "starttime": "2026-10-30 09:30:00", "endtime": "2026-10-30 15:00:00",
        "functionpara": {"Interval": "1", "CPS": "no", "Fill": "Original", "Timeformat": ""}}
    assert result["interval"] == "1m" and len(result["rows"]) == 2
    assert result["rows"][0]["timestamp"] == "2026-10-30T09:31:00+08:00"
    assert result["rows"][0]["close"] == 10.5
    assert all(row["volume"] is None and row["amount"] is None for row in result["rows"])
    assert result["cache_status"] == "STORED_PRICE_ONLY" and result["cache"]["written"] == 0
    assert result["price_observation"]["evidence_class"] == "IFIND_MINUTE_PRICE_ONLY"
    assert not result["paper_data_eligible"] and not result["execution_authority"]
    assert result["source"]["response_evidence"]["sha256"] == hashlib.sha256(raw).hexdigest()
    public = json.dumps(result)
    assert "controlled-minute-token" not in public and "_source_response_bytes" not in public
    assert not list(tmp_path.rglob("*.sqlite3"))
    assert {item.get("field") for item in result["missing"]} == {"volume", "amount"}


@pytest.mark.parametrize("start,end", [
    ("2026-10-30T09:30:00Z", END), (START, "2026-10-31T15:00:00+08:00"),
    ("2026-10-30T12:00:00+08:00", END), ("2026-10-30T09:31:01+08:00", END),
])
def test_invalid_minute_window_rejected_before_transport(start, end):
    api, transport = adapter(reply())
    with pytest.raises(IfindHistoryError):
        api.fetch_minutes("600000.SH", start, end)
    assert transport.calls == []


@pytest.mark.parametrize("change,code", [
    ("duplicate", "IFIND_DUPLICATE_ROW"), ("lunch", "IFIND_DATE_OUT_OF_RANGE"),
    ("symbol", "IFIND_RESPONSE_SYMBOL_MISMATCH"), ("ohlc", "IFIND_OHLC_INVALID"),
    ("secret", "IFIND_RESPONSE_SENSITIVE_DATA"), ("echo", "IFIND_RESPONSE_REQUEST_MISMATCH"),
])
def test_invalid_provider_minutes_do_not_escape_as_prices(change, code):
    body = reply()
    if change == "duplicate": body["tables"][0]["time"][1] = body["tables"][0]["time"][0]
    if change == "lunch": body["tables"][0]["time"][1] = "2026-10-30 12:15:00"
    if change == "symbol": body["tables"][0]["thscode"] = "000001.SZ"
    if change == "ohlc": body["tables"][0]["table"]["high"][0] = "8"
    if change == "secret": body["errmsg"] = "controlled-minute-token"
    if change == "echo": body["inputParams"] = {"codes": "000001.SZ"}
    api, _ = adapter(body)
    result = api.fetch_minutes("600000.SH", START, END)
    assert result["rows"] == [] and result["source"]["status"] == code
    assert "_source_response_bytes" not in result
    assert "controlled-minute-token" not in json.dumps(result)


def test_minute_refresh_binding_exchanges_token_then_calls_original_endpoint():
    calls = []
    body = reply()
    class Transport:
        def post(self, url, **kwargs):
            calls.append((url, kwargs))
            if url.endswith("/get_access_token"):
                return {"errorcode": 0, "data": {"access_token": "controlled-issued-token"}}
            assert kwargs["headers"]["access_token"] == "controlled-issued-token"
            assert "refresh_token" not in kwargs["headers"]
            return _HttpReply(200, body, json.dumps(body).encode())
    api = IfindHistoryAdapter({"provider_id": "IFIND", "auth_mode": "refresh_token",
                               "history_protocol": "history_data"},
                              {"refresh_token": "controlled-refresh-token"}, transport=Transport())
    result = api.fetch_minutes("600000.SH", START, END)
    assert [url.rsplit("/", 1)[1] for url, _ in calls] == ["get_access_token", "high_frequency"]
    assert result["source"]["status"] == "AVAILABLE"
    assert calls[1][1]["json_body"]["functionpara"]["CPS"] == "no"
    assert "reqBody" not in calls[1][1]["json_body"]
    public = {key: value for key, value in result.items() if not key.startswith("_")}
    assert "controlled-issued-token" not in json.dumps(public, default=str)
    assert "controlled-refresh-token" not in json.dumps(public, default=str)
