import json
from datetime import datetime, timezone

import pytest

from aq_next.data.configured_history import ConfiguredHistoryError, configured_history_fetch
from aq_next.data.ifind_history import IfindHistoryAdapter, _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore


def body():
    return {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:59:31"],
            "table": {"open": ["10"], "high": ["11"], "low": ["9"], "latest": ["10.5"]}}]}


def adapter(response, mode="access_token"):
    calls = []
    class Transport:
        def post(self, url, **kwargs):
            calls.append((url, kwargs))
            if url.endswith("get_access_token"):
                return {"errorcode": 0, "data": {"access_token": "controlled-issued-quote"}}
            return _HttpReply(200, response, json.dumps(response).encode())
    return IfindHistoryAdapter({"provider_id": "IFIND", "auth_mode": mode},
                              {mode: "controlled-quote-token"}, transport=Transport(),
                              clock=lambda: datetime(2026, 10, 31, tzinfo=timezone.utc)), calls


def test_quote_original_configured_action_uses_protected_binding_without_network_lease(tmp_path, monkeypatch, isolated_profile_lease_factory):
    values = {}
    def save(store, value):
        values[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-store")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: values.get(str(store.path), ""))
    lease = isolated_profile_lease_factory(tmp_path)
    DataSourceSettings(tmp_path, profile_lease=lease).save({"provider_id": "IFIND", "auth_mode": "access_token",
        "auth_env": "", "credentials": {"access_token": "controlled-quote-token"}})
    calls = []
    def post(_self, url, **kwargs):
        calls.append((url, kwargs))
        assert not lease._active_operations
        return _HttpReply(200, body(), json.dumps(body()).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    result = configured_history_fetch({"provider_id": "IFIND", "operation": "quote", "symbol": "600000.SH"},
                                     profile_root=tmp_path, profile_lease=lease)
    assert len(calls) == 1 and calls[0][0].endswith("/real_time_quotation")
    assert calls[0][1]["json_body"] == {"codes": "600000.SH", "indicators": "open,high,low,latest"}
    assert result["quote"] == {"open": 10., "high": 11., "low": 9., "latest": 10.5}
    assert result["source"]["status"] == "OK"
    assert result["source"]["provider_time"] == "2026-10-30T14:59:31+08:00"
    assert result["source"]["provider_time"] != result["source"]["retrieved_at"]
    assert result["source"]["freshness_status"] == "UNVERIFIED"
    assert all(result[key] is False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
    assert result["cache_status"] == "NOT_STORED"
    assert "controlled-quote-token" not in json.dumps(result)
    assert not list(tmp_path.rglob("*.sqlite3"))
    assert not (tmp_path / "minute-replay-datasets").exists()


@pytest.mark.parametrize("change,code", [
    ("shape", "IFIND_QUOTE_SHAPE_UNSUPPORTED"), ("symbol", "IFIND_RESPONSE_SYMBOL_MISMATCH"),
    ("secret", "IFIND_RESPONSE_SENSITIVE_DATA"), ("permission", "IFIND_PERMISSION_DENIED"),
    ("expired", "IFIND_AUTH_EXPIRED"), ("ohlc", "IFIND_OHLC_INVALID"),
    ("echo", "IFIND_RESPONSE_REQUEST_MISMATCH"), ("empty", "IFIND_QUOTE_NO_DATA"),
])
def test_quote_rejects_unsupported_or_unavailable_response(change, code):
    response = body()
    if change == "shape": response["tables"][0]["table"]["latest"] = 10.5
    if change == "symbol": response["tables"][0]["thscode"] = "000001.SZ"
    if change == "secret": response["errmsg"] = "controlled-quote-token"
    if change == "permission": response.update(errorcode=-1, errmsg="permission denied")
    if change == "expired": response.update(errorcode=-1, errmsg="access token expired")
    if change == "ohlc": response["tables"][0]["table"]["high"] = [8]
    if change == "echo": response["inputParams"] = {"codes": "000001.SZ"}
    if change == "empty": response["tables"] = []
    api, calls = adapter(response)
    result = api.fetch_quote("600000.SH")
    assert len(calls) == 1
    assert result["error_code"] == code and result["source"]["status"] == "UNAVAILABLE"
    assert all(value is None for value in result["quote"].values())
    assert result["source"]["provider_time"] is None
    assert "controlled-quote-token" not in json.dumps(result)


@pytest.mark.parametrize("time_value,code", [(None, "IFIND_QUOTE_TIME_MISSING"),
                                            (["14:59:31"], "IFIND_QUOTE_TIME_UNSUPPORTED")])
def test_quote_partial_prices_and_unknown_provider_time_stay_unknown(time_value, code):
    response = body()
    response["tables"][0]["time"] = time_value
    response["tables"][0]["table"].pop("open")
    api, _ = adapter(response)
    result = api.fetch_quote("600000.SH")
    assert result["source"]["status"] == "PARTIAL" and result["quote"]["open"] is None
    assert result["quote"]["latest"] is not None
    assert result["source"]["provider_time"] is None
    assert result["source"]["retrieved_at"] == "2026-10-31T00:00:00Z"
    assert {item["code"] for item in result["missing"]} == {"IFIND_QUOTE_FIELD_MISSING", code}


def test_quote_refresh_uses_original_exchange_and_does_not_expose_issued_token():
    api, calls = adapter(body(), "refresh_token")
    result = api.fetch_quote("600000.SH")
    assert [url.rsplit("/", 1)[1] for url, _ in calls] == ["get_access_token", "real_time_quotation"]
    assert calls[-1][1]["headers"]["access_token"] == "controlled-issued-quote"
    assert result["source"]["status"] == "OK"
    assert "controlled-issued-quote" not in json.dumps(result, default=str)


def test_quote_wrong_provider_or_extra_fields_rejected_before_settings(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    for payload in ({"provider_id": "HITHINK_FINANCE_API", "operation": "quote", "symbol": "600000.SH"},
                    {"provider_id": "IFIND", "operation": "quote", "symbol": "600000.SH", "interval": "1m"}):
        with pytest.raises(ConfiguredHistoryError, match="CONFIGURED_HISTORY_REQUEST_INVALID"):
            configured_history_fetch(payload, profile_root=tmp_path, profile_lease=lease)
