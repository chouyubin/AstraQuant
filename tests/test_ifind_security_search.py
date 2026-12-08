import json
from types import SimpleNamespace
import pytest

from test_data_source_revision import revision_store, save_source
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError
from aq_next.data.ifind_history import (
    IfindHistoryAdapter, _RequestsTransport, _HttpReply, _FetchFailure,
    SECURITY_URL, BASE_URL, MAX_RESPONSE_BYTES,
)
from aq_next.data.source_settings import DataSourceSettings


def entities(symbol="920001.BJ", name="提供方北交证券"):
    return {"thscodes": [symbol], "datas": [{"thscode": symbol, "name": name}]}


def quote(symbol="920001.BJ"):
    return {"errorcode": 0, "tables": [{"thscode": symbol, "time": ["2026-10-31 10:30:00"],
            "table": {"open": [10], "high": [11], "low": [9], "latest": [10.5]}}]}


def reply(body):
    return _HttpReply(200, None, json.dumps(body, ensure_ascii=False).encode())


def call(store, lease, operation="search_security", **fields):
    return configured_history_fetch({"provider_id": "IFIND", "operation": operation, "query": "北交简称", **fields},
                                    profile_root=store.root, profile_lease=lease)


def mock_transport(monkeypatch, lease, search=None, prices=None):
    calls = []
    def get(_self, url, **kwargs):
        assert not lease._active_operations
        assert url == SECURITY_URL and kwargs["params"] == {"entities": '["北交简称"]', "market": "A股"}
        assert kwargs["timeout"] <= 30
        calls.append("search")
        return reply(entities() if search is None else search)
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        calls.append(url.rsplit("/", 1)[1])
        assert kwargs["json_body"] == {"codes": "920001.BJ", "indicators": "open,high,low,latest"}
        return reply(quote() if prices is None else prices)
    monkeypatch.setattr(_RequestsTransport, "get", get)
    monkeypatch.setattr(_RequestsTransport, "post", post)
    return calls


def test_search_official_candidates_are_non_authorizing_and_revision_bound(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    calls = mock_transport(monkeypatch, lease)
    result = call(store, lease, expected_source_revision=revision)
    assert result["query"] == "北交简称" and result["candidates"] == [{"name": "提供方北交证券", "symbol": "920001.BJ"}]
    assert result["source"]["status"] == "OK" and result["source"]["source_revision"] == revision
    assert result["source"]["rights_status"] == "UNKNOWN" and calls == ["search"]
    assert all(result[key] is False for key in ("paper_data_eligible", "model_input_authorized", "execution_authority"))
    assert "controlled-revision-token" not in json.dumps(result)


def test_selected_bj_is_researched_in_same_operation_but_direct_bj_stays_closed(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    calls = mock_transport(monkeypatch, lease)
    result = call(store, lease, "quote_by_security", symbol="920001.BJ", expected_source_revision=revision)
    assert calls == ["search", "real_time_quotation"] and result["operation"] == "quote"
    assert result["quote"]["latest"] == 10.5 and result["source"]["source_revision"] == revision
    assert result["security"] == {"query": "北交简称", "name": "提供方北交证券", "symbol": "920001.BJ", "verification": "IFIND_GET_ENTITIES_RECHECKED"}
    direct = configured_history_fetch({"provider_id": "IFIND", "operation": "quote", "symbol": "920001.BJ"},
                                     profile_root=store.root, profile_lease=lease)
    assert direct["error_code"] == "IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"
    assert calls == ["search", "real_time_quotation"]


def test_changed_search_selection_never_falls_back_to_direct_quote(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = mock_transport(monkeypatch, lease, search=entities("600000.SH", "另一证券"))
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SECURITY_SELECTION_MISMATCH"):
        call(store, lease, "quote_by_security", symbol="920001.BJ")
    assert calls == ["search"]


def test_selected_quote_wrong_echo_returns_no_prices(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = mock_transport(monkeypatch, lease, prices=quote("600000.SH"))
    result = call(store, lease, "quote_by_security", symbol="920001.BJ")
    assert result["error_code"] == "IFIND_RESPONSE_SYMBOL_MISMATCH"
    assert all(value is None for value in result["quote"].values()) and len(calls) == 2


@pytest.mark.parametrize("bad,code", [
    ({"thscodes": ["920001.BJ"], "datas": []}, "IFIND_SECURITY_RESPONSE_INVALID"),
    ({"thscodes": ["920001.BJ", "920001.BJ"], "datas": []}, "IFIND_SECURITY_RESPONSE_INVALID"),
    ({"thscodes": ["x"] * 21, "datas": []}, "IFIND_SECURITY_CANDIDATE_LIMIT_EXCEEDED"),
    ({"thscodes": ["920001.BJ"], "datas": [{"thscode": "920001.BJ", "name": "https://sensitive.invalid"}]}, "IFIND_RESPONSE_SENSITIVE_DATA"),
    ({"errorcode": -1, "errmsg": "token expired"}, "IFIND_AUTH_EXPIRED"),
])
def test_bad_search_is_explicit_unavailable_without_partial_candidates(revision_store, monkeypatch, bad, code):
    store, _, lease = revision_store
    save_source(store)
    calls = mock_transport(monkeypatch, lease, search=bad)
    result = call(store, lease)
    assert result["source"]["status"] == "UNAVAILABLE" and result["candidates"] == [] and result["error_code"] == code
    assert calls == ["search"] and "sensitive.invalid" not in json.dumps(result)


@pytest.mark.parametrize("stage", ["before", "after_search", "after_quote"])
def test_revision_rotation_never_publishes_wrong_binding(revision_store, monkeypatch, stage):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    second = DataSourceSettings(store.root, profile_lease=lease)
    calls = []
    def get(*args, **kwargs):
        assert not lease._active_operations
        calls.append("search")
        if stage == "after_search": save_source(second, "controlled-replacement")
        return reply(entities())
    def post(*args, **kwargs):
        assert not lease._active_operations
        calls.append("quote")
        if stage == "after_quote": save_source(second, "controlled-replacement")
        return reply(quote())
    monkeypatch.setattr(_RequestsTransport, "get", get)
    monkeypatch.setattr(_RequestsTransport, "post", post)
    if stage == "before": save_source(second, "controlled-replacement")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        call(store, lease, "quote_by_security", symbol="920001.BJ", expected_source_revision=revision)
    assert calls == {"before": [], "after_search": ["search"], "after_quote": ["search", "quote"]}[stage]


def test_refresh_token_is_exchanged_once_for_combined_search_and_quote():
    calls = []
    class Transport:
        def get(self, url, **kwargs):
            assert kwargs["headers"]["access_token"] == "controlled-issued"
            calls.append("search")
            return entities()
        def post(self, url, **kwargs):
            action = url.rsplit("/", 1)[1]
            calls.append(action)
            if action == "get_access_token": return {"errorcode": 0, "data": {"access_token": "controlled-issued"}}
            assert kwargs["headers"]["access_token"] == "controlled-issued"
            return quote()
    adapter = IfindHistoryAdapter({"provider_id": "IFIND", "base_url": BASE_URL, "auth_mode": "refresh_token"},
                                  {"refresh_token": "controlled-refresh"}, transport=Transport())
    result = adapter.quote_by_security("北交简称", "920001.BJ")
    assert calls == ["get_access_token", "search", "real_time_quotation"] and result["quote"]["latest"] == 10.5
    assert "controlled-" not in json.dumps(result, default=str)


def test_get_transport_tls_redirect_and_size_bounds(monkeypatch):
    import requests
    observed = []
    class Response:
        status_code = 200
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def iter_content(self, **kwargs): yield b"x" * (MAX_RESPONSE_BYTES + 1)
    class Session:
        trust_env = True
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def get(self, url, **kwargs):
            assert self.trust_env is False and kwargs["verify"] is True and kwargs["allow_redirects"] is False and kwargs["stream"] is True
            observed.append(url)
            return Response()
    monkeypatch.setattr(requests, "Session", Session)
    with pytest.raises(_FetchFailure, match="IFIND_RESPONSE_TOO_LARGE"):
        _RequestsTransport().get(SECURITY_URL, headers={}, params={}, timeout=1)
    assert observed == [SECURITY_URL]


def test_empty_search_and_invalid_query_are_not_auto_selected(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = mock_transport(monkeypatch, lease, search={"thscodes": [], "datas": []})
    result = call(store, lease)
    assert result["source"]["status"] == "NO_MATCH" and result["candidates"] == [] and result["error_code"] is None
    for query in ("", "前后空格 ", "字" * 31, "https://example.invalid"):
        with pytest.raises(ConfiguredHistoryError, match="IFIND_SECURITY_QUERY_INVALID"):
            call(store, lease, query=query)
    assert calls == ["search"]


def test_unknown_error_code_type_is_not_inferred_as_success(revision_store, monkeypatch):
    store, _, lease = revision_store
    save_source(store)
    calls = mock_transport(monkeypatch, lease, search={**entities(), "errorcode": 0.0})
    result = call(store, lease)
    assert result["source"]["status"] == "UNAVAILABLE" and result["candidates"] == []
    assert result["error_code"] == "IFIND_PROVIDER_ERROR" and calls == ["search"]
