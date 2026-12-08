import json

import pytest

from test_data_source_revision import revision_store, save_source
from aq_next.data.configured_history import ConfiguredHistoryError, configured_history_fetch
from aq_next.data.ifind_history import _HttpReply, _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings


def quote_body():
    return {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:00:01"],
            "table": {"open": [10], "high": [11], "low": [9], "latest": [10.5]}}]}


def read(store, lease, **kwargs):
    return configured_history_fetch({"provider_id": "IFIND", "operation": "quote", "symbol": "600000.SH", **kwargs},
                                    profile_root=store.root, profile_lease=lease)


def test_tracked_quote_returns_actual_binding_revision_without_broad_lease(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    calls = []
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        calls.append(url)
        return _HttpReply(200, quote_body(), json.dumps(quote_body()).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    result = read(store, lease, expected_source_revision=revision)
    assert len(calls) == 1 and result["quote"]["latest"] == 10.5
    assert result["source"]["source_revision"] == revision
    assert result["source"]["source_revision_status"] == "TRACKED"
    assert "controlled-" not in json.dumps(result)


@pytest.mark.parametrize("expected,code", [("dsr_" + "0" * 32, "IFIND_SOURCE_REVISION_CHANGED"),
                                         ("invalid-id", "IFIND_SOURCE_REVISION_INVALID")])
def test_quote_expected_revision_rejects_before_transport(revision_store, monkeypatch, expected, code):
    store, _, lease = revision_store
    save_source(store)
    monkeypatch.setattr(_RequestsTransport, "post", lambda *a, **kw: pytest.fail("no network on wrong revision"))
    with pytest.raises(ConfiguredHistoryError, match=code):
        read(store, lease, expected_source_revision=expected)


def test_quote_rejects_old_prices_after_other_window_rotates_configuration(revision_store, monkeypatch):
    store, _, lease = revision_store
    revision = save_source(store)["source_revision"]
    second = DataSourceSettings(store.root, profile_lease=lease)
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert kwargs["headers"]["access_token"] == "controlled-revision-token"
        save_source(second, "controlled-next-token")
        return _HttpReply(200, quote_body(), json.dumps(quote_body()).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        read(store, lease, expected_source_revision=revision)
    assert store.revision("IFIND")["source_revision"] != revision


def test_untracked_manual_quote_is_allowed_but_environment_change_is_not_claimed_tracked(revision_store, monkeypatch):
    store, _, lease = revision_store
    monkeypatch.setenv("AQN_QUOTE_REVISION_ENV", "controlled-env-before")
    store.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "AQN_QUOTE_REVISION_ENV"})
    def post(_self, url, **kwargs):
        assert kwargs["headers"]["access_token"] == "controlled-env-before"
        monkeypatch.setenv("AQN_QUOTE_REVISION_ENV", "controlled-env-after")
        return _HttpReply(200, quote_body(), json.dumps(quote_body()).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    result = read(store, lease)
    assert result["source"]["source_revision"] is None
    assert result["source"]["source_revision_status"] == "EXTERNAL_ENV_UNTRACKED"
    assert result["quote"]["latest"] == 10.5 and not result["execution_authority"]
    assert "controlled-env" not in json.dumps(result)
