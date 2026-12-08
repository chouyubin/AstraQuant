"""The real Bootstrap HTTP route for one selected iFinD observation."""
import _lease_support
from aq_next.data.ifind_history import _RequestsTransport
from aq_next.data.source_settings import DataSourceSettings
from aq_next.providers.secret_store import ProtectedSecretStore
from test_ifind_selected_minute_observation import acquire_selected
from test_workbench_http import bootstrap_serving


def test_selected_observation_can_be_saved_and_cold_read_through_original_http(tmp_path, monkeypatch):
    protected = {}
    def save(store, value):
        protected[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-envelope")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: protected[str(store.path)])
    lease = _lease_support.open_for(tmp_path)
    settings = DataSourceSettings(tmp_path, profile_lease=lease)
    payload, calls = acquire_selected((settings, protected, lease), monkeypatch)
    try:
        with bootstrap_serving(tmp_path) as (request, _root, _token):
            status, result = request("configured_history_fetch", payload)
            assert status == 200 and calls == ["entities", "minute"]
            observation = result["observation"]
            assert observation["symbol"] == payload["symbol"]
            assert observation["security"]["query"] == payload["security_query"]
            assert observation["source_revision"] == payload["expected_source_revision"]
            assert result["paper_data_eligible"] is False and result["model_input_authorized"] is False
            def forbidden_network(*_a, **_k):
                raise AssertionError("cold observation reads cannot send provider requests")
            monkeypatch.setattr(_RequestsTransport, "get", forbidden_network)
            monkeypatch.setattr(_RequestsTransport, "post", forbidden_network)
            status, read = request("configured_history_fetch", {"provider_id": "IFIND", "operation": "minute_observation_read",
                                                                    "observation_id": observation["observation_id"]})
            assert status == 200 and read == result
            status, catalog = request("configured_history_fetch", {"provider_id": "IFIND", "operation": "minute_observation_list",
                                                                       "symbol": payload["symbol"], "start": payload["start"],
                                                                       "end": payload["end"]})
            assert status == 200 and catalog["observations"] == [observation]
    finally:
        _lease_support.clear()
