from __future__ import annotations

from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import threading

import pytest

from aq_next.account_catalog import AccountCatalog
from aq_next.account_http import AccountHttpService
from aq_next.web import handler_for_bootstrap
from test_account_comparison_http import _open_catalog_account_owner


def _post(port, token, payload):
    connection = HTTPConnection("127.0.0.1", port, timeout=10)
    try:
        connection.request(
            "POST", "/api/accounts/comparison-chat",
            body=json.dumps(payload).encode("utf-8"),
            headers={"Host": f"127.0.0.1:{port}", "Content-Type": "application/json",
                     "X-AQN-CSRF": token},
        )
        response = connection.getresponse()
        return response.status, json.loads(response.read())
    finally:
        connection.close()


def test_comparison_chat_uses_only_selected_original_accounts_without_a_long_lease(tmp_path, monkeypatch):
    import aq_next.research.account_comparison_chat as chat_owner

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    root = tmp_path / "catalog"
    catalog = AccountCatalog(root)
    accounts = [catalog.create_account(name=f"Isolated {i}", initial_cash="100000.00",
                                       command_key=f"comparison-chat-test-{i}") for i in range(3)]
    profile, lease, bootstrap, app = _open_catalog_account_owner(accounts[0], catalog, monkeypatch)
    selected = [accounts[1]["account_id"], accounts[0]["account_id"]]
    sampled, calls = [], []

    class OfflineLauncher:
        def account_comparison(self, account_id):
            assert not lease._active_operations
            sampled.append(account_id)
            return {"account_id": account_id, "host_status": "STOPPED",
                    "host_identity_verified": False, "snapshot": None}

    service = AccountHttpService(root, current_profile=profile)
    service._catalog, service._launcher = catalog, OfflineLauncher()
    handler = handler_for_bootstrap(bootstrap)
    handler._aqn_account_directory = service

    def controlled_chat(**kwargs):
        assert not lease._active_operations
        assert kwargs["owner_account_id"] == accounts[0]["account_id"]
        assert kwargs["account_ids"] == selected
        assert len(kwargs["selection_binding_digest"]) == 64
        kwargs["context_guard"]()
        rows = kwargs["comparison_loader"]()
        assert [row["account_id"] for row in rows] == selected
        assert all(row["values"]["cash"] is None for row in rows)
        assert all(row["identity_verified"] is False for row in rows)
        original_accounts = catalog.list_accounts()
        changed_accounts = [dict(row, status="ARCHIVED") if row["account_id"] == selected[0]
                            else row for row in original_accounts]
        with monkeypatch.context() as patch:
            patch.setattr(catalog, "list_accounts", lambda: changed_accounts)
            with pytest.raises(ValueError, match="ACCOUNT_COMPARISON_CATALOG_CHANGED"):
                kwargs["context_guard"]()
        with monkeypatch.context() as patch:
            patch.setattr(app, "_runtime", object())
            with pytest.raises(ValueError, match="ACCOUNT_COMPARISON_OWNER_CHANGED"):
                kwargs["context_guard"]()
        kwargs["context_guard"]()
        calls.append("controlled")
        return {"schema": "AQN-ACCOUNT-COMPARISON-CHAT/1",
                "command_key": kwargs["command_key"], "account_ids": selected,
                "outcome_status": "completed", "reply": "受控比较", "limitations": [],
                "execution_authority": False}

    monkeypatch.setattr(chat_owner, "run_account_comparison_chat", controlled_chat)
    from aq_next.workbench import Workbench
    original_comparison = Workbench.account_comparison_chat
    errors = []

    def capture_error(self, *args, **kwargs):
        try:
            return original_comparison(self, *args, **kwargs)
        except Exception as error:
            errors.append(error)
            raise

    monkeypatch.setattr(Workbench, "account_comparison_chat", capture_error)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    payload = {"command_key": "comparison-chat-command", "message": "比较账户", "account_ids": selected}
    try:
        status, result = _post(server.server_port, handler._aqn_csrf_token, payload)
        if status != 200 and errors:
            raise errors[0]
        assert status == 200, result
        assert result["reply"] == "受控比较"
        assert result["account_ids"] == selected and result["execution_authority"] is False
        assert calls == ["controlled"]
        assert set(sampled) == set(selected) and accounts[2]["account_id"] not in sampled

        status, _ = _post(server.server_port, handler._aqn_csrf_token,
                          {**payload, "values": {"cash": "999999999"}})
        assert status == 400 and calls == ["controlled"]
        status, _ = _post(server.server_port, "invalid-token", payload)
        assert status == 403 and calls == ["controlled"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()


def test_original_comparison_chat_http_replays_without_resampling_or_recalling_model(tmp_path, monkeypatch):
    from dataclasses import replace
    from types import SimpleNamespace
    from aq_next.workbench import Workbench

    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    root = tmp_path / "catalog"
    catalog = AccountCatalog(root)
    accounts = [catalog.create_account(name=f"Chat {i}", initial_cash="100000.00",
                                       command_key=f"comparison-real-owner-{i}") for i in range(2)]
    profile, lease, bootstrap, app = _open_catalog_account_owner(accounts[0], catalog, monkeypatch)
    selected = [row["account_id"] for row in accounts]
    sampled, completions = [], []

    class OfflineLauncher:
        def account_comparison(self, account_id):
            assert not lease._active_operations
            sampled.append(account_id)
            return {"account_id": account_id, "host_status": "STOPPED",
                    "host_identity_verified": False, "snapshot": None}

    class ControlledModel:
        def complete(self, request_id, messages):
            assert not lease._active_operations
            assert "SOURCE_VALUE_UNVERIFIED" in messages[-1]["content"]
            completions.append(request_id)
            return SimpleNamespace(content=json.dumps({"reply": "来源不足，当前无法比较。",
                                                        "limitations": ["账户来源未核验"]}, ensure_ascii=False),
                                   model="controlled-model", provider_id="controlled")

    from aq_next.paper_bootstrap import bootstrap_workbench_for
    bootstrap_workbench_for(bootstrap)._workbench_for_current_state()
    model = ControlledModel()
    monkeypatch.setattr(app, "_spec", replace(app._spec, model_ready=True, model_name="controlled-model"))
    monkeypatch.setattr(app._runtime, "_budget_client", model)
    monkeypatch.setattr(Workbench, "_strategy_model_capability",
                        lambda _self: (model, True, "controlled-model", None))
    service = AccountHttpService(root, current_profile=profile)
    service._catalog, service._launcher = catalog, OfflineLauncher()
    handler = handler_for_bootstrap(bootstrap)
    handler._aqn_account_directory = service
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    payload = {"command_key": "original-comparison-command", "message": "比较账户", "account_ids": selected}
    try:
        status, first = _post(server.server_port, handler._aqn_csrf_token, payload)
        assert status == 200, first
        assert first["outcome_status"] == "completed" and first["reply"] == "来源不足，当前无法比较。"
        assert first["execution_authority"] is False
        assert len(completions) == 1 and set(sampled) == set(selected)
        status, replay = _post(server.server_port, handler._aqn_csrf_token, payload)
        assert status == 200 and replay == first
        assert len(completions) == 1 and len(sampled) == 2
        status, conflict = _post(server.server_port, handler._aqn_csrf_token,
                                 {**payload, "account_ids": list(reversed(selected))})
        assert status == 200 and conflict["outcome_status"] == "blocked"
        assert len(completions) == 1 and len(sampled) == 2
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()
