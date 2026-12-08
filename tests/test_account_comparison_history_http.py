"""The product history route must stay a cold, same-account read."""
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import threading

from aq_next.account_catalog import AccountCatalog
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.strategy_workspace import StrategyWorkspaceStore
from aq_next.web import handler_for_bootstrap
from aq_next.workbench import Workbench


def test_comparison_history_http_before_paper_open_never_creates_workspace(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "data"))
    catalog = AccountCatalog(tmp_path / "catalog")
    account = catalog.create_account(name="history-only", initial_cash="100000.00",
                                     command_key="history-only-test")
    profile = catalog.profile_path(account["account_id"])
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    workspace_path = profile / StrategyWorkspaceStore.FILE_NAME
    assert not workspace_path.exists()

    # A Workbench constructor reads runtime/recovery views. This cold history
    # request must use only the original read-only strategy store.
    monkeypatch.setattr(Workbench, "__init__", lambda *_a, **_k: (_ for _ in ()).throw(
        AssertionError("history must not construct or recover a Workbench")))
    handler = handler_for_bootstrap(bootstrap)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            connection.request("POST", "/api/workbench/account_comparison_chat_history",
                body=json.dumps({"limit": 20}), headers={
                    "Host": f"127.0.0.1:{server.server_port}",
                    "Content-Type": "application/json", "X-AQN-CSRF": handler._aqn_csrf_token,
                })
            response = connection.getresponse()
            result = json.loads(response.read())
        finally:
            connection.close()
        assert response.status == 200, result
        assert result["schema"] == "AQN-ACCOUNT-COMPARISON-HISTORY/1"
        assert result["account_id"] == account["account_id"]
        assert result["items"] == [] and result["next_cursor"] is None
        assert result["read_only"] is True and result["execution_authority"] is False
        assert not workspace_path.exists()

        # Save one controlled original turn, then forbid all new model or
        # source sampling while the same HTTP endpoint discovers it.
        from aq_next.research.account_comparison_chat import run_account_comparison_chat
        from aq_next.paper_profile import FILE_NAME, profile_binding
        from test_account_comparison_chat_owner import Model, rows
        from test_paper_profile import _body
        # The original comparison is created only after assembly publishes a
        # profile manifest. Supply that test-only identity without opening a
        # runtime; a newly created but unassembled account has no such file.
        manifest = _body()
        manifest.update(account_id=account["account_id"], profile_binding=profile_binding(profile))
        (profile / FILE_NAME).write_text(json.dumps(manifest), encoding="utf-8")
        store = StrategyWorkspaceStore(profile, profile_lease=lease)
        model = Model(lease)
        saved = run_account_comparison_chat(
            store=store, command_key="history-route-original", message="比较已保存的账户",
            account_ids=["b", "a"], comparison_loader=rows, owner_account_id=account["account_id"],
            configuration_digest="a" * 64, selection_binding_digest="c" * 64,
            model_client=model, model_ready=True, context_guard=lambda: None,
        )
        assert saved["outcome_status"] == "completed" and len(model.calls) == 1
        original_bytes = workspace_path.read_bytes()
        monkeypatch.setattr(model, "complete", lambda *_a, **_k: (_ for _ in ()).throw(
            AssertionError("history must never invoke a model")))
        connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
        try:
            connection.request("POST", "/api/workbench/account_comparison_chat_history",
                body=json.dumps({"limit": 20}), headers={
                    "Host": f"127.0.0.1:{server.server_port}",
                    "Content-Type": "application/json", "X-AQN-CSRF": handler._aqn_csrf_token,
                })
            response = connection.getresponse()
            page = json.loads(response.read())
        finally:
            connection.close()
        assert response.status == 200 and page["status"] == "AVAILABLE", page
        assert page["items"][0]["question"] == "比较已保存的账户"
        assert page["items"][0]["answer"]["limitations"] == ["回撤值未知"]
        assert workspace_path.read_bytes() == original_bytes and len(model.calls) == 1
        assert bootstrap.paper_application is None
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()
