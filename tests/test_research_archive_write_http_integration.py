"""Controlled original Bootstrap HTTP lookup of archive command receipts."""
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer
import json
import threading

from aq_next.account_catalog import AccountCatalog
from aq_next.research.archives import ResearchArchives
from aq_next.web import handler_for_bootstrap
from test_account_comparison_http import _open_catalog_account_owner
from test_research_archive_write_read import saved


def test_original_bootstrap_archive_lookup_is_read_only_during_transfer_fence(tmp_path, monkeypatch):
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(tmp_path / "isolated-user-data"))
    catalog = AccountCatalog(tmp_path / "catalog")
    account = catalog.create_account(name="Isolated archive lookup", initial_cash="100000.00",
                                     command_key="archive-http-account")
    profile, lease, bootstrap, app = _open_catalog_account_owner(account, catalog, monkeypatch)
    owner = ResearchArchives(profile, lease)
    request, receipt = saved(owner)
    before = owner.store.path.read_bytes()

    def denied_write(*_args, **_kwargs):
        raise AssertionError("read-only lookup must not invoke a write")

    def transfer_fence(*_args, **_kwargs):
        raise AssertionError("read-only lookup must not require transfer execution")

    monkeypatch.setattr(ResearchArchives, "write", denied_write)
    monkeypatch.setattr(bootstrap, "_require_transfer_execution", transfer_fence)
    handler = handler_for_bootstrap(bootstrap)
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.daemon_threads = True
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    connection = HTTPConnection("127.0.0.1", server.server_port, timeout=10)
    try:
        payload = {"action": "save_research_archive", "request": request}
        connection.request("POST", "/api/workbench/research_archive_write_read",
            body=json.dumps(payload).encode("utf-8"),
            headers={"Host": f"127.0.0.1:{server.server_port}", "Content-Type": "application/json",
                     "X-AQN-CSRF": handler._aqn_csrf_token})
        response = connection.getresponse()
        result = json.loads(response.read())
        assert response.status == 200, result
        assert result["status"] == "RESOLVED" and result["request"] == request
        assert result["result"] == {**receipt, "idempotent": True}
        assert result["read_only"] is True and result["execution_authority"] is False

        connection.request("POST", "/api/workbench/research_archive_write_list",
            body=json.dumps({"limit": 1}).encode("utf-8"),
            headers={"Host": f"127.0.0.1:{server.server_port}", "Content-Type": "application/json",
                     "X-AQN-CSRF": handler._aqn_csrf_token})
        response = connection.getresponse()
        page = json.loads(response.read())
        assert response.status == 200, page
        assert page["schema"] == "AQN-RESEARCH-ARCHIVE-WRITE-PAGE/1"
        assert page["read_only"] is True and page["execution_authority"] is False
        assert page["items"][0]["record_status"] == "RECONSTRUCTED"
        assert page["items"][0]["status"] == "NOT_QUERIED"
        assert page["items"][0]["request"] == request
        assert owner.store.path.read_bytes() == before
    finally:
        connection.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=5)
        bootstrap.close()
        lease.close()
