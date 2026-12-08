"""Original Bootstrap dispatch for a read-only manual-confirmation lookup."""
import pytest

from aq_next import paper_application
from aq_next.paper_bootstrap import BootstrapApplicationError, bootstrap_workbench_for, create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease


REQUEST = {"schema":"AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1", "command_key":"controlled-only",
           "preview_id":"preview-controlled", "preview_digest":"a" * 64,
           "expected_account_id":"controlled-account", "expected_ledger_version":7}


def test_unopened_bootstrap_does_not_start_financial_runtime_for_lookup(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease)
    try:
        workbench = bootstrap_workbench_for(app)
        with pytest.raises(BootstrapApplicationError, match="PAPER_APPLICATION_REQUIRED"):
            workbench.execute("manual_order_confirmation_read", dict(REQUEST))
        assert app.paper_application is None
        assert workbench._delegated_workbench is None
    finally:
        app.close()
        lease.close()


def test_opened_bootstrap_uses_read_owner_without_status_or_transfer_execution(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(app)
    calls = []
    class ReadOwner:
        def read_manual_order_confirmation(self, *, request):
            calls.append(dict(request))
            return {"status":"UNKNOWN", "result":None, "read_only":True}
        def status(self):
            pytest.fail("a receipt read must not run status, recovery or settlement")
    owner = ReadOwner()
    monkeypatch.setattr(paper_application, "require_issued_paper_application", lambda value: value)
    monkeypatch.setattr(type(workbench), "_workbench_for_current_state", lambda _self: pytest.fail("must not construct Workbench"))
    monkeypatch.setattr(type(app), "_require_transfer_execution", lambda _self: pytest.fail("lookup is read-only"))
    app._paper_application = owner
    try:
        result = workbench.execute("manual_order_confirmation_read", dict(REQUEST))
        assert result == {"status":"UNKNOWN", "result":None, "read_only":True}
        assert calls == [REQUEST]
    finally:
        app._paper_application = None
        app.close()
        lease.close()


def test_http_lookup_reads_original_committed_receipt_without_confirmation_or_status(tmp_path, monkeypatch):
    import json
    from urllib.request import Request, urlopen
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench
    from test_paper_application_manual_preview import _create_paper_default_application, _paper_preview_request, _confirm_request
    from test_coordinator_manual_preview import INSTRUMENT

    app, _, lease, _ = _create_paper_default_application(tmp_path)
    server = None
    try:
        body = _paper_preview_request(app, "lookup-http", "SUBMIT", instrument_id=INSTRUMENT,
                                      side="BUY", quantity=100, limit_price="9.05")
        shown = dict(app.preview_manual_order(request=body))
        request = _confirm_request(shown, body["command_key"])
        original = dict(app.confirm_manual_order_preview(request=request))
        assert original["status"] == "ACCEPTED"
        before = app._runtime._ledger.snapshot()
        wb = Workbench(app.profile_dir, application=app, profile_lease=lease)
        handler = handler_for_workbench(wb)
        token = object.__new__(handler).csrf_token
        def forbidden(*_args, **_kwargs):
            pytest.fail("the lookup must not inspect status or repeat confirmation")
        monkeypatch.setattr(app, "status", forbidden)
        monkeypatch.setattr(app, "confirm_manual_order_preview", forbidden)
        server = start_backend(handler=handler)
        post = Request(server.url + "api/workbench/manual_order_confirmation_read",
            data=json.dumps(request).encode(), method="POST",
            headers={"Content-Type":"application/json", "X-AQN-CSRF":token})
        with urlopen(post, timeout=5) as reply:
            result = json.load(reply)
        assert result["status"] == "RESOLVED" and result["read_only"] is True
        assert result["result"] == original
        assert app._runtime._ledger.snapshot() == before
    finally:
        if server is not None:
            server.close()
        app.close()
        lease.close()


def test_bootstrap_confirmation_directory_is_read_only_and_never_auto_opens(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    app = create_bootstrap_application(profile, lease)
    workbench = bootstrap_workbench_for(app)
    request = {"expected_account_id":"controlled-account", "limit":20}
    calls = []
    try:
        with pytest.raises(BootstrapApplicationError, match="PAPER_APPLICATION_REQUIRED"):
            workbench.execute("manual_order_confirmation_list", request)
        assert app.paper_application is None and workbench._delegated_workbench is None
        class ReadOwner:
            def list_manual_order_confirmations(self, *, request):
                calls.append(dict(request))
                return {"schema":"AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1", "items":[], "read_only":True}
            def status(self):
                pytest.fail("a confirmation directory must not perform status/recovery")
        monkeypatch.setattr(paper_application, "require_issued_paper_application", lambda value: value)
        monkeypatch.setattr(type(workbench), "_workbench_for_current_state", lambda _self: pytest.fail("must not construct Workbench"))
        monkeypatch.setattr(type(app), "_require_transfer_execution", lambda _self: pytest.fail("directory is read-only"))
        app._paper_application = ReadOwner()
        result = workbench.execute("manual_order_confirmation_list", request)
        assert result["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1" and result["read_only"] is True
        assert calls == [request]
    finally:
        app._paper_application = None
        app.close()
        lease.close()


def test_http_directory_candidate_reaches_original_exact_receipt_lookup(tmp_path, monkeypatch):
    import json
    from urllib.request import Request, urlopen
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench
    from test_paper_application_manual_preview import _create_paper_default_application, _paper_preview_request, _confirm_request
    from test_coordinator_manual_preview import INSTRUMENT

    app, _, lease, _ = _create_paper_default_application(tmp_path)
    server = None
    try:
        body = _paper_preview_request(app, "directory-http", "SUBMIT", instrument_id=INSTRUMENT,
                                      side="BUY", quantity=100, limit_price="9.05")
        shown = dict(app.preview_manual_order(request=body))
        request = _confirm_request(shown, body["command_key"])
        original = dict(app.confirm_manual_order_preview(request=request))
        assert original["status"] == "ACCEPTED"
        before = app._runtime._ledger.snapshot()
        wb = Workbench(app.profile_dir, application=app, profile_lease=lease)
        handler = handler_for_workbench(wb)
        token = object.__new__(handler).csrf_token
        def forbidden(*_args, **_kwargs):
            pytest.fail("discovery and lookup must not repeat confirmation or inspect App status")
        monkeypatch.setattr(app, "status", forbidden)
        monkeypatch.setattr(app, "confirm_manual_order_preview", forbidden)
        server = start_backend(handler=handler)
        def post(action, payload):
            req = Request(server.url + "api/workbench/" + action, data=json.dumps(payload).encode(), method="POST",
                headers={"Content-Type":"application/json", "X-AQN-CSRF":token})
            with urlopen(req, timeout=5) as reply:
                return json.load(reply)
        page = post("manual_order_confirmation_list", {"expected_account_id":request["expected_account_id"], "limit":20})
        assert page["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1" and page["read_only"] is True
        item = next(row for row in page["items"] if row.get("command_key") == request["command_key"])
        assert item["record_status"] == "VALID" and item["status"] == "UNKNOWN" and item["request"] == request
        result = post("manual_order_confirmation_read", item["request"])
        assert result["status"] == "RESOLVED" and result["result"] == original
        assert app._runtime._ledger.snapshot() == before
    finally:
        if server is not None:
            server.close()
        app.close()
        lease.close()


def test_http_saved_preview_without_confirmation_stays_discoverable_and_unknown(tmp_path, monkeypatch):
    import json
    from urllib.request import Request, urlopen
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_workbench
    from aq_next.workbench import Workbench
    from test_paper_application_manual_preview import _create_paper_default_application, _paper_preview_request, _confirm_request
    from test_coordinator_manual_preview import INSTRUMENT

    app, _, lease, _ = _create_paper_default_application(tmp_path)
    server = None
    try:
        body = _paper_preview_request(app, "unsent-confirm-http", "SUBMIT", instrument_id=INSTRUMENT,
                                      side="BUY", quantity=100, limit_price="9.05")
        shown = dict(app.preview_manual_order(request=body))
        assert shown["status"] == "PREVIEW_READY"
        original_request = _confirm_request(shown, body["command_key"])
        before = app._runtime._ledger.snapshot()
        wb = Workbench(app.profile_dir, application=app, profile_lease=lease)
        handler = handler_for_workbench(wb)
        token = object.__new__(handler).csrf_token
        def forbidden(*_args, **_kwargs):
            pytest.fail("preview discovery cannot read status or submit confirmation")
        monkeypatch.setattr(app, "status", forbidden)
        monkeypatch.setattr(app, "confirm_manual_order_preview", forbidden)
        server = start_backend(handler=handler)
        def post(action, payload):
            req = Request(server.url + "api/workbench/" + action, data=json.dumps(payload).encode(), method="POST",
                headers={"Content-Type":"application/json", "X-AQN-CSRF":token})
            with urlopen(req, timeout=5) as reply:
                return json.load(reply)
        page = post("manual_order_confirmation_list", {"expected_account_id":original_request["expected_account_id"],
                    "limit":20, "include_saved_previews":True})
        item = next(row for row in page["items"] if row.get("command_key") == original_request["command_key"])
        assert item["record_kind"] == "SAVED_PREVIEW" and item["status"] == "UNKNOWN"
        assert item["request"] == original_request
        result = post("manual_order_confirmation_read", item["request"])
        assert result["status"] == "UNKNOWN" and result["result"] is None
        assert app._runtime._ledger.snapshot() == before
    finally:
        if server is not None:
            server.close()
        app.close()
        lease.close()
