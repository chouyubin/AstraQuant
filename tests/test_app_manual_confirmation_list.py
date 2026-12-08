"""App forwarding only; original Runtime pagination is tested by its owner."""
import pytest

from aq_next.paper_application import PaperApplicationError
from test_paper_application import _create


def test_open_app_forwards_only_account_bound_read_request(tmp_path, monkeypatch):
    app, _, lease, _, _, _ = _create(tmp_path, "http://127.0.0.1:1/v1")
    try:
        calls = []
        def read(**kwargs):
            calls.append(kwargs)
            return {"schema": "CONTROLLED-LIST", "rows": [], "next_cursor": None}
        monkeypatch.setattr(app._runtime, "list_manual_order_confirmations", read, raising=False)
        monkeypatch.setattr(app, "status", lambda: pytest.fail("read must not run status"))
        monkeypatch.setattr(app, "_prepare_host_recovery", lambda: pytest.fail("no recovery"))
        before = app._runtime._ledger.snapshot()
        result = app.list_manual_order_confirmations(request={
            "expected_account_id": app._spec.account_id, "cursor": "opaque", "limit": 3,
        })
        assert calls == [{"expected_account_id": app._spec.account_id, "cursor": "opaque", "limit": 3}]
        assert result["rows"] == []
        for request in ({}, {"expected_account_id": "other"},
                        {"expected_account_id": app._spec.account_id, "execute": True}):
            with pytest.raises(PaperApplicationError):
                app.list_manual_order_confirmations(request=request)
        assert len(calls) == 1
        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_open_app_forwards_explicit_preview_mode_without_guessing_or_side_effects(tmp_path, monkeypatch):
    app, _, lease, _, _, _ = _create(tmp_path, "http://127.0.0.1:1/v1")
    try:
        calls = []
        monkeypatch.setattr(app._runtime, "list_manual_order_confirmations", lambda **kwargs: calls.append(kwargs) or {"rows": []})
        monkeypatch.setattr(app, "status", lambda: pytest.fail("read must not run status"))
        before = app._runtime._ledger.snapshot()
        app.list_manual_order_confirmations(request={"expected_account_id":app._spec.account_id,
                                                     "include_saved_previews":True})
        assert calls == [{"expected_account_id":app._spec.account_id, "cursor":None,
                          "limit":20, "include_saved_previews":True}]
        with pytest.raises(PaperApplicationError, match="MANUAL_ORDER_CONFIRMATION_LIST_REQUEST_INVALID"):
            app.list_manual_order_confirmations(request={"expected_account_id":app._spec.account_id,
                                                        "include_saved_previews":"true"})
        assert len(calls) == 1 and app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()
