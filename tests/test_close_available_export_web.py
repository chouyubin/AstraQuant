"""Changed HTTP export seam only; controlled owners, no financial runtime."""
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next.history_export import HistoryExportError
from aq_next.web import Handler


@pytest.fixture
def bound_handler(monkeypatch, tmp_path):
    state = {"account": "archive-account", "marker": "ABSENT", "calls": []}
    lease = SimpleNamespace(operation=nullcontext, assert_owner=lambda: None)
    bootstrap = SimpleNamespace(
        _profile_lease=lease, profile_dir=tmp_path, paper_application=None,
        restore_marker_status=lambda: state["marker"],
    )
    monkeypatch.setattr("aq_next.paper_account.inspect_account_identity", lambda path: {
        "status": "COMPLETE", "account": {"account_id": state["account"]},
    })

    def execute(action, payload):
        state["calls"].append((action, payload))
        if state.get("error"):
            raise state["error"]
        result = {"account_id": state["account"], "read_only": True,
                  "items": [], "next_cursor": "continued-empty-page"}
        if state.get("change_after_read"):
            state["account"] = "other-account"
        return result

    class Bound(Handler):
        workbench = SimpleNamespace(execute=execute)
        _aqn_bootstrap = bootstrap

        def _send(self, status, payload):
            return status, payload

    return object.__new__(Bound), state


def test_archived_export_reader_retains_empty_continuation_and_read_scope(bound_handler):
    handler, state = bound_handler
    account, root, reader = handler._close_available_plans_export_context()
    assert account == "archive-account" and isinstance(root, Path)
    result = reader(archive_ref="opaque-ref", cursor="opaque-cursor")
    assert result["next_cursor"] == "continued-empty-page"
    assert state["calls"] == [("archived_close_available_results_page", {
        "archive_ref": "opaque-ref", "cursor": "opaque-cursor", "limit": 50,
    })]


@pytest.mark.parametrize("change", ["account", "marker", "after_read"])
def test_archived_export_reader_rejects_changed_owner(bound_handler, change):
    handler, state = bound_handler
    _, _, reader = handler._close_available_plans_export_context()
    if change == "account":
        state["account"] = "other-account"
    elif change == "marker":
        state["marker"] = "PENDING"
    else:
        state["change_after_read"] = True
    with pytest.raises(HistoryExportError, match="HISTORY_EXPORT_SCOPE_CHANGED"):
        reader(archive_ref="opaque-ref")
    assert len(state["calls"]) == (1 if change == "after_read" else 0)


def test_archived_export_preserves_expiry_without_leaking_exception_text(bound_handler):
    handler, state = bound_handler
    _, _, reader = handler._close_available_plans_export_context()
    error = RuntimeError("private source detail")
    error.code = "CLOSE_AVAILABLE_ARCHIVE_REF_EXPIRED"
    state["error"] = error
    with pytest.raises(HistoryExportError) as caught:
        reader(archive_ref="opaque-ref")
    assert caught.value.code == error.code
    assert "private" not in str(caught.value)


def test_archived_export_start_and_job_access_do_not_require_event_runtime(bound_handler):
    handler, state = bound_handler
    received = {}

    def prepare(payload, **kwargs):
        received.update(kwargs)
        assert payload["export_kind"] == "close_available_plans"
        return {"status": "PREPARING", "export_id": "test-job"}

    handler._aqn_history_export_manager = SimpleNamespace(
        prepare_close_available_plans=prepare,
        export_kind=lambda export_id, **kwargs: "close_available_plans",
    )
    handler._history_export_context = lambda: pytest.fail("no event runtime required")
    handler._strategy_messages_export_context = lambda: pytest.fail("no discussion store required")
    handler._payload = {"export_kind": "close_available_plans", "format": "json",
                        "account_id": "archive-account", "archive_ref": "opaque-ref"}
    status, body = handler._history_export_prepare()
    assert status == 202 and body["status"] == "PREPARING"
    assert received["account_id"] == "archive-account"
    assert callable(received["page_reader"])
    assert handler._history_export_job_context("test-job") == (
        received["account_id"], received["profile_root"],
    )
    assert state["calls"] == []


def test_existing_discussion_reader_uses_extracted_account_scope(bound_handler, monkeypatch):
    handler, _ = bound_handler
    monkeypatch.setattr("aq_next.strategy_workspace.StrategyWorkspaceStore",
                        lambda *args, **kwargs: SimpleNamespace(
                            messages_page=lambda request, **kw: {"items": [], "next_cursor": None}))
    account, _, reader = handler._strategy_messages_export_context()
    assert reader(limit=20, cursor=None, session_id=None, channel=None) == {
        "account_id": account, "items": [], "next_cursor": None,
    }
