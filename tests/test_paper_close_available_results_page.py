"""App boundary checks for read-only, account-bound close-result pages.

The App, Lease, Ledger and Session are original owners. Runtime page responses
are controlled here; fixed-cut pagination and liquidation execution are covered
by their owning implementation, not by these boundary checks.
"""

from copy import deepcopy
from dataclasses import replace

import pytest

import test_paper_application_manual_preview as app_fixtures
from aq_next.paper_application import PaperApplicationError


@pytest.fixture
def issued(tmp_path):
    app, _profile, lease, _clock = app_fixtures._create_paper_default_application(tmp_path)
    try:
        yield app
    finally:
        app.close()
        lease.close()


def _forbid_work(app, monkeypatch):
    calls = []

    def forbidden(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("A results page must not admit, preview, or execute trading work")

    for name in ("status", "intervention_scope", "_manual_order_active_binding", "_manual_order_preset_context"):
        monkeypatch.setattr(app, name, forbidden)
    for name in ("prepare_close_available_replay", "close_available",
                 "preview_close_available", "confirm_close_available_preview"):
        monkeypatch.setattr(app._runtime, name, forbidden)
    return calls


def _page(app, *, limit=20, items=None, next_cursor=None, scanned_count=1):
    return {
        "schema": "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1",
        "account_id": app.spec.account_id,
        "session_id": app._runtime._session_metadata["session_id"],
        "read_only": True, "order": "SEQUENCE_DESC",
        "through": {"sequence": 500, "digest": "a" * 64},
        "financial_state_scope": "CURRENT_READ_NOT_CUT_SNAPSHOT",
        "items": [] if items is None else items,
        "next_cursor": next_cursor, "limit": limit,
        "scanned_count": scanned_count, "scan_limit": 256,
    }


def _item(*, sequence=400, key="controlled-close-page-item"):
    return {
        "sequence": sequence, "command_key": key, "record_status": "VALID",
        "status": "SUBMITTED", "completion_state": "AWAITING_FILLS",
        "current_result_available": True, "ledger_version": 7,
        "requires_new_preview": False, "read_only": True,
        "result_locator": {"command_key": key},
        "summary": {
            "instrument_count": 9,
            "instruments": [f"CN.SH.{600000 + index}" for index in range(8)],
            "instruments_truncated": True, "initial_held_quantity": 900,
            "planned_quantity": 900, "submitted_quantity": 900,
            "pending_fill_quantity": 900, "filled_quantity": 0,
            "terminal_without_fill_quantity": 0, "residual_quantity": 0,
            "estimated_fee_total": None,
        },
        "state_digest": "b" * 64, "attention_digest": "c" * 64, "error_code": None,
    }


def _unavailable_item(*, corrupt=False):
    row = _item(sequence=200 if corrupt else 300, key="controlled-unavailable-item")
    row.update(status="UNKNOWN", completion_state=None, current_result_available=False,
               ledger_version=None, requires_new_preview=None,
               error_code="CLOSE_AVAILABLE_PLAN_INVALID" if corrupt else "CURRENT_RESULT_UNAVAILABLE")
    if corrupt:
        row.update(record_status="CORRUPT", command_key=None, result_locator=None, summary=None)
    else:
        for field in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                      "terminal_without_fill_quantity", "residual_quantity"):
            row["summary"][field] = None
    return row


def test_page_preserves_empty_scan_cursor_and_current_financial_scope_without_work(issued, monkeypatch):
    app = issued
    app.control("controlled-pause-before-close-page", "PAUSE")
    monkeypatch.setattr(app, "_spec", replace(app.spec, model_ready=False))
    assert app.strategy_model_client is None
    runtime = app._runtime
    before = deepcopy(runtime._ledger.snapshot())
    before_session = deepcopy(runtime._session_store.load())
    assert before["new_enabled"] is False
    calls = _forbid_work(app, monkeypatch)
    first = _page(app, limit=3, next_cursor="controlled-page-2", scanned_count=256)
    second = _page(app, limit=3, items=[_item(), _unavailable_item(), _unavailable_item(corrupt=True)],
                   scanned_count=3)
    reads = []

    def owner(*, cursor=None, limit=20):
        reads.append({"cursor": cursor, "limit": limit})
        return deepcopy(first if cursor is None else second)

    monkeypatch.setattr(runtime, "list_close_available_results", owner, raising=False)
    page1 = dict(app.list_close_available_results(limit=3))
    assert page1 == first
    assert page1["items"] == [] and page1["next_cursor"] == "controlled-page-2"
    page2 = dict(app.list_close_available_results(cursor=page1["next_cursor"], limit=3))
    assert page2 == second
    assert page2["through"] == page1["through"]
    assert page2["financial_state_scope"] == "CURRENT_READ_NOT_CUT_SNAPSHOT"
    assert page2["items"][0]["ledger_version"] == 7
    assert page2["items"][0]["summary"]["instruments_truncated"] is True
    assert len(page2["items"][0]["summary"]["instruments"]) == 8
    cold, corrupt = page2["items"][1:]
    assert cold["status"] == corrupt["status"] == "UNKNOWN"
    assert cold["ledger_version"] is cold["requires_new_preview"] is None
    assert cold["summary"]["estimated_fee_total"] is None
    for field in ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                  "terminal_without_fill_quantity", "residual_quantity"):
        assert cold["summary"][field] is None
    assert corrupt["command_key"] is corrupt["result_locator"] is corrupt["summary"] is None
    assert reads == [{"cursor": None, "limit": 3}, {"cursor": "controlled-page-2", "limit": 3}]
    assert calls == []
    assert runtime._ledger.snapshot() == before
    assert runtime._session_store.load() == before_session


def test_page_rejects_invalid_cursor_and_limit_before_reading_owner(issued, monkeypatch):
    app = issued
    reads = []

    def forbidden_reader(**kwargs):
        reads.append(kwargs)
        raise AssertionError("Invalid page arguments must not reach the Runtime")

    monkeypatch.setattr(app._runtime, "list_close_available_results", forbidden_reader, raising=False)
    for cursor in (True, False, 0, [], {}, "", "x" * 4097, "bad\ncursor"):
        with pytest.raises(PaperApplicationError):
            app.list_close_available_results(cursor=cursor)
    for limit in (True, False, 0, -1, 51, "20", None):
        with pytest.raises(PaperApplicationError):
            app.list_close_available_results(limit=limit)
    assert reads == []


def test_page_rejects_unavailable_owner_and_changed_account_or_close_state(issued, monkeypatch):
    app = issued
    runtime = app._runtime
    before = deepcopy(runtime._ledger.snapshot())
    reads = []

    def record_read(**kwargs):
        reads.append(kwargs)
        return None

    monkeypatch.setattr(runtime, "list_close_available_results", None, raising=False)
    with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_UNAVAILABLE"):
        app.list_close_available_results()
    monkeypatch.setattr(runtime, "list_close_available_results", record_read)
    with monkeypatch.context() as scoped:
        scoped.setattr(app, "_spec", replace(app.spec, account_id="another-account"))
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_BINDING_INVALID"):
            app.list_close_available_results()
    for flag in ("_closed", "_closing", "_close_research_quiesced"):
        with monkeypatch.context() as scoped:
            scoped.setattr(app, flag, True)
            with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSED"):
                app.list_close_available_results()
    assert reads == []

    def failed_reader(**_kwargs):
        raise OSError("controlled page owner unavailable")

    monkeypatch.setattr(runtime, "list_close_available_results", failed_reader)
    with pytest.raises(OSError, match="controlled page owner unavailable"):
        app.list_close_available_results()

    def changed_account(**kwargs):
        reads.append(kwargs)
        app._spec = replace(app.spec, account_id="changed-during-page-read")
        return None

    with monkeypatch.context() as scoped:
        scoped.setattr(app, "_spec", app.spec)
        scoped.setattr(runtime, "list_close_available_results", changed_account)
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_BINDING_INVALID"):
            app.list_close_available_results()

    def closing_during_read(**kwargs):
        reads.append(kwargs)
        app._closing = True
        return None

    with monkeypatch.context() as scoped:
        scoped.setattr(app, "_closing", app._closing)
        scoped.setattr(runtime, "list_close_available_results", closing_during_read)
        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSED"):
            app.list_close_available_results()
    assert reads == [{"cursor": None, "limit": 20}] * 2
    assert runtime._ledger.snapshot() == before


    valid = _page(app, items=[_item()])
    summary = _item()["summary"]
    bad_pages = (
        None, {}, {**valid, "schema": "WRONG"}, {**valid, "account_id": "another-account"},
        {**valid, "session_id": "another-session"}, {**valid, "read_only": False},
        {**valid, "order": "SEQUENCE_ASC"},
        {**valid, "financial_state_scope": "FROZEN_FINANCIAL_SNAPSHOT"},
        {**valid, "limit": 19}, {**valid, "limit": True},
        {**valid, "scan_limit": 257}, {**valid, "scanned_count": True},
        {**valid, "scanned_count": 257}, {**valid, "scanned_count": 0},
        {**valid, "through": {"sequence": True, "digest": "a" * 64}},
        {**valid, "through": {"sequence": 0, "digest": "a" * 64}},
        {**valid, "through": {"sequence": 500, "digest": "GENESIS"}},
        {**valid, "next_cursor": ""}, {**valid, "next_cursor": "x" * 4097},
        {**valid, "next_cursor": "bad\ncursor"}, {**valid, "next_cursor": "input-cursor"},
        {**valid, "items": [], "scanned_count": 0, "next_cursor": "page-2"},
        {**valid, "items": [_item(sequence=501)]},
        {**valid, "items": [{**_item(), "result_locator": {"command_key": "another-key"}}]},
        {**valid, "items": [{**_item(), "ledger_version": True}]},
        {**valid, "items": [{**_item(), "current_result_available": False}]},
        {**valid, "items": [{**_item(), "read_only": False}]},
        {**valid, "items": [{**_item(), "state_digest": "UNKNOWN"}]},
        {**valid, "items": [{**_item(), "attention_digest": None}]},
        {**valid, "items": [{**_item(), "summary": None}]},
        {**valid, "items": [{**_item(), "summary": {**summary, "instruments_truncated": False}}]},
        {**valid, "items": [{**_item(), "summary": {**summary, "instruments": summary["instruments"] + ["CN.SH.600008"]}}]},
        {**valid, "items": [{**_item(), "summary": {**summary, "estimated_fee_total": "0.00"}}]},
        {**valid, "items": [{**_item(), "summary": {**summary, "filled_quantity": None}}]},
        {**valid, "items": [{**_unavailable_item(), "summary": {**_unavailable_item()["summary"], "filled_quantity": 0}}]},
        {**valid, "items": [_item(), _item(sequence=300)], "scanned_count": 2},
        {**valid, "items": [_item(sequence=300), _item(key="second")], "scanned_count": 2},
    )
    for page in bad_pages:
        monkeypatch.setattr(runtime, "list_close_available_results", lambda **_kwargs: deepcopy(page))
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_INVALID"):
            app.list_close_available_results(cursor="input-cursor")

    def changed_session(**_kwargs):
        runtime._session_metadata = {**runtime._session_metadata, "session_id": "changed-session"}
        return deepcopy(valid)

    with monkeypatch.context() as scoped:
        scoped.setattr(runtime, "_session_metadata", runtime._session_metadata)
        scoped.setattr(runtime, "list_close_available_results", changed_session)
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_BINDING_INVALID"):
            app.list_close_available_results()
    assert runtime._ledger.snapshot() == before


def test_page_preserves_unknown_progress_and_legacy_keys_without_admitting_requests(issued, monkeypatch):
    app = issued
    runtime = app._runtime
    before = deepcopy(runtime._ledger.snapshot())
    before_session = deepcopy(runtime._session_store.load())
    work_calls = _forbid_work(app, monkeypatch)
    progress_fields = ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
                       "terminal_without_fill_quantity", "residual_quantity")
    rows = []
    for index, status in enumerate(("RECOVERY_REQUIRED", "UNKNOWN")):
        row = _item(sequence=450 - index * 10, key=f"controlled-{status}")
        row.update(status=status, current_result_available=True,
                   completion_state="RECOVERY_REQUIRED" if status == "RECOVERY_REQUIRED" else None,
                   ledger_version=before["version"], requires_new_preview=True,
                   error_code="CLOSE_AVAILABLE_RESULT_UNKNOWN")
        row["summary"].update({field: None for field in progress_fields})
        rows.append(row)
    legacy_keys = ("historical-" + "x" * 300, "historical\x00key", "   ")
    for index, key in enumerate(legacy_keys):
        row = _unavailable_item()
        row.update(sequence=430 - index * 10, command_key=key, result_locator={"command_key": key},
                   error_code="CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED")
        rows.append(row)
    page = _page(app, limit=5, items=rows, scanned_count=5)
    monkeypatch.setattr(runtime, "list_close_available_results", lambda **_kwargs: deepcopy(page))
    result = dict(app.list_close_available_results(limit=5))
    assert result == page
    for row in result["items"][:2]:
        assert row["current_result_available"] is True
        assert row["ledger_version"] == before["version"]
        assert row["requires_new_preview"] is True
        assert all(row["summary"][field] is None for field in progress_fields)
    for key, row in zip(legacy_keys, result["items"][2:]):
        assert row["record_status"] == "VALID"
        assert row["command_key"] == key
        assert row["result_locator"] == {"command_key": key}
        assert row["current_result_available"] is False
        assert row["status"] == "UNKNOWN"
        assert row["error_code"] == "CLOSE_AVAILABLE_LEGACY_KEY_UNSUPPORTED"
        assert all(row["summary"][field] is None for field in progress_fields)

    for index in (0, 1):
        for false_progress in ({field: 0 for field in progress_fields}, {"filled_quantity": 0}):
            invalid = deepcopy(page)
            invalid["items"][index]["summary"].update(false_progress)
            monkeypatch.setattr(runtime, "list_close_available_results", lambda **_kwargs: deepcopy(invalid))
            with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_RESULTS_PAGE_INVALID"):
                app.list_close_available_results(limit=5)

    exact_reads = []

    def forbidden_exact_read(**kwargs):
        exact_reads.append(kwargs)
        raise AssertionError("Historical discovery must not loosen new request validation")

    monkeypatch.setattr(runtime, "read_close_available_result", forbidden_exact_read)
    for key in legacy_keys:
        with pytest.raises(PaperApplicationError, match="CLOSE_AVAILABLE_COMMAND_KEY_INVALID"):
            app.read_close_available_result(command_key=key)
    assert exact_reads == []
    assert work_calls == []
    assert runtime._ledger.snapshot() == before
    assert runtime._session_store.load() == before_session
