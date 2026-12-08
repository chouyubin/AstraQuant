"""App-only boundaries for discovering and reading unverified archived plans.

Uses an original App, Session and Lease with controlled Runtime archive DTOs.
This does not exercise Trading's directory/file/cursor verification or execution.
"""

from copy import deepcopy
from dataclasses import replace

import pytest

import test_paper_application_manual_preview as app_fixtures
from aq_next.execution.close_available_archives import CloseAvailableArchiveError
from aq_next.paper_application import PaperApplicationError


ARCHIVE_REF = "CAA-" + "A" * 32
DIRECTORY_CURSOR = "CAS-" + "B" * 32
ARCHIVED_SESSION = "controlled-old-session"
REASONS = ["ARCHIVE_SESSION_HEAD_UNANCHORED", "ARCHIVE_JOBS_HISTORY_UNVERIFIED"]
PROGRESS = ("submitted_quantity", "filled_quantity", "pending_fill_quantity",
            "terminal_without_fill_quantity", "residual_quantity")


@pytest.fixture
def issued(tmp_path):
    app, _profile, lease, _clock = app_fixtures._create_paper_default_application(tmp_path)
    try:
        yield app
    finally:
        app.close()
        lease.close()


def _directory(app, *, items=None, next_cursor=None, scanned_count=1, phase="COMPLETE", limit=20,
               issues=None):
    issues = [] if issues is None else issues
    return {
        "schema": "AQN-CLOSE-AVAILABLE-ARCHIVE-DIRECTORY/1", "account_id": app.spec.account_id,
        "read_only": True, "source": "REASSEMBLY_SESSION_ARCHIVES",
        "discovery_scope": "IDENTITY_PINNED_DIRECTORY_SCAN", "scan_phase": phase,
        "items": [] if items is None else items, "next_cursor": next_cursor,
        "limit": limit, "scanned_count": scanned_count, "scan_limit": 256,
        "locator_ttl_seconds": 120,
        "discovery_issues": issues,
        "readiness": "SCANNING" if phase == "SIDECAR_PREFLIGHT" else
                     "UNVERIFIED_BLOCKED" if issues else "READY",
    }


def _archive(app):
    return {
        "archive_ref": ARCHIVE_REF, "archive_name": "paper-session.sqlite3.pre-reassembly",
        "account_id": app.spec.account_id, "session_id": ARCHIVED_SESSION,
        "read_only": True, "plan_readable": True, "verification_status": "UNVERIFIED",
        "verification_reasons": list(REASONS), "error_code": None,
    }


def _plan(*, key="controlled-archive-plan", sequence=40):
    return {
        "sequence": sequence, "command_key": key, "record_status": "VALID", "status": "UNKNOWN",
        "completion_state": None, "current_result_available": False,
        "ledger_version": None, "requires_new_preview": None, "read_only": True,
        "result_locator": None,
        "archive_locator": {"archive_ref": ARCHIVE_REF, "session_id": ARCHIVED_SESSION,
                            "sequence": sequence, "command_key": key},
        "summary": {"instrument_count": 1, "instruments": ["CN.SH.600519"],
                    "instruments_truncated": False, "initial_held_quantity": 100,
                    "planned_quantity": 100, "estimated_fee_total": None,
                    **{field: None for field in PROGRESS}},
        "state_digest": "a" * 64, "attention_digest": "b" * 64,
        "error_code": "ARCHIVE_FINANCIAL_RESULT_UNAVAILABLE", "source": "ARCHIVED_SESSION",
        "verification_status": "UNVERIFIED", "verification_reasons": list(REASONS),
    }


def _results(app, *, items=None, next_cursor=None, scanned_count=1, limit=20):
    return {
        "schema": "AQN-CLOSE-AVAILABLE-RESULT-PAGE/1", "account_id": app.spec.account_id,
        "session_id": ARCHIVED_SESSION, "archive_ref": ARCHIVE_REF,
        "source": "ARCHIVED_SESSION", "read_only": True, "order": "SEQUENCE_DESC",
        "verification_status": "UNVERIFIED", "verification_reasons": list(REASONS),
        "financial_state_scope": "ARCHIVED_PLAN_ONLY_CURRENT_FINANCIAL_STATE_UNKNOWN",
        "through": {"sequence": 50, "digest": "c" * 64},
        "items": [_plan()] if items is None else items, "next_cursor": next_cursor,
        "limit": limit, "scanned_count": scanned_count, "scan_limit": 256,
    }


def _forbid_current_work(app, monkeypatch):
    calls = []

    def forbidden(*args, **kwargs):
        calls.append((args, kwargs))
        raise AssertionError("Archived plans must not read current financial state or execute work")

    for name in ("status", "intervention_scope", "_manual_order_active_binding", "_manual_order_preset_context"):
        monkeypatch.setattr(app, name, forbidden)
    for name in ("prepare_close_available_replay", "close_available", "preview_close_available",
                 "confirm_close_available_preview", "read_close_available_result", "list_close_available_results"):
        monkeypatch.setattr(app._runtime, name, forbidden)
    monkeypatch.setattr(app._runtime._ledger, "snapshot", forbidden)
    return calls


def test_archive_reads_preserve_unverified_plans_without_current_financial_work(issued, monkeypatch):
    app = issued
    runtime = app._runtime
    app.control("controlled-archive-pause", "PAUSE")
    monkeypatch.setattr(app, "_spec", replace(app.spec, model_ready=False))
    assert app.strategy_model_client is None
    before = deepcopy(runtime._ledger.snapshot())
    before_session = deepcopy(runtime._session_store.load())
    assert before["new_enabled"] is False
    assert ARCHIVED_SESSION != runtime._session_metadata["session_id"]

    unreadable = _archive(app)
    unreadable.update(
        archive_ref=None, session_id=None, plan_readable=False,
        archive_name="paper-session.sqlite3.pre-reassembly.1",
        error_code="PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED",
        verification_reasons=["PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED"],
    )
    directories = [
        _directory(app, phase="SIDECAR_PREFLIGHT", next_cursor=DIRECTORY_CURSOR, scanned_count=256),
        _directory(app, items=[_archive(app), unreadable], scanned_count=2),
        _directory(app, issues=["ARCHIVE_SIDECAR_UNRESOLVED"], items=[], scanned_count=0),
    ]
    legacy_keys = ("historical-" + "x" * 300, "historical\x00key", "   ")
    rows = [_plan()]
    rows.extend(_plan(key=key, sequence=39 - index) for index, key in enumerate(legacy_keys))
    corrupt = _plan(key=None, sequence=36)
    corrupt.update(record_status="CORRUPT", summary=None, error_code="CLOSE_AVAILABLE_PLAN_CORRUPT")
    rows.append(corrupt)
    page = _results(app, items=rows, limit=5, scanned_count=5)
    reads = []

    def directory_reader(**kwargs):
        reads.append(("directory", kwargs))
        return deepcopy(directories[len(reads) - 1])

    def plan_reader(**kwargs):
        reads.append(("plans", kwargs))
        return deepcopy(page)

    with monkeypatch.context() as scoped:
        work_calls = _forbid_current_work(app, scoped)
        scoped.setattr(runtime, "list_close_available_archives", directory_reader)
        scoped.setattr(runtime, "list_archived_close_available_results", plan_reader)
        scanning = dict(app.list_close_available_archives())
        ready = dict(app.list_close_available_archives(cursor=DIRECTORY_CURSOR))
        blocked = dict(app.list_close_available_archives())
        plans = dict(app.list_archived_close_available_results(archive_ref=ARCHIVE_REF, limit=5))
        assert [scanning, ready, blocked] == directories
        assert scanning["items"] == [] and scanning["next_cursor"] == DIRECTORY_CURSOR
        assert blocked["readiness"] == "UNVERIFIED_BLOCKED" and blocked["next_cursor"] is None
        assert ready["items"][1]["error_code"] == "PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED"
        assert plans == page
        for key, row in zip(legacy_keys, plans["items"][1:4]):
            assert row["command_key"] == key and row["record_status"] == "VALID"
            assert row["archive_locator"]["command_key"] == key
            assert row["archive_locator"]["session_id"] == ARCHIVED_SESSION
            assert row["result_locator"] is None and row["current_result_available"] is False
            assert all(row["summary"][field] is None for field in PROGRESS)
        assert work_calls == []
    assert reads == [
        ("directory", {"cursor": None, "limit": 20}),
        ("directory", {"cursor": DIRECTORY_CURSOR, "limit": 20}),
        ("directory", {"cursor": None, "limit": 20}),
        ("plans", {"archive_ref": ARCHIVE_REF, "cursor": None, "limit": 5}),
    ]
    assert runtime._ledger.snapshot() == before
    assert runtime._session_store.load() == before_session


def test_archive_inputs_and_owner_failures_never_become_empty_results(issued, monkeypatch):
    app = issued
    runtime = app._runtime
    reads = []

    def unexpected_reader(**kwargs):
        reads.append(kwargs)
        raise AssertionError("Invalid archive request reached Runtime")

    endpoints = (
        ("list_close_available_archives", {}),
        ("list_archived_close_available_results", {"archive_ref": ARCHIVE_REF}),
    )
    for name, required in endpoints:
        monkeypatch.setattr(runtime, name, unexpected_reader)
        method = getattr(app, name)
        for cursor in (True, 1, "", "   ", "x" * 4097, "bad\x00cursor", "../file", "a\\b", "C:archive"):
            with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID$"):
                method(**required, cursor=cursor)
        for limit in (True, False, 0, 51, 1.0, "20", None):
            with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID$"):
                method(**required, limit=limit)
        for extra in ({"account_id": app.spec.account_id}, {"path": "archive"}, {"profile_dir": "archive"}):
            with pytest.raises(TypeError):
                method(**required, **extra)
    for ref in (None, True, 1, "", "   ", "x" * 4097, "bad\nref", "../file", "a\\b", "C:archive"):
        with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_REQUEST_INVALID$"):
            app.list_archived_close_available_results(archive_ref=ref)
    assert reads == []

    for name, required in endpoints:
        monkeypatch.setattr(runtime, name, None)
        with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_UNAVAILABLE$"):
            getattr(app, name)(**required)
        for error in (CloseAvailableArchiveError("CLOSE_AVAILABLE_ARCHIVE_DIRECTORY_CHANGED"),
                      OSError("controlled archive owner unavailable")):
            def unavailable(**kwargs):
                reads.append(kwargs)
                raise error

            monkeypatch.setattr(runtime, name, unavailable)
            with pytest.raises(type(error)) as caught:
                getattr(app, name)(**required, cursor="opaque-owner-cursor")
            assert caught.value is error
    assert reads == [
        {"cursor": "opaque-owner-cursor", "limit": 20},
        {"cursor": "opaque-owner-cursor", "limit": 20},
        {"archive_ref": ARCHIVE_REF, "cursor": "opaque-owner-cursor", "limit": 20},
        {"archive_ref": ARCHIVE_REF, "cursor": "opaque-owner-cursor", "limit": 20},
    ]


def test_archive_pages_reject_identity_changes_and_forged_financial_or_archive_fields(issued, monkeypatch):
    app = issued
    runtime = app._runtime
    session = runtime._session_store
    before = deepcopy(runtime._ledger.snapshot())
    before_session = deepcopy(session.load())
    endpoints = (
        ("list_close_available_archives", {}, _directory(app, items=[_archive(app)])),
        ("list_archived_close_available_results", {"archive_ref": ARCHIVE_REF}, _results(app)),
    )
    for name, required, valid in endpoints:
        def changed_page(path, value):
            page = deepcopy(valid)
            owner = page
            for component in path[:-1]:
                owner = owner[component]
            owner[path[-1]] = value
            return page

        changes = [
            (("schema",), "WRONG"), (("account_id",), "other-account"),
            (("read_only",), False), (("limit",), True), (("limit",), 19),
            (("scanned_count",), 0), (("scanned_count",), True), (("scan_limit",), 257),
            (("next_cursor",), "input-cursor"), (("next_cursor",), "x" * 4097),
            (("next_cursor",), "../file"), (("items", 0, "read_only"), False),
            (("items", 0, "verification_status"), "VERIFIED"),
        ]
        if not required:
            changes += [
                (("discovery_scope",), "CURRENT_SESSION"), (("source",), "CURRENT_SESSION"),
                (("scan_phase",), "UNKNOWN"), (("readiness",), "SCANNING"),
                (("discovery_issues",), ["UNKNOWN"]),
                (("items", 0, "account_id"), "other-account"),
                (("items", 0, "archive_ref"), None), (("items", 0, "session_id"), None),
                (("items", 0, "plan_readable"), 1), (("items", 0, "archive_name"), "../file"),
                (("items", 0, "verification_reasons"), [REASONS[0]]),
                (("items", 0, "error_code"), "PAPER_SESSION_ARCHIVE_READ_BUDGET_EXCEEDED"),
            ]
            blocked_readable = deepcopy(valid)
            blocked_readable.update(readiness="UNVERIFIED_BLOCKED", discovery_issues=["ARCHIVE_SIDECAR_UNRESOLVED"])
            invalid_pages = [None, {}, blocked_readable]
        else:
            changes += [
                (("archive_ref",), "different-ref"), (("session_id",), ""),
                (("order",), "SEQUENCE_ASC"), (("verification_status",), "VERIFIED"),
                (("verification_reasons",), [REASONS[0]]),
                (("financial_state_scope",), "CURRENT_READ_NOT_CUT_SNAPSHOT"),
                (("through", "sequence"), True), (("through", "digest"), "GENESIS"),
                (("items", 0, "archive_locator", "session_id"), runtime._session_metadata["session_id"]),
                (("items", 0, "archive_locator", "archive_ref"), "different-ref"),
                (("items", 0, "archive_locator", "command_key"), "different-key"),
                (("items", 0, "archive_locator", "sequence"), 39),
                (("items", 0, "result_locator"), {"command_key": "controlled-archive-plan"}),
                (("items", 0, "current_result_available"), True),
                (("items", 0, "ledger_version"), 0), (("items", 0, "requires_new_preview"), False),
                (("items", 0, "status"), "SUBMITTED"), (("items", 0, "completion_state"), "COMPLETE"),
                (("items", 0, "summary", "filled_quantity"), 0),
                (("items", 0, "summary", "estimated_fee_total"), "0.00"),
                (("items", 0, "summary", "instruments_truncated"), True),
                (("items", 0, "attention_digest"), None), (("items", 0, "state_digest"), "UNKNOWN"),
            ]
            invalid_pages = [None, {}]
        invalid_pages.extend(changed_page(path, value) for path, value in changes)
        for page in invalid_pages:
            monkeypatch.setattr(runtime, name, lambda **_kwargs: deepcopy(page))
            with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_PAGE_INVALID$"):
                getattr(app, name)(**required, cursor="input-cursor")

        reads = []

        def reader(**kwargs):
            reads.append(kwargs)
            return deepcopy(valid)

        monkeypatch.setattr(runtime, name, reader)
        # These mismatches exist before admission; no owner page may be requested.
        for owner, field, value in (
            (app, "_spec", replace(app.spec, account_id="other-account")),
            (runtime, "_session_metadata", {**runtime._session_metadata, "session_id": "other-session"}),
            (session, "_metadata", {**session._metadata, "profile_binding": "other-binding"}),
        ):
            with monkeypatch.context() as scoped:
                scoped.setattr(owner, field, value)
                with pytest.raises(PaperApplicationError, match="^CLOSE_AVAILABLE_ARCHIVE_BINDING_INVALID$"):
                    getattr(app, name)(**required)
        assert reads == []

        for owner, field, value, error_code in (
            (app, "_spec", replace(app.spec, account_id="other-account"), "CLOSE_AVAILABLE_ARCHIVE_BINDING_INVALID"),
            (runtime, "_session_metadata", {**runtime._session_metadata, "session_id": "other-session"},
             "CLOSE_AVAILABLE_ARCHIVE_BINDING_INVALID"),
            (app, "_runtime", object(), "CLOSE_AVAILABLE_ARCHIVE_BINDING_INVALID"),
            (runtime, "_session_store", object(), "CLOSE_AVAILABLE_ARCHIVE_BINDING_INVALID"),
            (app, "_closing", True, "PAPER_APPLICATION_CLOSED"),
        ):
            def changing_reader(**kwargs):
                reads.append(kwargs)
                setattr(owner, field, value)
                return deepcopy(valid)

            with monkeypatch.context() as scoped:
                scoped.setattr(owner, field, getattr(owner, field))
                scoped.setattr(runtime, name, changing_reader)
                with pytest.raises(PaperApplicationError, match=f"^{error_code}$"):
                    getattr(app, name)(**required)
        assert reads == [{**required, "cursor": None, "limit": 20}] * 5
        with monkeypatch.context() as scoped:
            scoped.setattr(app, "_closing", True)
            with pytest.raises(PaperApplicationError, match="^PAPER_APPLICATION_CLOSED$"):
                getattr(app, name)(**required)
        assert len(reads) == 5
    assert runtime._ledger.snapshot() == before
    assert session.load() == before_session

