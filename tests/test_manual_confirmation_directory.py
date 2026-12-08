"""Bounded original confirmation discovery; no financial action on discovery."""
import hashlib
import json
import pytest

from test_paper_application_manual_preview import _create_paper_default_application, _paper_preview_request, _confirm_request
from test_close_available_preview_chain import make_env, _preview, _confirm, _reopen
from aq_next.persistence.ledger import canonical
from aq_next.runtime import ApplicationRuntimeError


@pytest.fixture
def application(tmp_path):
    app, profile, lease, clock = _create_paper_default_application(tmp_path)
    try:
        yield app
    finally:
        app.close()
        lease.close()


def planned(app, key):
    request = _paper_preview_request(app, key, "SUBMIT", instrument_id="CN.SH.600519", side="BUY", quantity=100, limit_price="9.05")
    shown = dict(app.preview_manual_order(request=request))
    assert shown["status"] == "PREVIEW_READY", shown
    return _confirm_request(shown, key)


def persist_unfinished(app, key, monkeypatch):
    request = planned(app, key)
    raw = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    with monkeypatch.context() as scope:
        def interrupted(**kwargs): raise RuntimeError("controlled uncommitted confirmation")
        scope.setattr(raw, "submit_manual_order", interrupted)
        assert raw.confirm_manual_order_preview(request=request)["status"] == "UNKNOWN"
    return request


def query(runtime, **kwargs):
    return runtime.list_manual_order_confirmations(expected_account_id=runtime._session_metadata["account_id"], **kwargs)


def forbid_discovery_side_effects(monkeypatch, runtime):
    raw = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    def forbidden(*args, **kwargs): pytest.fail("discovery must stay bounded and read-only")
    for name in ("_verify", "_saved_plan", "read_manual_order_confirmation", "confirm_manual_order_preview", "submit_manual_order", "_manual_preview_clock"):
        monkeypatch.setattr(raw, name, forbidden)
    monkeypatch.setattr(runtime, "_assert_runtime_active", forbidden)
    monkeypatch.setattr(runtime._ledger, "snapshot", forbidden)


def test_directory_is_bound_read_only_and_links_exact_query(application, monkeypatch):
    app = application
    request = persist_unfinished(app, "persisted-unknown", monkeypatch)
    runtime = app._runtime
    with monkeypatch.context() as scope:
        forbid_discovery_side_effects(scope, runtime)
        page = query(runtime)
    assert page["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1"
    assert page["read_only"] is True and page["coverage_operations"] == ["SUBMIT", "CANCEL", "REPLACE", "CLOSE_AVAILABLE"]
    assert page["absence_meaning"] == "NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION"
    assert len(page["items"]) == 1
    item = page["items"][0]
    assert item["record_status"] == "VALID" and item["request"] == request, item
    assert item["status"] == "UNKNOWN" and item["error_code"] == "MANUAL_ORDER_CONFIRMATION_NOT_QUERIED"
    assert item["target_date"] == "2026-09-15" and item["preview_expires_at"]
    assert item["summary"] == {"instrument_id": "CN.SH.600519", "side": "BUY", "quantity": 100, "order_id": None}
    assert runtime.read_manual_order_confirmation(request=item["request"])["status"] == "UNKNOWN"


def test_fixed_cut_pagination_excludes_appended_confirmations(application, monkeypatch):
    app = application
    for key in ("first", "second", "third"):
        persist_unfinished(app, key, monkeypatch)
    runtime = app._runtime
    first = query(runtime, limit=1)
    assert first["items"][0]["command_key"] == "third" and first["next_cursor"]
    persist_unfinished(app, "new-after-cut", monkeypatch)
    pages, cursor = [first], first["next_cursor"]
    while cursor:
        page = query(runtime, cursor=cursor, limit=1)
        assert page["through"] == first["through"] and page["session_id"] == first["session_id"]
        pages.append(page)
        cursor = page["next_cursor"]
    assert [item["command_key"] for page in pages for item in page["items"]] == ["third", "second", "first"]
    assert query(runtime, limit=1)["items"][0]["command_key"] == "new-after-cut"
    with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_CONFIRMATION_CURSOR_INVALID"):
        query(runtime, cursor=first["next_cursor"] + "bad")
    with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_CONFIRMATION_ACCOUNT_MISMATCH"):
        runtime.list_manual_order_confirmations(expected_account_id="different-account", cursor=first["next_cursor"])


def test_empty_directory_is_not_execution_absence_and_never_migrates(application, monkeypatch):
    runtime = application._runtime
    planned(application, "preview-not-confirmed")
    with monkeypatch.context() as scope:
        forbid_discovery_side_effects(scope, runtime)
        page = query(runtime)
    assert page["items"] == [] and page["next_cursor"] is None
    assert page["evidence_scope"] == "PERSISTED_CONFIRMATION_PLANS_ONLY"


def test_corrupt_confirmation_is_nonselectable_and_other_account_hidden(application, monkeypatch):
    app = application
    request = persist_unfinished(app, "healthy", monkeypatch)
    raw = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    raw._saved_plan("manual-preview-confirm:broken", {**request, "command_key": "broken"}, lambda: {"wrong": "shape"})
    raw._saved_plan("manual-preview-confirm:foreign", {**request, "command_key": "foreign", "expected_account_id": "other-account"}, lambda: {"wrong": "shape"})
    page = query(app._runtime)
    assert [item["record_status"] for item in page["items"]] == ["CORRUPT", "VALID"]
    bad = page["items"][0]
    assert bad["request"] is None and bad["command_key"] is None and bad["status"] == "UNKNOWN"
    assert all(value is None for value in bad["summary"].values())
    assert "foreign" not in json.dumps(page)


def test_scan_limit_keeps_empty_page_continuation_and_chain_damage_fails(application, monkeypatch):
    app = application
    persist_unfinished(app, "older-confirmation", monkeypatch)
    raw = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    # Controlled fixture extends the original immutable event chain once; no new storage.
    db = raw._db(write=True)
    try:
        db.execute("BEGIN IMMEDIATE")
        count, prior = raw._verify(db)
        for offset in range(1, 261):
            key, request, plan = "unrelated:" + str(offset), "{}", "{}"
            sequence = count + offset
            digest = hashlib.sha256(canonical([sequence, key, request, plan, prior]).encode()).hexdigest()
            db.execute("INSERT INTO jobs VALUES(?,?,?)", (key, request, plan))
            db.execute("INSERT INTO job_events VALUES(?,?,?,?,?,?)", (sequence, key, request, plan, prior, digest))
            prior = digest
        db.commit()
    finally:
        db.close()
    with monkeypatch.context() as scope:
        forbid_discovery_side_effects(scope, app._runtime)
        page = query(app._runtime)
        assert page["items"] == [] and page["next_cursor"] and page["scanned_count"] == page["scan_limit"] == 256
        older = query(app._runtime, cursor=page["next_cursor"])
        assert older["items"][0]["command_key"] == "older-confirmation"
    db = raw._db(write=True)
    try:
        db.execute("DELETE FROM job_events WHERE seq=?", (page["through"]["sequence"] - 1,))
    finally:
        db.close()
    with pytest.raises(ApplicationRuntimeError, match="JOB_INTEGRITY_FAILURE"):
        query(app._runtime)


def test_batch_directory_uses_original_confirmation_and_survives_owner_reopen(make_env):
    env = make_env()
    _, request = _preview(env, "batch-discover")
    accepted = _confirm(env, request)
    assert accepted["status"] == "SUBMITTED"
    page = query(env.runtime, limit=1)
    assert page["items"][0]["operation"] == "CLOSE_AVAILABLE"
    assert page["items"][0]["request"] == request and page["next_cursor"]
    reopened, _, _ = _reopen(env)
    next_page = query(reopened, cursor=page["next_cursor"], limit=1)
    assert next_page["through"] == page["through"] and next_page["session_id"] == page["session_id"]
    proof = reopened.read_manual_order_confirmation(request=page["items"][0]["request"])
    assert proof["status"] == "RESOLVED" and proof["result"]["operation_receipt"]["items"] == accepted["operation_receipt"]["items"]


@pytest.mark.parametrize("operation,status", [("CANCEL", "CANCELLED"), ("REPLACE", "REPLACED")])
def test_lifecycle_directory_summary_comes_only_from_linked_original_preview(application, operation, status):
    from test_paper_application_manual_preview import _seed_pending_order
    app = application
    seed = _seed_pending_order(app, "directory-seed")
    terms = {"order_id": seed["order_id"]}
    if operation == "REPLACE": terms.update(quantity=100, limit_price="9.04")
    body = _paper_preview_request(app, "directory-" + operation, operation, **terms)
    shown = dict(app.preview_manual_order(request=body))
    assert shown["status"] == "PREVIEW_READY", shown
    request = _confirm_request(shown, body["command_key"])
    confirmed = dict(app.confirm_manual_order_preview(request=request))
    assert confirmed["status"] == status, confirmed
    item = query(app._runtime)["items"][0]
    assert item["record_status"] == "VALID" and item["operation"] == operation, item
    assert item["summary"] == {"instrument_id": "CN.SH.600519", "side": "BUY", "quantity": 100, "order_id": seed["order_id"]}
    assert item["request"] == request
    proof = app._runtime.read_manual_order_confirmation(request=item["request"])
    assert proof["status"] == "RESOLVED" and proof["result"] == confirmed


def test_directory_invalid_limits_refuse_unbounded_queries(application):
    for invalid in (0, 51, True, "20"):
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_CONFIRMATION_PAGE_LIMIT_INVALID"):
            query(application._runtime, limit=invalid)
