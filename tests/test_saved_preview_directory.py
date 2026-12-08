"""Saved ready previews are lookup candidates, never confirmation evidence."""
import copy
import pytest
from test_manual_confirmation_directory import application, planned, query, persist_unfinished, forbid_discovery_side_effects
from test_paper_application_manual_preview import _seed_pending_order, _paper_preview_request, _confirm_request
from test_close_available_preview_chain import make_env, _preview, _reopen
from aq_next.runtime import ApplicationRuntimeError


def discover(runtime, **kwargs):
    return query(runtime, include_saved_previews=True, **kwargs)


@pytest.mark.parametrize("operation", ["SUBMIT", "CANCEL", "REPLACE"])
def test_ready_manual_preview_without_confirmation_is_discoverable_only_as_unknown(application, monkeypatch, operation):
    app = application
    if operation == "SUBMIT":
        request = planned(app, "ready-only")
    else:
        seed = _seed_pending_order(app, "preview-directory-seed")
        terms = {"order_id": seed["order_id"]}
        if operation == "REPLACE": terms.update(quantity=100, limit_price="9.04")
        body = _paper_preview_request(app, "ready-only", operation, **terms)
        shown = dict(app.preview_manual_order(request=body))
        assert shown["status"] == "PREVIEW_READY"
        request = _confirm_request(shown, body["command_key"])
    runtime = app._runtime
    with monkeypatch.context() as scope:
        forbid_discovery_side_effects(scope, runtime)
        old = query(runtime)
        page = discover(runtime)
    assert old["items"] == [] and old["evidence_scope"] == "PERSISTED_CONFIRMATION_PLANS_ONLY"
    assert "include_saved_previews" not in old
    assert page["include_saved_previews"] is True and page["undiscoverable_scope"] == "REQUEST_WITHOUT_PERSISTED_PREVIEW"
    assert page["evidence_scope"] == "PERSISTED_CONFIRMATION_AND_PREVIEW_PLANS_ONLY"
    item, = page["items"]
    assert item["record_kind"] == "SAVED_PREVIEW" and item["record_status"] == "VALID", item
    assert item["status"] == "UNKNOWN" and item["error_code"] == "MANUAL_ORDER_PREVIEW_SAVED_CONFIRMATION_UNKNOWN"
    assert item["operation"] == operation and item["request"] == request
    assert item["summary"]["instrument_id"] == "CN.SH.600519" and item["summary"]["quantity"] == 100
    before = runtime._ledger.snapshot()
    assert runtime.read_manual_order_confirmation(request=item["request"])["status"] == "UNKNOWN"
    assert runtime._ledger.snapshot() == before


def test_ready_aggregate_preview_survives_owner_reopen_without_confirmation(make_env):
    env = make_env()
    _, request = _preview(env, "ready-close-only")
    assert query(env.runtime)["items"] == []
    reopened, ledger, store = _reopen(env)
    item, = discover(reopened)["items"]
    assert item["record_kind"] == "SAVED_PREVIEW" and item["operation"] == "CLOSE_AVAILABLE"
    assert item["request"] == request and item["status"] == "UNKNOWN"
    assert all(value is None for value in item["summary"].values())
    before = ledger.snapshot()
    assert reopened.read_manual_order_confirmation(request=item["request"])["status"] == "UNKNOWN"
    assert store.load_close_available_plan(request["command_key"]) is None
    assert ledger.snapshot() == before


def test_preview_and_confirmation_keep_distinct_sequence_and_mode_bound_cursors(application, monkeypatch):
    app = application
    request = persist_unfinished(app, "same-identity", monkeypatch)
    runtime = app._runtime
    old = query(runtime, limit=1)
    new = discover(runtime, limit=1)
    assert old["items"][0]["request"] == new["items"][0]["request"] == request
    assert "record_kind" not in old["items"][0]
    assert new["items"][0]["record_kind"] == "CONFIRMATION_PLAN"
    planned(app, "appended-after-cut")
    page = discover(runtime, cursor=new["next_cursor"], limit=1)
    assert page["through"] == new["through"]
    assert page["items"][0]["record_kind"] == "SAVED_PREVIEW"
    assert page["items"][0]["sequence"] < new["items"][0]["sequence"]
    assert page["items"][0]["request"] == request
    assert query(runtime, cursor=old["next_cursor"], limit=1)["items"] == []
    for cursor, include in ((old["next_cursor"], True), (new["next_cursor"], False)):
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_CONFIRMATION_CURSOR_INVALID"):
            query(runtime, cursor=cursor, include_saved_previews=include)


def test_corrupt_ready_record_is_unknown_nonselectable_and_foreign_preview_hidden(application):
    app = application
    locator = planned(app, "healthy-preview")
    raw = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    original_request, record = raw._manual_preview_record("healthy-preview")
    corrupt = copy.deepcopy(record)
    body = {**original_request, "command_key": "corrupt-preview"}
    # Valid original job envelope, invalid inner preview identity/digest; discovery cannot promote it.
    raw._saved_plan("manual-preview:corrupt-preview", body, lambda: corrupt)
    foreign = {**body, "command_key": "foreign-preview", "account_id": "foreign-account"}
    raw._saved_plan("manual-preview:foreign-preview", foreign, lambda: corrupt)
    page = discover(app._runtime)
    assert [item["record_status"] for item in page["items"]] == ["CORRUPT", "VALID"]
    bad, good = page["items"]
    assert bad["record_kind"] == "SAVED_PREVIEW" and bad["error_code"] == "MANUAL_ORDER_PREVIEW_RECORD_INVALID"
    assert bad["request"] is None and bad["command_key"] is None and all(value is None for value in bad["summary"].values())
    assert good["request"] == locator


def test_no_server_preview_is_not_discoverable_and_mode_requires_bool(application):
    page = discover(application._runtime)
    assert page["items"] == [] and page["absence_meaning"] == "NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION"
    assert page["undiscoverable_scope"] == "REQUEST_WITHOUT_PERSISTED_PREVIEW"
    for mode in ("true", 1, None):
        with pytest.raises(ApplicationRuntimeError, match="MANUAL_ORDER_CONFIRMATION_DIRECTORY_REQUEST_INVALID"):
            query(application._runtime, include_saved_previews=mode)


def test_original_refusal_is_not_candidate_but_damaged_ready_token_cannot_hide(application):
    import hashlib
    from aq_next.persistence.ledger import canonical
    app = application
    rejected_request = _paper_preview_request(app, "original-rejected", "SUBMIT", instrument_id="CN.SH.600519", side="BUY", quantity=200, limit_price="9.05")
    rejected = dict(app.preview_manual_order(request=rejected_request))
    assert rejected["status"] == "REJECTED", rejected
    assert discover(app._runtime)["items"] == []
    planned(app, "ready-source")
    raw = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
    original, record = raw._manual_preview_record("ready-source")
    request = {**original, "command_key": "damaged-ready"}
    damaged = copy.deepcopy(record)
    damaged.update(command_key=request["command_key"], request_digest=hashlib.sha256(canonical(request).encode()).hexdigest())
    damaged["response"]["status"] = "REJECTED"
    raw._saved_plan("manual-preview:damaged-ready", request, lambda: damaged)
    page = discover(app._runtime)
    assert [item["record_status"] for item in page["items"]] == ["CORRUPT", "VALID"]
    assert page["items"][0]["record_kind"] == "SAVED_PREVIEW" and page["items"][0]["request"] is None
