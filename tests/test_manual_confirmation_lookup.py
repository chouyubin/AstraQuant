"""New exact read-only manual confirmation result path; isolated original stores."""
import pytest

from test_coordinator_manual_preview import (
    manual_env, preview_request, preview, confirm_request,
    INSTRUMENT, TARGET, POLICY_ID, CALENDAR_ID,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError
from aq_next.persistence.profile_lease import ProfileLease


def frozen(coordinator, ledger, key="lookup", operation="SUBMIT", **terms):
    if operation == "SUBMIT":
        terms = {"instrument_id": INSTRUMENT, "side": "BUY", "quantity": 100, "limit_price": "9.05", **terms}
    shown = preview(coordinator, ledger, preview_request(ledger, key, operation, **terms))
    assert shown["status"] == "PREVIEW_READY", shown
    return confirm_request(shown, key)


def original_rows(owner):
    with owner._read_db() as db:
        return tuple(db.execute("SELECT key,input,plan FROM jobs ORDER BY rowid"))


def forbid_mutations(monkeypatch, owner):
    def forbidden(*args, **kwargs): pytest.fail("lookup must never mutate or replay")
    for name in ("confirm_manual_order_preview", "submit_manual_order", "cancel_order", "replace_order", "_saved_plan", "_manual_preview_current", "_manual_preview_clock"):
        monkeypatch.setattr(owner, name, forbidden)
    monkeypatch.setattr(owner.ledger, "clock", forbidden)


@pytest.mark.parametrize("operation,expected", [("SUBMIT", "ACCEPTED"), ("CANCEL", "CANCELLED"), ("REPLACE", "REPLACED")])
def test_lookup_proves_exact_receipt_without_replaying_or_refreshing(manual_env, monkeypatch, operation, expected):
    _, _, ledger, owner, _ = manual_env
    terms = {}
    if operation != "SUBMIT":
        seed = owner.submit_manual_order(command_key="seed", instrument_id=INSTRUMENT, side="BUY", quantity=100,
            limit_price="9.05", target_date=TARGET, policy_id=POLICY_ID, calendar_id=CALENDAR_ID)
        terms["order_id"] = seed["order_id"]
        if operation == "REPLACE": terms.update(quantity=100, limit_price="9.04")
    request = frozen(owner, ledger, operation=operation, **terms)
    accepted = owner.confirm_manual_order_preview(request=request)
    assert accepted["status"] == expected, accepted
    before, jobs = ledger.snapshot(), original_rows(owner)
    forbid_mutations(monkeypatch, owner)
    result = owner.read_manual_order_confirmation(request=request)
    assert result["status"] == "RESOLVED" and result["read_only"] is True
    assert result["result"] == accepted and result["error_code"] is None
    assert result["preview_digest"] == request["preview_digest"]
    assert result["expected_ledger_version"] == request["expected_ledger_version"]
    assert ledger.snapshot() == before and original_rows(owner) == jobs


@pytest.mark.parametrize("stage", ["never_received", "preview_only", "confirm_without_receipt"])
def test_absent_or_unfinished_confirmation_stays_unknown(manual_env, monkeypatch, stage):
    _, _, ledger, owner, _ = manual_env
    request = frozen(owner, ledger)
    if stage == "never_received": request = {**request, "command_key": "not-sent"}
    if stage == "confirm_without_receipt":
        def interrupted(**kwargs): raise RuntimeError("controlled interruption before original commit")
        monkeypatch.setattr(owner, "submit_manual_order", interrupted)
        assert owner.confirm_manual_order_preview(request=request)["status"] == "UNKNOWN"
    before, jobs = ledger.snapshot(), original_rows(owner)
    forbid_mutations(monkeypatch, owner)
    result = owner.read_manual_order_confirmation(request=request)
    assert result["status"] == "UNKNOWN" and result["result"] is None
    assert result["error_code"] == "MANUAL_ORDER_CONFIRMATION_UNKNOWN"
    assert ledger.snapshot() == before and original_rows(owner) == jobs


@pytest.mark.parametrize("field,value", [("preview_id", "other"), ("preview_digest", "0" * 64), ("expected_ledger_version", 999)])
def test_lookup_never_substitutes_other_preview_identity(manual_env, monkeypatch, field, value):
    _, _, ledger, owner, _ = manual_env
    request = frozen(owner, ledger)
    assert owner.confirm_manual_order_preview(request=request)["status"] == "ACCEPTED"
    forbid_mutations(monkeypatch, owner)
    result = owner.read_manual_order_confirmation(request={**request, field: value})
    assert result["status"] == "UNKNOWN" and result["result"] is None
    with pytest.raises(LedgerError, match="MANUAL_ORDER_CONFIRMATION_ACCOUNT_MISMATCH"):
        owner.read_manual_order_confirmation(request={**request, "expected_account_id": "other-account"})


def test_committed_receipt_remains_readable_after_original_lease_reopen(tmp_path, monkeypatch):
    from test_manual_preview_recovery import build_ledger, PREVIEW_SCHEMA, POLICY_ID as cold_policy, CALENDAR_ID as cold_calendar
    lease = ProfileLease.acquire(tmp_path)
    policy, ledger = build_ledger(tmp_path, lease)
    ledger.initialize("paper-account", "100000.00", origin="PAPER_DEFAULT")
    bound = ledger.bind_execution_policy("policy", 0, policy=policy, calendar_id=cold_calendar, calendar_days=(TARGET,))
    ledger.control("resume", bound["version"], "resume")
    owner = PaperCoordinator(ledger, tmp_path / "jobs.sqlite3", profile_lease=lease)
    body = preview_request(ledger, "cold-lookup", instrument_id=INSTRUMENT, side="BUY", quantity=100, limit_price="9.05")
    shown = owner.preview_manual_order(request=body, account_id=body["account_id"], expected_ledger_version=body["expected_ledger_version"],
                                       target_date=TARGET, policy_id=cold_policy, calendar_id=cold_calendar)
    request = confirm_request(shown, "cold-lookup")
    accepted = owner.confirm_manual_order_preview(request=request)
    assert accepted["status"] == "ACCEPTED"
    lease.close()
    new_lease = ProfileLease.acquire(tmp_path)
    try:
        _, reopened_ledger = build_ledger(tmp_path, new_lease)
        reopened = PaperCoordinator(reopened_ledger, tmp_path / "jobs.sqlite3", profile_lease=new_lease)
        before, jobs = reopened_ledger.snapshot(), original_rows(reopened)
        forbid_mutations(monkeypatch, reopened)
        result = reopened.read_manual_order_confirmation(request=request)
        assert result["status"] == "RESOLVED" and result["result"] == accepted
        assert reopened_ledger.snapshot() == before and original_rows(reopened) == jobs
    finally:
        new_lease.close()


def test_application_lookup_uses_read_only_runtime_without_status_or_repair(tmp_path, monkeypatch):
    from test_paper_application_manual_preview import _create_paper_default_application, _paper_preview_request, _confirm_request
    app, _, lease, _ = _create_paper_default_application(tmp_path)
    try:
        body = _paper_preview_request(app, "app-read-confirm", "SUBMIT", instrument_id=INSTRUMENT,
                                      side="BUY", quantity=100, limit_price="9.05")
        shown = dict(app.preview_manual_order(request=body))
        assert shown["status"] == "PREVIEW_READY", shown
        request = _confirm_request(shown, body["command_key"])
        original = dict(app.confirm_manual_order_preview(request=request))
        assert original["status"] == "ACCEPTED", original
        runtime = app._runtime
        owner = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        before, jobs = runtime._ledger.snapshot(), original_rows(owner)
        def forbidden(*args, **kwargs): pytest.fail("read-only lookup cannot run status, recovery or confirmation")
        with monkeypatch.context() as scope:
            forbid_mutations(scope, owner)
            for target, names in ((app, ("status", "confirm_manual_order_preview")),
                                  (runtime, ("_assert_runtime_active", "confirm_manual_order_preview", "prepare_close_available_replay"))):
                for name in names: scope.setattr(target, name, forbidden)
            result = dict(app.read_manual_order_confirmation(request=request))
            assert result["status"] == "RESOLVED" and result["result"] == original
            assert runtime._ledger.snapshot() == before and original_rows(owner) == jobs
    finally:
        app.close()
        lease.close()


def test_inconsistent_durable_confirmation_link_never_returns_receipt(manual_env, monkeypatch):
    _, _, ledger, owner, _ = manual_env
    request = frozen(owner, ledger)
    assert owner.confirm_manual_order_preview(request=request)["status"] == "ACCEPTED"
    original = owner._existing_plan
    def inconsistent(key, body):
        record = original(key, body)
        if key.startswith("manual-preview-confirm:"):
            return {**record, "operation_request": {"command_key": "different"}}
        return record
    monkeypatch.setattr(owner, "_existing_plan", inconsistent)
    forbid_mutations(monkeypatch, owner)
    result = owner.read_manual_order_confirmation(request=request)
    assert result["status"] == "UNKNOWN" and result["result"] is None
    assert result["error_code"] == "MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID"
