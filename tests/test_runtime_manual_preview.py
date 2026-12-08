import pytest

import test_paper_application as app_fixtures
from aq_next.runtime import ApplicationRuntimeError


PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"


def _preview_request(state, **changes):
    return {
        "schema": PREVIEW_SCHEMA,
        "command_key": "d3-preview-runtime-1",
        "operation": "SUBMIT",
        "account_id": state["account_id"],
        "expected_ledger_version": state["version"],
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
        "phase_id": "CONTINUOUS",
        **changes,
    }


def test_runtime_preview_is_owner_gated_and_read_only(tmp_path, monkeypatch):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        runtime = app._runtime
        coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        monkeypatch.setattr(coordinator, "preview_manual_order", None)
        before = runtime._ledger.snapshot()
        request = _preview_request(before)

        result = runtime.preview_manual_order(
            request=request,
            policy_id=app.spec.policy.policy_id,
            calendar_id=app.spec.calendar_id,
        )

        assert result["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
        assert result["status"] == "NOT_READY"
        assert result["error_code"] == "MANUAL_ORDER_PREVIEW_NOT_READY"
        assert result["confirmable"] is False
        assert runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_runtime_rejects_stale_preview_binding_without_calling_owner(tmp_path):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        runtime = app._runtime
        before = runtime._ledger.snapshot()
        request = _preview_request(
            before, expected_ledger_version=before["version"] + 1,
        )

        result = runtime.preview_manual_order(
            request=request,
            policy_id=app.spec.policy.policy_id,
            calendar_id=app.spec.calendar_id,
        )

        assert result["status"] == "STALE"
        assert result["error_code"] == "MANUAL_ORDER_PREVIEW_STALE"
        assert runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


@pytest.mark.parametrize(
    ("operation", "terms"),
    [
        ("SUBMIT", {"instrument_id": "CN.SH.600519", "side": "BUY", "quantity": 100}),
        ("CANCEL", {"order_id": "O-" + "a" * 24}),
        ("REPLACE", {"order_id": "O-" + "b" * 24, "quantity": 100}),
    ],
)
def test_runtime_rejects_non_paper_default_account_for_all_preview_operations(tmp_path, operation, terms):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        runtime = app._runtime
        before = runtime._ledger.snapshot()
        request = {
            "schema": PREVIEW_SCHEMA,
            "command_key": "d3-preview-runtime-" + operation.lower(),
            "operation": operation,
            "account_id": before["account_id"],
            "expected_ledger_version": before["version"],
            **terms,
        }

        result = runtime.preview_manual_order(
            request=request,
            policy_id=app.spec.policy.policy_id,
            calendar_id=app.spec.calendar_id,
        )

        assert result["status"] == "NOT_READY"
        assert result["error_code"] == "PAPER_DEFAULT_ACCOUNT_REQUIRED"
        assert result["operation"] == operation
        assert runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_runtime_confirmation_has_no_term_override_and_fails_closed_without_owner(tmp_path, monkeypatch):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        runtime = app._runtime
        coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        monkeypatch.setattr(coordinator, "confirm_manual_order_preview", None)
        before = runtime._ledger.snapshot()
        request = {
            "schema": CONFIRM_SCHEMA,
            "command_key": "d3-preview-runtime-confirm-1",
            "preview_id": "owner-preview-id",
            "preview_digest": "owner-preview-digest",
            "expected_account_id": before["account_id"],
            "expected_ledger_version": before["version"],
        }

        result = runtime.confirm_manual_order_preview(request=request)

        assert result["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
        assert result["status"] == "NOT_READY"
        assert result["error_code"] == "MANUAL_ORDER_PREVIEW_NOT_READY"
        assert result["operation_receipt"] is None
        assert runtime._ledger.snapshot() == before

        with pytest.raises(ApplicationRuntimeError) as raised:
            runtime.confirm_manual_order_preview(
                request={**request, "quantity": 100},
            )
        assert raised.value.code == "MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID"
        assert runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()
