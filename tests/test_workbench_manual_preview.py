import pytest

import test_paper_application as app_fixtures
from aq_next.workbench import ManualOrderPreviewRequiredError, Workbench


def _preview_request(state, account_id=None):
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "d3-preview-workbench-1",
        "operation": "SUBMIT",
        "account_id": account_id or state["account_id"],
        "expected_ledger_version": state["version"],
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
        "phase_id": "CONTINUOUS",
    }


def test_workbench_dispatches_preview_and_rejects_synthetic_account_without_mutation(tmp_path):
    app, profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        workbench = Workbench(profile, application=app)
        before = app._runtime._ledger.snapshot()
        preview = workbench.execute("manual_order_preview", _preview_request(before))
        assert preview["status"] == "NOT_READY"
        assert preview["error_code"] == "PAPER_DEFAULT_ACCOUNT_REQUIRED"
        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_workbench_rejects_cross_account_preview_assertion(tmp_path):
    (tmp_path / "first").mkdir(parents=True)
    (tmp_path / "second").mkdir(parents=True)
    first, first_profile, first_lease, *_ = app_fixtures._create(
        tmp_path / "first", "http://127.0.0.1:1/v1"
    )
    second, second_profile, second_lease, *_ = app_fixtures._create(
        tmp_path / "second", "http://127.0.0.1:1/v1"
    )
    try:
        second_state = second._runtime._ledger.snapshot()
        workbench = Workbench(second_profile, application=second)
        before = second._runtime._ledger.snapshot()

        result = workbench.execute(
            "manual_order_preview",
            _preview_request(second_state, account_id="another-paper-account"),
        )

        assert result["status"] == "STALE"
        assert result["error_code"] == "MANUAL_ORDER_PREVIEW_STALE"
        assert second._runtime._ledger.snapshot() == before
    finally:
        first.close()
        second.close()
        first_lease.close()
        second_lease.close()


def test_workbench_legacy_direct_manual_order_requires_preview_without_submission(tmp_path, monkeypatch):
    app, profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    calls = []
    original_submit = app.submit_manual_order

    def observe_submit(**kwargs):
        calls.append(kwargs)
        return original_submit(**kwargs)

    monkeypatch.setattr(app, "submit_manual_order", observe_submit)
    workbench = Workbench(profile, application=app)
    before = app._runtime._ledger.snapshot()
    try:
        with pytest.raises(ManualOrderPreviewRequiredError) as caught:
            workbench.execute("manual_order", {
                "command_key": "legacy-direct-submit",
                "instrument_id": "CN.SH.600519",
                "side": "BUY",
                "quantity": 100,
                "limit_price": "10.00",
                "phase_id": "CONTINUOUS",
            })

        assert caught.value.code == "MANUAL_ORDER_PREVIEW_REQUIRED"
        with pytest.raises(ValueError, match="PAPER_APPLICATION_SCHEDULED_COMMAND_REQUIRED"):
            workbench.execute("submit_manual_order", {
                "command_key": "legacy-alias-direct-submit",
                "instrument_id": "CN.SH.600519",
                "side": "BUY",
                "quantity": 100,
                "limit_price": "10.00",
                "phase_id": "CONTINUOUS",
            })
        assert calls == []
        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()
