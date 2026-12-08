from dataclasses import replace
from datetime import datetime

import pytest

import test_paper_application as app_fixtures
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_application import create_paper_application
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.profile_lease import ProfileLeaseError
from aq_next.runtime import ApplicationRuntimeError


TARGET_DATE = "2026-09-15"
INSTRUMENT = "CN.SH.600519"


def _create_paper_default_application(tmp_path):
    tmp_path.mkdir(parents=True, exist_ok=True)
    profile, lease, snapshots, client, clock = app_fixtures._dependencies(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    policy = paper_default_policy_from_config(
        policy_id="d3-manual-preview-1",
        known_at=f"{TARGET_DATE}T00:00:00+08:00",
        instruments=(INSTRUMENT,),
    )
    base_spec = app_fixtures._spec(
        account_id="d3-paper-default",
        initial_cash="100000.00",
        policy=policy,
    )
    spec = replace(
        base_spec,
        schedule=replace(
            base_spec.schedule,
            run_times=("10:00:00",),
            window_start="09:30:00",
            window_end="10:30:00",
            freeze_time="11:00:00",
            max_lateness_seconds=60,
        ),
        model_ready=True,
        real_data_ready=True,
        trusted_clock_ready=True,
        paper_fill_ready=True,
    )
    app_fixtures._write_profile_manifest(profile, spec)
    clock.value = f"{TARGET_DATE}T10:00:01+08:00"
    capability = PaperRuntimeReadinessCapability(
        model_ready=True,
        data_ready=True,
        trusted_clock_ready=True,
        model_evidence="CONTROLLED_D3_NO_MODEL_CALL",
        data_evidence="CONTROLLED_D3_NO_MARKET_SOURCE_CALL",
        clock_evidence="CONTROLLED_D3_BOUNDED_TEST_CLOCK",
        paper_fill_ready=True,
        fill_evidence="CONTROLLED_D3_NO_FILL_EVENT",
    )
    app = None
    try:
        app = create_paper_application(
            profile_dir=profile,
            profile_lease=lease,
            spec=spec,
            snapshot_store=snapshots,
            budget_client=client,
            ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _task: None,
            readiness_capability=capability,
        )
        ledger = app._runtime._ledger
        coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
        app.bind_execution_policy(command_key="d3-bind-policy")
        app_status = app.status()
        if app_status["status"] != "READY":
            raise AssertionError(f"controlled PaperDefault fixture did not assemble: {app_status['reasons']}")
        hub = app._risk_components
        if (hub is None or hub["policy_store"]._profile_lease is not lease
                or hub["quota"]._ledger is not ledger
                or coordinator.ledger is not ledger
                or coordinator.risk_gate_required is not True
                or ledger.require_risk_admission is not True
                or ledger.require_current_risk_policy is not True):
            raise AssertionError("original Risk owners and guard bindings were not installed")
        policy_view = hub["policy_store"].read(spec.account_id)
        hub["policy_store"].save(
            spec.account_id,
            policy_view["risk_policy_version"],
            {"rules": {"round_max_buy_qty": 1000, "round_max_orders": 4}},
            confirmation="USER_INTENT",
        )
        app.control("d3-resume", "RESUME")

        # Produce one persisted, controlled Scheduler round through the original
        # scheduler owner. The test runner does no model or market I/O; the Risk
        # admission and subsequent order commit still use the original owners.
        original_runner = app._scheduler._runner
        try:
            app._scheduler._runner = lambda _task: {"controlled_source": "D3_MANUAL_PREVIEW_ROUND"}
            tick = app.tick(BoundedClock(
                datetime.fromisoformat(clock.value),
                datetime.fromisoformat(clock.value),
                "TEST_BOUNDED_CLOCK",
                trusted=True,
            ))
            if tick.get("status") != "SUCCEEDED":
                raise AssertionError(f"controlled Scheduler round was not persisted: {dict(tick)}")
        finally:
            app._scheduler._runner = original_runner

        if (coordinator.risk_gate_required is not True
                or not callable(getattr(coordinator.risk_gate, "evaluate", None))):
            raise AssertionError("original Coordinator Risk gate was replaced")
    except Exception:
        if app is not None:
            app.close()
        lease.close()
        raise
    return app, profile, lease, clock


def _paper_preview_request(app, command_key, operation, **fields):
    state = app._runtime._ledger.snapshot()
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": command_key,
        "operation": operation,
        "account_id": state["account_id"],
        "expected_ledger_version": state["version"],
        **fields,
    }


def _confirm_request(preview, command_key):
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
        "command_key": command_key,
        "preview_id": preview["preview_id"],
        "preview_digest": preview["preview_digest"],
        "expected_account_id": preview["account_id"],
        "expected_ledger_version": preview["ledger_version"],
    }


def _seed_pending_order(app, command_key):
    return app._runtime.submit_manual_order(
        command_key=command_key,
        instrument_id=INSTRUMENT,
        side="BUY",
        quantity=100,
        limit_price="9.05",
        policy_id=app.spec.policy.policy_id,
        calendar_id=app.spec.calendar_id,
    )


def _preview_request(state):
    return {
        "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1",
        "command_key": "d3-preview-app-1",
        "operation": "SUBMIT",
        "account_id": state["account_id"],
        "expected_ledger_version": state["version"],
        "instrument_id": "CN.SH.600519",
        "side": "BUY",
        "quantity": 100,
        "limit_price": "10.00",
        "phase_id": "CONTINUOUS",
    }


def test_issued_application_preview_and_confirm_delegate_without_ledger_mutation(tmp_path, monkeypatch):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
        monkeypatch.setattr(coordinator, "preview_manual_order", None)
        monkeypatch.setattr(coordinator, "confirm_manual_order_preview", None)
        before = app._runtime._ledger.snapshot()
        preview = dict(app.preview_manual_order(request=_preview_request(before)))
        assert preview["status"] == "NOT_READY"
        assert preview["confirmable"] is False

        confirmation = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
            "command_key": "d3-preview-app-1",
            "preview_id": "missing-owner-preview",
            "preview_digest": "missing-owner-digest",
            "expected_account_id": before["account_id"],
            "expected_ledger_version": before["version"],
        }
        confirmed = dict(app.confirm_manual_order_preview(request=confirmation))
        assert confirmed["status"] == "NOT_READY"
        assert confirmed["operation_receipt"] is None
        assert app._runtime._ledger.snapshot() == before

        forged = object.__new__(type(app))
        with pytest.raises(PaperApplicationError) as raised:
            forged.preview_manual_order(request=_preview_request(before))
        assert raised.value.code == "PAPER_APPLICATION_NOT_FACTORY_ISSUED"
    finally:
        app.close()
        lease.close()


def test_application_rejects_mutable_terms_on_confirmation(tmp_path):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        before = app._runtime._ledger.snapshot()
        request = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
            "command_key": "d3-preview-app-invalid-1",
            "preview_id": "owner-preview-id",
            "preview_digest": "owner-preview-digest",
            "expected_account_id": before["account_id"],
            "expected_ledger_version": before["version"],
            "limit_price": "999.00",
        }
        with pytest.raises(PaperApplicationError) as raised:
            app.confirm_manual_order_preview(request=request)
        assert raised.value.code == "MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID"
        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_preview_and_confirm_respect_the_original_profile_lease(tmp_path):
    app, _profile, lease, _snapshots, _client, _clock = app_fixtures._create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    try:
        before = app._runtime._ledger.snapshot()
        preview = _preview_request(before)
        confirmation = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1",
            "command_key": preview["command_key"],
            "preview_id": "owner-preview-id",
            "preview_digest": "owner-preview-digest",
            "expected_account_id": before["account_id"],
            "expected_ledger_version": before["version"],
        }

        with lease.snapshot_barrier():
            with pytest.raises(ProfileLeaseError):
                app.preview_manual_order(request=preview)
            with pytest.raises(ProfileLeaseError):
                app.confirm_manual_order_preview(request=confirmation)

        assert app._runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_runtime_rejects_invalid_coordinator_preview_dto_without_ledger_mutation(tmp_path, monkeypatch):
    app, _profile, lease, _clock = _create_paper_default_application(tmp_path)
    try:
        runtime = app._runtime
        coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
        monkeypatch.setattr(
            coordinator,
            "preview_manual_order",
            lambda **_kwargs: {
                "schema": "unexpected-schema",
                "status": "PREVIEW_READY",
                "confirmable": True,
            },
        )
        before = runtime._ledger.snapshot()
        request = _paper_preview_request(
            app,
            "d3-invalid-owner-dto",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
        )

        result = runtime.preview_manual_order(
            request=request,
            policy_id=app.spec.policy.policy_id,
            calendar_id=app.spec.calendar_id,
            cancellation_owner=app._paper_order_cancellation_owner,
        )

        assert result["status"] == "UNKNOWN"
        assert result["error_code"] == "MANUAL_ORDER_PREVIEW_OWNER_RESPONSE_INVALID"
        assert runtime._ledger.snapshot() == before
    finally:
        app.close()
        lease.close()


def test_paper_default_application_routes_submit_cancel_and_replace_through_coordinator(tmp_path):
    app, _profile, lease, _clock = _create_paper_default_application(tmp_path)
    try:
        ledger = app._runtime._ledger
        assert ledger.snapshot()["origin"] == "PAPER_DEFAULT"
        coordinator = getattr(app._runtime._coordinator, "_coordinator", app._runtime._coordinator)
        assert coordinator.ledger is ledger

        submit = _paper_preview_request(
            app,
            "d3-e2e-submit",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
            phase_id="CONTINUOUS",
        )
        before = ledger.snapshot()
        submit_preview = dict(app.preview_manual_order(request=submit))
        assert submit_preview["status"] == "PREVIEW_READY", submit_preview
        assert submit_preview["confirmable"] is True
        assert ledger.snapshot() == before
        submit_confirm = _confirm_request(submit_preview, submit["command_key"])
        submitted = dict(app.confirm_manual_order_preview(request=submit_confirm))
        assert submitted["status"] == "ACCEPTED", submitted
        submit_receipt = submitted["operation_receipt"]
        assert submit_receipt["order_id"] in ledger.snapshot()["orders"]
        assert dict(app.confirm_manual_order_preview(request=submit_confirm)) == submitted
        with pytest.raises(ApplicationRuntimeError) as conflict:
            app._runtime.confirm_manual_order_preview(
                request={**submit_confirm, "preview_digest": "changed-preview-digest"},
            )
        assert conflict.value.code == "MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT"

        cancel_seed_id = submit_receipt["order_id"]
        cancel = _paper_preview_request(
            app,
            "d3-e2e-cancel",
            "CANCEL",
            order_id=cancel_seed_id,
        )
        cancel_preview = dict(app.preview_manual_order(request=cancel))
        assert cancel_preview["status"] == "PREVIEW_READY", cancel_preview
        cancelled = dict(app.confirm_manual_order_preview(
            request=_confirm_request(cancel_preview, cancel["command_key"]),
        ))
        assert cancelled["status"] == "CANCELLED", cancelled
        assert ledger.snapshot()["orders"][cancel_seed_id]["state"] == "CANCELLED"

        replace_seed = _seed_pending_order(app, "d3-e2e-replace-seed")
        replace = _paper_preview_request(
            app,
            "d3-e2e-replace",
            "REPLACE",
            order_id=replace_seed["order_id"],
            quantity=100,
            limit_price="9.10",
        )
        replace_preview = dict(app.preview_manual_order(request=replace))
        assert replace_preview["status"] == "PREVIEW_READY", replace_preview
        replaced = dict(app.confirm_manual_order_preview(
            request=_confirm_request(replace_preview, replace["command_key"]),
        ))
        assert replaced["status"] == "REPLACED", replaced
        final = ledger.snapshot()
        assert final["orders"][replace_seed["order_id"]]["state"] == "REPLACED"
        new_id = replaced["operation_receipt"]["order_id"]
        assert final["orders"][new_id]["terms"]["quantity"] == 100
        assert final["orders"][new_id]["terms"]["limit_price"] == "9.10"
    finally:
        app.close()
        lease.close()


def test_pending_restore_blocks_new_order_and_resume_but_preserves_cancel(tmp_path):
    app, profile, lease, _clock = _create_paper_default_application(
        tmp_path / "restore-barrier"
    )
    try:
        ledger = app._runtime._ledger
        seed = _paper_preview_request(
            app,
            "restore-barrier-seed",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
            phase_id="CONTINUOUS",
        )
        seed_preview = dict(app.preview_manual_order(request=seed))
        seeded = dict(app.confirm_manual_order_preview(
            request=_confirm_request(seed_preview, seed["command_key"]),
        ))
        assert seeded["status"] == "ACCEPTED", seeded
        order_id = seeded["operation_receipt"]["order_id"]

        cancel = _paper_preview_request(
            app, "restore-barrier-cancel", "CANCEL", order_id=order_id,
        )
        cancel_preview = dict(app.preview_manual_order(request=cancel))
        cancel_confirmation = _confirm_request(cancel_preview, cancel["command_key"])

        blocked_submit = _paper_preview_request(
            app,
            "restore-barrier-new-submit",
            "REPLACE",
            order_id=order_id,
            quantity=100,
            limit_price="9.05",
        )
        blocked_preview = dict(app.preview_manual_order(request=blocked_submit))
        assert blocked_preview["status"] == "PREVIEW_READY", blocked_preview
        blocked_confirmation = _confirm_request(
            blocked_preview, blocked_submit["command_key"],
        )
        before_blocked_submit = ledger.snapshot()

        (profile / "restore_pending.json").write_bytes(
            b'{"schema_id":"AQN-PROFILE-RESTORE-PENDING/1",'
            b'"state":"RESTORE_PENDING","runtime_state":"STOPPED",'
            b'"activation_authorized":false,"source_manifest_sha256":"'
            + b"a" * 64 + b'"}'
        )

        cancel_after_marker = _paper_preview_request(
            app, "restore-barrier-cancel-after-marker", "CANCEL", order_id=order_id,
        )
        cancel_after_marker_preview = dict(
            app.preview_manual_order(request=cancel_after_marker),
        )
        assert cancel_after_marker_preview["status"] == "PREVIEW_READY", cancel_after_marker_preview
        assert ledger.snapshot() == before_blocked_submit

        blocked = dict(app.confirm_manual_order_preview(request=blocked_confirmation))
        assert blocked["status"] == "REJECTED", blocked
        assert blocked["error_code"] == "PROFILE_RESTORE_PENDING"
        assert ledger.snapshot() == before_blocked_submit

        cancelled = dict(app.confirm_manual_order_preview(request=cancel_confirmation))
        assert cancelled["status"] == "CANCELLED", cancelled
        after_cancel = ledger.snapshot()
        scheduler_before_resume = app._scheduler.status()

        with pytest.raises(ApplicationRuntimeError) as app_resume:
            app.control("restore-barrier-resume", "RESUME")
        assert app_resume.value.code == "PROFILE_RESTORE_PENDING"
        with pytest.raises(ApplicationRuntimeError) as runtime_resume:
            app._runtime.resume("restore-barrier-runtime-resume")
        assert runtime_resume.value.code == "PROFILE_RESTORE_PENDING"
        assert ledger.snapshot() == after_cancel
        assert app._scheduler.status() == scheduler_before_resume
    finally:
        app.close()
        lease.close()


def test_paper_default_application_returns_stale_and_expired_without_mutation(tmp_path):
    app, _profile, lease, _clock = _create_paper_default_application(tmp_path / "stale")
    try:
        stale_request = _paper_preview_request(
            app,
            "d3-stale-preview",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
        )
        stale_preview = dict(app.preview_manual_order(request=stale_request))
        assert stale_preview["status"] == "PREVIEW_READY", stale_preview
        app._runtime.pause("d3-pause-after-preview")
        before_stale_confirm = app._runtime._ledger.snapshot()
        stale = dict(app.confirm_manual_order_preview(
            request=_confirm_request(stale_preview, stale_request["command_key"]),
        ))
        assert stale["status"] == "STALE", stale
        assert stale["operation_receipt"] is None
        assert app._runtime._ledger.snapshot() == before_stale_confirm
    finally:
        app.close()
        lease.close()

    expired_app, _profile, expired_lease, expired_clock = _create_paper_default_application(
        tmp_path / "expired"
    )
    try:
        expired_request = _paper_preview_request(
            expired_app,
            "d3-expired-preview",
            "SUBMIT",
            instrument_id=INSTRUMENT,
            side="BUY",
            quantity=100,
            limit_price="9.05",
        )
        expired_preview = dict(expired_app.preview_manual_order(request=expired_request))
        assert expired_preview["status"] == "PREVIEW_READY", expired_preview
        expired_clock.value = f"{TARGET_DATE}T10:05:00+08:00"
        before_expired_confirm = expired_app._runtime._ledger.snapshot()
        expired = dict(expired_app.confirm_manual_order_preview(
            request=_confirm_request(expired_preview, expired_request["command_key"]),
        ))
        assert expired["status"] == "EXPIRED", expired
        assert expired["operation_receipt"] is None
        assert expired_app._runtime._ledger.snapshot() == before_expired_confirm
    finally:
        expired_app.close()
        expired_lease.close()
