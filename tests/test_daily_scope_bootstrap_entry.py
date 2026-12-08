"""Controlled Bootstrap boundary tests for exact daily-scope tasks."""
from __future__ import annotations

import pytest

from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
)
from aq_next.paper_scheduler import PaperScheduler
from aq_next.persistence.profile_lease import ProfileLease
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_task import _due_tick, _install_future_scope


def test_daily_scope_action_validates_exact_payload_and_missing_task(daily_preset_host):
    host = daily_preset_host
    workbench = bootstrap_workbench_for(host.bootstrap)

    with pytest.raises(BootstrapApplicationError) as missing_payload:
        workbench._execute_admitted(
            "qualify_daily_scope_model_inference",
            {"command_key": "daily-scope-entry-payload"},
        )
    assert missing_payload.value.code == (
        "PAPER_DAILY_SCOPE_INFERENCE_QUALIFICATION_REQUEST_INVALID"
    )

    with pytest.raises(BootstrapApplicationError) as extra_root_payload:
        workbench._execute_admitted(
            "qualify_model_inference",
            {"command_key": "root-inference-payload", "task_key": "foreign-task"},
        )
    assert extra_root_payload.value.code == "PAPER_INFERENCE_QUALIFICATION_REQUEST_INVALID"

    with pytest.raises(BootstrapApplicationError) as bad_task_key:
        host.bootstrap.qualify_daily_scope_model_inference(
            command_key="daily-scope-entry-invalid-key", task_key=[],
        )
    assert bad_task_key.value.code == "PAPER_DAILY_SCOPE_TASK_KEY_INVALID"

    with pytest.raises(BootstrapApplicationError) as missing_task:
        workbench._execute_admitted(
            "qualify_daily_scope_model_inference",
            {
                "command_key": "daily-scope-entry-missing-task",
                "task_key": "paper-task-" + "f" * 32,
            },
        )
    assert missing_task.value.code == "PAPER_DAILY_SCOPE_TASK_NOT_FOUND"


def test_daily_scope_entry_rejects_non_daily_task_and_foreign_scheduler(
    daily_preset_host, tmp_path,
):
    host = daily_preset_host
    app = host.application
    scheduler = app._scheduler

    root_task_key = _due_tick(scheduler)
    root_record = scheduler._read_verified()["tasks"][root_task_key]
    assert "daily_scope_binding_json" not in root_record
    with pytest.raises(BootstrapApplicationError) as non_daily:
        host.bootstrap.qualify_daily_scope_model_inference(
            command_key="daily-scope-entry-root-task",
            task_key=root_task_key,
        )
    assert non_daily.value.code == "PAPER_DAILY_SCOPE_TASK_NOT_DAILY"

    foreign_profile = tmp_path / "foreign-scheduler-profile"
    foreign_profile.mkdir()
    foreign_lease = ProfileLease.acquire(foreign_profile)
    foreign_scheduler = PaperScheduler(
        foreign_profile,
        profile_lease=foreign_lease,
        runner=lambda _task: {},
    )
    try:
        app._scheduler = foreign_scheduler
        with pytest.raises(BootstrapApplicationError) as foreign_owner:
            host.bootstrap.qualify_daily_scope_model_inference(
                command_key="daily-scope-entry-foreign-scheduler",
                task_key=root_task_key,
            )
        assert foreign_owner.value.code == (
            "PAPER_DAILY_SCOPE_SCHEDULER_PROFILE_BINDING_MISMATCH"
        )
    finally:
        app._scheduler = scheduler
        foreign_scheduler.close()
        foreign_lease.close()


def test_original_app_qualifier_refuses_exact_durable_daily_task_without_runtime_capability(
    daily_preset_host,
):
    host = daily_preset_host
    app = host.application
    _root, draft = _install_future_scope(host)
    task_key = _due_tick(app._scheduler)
    actual = app._scheduler._read_verified()["tasks"][task_key]

    assert actual["daily_scope_binding_json"] == draft.binding_json
    assert getattr(app, "_runtime_qualified_capability", None) is None

    with pytest.raises(BootstrapApplicationError) as refused:
        host.bootstrap.qualify_daily_scope_model_inference(
            command_key="daily-scope-entry-original-owner",
            task_key=task_key,
        )

    assert refused.value.code in {
        "PAPER_INFERENCE_QUALIFICATION_NOT_QUIESCENT",
        "PAPER_INFERENCE_QUALIFICATION_SCHEDULE_NOT_PAUSED",
        "PAPER_RUNTIME_QUALIFICATION_REQUIRED",
    }
