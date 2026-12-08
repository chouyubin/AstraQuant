"""Controlled original Scheduler callback qualification boundary checks."""
from __future__ import annotations

from dataclasses import replace

from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.paper_scheduler import ScheduledPaperResearch
from test_daily_scope_task import _clock_for, _install_future_scope
from test_daily_preset_owner import daily_preset_host


def test_direct_scheduler_callback_without_original_app_permit_never_qualifies(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    scheduler = app._scheduler
    _root, _draft = _install_future_scope(host)
    task_key = scheduler._read_verified()["state"]["next_task_key"]
    next_run_at = scheduler._read_verified()["state"]["next_run_at"]
    qualification_calls = []

    def forbidden_qualification(_resources, **_kwargs):
        qualification_calls.append("called")
        raise AssertionError("callback without original App permit reached qualification")

    monkeypatch.setattr(
        PaperRuntimeResources, "qualify_model_inference", forbidden_qualification,
    )

    result = scheduler.tick(_clock_for(next_run_at))

    task_record = scheduler._read_verified()["tasks"][task_key]
    assert result["status"] == "FAILED"
    assert result["task_key"] == task_key
    assert task_record["status"] == "FAILED"
    assert task_record["outcome"]["runner_reason"] == (
        "PAPER_DAILY_SCOPE_CALLBACK_OWNER_NOT_CURRENT"
    )
    assert qualification_calls == []


def test_callback_probe_identity_is_stable_for_one_immutable_task(daily_preset_host):
    app = daily_preset_host.application
    task = ScheduledPaperResearch(
        task_key="paper-task-controlled-daily-callback",
        schedule_id="controlled-daily-schedule",
        manifest_version=7,
        manifest_digest="a" * 64,
        calendar_id="controlled-daily-calendar",
        scheduled_for="2026-11-06T10:00:00+08:00",
        clock_lower="2026-11-06T10:00:00+08:00",
        clock_upper="2026-11-06T10:00:01+08:00",
        clock_origin="controlled-clock",
        daily_scope_binding_json='{"scope":"controlled"}',
    )
    key = app._daily_scope_callback_qualification_command_key(
        profile_dir=app._profile_dir,
        configuration_digest=app.spec.account_configuration_digest,
        task=task,
    )

    assert app._daily_scope_callback_qualification_command_key(
        profile_dir=app._profile_dir,
        configuration_digest=app.spec.account_configuration_digest,
        task=task,
    ) == key
    assert app._daily_scope_callback_qualification_command_key(
        profile_dir=app._profile_dir,
        configuration_digest=app.spec.account_configuration_digest,
        task=replace(task, task_key=task.task_key + "-other"),
    ) != key
