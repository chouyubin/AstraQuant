"""CONTROLLED original App task selection and direct schedule write fences."""
from copy import deepcopy
from dataclasses import replace

import pytest

import aq_next.daily_scope_adoption as adoption
from aq_next.paper_application import PaperApplicationError
from test_daily_scope_adoption import (
    _clock_callback, _source, _subject, publication_host,
)
from test_daily_scope_task import _due_tick, _request
from test_daily_source_consumer_binding import daily_source_host


def _publish(host, monkeypatch):
    _bootstrap, app, resources, _market, _settings, clock, _scope = host
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )
    return app, resources


def test_original_runner_selects_its_task_before_refusing_unqualified_execution(
    publication_host, monkeypatch,
):
    app, resources = _publish(publication_host, monkeypatch)
    scheduler = app._scheduler
    task_key = _due_tick(scheduler)
    task = _request(scheduler, task_key)
    durable = scheduler._read_verified()["tasks"][task_key]
    assert durable["status"] == "FAILED"
    assert durable["outcome"]["runner_reason"] == "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY"
    context = app._resolve_daily_scope_task_context(task)
    assert context.task_key == task_key
    assert context.scope.calendar_id == task.calendar_id
    assert context.scope.binding_json == task.daily_scope_binding_json
    draft = app._resolve_daily_scope_task_spec_draft(task)
    assert draft.spec.policy is context.scope.policy
    assert draft.spec.calendar_days == context.scope.trading_days
    assert draft.spec.schedule == context.schedule
    assert draft.spec.account_configuration_digest == app.spec.account_configuration_digest
    assert draft.spec.model_ready is draft.spec.real_data_ready is False
    assert draft.spec.trusted_clock_ready is draft.spec.paper_fill_ready is False
    assert draft.execution_authority is draft.source_authority is draft.activation_authority is False
    before = deepcopy(app._runtime._ledger.snapshot())
    with pytest.raises(PaperApplicationError) as rejected:
        scheduler._runner(task)
    assert rejected.value.code == "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY"
    with pytest.raises(PaperApplicationError) as forged:
        scheduler._runner(replace(task, clock_origin="CONTROLLED-FORGED-CLOCK"))
    assert forged.value.code == "DAILY_SCOPE_TASK_IDENTITY_MISMATCH"
    foreign_calls = []

    def foreign(_task):
        foreign_calls.append("must-not-call")
        return context

    monkeypatch.setattr(scheduler._runner, "_daily_scope_task_resolver", foreign)
    with pytest.raises(PaperApplicationError) as replaced:
        scheduler._runner(task)
    assert replaced.value.code == "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY"
    assert foreign_calls == []
    assert app._runtime._ledger.snapshot() == before
    assert not before["orders"] and not before["lots"]
    assert not resources.model_ready and not resources.data_ready and not resources.paper_fill_ready


@pytest.mark.parametrize("change", ("calendar", "drop_scope"))
def test_direct_schedule_write_cannot_replace_or_drop_daily_source_scope(
    publication_host, monkeypatch, change,
):
    _bootstrap, app, _resources, _market, _settings, _clock, _scope = publication_host
    if change == "calendar":
        manifest = replace(
            app.spec.schedule, version=app.spec.schedule.version + 1,
            calendar_id="CONTROLLED-UNPROVEN-PUBLIC-CALENDAR",
        )
    else:
        app, _resources = _publish(publication_host, monkeypatch)
        verified = app._scheduler._read_verified()
        head = verified["state"]
        current = verified["manifests"][(head["schedule_id"], head["manifest_version"])][0]
        manifest = replace(current, version=current.version + 1, daily_scope_binding_json=None)
    manifest.validated()
    before = deepcopy(app._scheduler._read_verified())
    before_ledger = deepcopy(app._runtime._ledger.snapshot())
    with pytest.raises(PaperApplicationError) as rejected:
        app.install_schedule_manifest(manifest, command_key="controlled-public-scope-" + change)
    assert rejected.value.code == "PAPER_DAILY_SCOPE_PUBLICATION_OWNER_REQUIRED"
    assert app._scheduler._read_verified() == before
    assert app._runtime._ledger.snapshot() == before_ledger
