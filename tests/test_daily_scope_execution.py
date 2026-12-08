"""CONTROLLED original Runner adoption checks; no Source/model/UAT."""

from __future__ import annotations

from dataclasses import replace

import pytest

from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_task import _due_tick, _install_future_scope, _request


def test_original_runner_selects_exact_future_scope_then_refuses_before_research(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    application = host.application
    scheduler = application._scheduler
    runtime = application._runtime
    resources = host.resources
    market = resources.snapshot_resolver.__self__
    inference = host.owner._inference_qualification

    root_task_key = _due_tick(scheduler)
    root_task = _request(scheduler, root_task_key)
    root_context = application._resolve_daily_scope_task_context(root_task)
    root_scope, draft = _install_future_scope(host)
    future_task_key = _due_tick(scheduler)
    future_task = _request(scheduler, future_task_key)
    future_context = application._resolve_daily_scope_task_context(future_task)
    selected_draft = application._resolve_daily_scope_task_spec_draft(future_task)

    assert root_context.scope.scope_id == root_scope.scope_id
    assert future_task.daily_scope_binding_json == draft.binding_json
    assert future_context.scope.binding_json == draft.binding_json
    assert future_context.scope.scope_id == selected_draft.scope_id
    assert future_context.scope.symbols == selected_draft.spec.symbols
    assert future_context.schedule.calendar_id == selected_draft.spec.calendar_id
    assert future_context.scope.trading_days == selected_draft.spec.calendar_days
    assert future_context.scope.policy is draft.policy_draft.policy

    root_spec = application.spec
    ledger_before = canonical(runtime._ledger.snapshot())
    owner_before = (host.owner._published, host.owner._generation, host.owner._revoked)
    readiness_before = (
        resources.model_ready, resources.data_ready,
        resources.paper_fill_ready, resources.trusted_clock_ready,
        root_spec.model_ready, root_spec.real_data_ready,
        root_spec.paper_fill_ready, root_spec.trusted_clock_ready,
    )
    provider_calls_before = market.last_snapshot_provider_call_count
    run_task_calls = []
    runner = scheduler._runner
    original_run_task = runner._run_task

    def record_run_task(task, **kwargs):
        run_task_calls.append(task.task_key)
        return original_run_task(task, **kwargs)

    monkeypatch.setattr(runner, "_run_task", record_run_task)
    with pytest.raises(Exception) as caught:
        runner(future_task)

    code = getattr(caught.value, "code", None)
    assert type(code) is str and code.startswith("PAPER_")
    assert run_task_calls == []
    assert market.last_snapshot_provider_call_count == provider_calls_before
    assert (host.owner._published, host.owner._generation, host.owner._revoked) == owner_before
    assert inference._daily_scope_receipts == {}
    assert market._qualification_source_rights_issued == {}
    assert (
        resources.model_ready, resources.data_ready,
        resources.paper_fill_ready, resources.trusted_clock_ready,
        application.spec.model_ready, application.spec.real_data_ready,
        application.spec.paper_fill_ready, application.spec.trusted_clock_ready,
    ) == readiness_before
    assert application.spec is root_spec
    assert application.spec.policy is root_scope.policy
    assert application.spec.symbols == root_spec.symbols
    assert canonical(runtime._ledger.snapshot()) == ledger_before


def test_original_runner_rejects_mismatched_future_binding_without_admission(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    application = host.application
    scheduler = application._scheduler
    runtime = application._runtime
    resources = host.resources
    market = resources.snapshot_resolver.__self__

    _due_tick(scheduler)
    _install_future_scope(host)
    task = _request(scheduler, _due_tick(scheduler))
    forged = replace(
        task, daily_scope_binding_json=task.daily_scope_binding_json + " ",
    )
    runner = scheduler._runner
    run_task_calls = []
    monkeypatch.setattr(
        runner, "_run_task",
        lambda selected, **_kwargs: run_task_calls.append(selected.task_key),
    )
    ledger_before = canonical(runtime._ledger.snapshot())
    provider_calls_before = market.last_snapshot_provider_call_count

    with pytest.raises(Exception) as caught:
        runner(forged)

    assert getattr(caught.value, "code", None) == "DAILY_SCOPE_TASK_BINDING_MISMATCH"
    assert run_task_calls == []
    assert market.last_snapshot_provider_call_count == provider_calls_before
    assert host.owner._published is None
    assert not application.spec.model_ready
    assert not application.spec.real_data_ready
    assert not application.spec.paper_fill_ready
    assert not application.spec.trusted_clock_ready
    assert canonical(runtime._ledger.snapshot()) == ledger_before
