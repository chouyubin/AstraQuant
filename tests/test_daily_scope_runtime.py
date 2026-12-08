"""CONTROLLED Runtime daily-scope calculation tests; no Source/model/UAT."""

from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.persistence.ledger import ClockReading, canonical
from aq_next.paper_scheduler import PaperScheduler
from aq_next.runtime import (
    ApplicationRuntimeError,
    _DailyResearchScopeHolder,
    _ResearchRuntime,
)
from test_daily_preset_owner import _base_body, _derived_record, daily_preset_host
from test_daily_scope_task import (
    _clock_for,
    _due_tick,
    _install_future_scope,
    _request,
)


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
FUTURE_CUTOFF = datetime(2026, 11, 4, 15, 40, tzinfo=SHANGHAI)
FUTURE_DECISION = datetime(2026, 11, 5, 16, 0, tzinfo=SHANGHAI)
ROOT_CUTOFF = datetime(2026, 11, 3, 15, 40, tzinfo=SHANGHAI)
ROOT_DECISION = datetime(2026, 11, 4, 16, 0, tzinfo=SHANGHAI)


def _snapshot(cutoff):
    return SimpleNamespace(knowledge_cutoff=cutoff)


def _reading(value: str) -> ClockReading:
    lower = datetime.fromisoformat(value)
    return ClockReading(
        lower=lower,
        upper=lower + timedelta(milliseconds=1),
        origin="CONTROLLED_DAILY_SCOPE_RUNTIME",
    )


def _source_flags(host):
    owner = host.owner
    return (owner._published, owner._generation, owner._revoked)


def _readiness_flags(host):
    resources = host.resources
    spec = host.application.spec
    return (
        resources.model_ready,
        resources.data_ready,
        resources.paper_fill_ready,
        resources.trusted_clock_ready,
        spec.model_ready,
        spec.real_data_ready,
        spec.trusted_clock_ready,
        spec.paper_fill_ready,
    )


def test_original_future_task_selects_future_target_without_root_or_qualification_changes(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    runtime = app._runtime
    scheduler = app._scheduler

    _due_tick(scheduler)
    root, draft = _install_future_scope(host)
    future_task_key = _due_tick(scheduler)
    task = _request(scheduler, future_task_key)
    assert task.daily_scope_binding_json == draft.binding_json
    assert draft.schedule.trading_days != app.spec.calendar_days

    spec_before = app.spec
    runtime_spec_before = runtime._daily_research_spec
    ledger_before = canonical(runtime._ledger.snapshot())
    source_before = _source_flags(host)
    readiness_before = _readiness_flags(host)
    monkeypatch.setattr(
        runtime._ledger, "clock", lambda: _reading("2026-11-05T16:00:00+08:00"),
    )

    with runtime._daily_research_execution_scope(
        None, None, task_id=future_task_key, daily_scope_task=task,
    ):
        holder = runtime._daily_research_execution.value
        assert type(holder) is _DailyResearchScopeHolder
        assert holder.task_id == future_task_key
        assert holder.calendar_id == draft.schedule.calendar_id
        assert holder.trading_days == draft.schedule.trading_days
        assert holder.policy is draft.policy_draft.policy
        assert holder.root_configuration_digest == app.spec.account_configuration_digest

        context = runtime._daily_research_context(
            _snapshot(FUTURE_CUTOFF), FUTURE_DECISION,
        )

    assert not hasattr(runtime._daily_research_execution, "value")
    assert set(context) == {
        "policy", "trading_days", "knowledge_cutoff",
        "decision_at", "target_date", "reading",
    }
    assert context["policy"] is draft.policy_draft.policy
    assert context["trading_days"] == draft.schedule.trading_days
    assert context["target_date"] == "2026-11-06"
    assert context["target_date"] in draft.schedule.trading_days
    assert context["target_date"] not in app.spec.calendar_days

    assert app.spec is spec_before
    assert runtime._daily_research_spec is runtime_spec_before
    assert runtime._daily_research_spec == spec_before
    assert canonical(runtime._ledger.snapshot()) == ledger_before
    assert _source_flags(host) == source_before
    assert _readiness_flags(host) == readiness_before
    assert not app.spec.model_ready
    assert not app.spec.paper_fill_ready
    assert root.parent_scope_id is None


def test_legacy_admitted_risk_and_scoped_owner_refusals_remain_local(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    runtime = app._runtime
    scheduler = app._scheduler
    ledger = runtime._ledger

    _due_tick(scheduler)
    _root, draft = _install_future_scope(host)

    base = _base_body(host)
    same_record, same_body = _derived_record(
        host, base, {"exclude_symbols": ["000001.SZ"]},
        command_key="controlled-daily-scope-same-risk",
    )
    assert same_body["policy_id"] == base["policy_id"]
    risk_record, risk_body = _derived_record(
        host, base,
        {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
        command_key="controlled-daily-scope-missing-risk",
    )
    assert risk_body["policy_id"] != base["policy_id"]
    _register_and_bind(
        ledger,
        paper_default_policy_from_manifest(
            risk_body["daily_execution_bundle"]["policy_manifest"],
        ),
        app.spec.calendar_id,
        app.spec.calendar_days,
        command_key="controlled-daily-scope-register-approved-risk",
    )

    monkeypatch.setattr(
        ledger, "clock", lambda: _reading("2026-11-05T16:00:00+08:00"),
    )
    legacy = runtime._daily_research_context(_snapshot(ROOT_CUTOFF), ROOT_DECISION)
    assert legacy["policy"] is app.spec.policy
    assert legacy["trading_days"] == app.spec.calendar_days
    assert legacy["target_date"] == "2026-11-05"

    with runtime._daily_research_execution_scope(
        None, None, task_id="CONTROLLED-LEGACY-NO-SCOPE",
    ):
        assert not hasattr(runtime._daily_research_execution, "value")

    admission_checks = []
    original_admission = PaperScheduler.assert_preset_activation_current

    def record_admission(owner, binding):
        admission_checks.append(binding["task_key"])
        return original_admission(owner, binding)

    monkeypatch.setattr(
        PaperScheduler, "assert_preset_activation_current", record_admission,
    )

    original_runner = scheduler._runner
    active = {"runner": original_runner}
    monkeypatch.setattr(
        scheduler, "_runner", lambda request: active["runner"](request),
    )
    def controlled_runner(configuration, capture):
        def run(request):
            capture["request"] = request
            try:
                with runtime._daily_research_execution_scope(
                    configuration,
                    request.preset_activation_binding,
                    task_id=request.task_key,
                    daily_scope_task=request,
                ):
                    capture["holder"] = runtime._daily_research_execution.value
                    capture["context"] = runtime._daily_research_context(
                        _snapshot(FUTURE_CUTOFF), FUTURE_DECISION,
                    )
            except ApplicationRuntimeError as exc:
                capture["code"] = exc.code
                raise
            raise ApplicationRuntimeError(
                "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY",
                "controlled future-task refusal",
            )

        return run

    def reserve(body, record, command_key):
        verified = scheduler._read_verified()
        state = verified["state"]
        clock = _clock_for(state["next_run_at"])
        target = scheduler.next_unclaimed_task(clock)
        receipt = scheduler.reserve_next_unclaimed_task(
            command_key=command_key,
            expected_head=target["expected_head"],
            expected_task_key=target["task_key"],
            preset_ref={
                "preset_id": record["preset_id"],
                "version": record["preset_version"],
            },
            preset_digest=record["preset_digest"].removeprefix("sha256:"),
            configuration_digest=body["digest"],
            qualification_report_digest="e" * 64,
            request_digest="f" * 64,
            clock=clock,
        )
        assert receipt["task_key"] == target["task_key"]
        return clock

    same_capture = {}
    active["runner"] = controlled_runner(same_body, same_capture)
    same_clock = reserve(
        same_body, same_record, "controlled-daily-scope-reserve-same-risk",
    )
    same_tick = scheduler.tick(same_clock)
    active["runner"] = original_runner
    assert same_tick["status"] == "FAILED"
    assert same_tick["outcome"]["runner_reason"] == (
        "PAPER_DAILY_SCOPE_EXECUTION_OWNER_NOT_READY"
    )
    assert same_capture["holder"].policy is draft.policy_draft.policy
    assert same_capture["context"]["trading_days"] == draft.schedule.trading_days
    assert same_capture["context"]["target_date"] == "2026-11-06"

    policies_before = set(ledger.policies)
    risk_capture = {}
    active["runner"] = controlled_runner(risk_body, risk_capture)
    risk_clock = reserve(
        risk_body, risk_record, "controlled-daily-scope-reserve-missing-risk",
    )
    risk_tick = scheduler.tick(risk_clock)
    assert risk_tick["status"] == "FAILED"
    assert risk_tick["outcome"]["runner_reason"] == "DAILY_RESEARCH_BINDING_INVALID"
    assert risk_capture["code"] == "DAILY_RESEARCH_BINDING_INVALID"
    assert set(ledger.policies) == policies_before
    assert admission_checks == [
        same_capture["request"].task_key,
        risk_capture["request"].task_key,
    ]

    task = same_capture["request"]
    with pytest.raises(ApplicationRuntimeError) as supplied:
        with runtime._daily_research_execution_scope(
            same_body, None, task_id=task.task_key, daily_scope_task=task,
        ):
            pytest.fail("a supplied body without original admission must be refused")
    assert supplied.value.code == "DAILY_RESEARCH_BINDING_INVALID"

    foreign_calls = []

    def foreign_validator(_task):
        foreign_calls.append("must-not-call")
        return None

    monkeypatch.setattr(runtime, "_daily_scope_task_validator", foreign_validator)
    with pytest.raises(ApplicationRuntimeError) as callback:
        with runtime._daily_research_execution_scope(
            None, None, task_id=task.task_key, daily_scope_task=task,
        ):
            pytest.fail("a foreign callback must not be called")
    assert callback.value.code == "DAILY_RESEARCH_BINDING_INVALID"
    assert foreign_calls == []

    forged = replace(task, task_key="CONTROLLED-FOREIGN-DAILY-TASK")
    with pytest.raises(ApplicationRuntimeError) as foreign_task:
        with runtime._daily_research_execution_scope(
            None, None, task_id=task.task_key, daily_scope_task=forged,
        ):
            pytest.fail("a foreign task must be refused")
    assert foreign_task.value.code == "DAILY_RESEARCH_BINDING_INVALID"

    monkeypatch.setattr(
        runtime, "_daily_scope_task_validator",
        app._resolve_daily_scope_task_context,
    )
    with runtime._daily_research_execution_scope(
        None, None, task_id=task.task_key, daily_scope_task=task,
    ):
        assert runtime._daily_research_execution.value.task_id == task.task_key
        with pytest.raises(ApplicationRuntimeError) as nested:
            with runtime._daily_research_execution_scope(
                None, None, task_id=task.task_key, daily_scope_task=task,
            ):
                pytest.fail("nested daily contexts must be refused")
        assert nested.value.code == "DAILY_RESEARCH_BINDING_INVALID"
    assert not hasattr(runtime._daily_research_execution, "value")
    active["runner"] = original_runner


def test_public_research_wrapper_forwards_scope_and_clears_it_without_model_call(
    daily_preset_host, monkeypatch,
):
    host = daily_preset_host
    app = host.application
    runtime = app._runtime
    scheduler = app._scheduler

    _due_tick(scheduler)
    _root, draft = _install_future_scope(host)
    task_key = _due_tick(scheduler)
    task = _request(scheduler, task_key)
    observed = {}

    def controlled_base(_runtime, snapshot, *, task_id, **kwargs):
        observed["snapshot"] = snapshot
        observed["task_id"] = task_id
        observed["holder"] = getattr(
            _runtime._daily_research_execution, "value", None,
        )
        observed["kwargs"] = kwargs
        return "CONTROLLED_BASE_SENTINEL"

    monkeypatch.setattr(_ResearchRuntime, "research_snapshot", controlled_base)
    result = runtime.research_snapshot(
        object(),
        task_id=task_key,
        expires_at=datetime(2026, 11, 6, 9, 0, tzinfo=SHANGHAI),
        symbols=("600000.SH",),
        mode=runtime._mode,
        daily_scope_task=task,
    )

    assert result == "CONTROLLED_BASE_SENTINEL"
    assert observed["task_id"] == task_key
    assert type(observed["holder"]) is _DailyResearchScopeHolder
    assert observed["holder"].task_id == task_key
    assert observed["holder"].policy is draft.policy_draft.policy
    assert observed["holder"].trading_days == draft.schedule.trading_days
    assert observed["kwargs"].get("daily_execution_configuration") is None
    assert not hasattr(runtime._daily_research_execution, "value")