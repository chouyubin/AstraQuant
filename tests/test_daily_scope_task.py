"""CONTROLLED read-only daily task scope selection tests; no Source/UAT."""
from __future__ import annotations

from dataclasses import fields, replace
from datetime import datetime, timedelta, timezone
import json

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_lineage import DailyScopeLineageError, root_daily_scope_version
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.daily_scope_task import (
    DailyScopeTaskContext,
    DailyScopeTaskError,
    resolve_daily_scope_task_context,
)
from aq_next.paper_scheduler import BoundedClock, ScheduledPaperResearch
from aq_next.persistence.ledger import canonical
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")


def _clock_for(text: str) -> BoundedClock:
    lower = datetime.fromisoformat(text)
    if lower.tzinfo is None:
        lower = lower.replace(tzinfo=SHANGHAI)
    return BoundedClock(
        lower=lower,
        upper=lower + timedelta(microseconds=1000),
        origin="controlled-daily-scope-selector",
        trusted=True,
    )


def _due_tick(scheduler) -> str:
    state = scheduler._read_verified()["state"]
    assert state["next_run_at"] is not None
    result = scheduler.tick(_clock_for(state["next_run_at"]))
    assert result.get("task_key"), result
    return result["task_key"]


def _request(scheduler, task_key: str) -> ScheduledPaperResearch:
    actual = scheduler._read_verified()["tasks"][task_key]
    return ScheduledPaperResearch(
        task_key=actual["task_key"],
        schedule_id=actual["schedule_id"],
        manifest_version=actual["manifest_version"],
        manifest_digest=actual["manifest_digest"],
        calendar_id=actual["calendar_id"],
        scheduled_for=actual["scheduled_for"],
        clock_lower=actual["clock_lower"],
        clock_upper=actual["clock_upper"],
        clock_origin=actual["clock_origin"],
        mode="PAPER_RESEARCH",
        preset_activation_binding=actual.get("preset_activation_binding"),
        daily_scope_binding_json=actual.get("daily_scope_binding_json"),
    )


def _install_future_scope(host):
    app = host.application
    root = root_daily_scope_version(app.spec)
    calendar = _calendar_proposal(current_id=root.calendar_id)
    universe = _universe_proposal(root.policy, current_id=root.universe_id)
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store,
        account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id,
        parent_policy=root.policy,
        calendar_id=root.calendar_id,
        trading_days=root.trading_days,
        universe_id=root.universe_id,
        schedule=app.spec.schedule,
        proposals=_proposals(root.policy, calendar=calendar, universe=universe),
    )
    _register_and_bind(
        app._runtime._ledger,
        draft.policy_draft.policy,
        draft.policy_draft.calendar_id,
        draft.policy_draft.trading_days,
        command_key="controlled-daily-scope-selector-bind",
    )
    app._scheduler.install_manifest(
        "controlled-daily-scope-selector-install",
        draft.schedule,
    )
    return root, draft


def _resolve(host, request):
    app = host.application
    return resolve_daily_scope_task_context(
        scheduler=app._scheduler,
        ledger=app._runtime._ledger,
        snapshot_store=host.resources.snapshot_store,
        root_spec=app.spec,
        task=request,
    )


def _ledger_snapshot(host):
    return canonical(host.application._runtime._ledger.snapshot())


def _scheduler_state_snapshot(host):
    verified = host.application._scheduler._read_verified()
    manifest_digests = {
        f"{schedule_id}:{version}": digest
        for (schedule_id, version), (_manifest, digest) in verified["manifests"].items()
    }
    return canonical({
        "head": verified["head"],
        "state": verified["state"],
        "tasks": verified["tasks"],
        "manifest_digests": manifest_digests,
    })


def _state_snapshot(host):
    return (_ledger_snapshot(host), _scheduler_state_snapshot(host))


def test_original_root_and_future_tasks_select_their_own_scopes(daily_preset_host):
    host = daily_preset_host
    app = host.application

    root_task_key = _due_tick(app._scheduler)
    root_request = _request(app._scheduler, root_task_key)
    root_context = _resolve(host, root_request)
    root_scope = root_daily_scope_version(app.spec)

    assert root_context.task_key == root_task_key
    assert root_context.schedule == app.spec.schedule
    assert root_context.scope.scope_id == root_scope.scope_id
    assert root_context.root_configuration_digest == app.spec.account_configuration_digest
    assert [field.name for field in fields(DailyScopeTaskContext)] == [
        "task_key", "schedule", "scope", "root_configuration_digest",
    ]
    assert not hasattr(root_context, "ready")
    assert not hasattr(root_context, "source_authority")

    root, draft = _install_future_scope(host)
    future_task_key = _due_tick(app._scheduler)
    future_request = _request(app._scheduler, future_task_key)
    future_context = _resolve(host, future_request)

    assert future_context.task_key == future_task_key
    assert future_context.schedule == draft.schedule
    assert future_context.scope.parent_scope_id == root.scope_id
    assert future_context.scope.binding_json == draft.binding_json

    retained = _resolve(host, root_request)
    assert retained.task_key == root_task_key
    assert retained.schedule.version == app.spec.schedule.version
    assert retained.scope.scope_id == root_scope.scope_id
    assert retained.scope.scope_id != future_context.scope.scope_id


def test_forged_payloads_missing_tasks_and_foreign_lease_are_refused_without_writes(daily_preset_host):
    host = daily_preset_host
    app = host.application
    task_key = _due_tick(app._scheduler)
    request = _request(app._scheduler, task_key)
    before = _state_snapshot(host)

    forged_cases = (
        replace(request, manifest_digest="0" * 64),
        replace(request, clock_lower="2000-01-01T00:00:00+08:00"),
        replace(request, daily_scope_binding_json="{}"),
        replace(request, manifest_version=request.manifest_version + 1),
        replace(request, task_key="paper-task-not-persisted"),
        {"task_key": request.task_key},
    )
    for forged in forged_cases:
        with pytest.raises(DailyScopeTaskError) as refusal:
            _resolve(host, forged)
        assert refusal.value.code

    foreign_profile = host.profile.parent / "foreign-daily-scope-lease"
    foreign_profile.mkdir(exist_ok=True)
    foreign_lease = ProfileLease.acquire(foreign_profile)
    original_lease = app._scheduler._profile_lease
    try:
        app._scheduler._profile_lease = foreign_lease
        with pytest.raises(DailyScopeTaskError) as refusal:
            _resolve(host, request)
        assert refusal.value.code == "DAILY_SCOPE_TASK_OWNER_INVALID"
    finally:
        app._scheduler._profile_lease = original_lease
        foreign_lease.close()

    assert _state_snapshot(host) == before


@pytest.mark.parametrize("corruption", ("missing_archive", "missing_lineage"))
def test_missing_or_corrupted_original_archive_lineage_is_refused(daily_preset_host, corruption):
    host = daily_preset_host
    app = host.application
    root_task_key = _due_tick(app._scheduler)
    request = _request(app._scheduler, root_task_key)
    _install_future_scope(host)
    baseline = _resolve(host, request)
    assert baseline.scope.scope_id == root_daily_scope_version(app.spec).scope_id
    before_ledger = _ledger_snapshot(host)

    if corruption == "missing_archive":
        before_scheduler = _scheduler_state_snapshot(host)
        verified = app._scheduler._read_verified()
        future_binding = None
        for manifest, _digest in verified["manifests"].values():
            if manifest.daily_scope_binding_json:
                future_binding = json.loads(manifest.daily_scope_binding_json)
                break
        assert future_binding is not None
        reference = (
            future_binding["calendar_proposal_ref"]
            or future_binding["universe_proposal_ref"]
        )
        content_hash = reference.rsplit(":", 1)[-1]
        path = host.resources.snapshot_store._disclosure_object_path(
            "artifacts", content_hash, suffix="", create=False,
        )
        assert path is not None and path.exists()
        path.unlink()
    else:
        before_scheduler = app._scheduler.path.stat().st_mtime_ns
        assert app._scheduler.anchor_path.exists()
        app._scheduler.anchor_path.unlink()

    if corruption == "missing_archive":
        with pytest.raises(DailyScopeLineageError):
            _resolve(host, request)
    else:
        with pytest.raises(ProfileLeaseError) as refusal:
            _resolve(host, request)
        assert refusal.value.code == "PROFILE_STORE_PATH_INVALID"

    assert _ledger_snapshot(host) == before_ledger
    if corruption == "missing_archive":
        assert _scheduler_state_snapshot(host) == before_scheduler
    else:
        assert not app._scheduler.anchor_path.exists()
        assert app._scheduler.path.stat().st_mtime_ns == before_scheduler

