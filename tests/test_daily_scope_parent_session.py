"""CONTROLLED parent-risk Session interruption recovery.

These tests exercise the original publisher's parent BIND fault using the
original Service archive and consumed Scheduler journal.  They prove metadata
only: no Source pin, model call, READY/admissibility, order, financial or
migration state is created.
"""
from copy import deepcopy
from dataclasses import replace

import pytest

import aq_next.daily_scope_adoption as adoption
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.daily_scope_session import (
    DailyScopeSessionRecoveryError,
    _bind_command_events,
    _commit_daily_scope_session_recovery,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_presets import PaperPresetService
from aq_next.paper_session import PaperSessionStore, _ledger_binding
from aq_next.strategy_workspace import StrategyWorkspaceStore
from test_daily_scope_adoption import (
    _clock_callback,
    _source,
    _subject,
    publication_host,
)
from test_daily_scope_session import _fresh_policy, _prepare
from test_daily_scope_task import _clock_for
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401
from test_paper_application_config6_static_open import (
    _assert_profile_unchanged,
    _profile_observation,
)


def _consume_original_risk_preset(app, resources):
    """Create and consume the original controlled risk preset journal."""
    profile, lease = app._profile_dir, app._profile_lease
    workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
    service = PaperPresetService(application=app, workspace=workspace)
    app.bind_preset_service(service)
    created = service.create({
        "command_key": "controlled-parent-risk-scope-create",
        "title": "CONTROLLED parent risk data",
        "changes": {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
    })
    record = workspace.get_executable_preset(
        expected_account_id=app.spec.account_id,
        preset_id=created["preset_id"],
        preset_version=created["preset_version"],
        preset_digest=created["preset_digest"],
    )
    body = record["preset"]["account_configuration"]["body"]
    risk_policy = paper_default_policy_from_manifest(
        body["daily_execution_bundle"]["policy_manifest"],
    )
    app._bind_preset_execution_policy(
        risk_policy,
        command_key="controlled-parent-risk-data-bind",
        calendar_id=app.spec.calendar_id,
        calendar_days=app.spec.calendar_days,
    )
    scheduler = app._scheduler
    tick = _clock_for(scheduler._read_verified()["state"]["next_run_at"])
    target = scheduler.next_unclaimed_task(tick)
    scheduler.reserve_next_unclaimed_task(
        command_key="controlled-parent-synthetic-risk-reservation",
        expected_head=target["expected_head"],
        expected_task_key=target["task_key"],
        preset_ref={"preset_id": created["preset_id"], "version": created["preset_version"]},
        preset_digest=created["preset_digest"].removeprefix("sha256:"),
        configuration_digest=body["digest"],
        qualification_report_digest="a" * 64,
        request_digest="b" * 64,
        clock=tick,
    )
    scheduler.tick(tick)
    task = scheduler._read_verified()["tasks"][target["task_key"]]
    assert task["status"] == "FAILED"
    assert task["preset_activation_binding"]["configuration_digest"] == body["digest"]
    return risk_policy, workspace


def _interrupt_parent_session_record(monkeypatch):
    original = PaperSessionStore.record_control

    def interrupted(self, *, action, control_key, receipt, ledger_state):
        if action == "BIND_EXECUTION_POLICY" and control_key.startswith("daily-scope-parent-"):
            raise RuntimeError("CONTROLLED_PARENT_SESSION_RECORD_FAILURE")
        return original(
            self, action=action, control_key=control_key,
            receipt=receipt, ledger_state=ledger_state,
        )

    monkeypatch.setattr(PaperSessionStore, "record_control", interrupted)
    return original


def _publish_parent(app, resources, clock, monkeypatch):
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    clock.value = "2026-11-05T16:00:00+08:00"
    return app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )


def test_actual_parent_bind_interruption_proves_commits_and_reopens_inert(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, market, _settings, clock, _scope = publication_host
    _risk_policy, _workspace = _consume_original_risk_preset(app, resources)
    profile, lease = app._profile_dir, app._profile_lease
    session = app._runtime._session_store
    scheduler_before = app._scheduler._read_verified()
    rights_before = dict(market._qualification_source_rights_issued)
    config_before = app.spec.account_configuration_digest
    before_publish = deepcopy(app._runtime._ledger.snapshot())
    original = _interrupt_parent_session_record(monkeypatch)
    with pytest.raises(PaperApplicationError) as failure:
        _publish_parent(app, resources, clock, monkeypatch)
    assert failure.value.code == "PAPER_APPLICATION_BIND_SESSION_INVALID"
    monkeypatch.setattr(PaperSessionStore, "record_control", original)

    pending = deepcopy(app._runtime._ledger.snapshot())
    events = _bind_command_events(app._runtime._ledger)
    assert events[-1][1].startswith("daily-scope-parent-")
    assert pending["calendar_bindings"] == before_publish["calendar_bindings"]
    for key in before_publish.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert pending[key] == before_publish[key], key

    head_before = session._read_verified()[2]
    observation = _profile_observation(profile, lease)
    plan = _prepare(app, resources)
    assert plan is not None
    assert plan.control_present is False
    assert plan.command_key == events[-1][1]
    assert plan.scope_id == read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=app._runtime._ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    ).current.scope_id
    assert session._read_verified()[2] == head_before
    _assert_profile_unchanged(profile, lease, observation)

    outcome = _commit_daily_scope_session_recovery(plan)
    assert outcome["status"] == "SESSION_BINDING_RECONCILED"
    assert outcome["control_created"] is True
    assert outcome["command_key"] == plan.command_key
    assert session.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=plan.command_key,
    ) == plan.receipt
    assert app._runtime._ledger.snapshot() == pending
    assert _prepare(app, resources) is None
    session_bytes = (profile / PaperSessionStore.FILE_NAME).read_bytes()
    with pytest.raises(DailyScopeSessionRecoveryError) as stale:
        _commit_daily_scope_session_recovery(plan)
    assert stale.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    assert (profile / PaperSessionStore.FILE_NAME).read_bytes() == session_bytes
    assert app._runtime._ledger.snapshot() == pending
    assert app._scheduler._read_verified() == scheduler_before
    assert dict(market._qualification_source_rights_issued) == rights_before
    assert app.spec.account_configuration_digest == config_before

    bootstrap.close()
    lease.assert_owner()
    reopened = create_bootstrap_application(profile, lease)
    try:
        status = reopened.open_paper_application(command_key="controlled-parent-cold-reopen")
        actual = reopened.paper_application
        current_resources = reopened._paper_resources
        assert status["status"] == "NOT_READY"
        assert actual._runtime._ledger.snapshot() == pending
        actual_meta, _rows, _head, _prev = actual._runtime._session_store._read_verified()
        assert actual_meta["ledger_binding_hash"] == _ledger_binding(pending)
        assert actual._scheduler._read_verified() == scheduler_before
        lineage = read_daily_scope_lineage(
            scheduler=actual._scheduler, ledger=actual._runtime._ledger,
            store=current_resources.snapshot_store, root_spec=actual.spec,
        )
        assert lineage.current is lineage.root
        assert actual.spec.account_configuration_digest == config_before
        assert not current_resources.model_ready
        assert not current_resources.data_ready
        assert not current_resources.paper_fill_ready
        assert dict(reopened._paper_resources.snapshot_resolver.__self__._qualification_source_rights_issued) == {}
    finally:
        reopened.close()


@pytest.mark.parametrize("case", ("unconsumed", "orphan", "foreign"))
def test_parent_risk_proof_refuses_unproven_variants_before_writes(
    publication_host, monkeypatch, case,
):
    bootstrap, app, resources, _market, _settings, _clock, _scope = publication_host
    if case != "unconsumed":
        _consume_original_risk_preset(app, resources)
    ledger = app._runtime._ledger
    lineage = read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    )
    if case == "foreign":
        policy = adoption._current_parent_policy(app, lineage, app._scheduler._read_verified())
        command_key = "daily-scope-parent-CONTROLLED-FOREIGN-SUFFIX"
    elif case == "orphan":
        policy = _fresh_policy(app, "CONTROLLED-ORPHAN-PARENT-RISK")
        command_key = "daily-scope-parent-" + policy.policy_id
    else:
        policy = _fresh_policy(app, "CONTROLLED-UNCONSUMED-PARENT-RISK")
        command_key = "daily-scope-parent-" + policy.policy_id
    adoption._register_and_bind(
        ledger, policy, lineage.current.calendar_id, lineage.current.trading_days,
        command_key=command_key,
    )
    observation = _profile_observation(app._profile_dir, app._profile_lease)
    ledger_before = deepcopy(ledger.snapshot())
    scheduler_before = app._scheduler._read_verified()
    with pytest.raises(DailyScopeSessionRecoveryError) as refusal:
        _prepare(app, resources)
    expected = (
        "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_INCOMPLETE"
        if case == "unconsumed" else "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_MISMATCH"
    )
    assert refusal.value.code == expected
    assert ledger.snapshot() == ledger_before
    assert app._scheduler._read_verified() == scheduler_before
    _assert_profile_unchanged(app._profile_dir, app._profile_lease, observation)
    bootstrap.close()


def test_parent_commit_reproves_full_plan_and_preserves_original_flags(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, market, _settings, clock, _scope = publication_host
    _consume_original_risk_preset(app, resources)
    profile, lease = app._profile_dir, app._profile_lease
    session = app._runtime._session_store
    scheduler_before = app._scheduler._read_verified()
    rights_before = dict(market._qualification_source_rights_issued)
    before_publish = deepcopy(app._runtime._ledger.snapshot())
    original = _interrupt_parent_session_record(monkeypatch)
    with pytest.raises(PaperApplicationError):
        _publish_parent(app, resources, clock, monkeypatch)
    monkeypatch.setattr(PaperSessionStore, "record_control", original)
    pending = deepcopy(app._runtime._ledger.snapshot())
    plan = _prepare(app, resources)
    assert plan is not None
    head_before = session._read_verified()[2]
    observation = _profile_observation(profile, lease)

    altered = dict(plan.receipt)
    altered["policy_id"] = "CONTROLLED-UNPROVED-PARENT-POLICY"
    invalid = replace(plan, receipt=altered)
    with pytest.raises(DailyScopeSessionRecoveryError) as refusal:
        _commit_daily_scope_session_recovery(invalid)
    assert refusal.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    _assert_profile_unchanged(profile, lease, observation)

    plan.receipt["calendar_id"] = "CONTROLLED-MUTATED-NESTED-PARENT-CALENDAR"
    with pytest.raises(DailyScopeSessionRecoveryError) as mutated:
        _commit_daily_scope_session_recovery(plan)
    assert mutated.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    _assert_profile_unchanged(profile, lease, observation)
    assert app._runtime._ledger.snapshot() == pending
    assert app._scheduler._read_verified() == scheduler_before
    assert dict(market._qualification_source_rights_issued) == rights_before
    for key in before_publish.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert pending[key] == before_publish[key], key
    assert session._read_verified()[2] == head_before
    bootstrap.close()