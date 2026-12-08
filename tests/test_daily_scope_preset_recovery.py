"""CONTROLLED preset/scope cold data linkage, never Source qualification.

The Scheduler reservation uses explicit synthetic report/request digests to
exercise its original journal format. No admissibility report or READY flag
is forged; no model/data/order is run. The original runtime must refuse the
recorded task. This is not an authorized product activation or real UAT.
"""
from copy import deepcopy

import aq_next.daily_scope_adoption as adoption
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_presets import PaperPresetService
from aq_next.strategy_workspace import StrategyWorkspaceStore
from test_daily_scope_adoption import (
    _clock_callback, _source, _subject, publication_host,
)
from test_daily_scope_task import _clock_for
from test_daily_source_consumer_binding import daily_source_host


def test_daily_archived_risk_task_and_scope_bindings_reopen_without_source_qualification(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    profile, lease = app._profile_dir, app._profile_lease
    root_digest = app.spec.account_configuration_digest
    root_state = deepcopy(app._runtime._ledger.snapshot())
    workspace = StrategyWorkspaceStore(profile, profile_lease=lease)
    service = PaperPresetService(application=app, workspace=workspace)
    app.bind_preset_service(service)
    created = service.create({
        "command_key": "controlled-daily-risk-scope-create",
        "title": "CONTROLLED daily risk data",
        "changes": {"risk_envelope": {"max_position_lots": 3, "max_cash_fraction": "0.25"}},
    })
    record = workspace.get_executable_preset(
        expected_account_id=app.spec.account_id, preset_id=created["preset_id"],
        preset_version=created["preset_version"], preset_digest=created["preset_digest"],
    )
    body = record["preset"]["account_configuration"]["body"]
    assert body["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
    risk_policy = paper_default_policy_from_manifest(body["daily_execution_bundle"]["policy_manifest"])
    app._bind_preset_execution_policy(
        risk_policy, command_key="controlled-daily-risk-data-bind",
        calendar_id=app.spec.calendar_id, calendar_days=app.spec.calendar_days,
    )
    scheduler = app._scheduler
    tick = _clock_for(scheduler._read_verified()["state"]["next_run_at"])
    target = scheduler.next_unclaimed_task(tick)
    scheduler.reserve_next_unclaimed_task(
        command_key="controlled-synthetic-risk-reservation",
        expected_head=target["expected_head"], expected_task_key=target["task_key"],
        preset_ref={"preset_id": created["preset_id"], "version": created["preset_version"]},
        preset_digest=created["preset_digest"].removeprefix("sha256:"),
        configuration_digest=body["digest"], qualification_report_digest="a" * 64,
        request_digest="b" * 64, clock=tick,
    )
    scheduler.tick(tick)
    task = scheduler._read_verified()["tasks"][target["task_key"]]
    assert task["status"] == "FAILED"
    assert task["preset_activation_binding"]["configuration_digest"] == body["digest"]
    assert not resources.model_ready and not resources.data_ready and not resources.paper_fill_ready
    clock.value = "2026-11-05T16:00:00+08:00"
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )
    prior = read_daily_scope_lineage(
        scheduler=scheduler, ledger=app._runtime._ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    )
    assert prior.current.policy.max_cash_fraction == risk_policy.max_cash_fraction
    assert prior.current.policy.policy_id != risk_policy.policy_id
    before = deepcopy(app._runtime._ledger.snapshot())
    for key in root_state.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert before[key] == root_state[key], key
    bootstrap.close()
    reopened = create_bootstrap_application(profile, lease)
    try:
        opened = reopened.open_paper_application(command_key="controlled-daily-risk-scope-cold-open")
        actual, actual_resources = reopened.paper_application, reopened._paper_resources
        current = read_daily_scope_lineage(
            scheduler=actual._scheduler, ledger=actual._runtime._ledger,
            store=actual_resources.snapshot_store, root_spec=actual.spec,
        )
        assert current.current.record() == prior.current.record()
        assert actual.spec.account_configuration_digest == root_digest
        assert actual._runtime._ledger.snapshot() == before
        assert opened["status"] == "NOT_READY"
        assert not actual_resources.data_ready and not actual_resources.paper_fill_ready
    finally:
        reopened.close()
