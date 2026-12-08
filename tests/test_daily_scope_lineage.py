"""CONTROLLED original account/Scheduler/Ledger cold links; no Source/UAT."""
from dataclasses import replace
import json

import pytest

from aq_next.daily_scope_adoption import _register_and_bind
from aq_next.daily_scope_binding import canonical_daily_scope_task_binding
from aq_next.daily_scope_lineage import (
    DailyScopeLineageError, read_daily_scope_lineage, root_daily_scope_version,
)
from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
from aq_next.paper_application import _effective_scheduler_manifest, _preflight_scheduler_state
from aq_next.persistence.ledger import canonical
from test_daily_preset_owner import daily_preset_host
from test_daily_scope_preparation import _calendar_proposal, _proposals, _universe_proposal


def _original_draft(host):
    app = host.application
    root = root_daily_scope_version(app.spec)
    calendar = _calendar_proposal(current_id=root.calendar_id)
    universe = _universe_proposal(root.policy, current_id=root.universe_id)
    draft = prepare_daily_scope_task_draft(
        host.resources.snapshot_store,
        account_id=app.spec.account_id, configuration_digest=app.spec.account_configuration_digest,
        parent_scope_id=root.scope_id, parent_policy=root.policy,
        calendar_id=root.calendar_id, trading_days=root.trading_days,
        universe_id=root.universe_id, schedule=app.spec.schedule,
        proposals=_proposals(root.policy, calendar=calendar, universe=universe),
    )
    _register_and_bind(
        app._runtime._ledger, draft.policy_draft.policy,
        draft.policy_draft.calendar_id, draft.policy_draft.trading_days,
        command_key="controlled-scope-ledger-bind",
    )
    return root, draft


def _read(host):
    app = host.application
    return read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=app._runtime._ledger,
        store=host.resources.snapshot_store, root_spec=app.spec,
    )


def test_original_bound_scope_links_cold_recover_without_source_authority(daily_preset_host):
    host = daily_preset_host
    app = host.application
    before = app._runtime._ledger.snapshot()
    root_history = _read(host)
    assert root_history.root is root_history.current
    root, draft = _original_draft(host)
    app._scheduler.install_manifest("controlled-scope-install", draft.schedule)
    history = _read(host)
    assert history.root.scope_id == root.scope_id
    assert history.current.parent_scope_id == root.scope_id
    assert history.current.policy is app._runtime._ledger.policies[draft.policy_draft.policy.policy_id]
    assert history.current.symbols == ("000001.SZ", "600000.SH", "688001.SH")
    assert len(history.versions) == 2
    assert history.current.record()["source_authority"] is False
    assert history.current.record()["activation_authority"] is False
    verified = app._scheduler._read_verified()
    assert _effective_scheduler_manifest(
        verified, app.spec.schedule, scheduler=app._scheduler,
        ledger=app._runtime._ledger, snapshot_store=host.resources.snapshot_store, root_spec=app.spec,
    ) == draft.schedule
    assert _effective_scheduler_manifest(verified, app.spec.schedule) is None
    assert _preflight_scheduler_state(
        host.profile, profile_lease=host.lease, manifest=app.spec.schedule,
        root_spec=app.spec, snapshot_store=host.resources.snapshot_store,
    ) == ()
    after = app._runtime._ledger.snapshot()
    for field in before.keys() - {"version", "policy_bindings", "calendar_bindings"}:
        assert canonical(after[field]) == canonical(before[field]), field
    assert app.spec.calendar_id == root.calendar_id
    assert not app.spec.model_ready and not app.spec.paper_fill_ready
    assert host.owner._published is None


@pytest.mark.parametrize("change", ("cadence", "parent", "account"))
def test_original_history_refuses_changed_scope_links_and_unapproved_cadence(daily_preset_host, change):
    host = daily_preset_host
    root, draft = _original_draft(host)
    schedule = draft.schedule
    if change == "cadence":
        schedule = replace(schedule, run_times=("16:10:00",))
    else:
        binding = json.loads(draft.binding_json)
        binding["parent_scope_id" if change == "parent" else "account_id"] = "controlled-foreign-value"
        schedule = replace(schedule, daily_scope_binding_json=canonical_daily_scope_task_binding(binding))
    host.application._scheduler.install_manifest("controlled-invalid-scope", schedule)
    financial = host.application._runtime._ledger.snapshot()
    with pytest.raises(DailyScopeLineageError, match="^DAILY_SCOPE_LINEAGE_INVALID$"):
        _read(host)
    assert host.application._runtime._ledger.snapshot() == financial
    assert host.owner._published is None
