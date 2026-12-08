"""New Bootstrap reconciliation scenarios; controlled accounts, not UAT."""
from copy import deepcopy
from dataclasses import replace

import pytest

from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.daily_scope_session import (
    DailyScopeSessionRecoveryError, _commit_daily_scope_session_recovery,
)
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_session import PaperSessionStore, _ledger_binding
from test_daily_scope_adoption import publication_host
from test_daily_scope_session import (
    _interrupt_at_metadata_refresh, _interrupt_at_session_record, _prepare, _publish,
)
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401
from test_paper_application_config6_static_open import _assert_profile_unchanged, _profile_observation


@pytest.mark.parametrize("stage", ("missing_control", "stale_binding"))
def test_original_cold_bootstrap_reconciles_only_committed_scope_binding(
    publication_host, monkeypatch, stage,
):
    bootstrap, app, resources, market, _settings, clock, _scope = publication_host
    profile, lease = app._profile_dir, app._profile_lease
    scheduler_before = app._scheduler.status()
    root = app.spec
    if stage == "missing_control":
        original = _interrupt_at_session_record(monkeypatch)
        method = "record_control"
    else:
        original = _interrupt_at_metadata_refresh(monkeypatch)
        method = "_refresh_ledger_binding"
    with pytest.raises(PaperApplicationError):
        _publish(app, resources, clock, monkeypatch)
    monkeypatch.setattr(PaperSessionStore, method, original)
    ledger = app._runtime._ledger
    pending = deepcopy(ledger.snapshot())
    session = app._runtime._session_store
    meta, _rows, before_head, _ = session._read_verified()
    assert meta["ledger_binding_hash"] != _ledger_binding(pending)
    assert market._qualification_source_rights_issued == {}
    bootstrap.close()
    lease.assert_owner()
    assert ledger.snapshot() == pending
    reopened = create_bootstrap_application(profile, lease)
    try:
        status = reopened.open_paper_application(command_key="controlled-cold-scope-" + stage)
        actual = reopened.paper_application
        assert status["status"] == "NOT_READY"
        assert actual._runtime._ledger.snapshot() == pending
        after_meta, _rows, after_head, _ = actual._runtime._session_store._read_verified()
        assert after_meta["ledger_binding_hash"] == _ledger_binding(pending)
        assert after_head[0] == before_head[0] + (1 if stage == "missing_control" else 0)
        assert actual.spec.account_configuration_digest == root.account_configuration_digest
        assert actual.spec.calendar_id == root.calendar_id
        selected = actual._scheduler.status()
        assert (selected["schedule_id"], selected["manifest_version"]) == (
            scheduler_before["schedule_id"], scheduler_before["manifest_version"],
        )
        lineage = read_daily_scope_lineage(
            scheduler=actual._scheduler, ledger=actual._runtime._ledger,
            store=reopened._paper_resources.snapshot_store, root_spec=actual.spec,
        )
        assert lineage.current is lineage.root
        assert not actual.spec.model_ready and not actual.spec.paper_fill_ready
        assert reopened._paper_resources.snapshot_resolver.__self__._qualification_source_rights_issued == {}
    finally:
        reopened.close()


def test_commit_reproves_caller_mutable_plan_before_any_write(publication_host, monkeypatch):
    _bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    original = _interrupt_at_session_record(monkeypatch)
    with pytest.raises(PaperApplicationError):
        _publish(app, resources, clock, monkeypatch)
    monkeypatch.setattr(PaperSessionStore, "record_control", original)
    plan = _prepare(app, resources)
    assert plan is not None
    before = _profile_observation(app._profile_dir, app._profile_lease)
    altered = replace(plan, receipt={**plan.receipt, "policy_id": "CONTROLLED-UNPROVED-POLICY"})
    with pytest.raises(DailyScopeSessionRecoveryError) as invalid:
        _commit_daily_scope_session_recovery(altered)
    assert invalid.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    _assert_profile_unchanged(app._profile_dir, app._profile_lease, before)
    plan.receipt["calendar_id"] = "CONTROLLED-MUTATED-NESTED-DICT"
    with pytest.raises(DailyScopeSessionRecoveryError) as mutated:
        _commit_daily_scope_session_recovery(plan)
    assert mutated.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    _assert_profile_unchanged(app._profile_dir, app._profile_lease, before)
