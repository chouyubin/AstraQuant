"""CONTROLLED interrupted daily-scope Session record recovery.

Original temp-profile owners perform the M3 publish up to a controlled fault
between the original Ledger bind commit and the original PaperSession
CONTROL record.  The narrow prepare/commit pair reconciles only that Session
metadata/CONTROL for the already committed bind; the inert cold reopen still
installs no Scheduler manifest, issues no Source/READY state and changes no
financial, root-config, Scheduler or source-generation state.
"""
from copy import deepcopy
import hashlib

import pytest

import aq_next.daily_scope_adoption as adoption
from aq_next.daily_scope_archive import archive_daily_scope_task_identity
from aq_next.daily_scope_binding import SCHEMA_ID
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.daily_scope_preparation import _build_binding
from aq_next.execution.daily_scope_policy import _parent_rebuild_config
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.paper_account_config import inspect_account_configuration
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_session import PaperSessionStore, _ledger_binding
from aq_next.daily_scope_session import (
    DailyScopeSessionRecoveryError,
    _commit_daily_scope_session_recovery,
    _prepare_daily_scope_session_recovery,
)
from aq_next.persistence.ledger import canonical
from test_daily_scope_adoption import _clock_callback, _source, _subject, publication_host
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401 - fixture registration
from test_paper_application_config6_static_open import _assert_profile_unchanged, _profile_observation


def _owners(app, resources, *, configuration=None):
    return dict(
        profile=app._profile_dir,
        configuration=(
            inspect_account_configuration(app._profile_dir)["configuration"]
            if configuration is None else configuration
        ),
        profile_lease=app._profile_lease,
        ledger=app._runtime._ledger,
        session=app._runtime._session_store,
        scheduler=app._scheduler,
        snapshot_store=resources.snapshot_store,
        strategy_version=app.spec.strategy_version,
        jobs_path=app._runtime._coordinator.jobs_path,
    )


def _prepare(app, resources, **overrides):
    return _prepare_daily_scope_session_recovery(**_owners(app, resources, **overrides))


def _publish(app, resources, clock, monkeypatch):
    monkeypatch.setattr(adoption, "_assert_clock", _clock_callback)
    clock.value = "2026-11-05T16:00:00+08:00"
    return app._publish_future_daily_scope(
        producer=_source(app), subject=_subject(app, resources), include_universe=False,
    )


def _interrupt_at_session_record(monkeypatch):
    original = PaperSessionStore.record_control

    def interrupted(self, *, action, control_key, receipt, ledger_state):
        if action == "BIND_EXECUTION_POLICY" and control_key.startswith("daily-scope-bind-"):
            raise RuntimeError("CONTROLLED_SESSION_RECORD_FAILURE")
        return original(
            self, action=action, control_key=control_key,
            receipt=receipt, ledger_state=ledger_state,
        )

    monkeypatch.setattr(PaperSessionStore, "record_control", interrupted)
    return original


def _interrupt_at_metadata_refresh(monkeypatch):
    original = PaperSessionStore._refresh_ledger_binding

    def interrupted(self, ledger_state):
        raise RuntimeError("CONTROLLED_SESSION_REFRESH_FAILURE")

    monkeypatch.setattr(PaperSessionStore, "_refresh_ledger_binding", interrupted)
    return original


def _fresh_policy(app, policy_id):
    policy = app.spec.policy
    config = _parent_rebuild_config(policy)
    return paper_default_daily_policy_from_config(
        policy_id=policy_id, known_at=policy.known_at,
        instruments=tuple(rule.instrument_id for rule in policy.rules),
        lower=config["lower"], upper=config["upper"],
        max_position_lots=config["max_position_lots"],
        max_cash_fraction=policy.max_cash_fraction,
        minimum_listing_calendar_months=policy.minimum_listing_calendar_months,
        max_order_quantity=policy.max_order_quantity,
        participation_rate=policy.participation_rate,
        daily_bar_source_provider_contract_ids=config["source_provider_contract_ids"],
    )


def _raw_pending_bind(app, *, command_key, policy_id, calendar_id):
    policy = _fresh_policy(app, policy_id)
    adoption._register_and_bind(
        app._runtime._ledger, policy, calendar_id, app.spec.calendar_days,
        command_key=command_key,
    )
    return policy


def test_interrupted_scope_bind_session_record_recovers_and_reopens_inert(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, market, _settings, clock, _scope = publication_host
    profile, lease = app._profile_dir, app._profile_lease
    store = app._runtime._session_store
    root_spec = app.spec
    scheduler_before = app._scheduler.status()
    rights_before = dict(market._qualification_source_rights_issued)

    original_record = _interrupt_at_session_record(monkeypatch)
    with pytest.raises(PaperApplicationError) as failure:
        _publish(app, resources, clock, monkeypatch)
    assert failure.value.code == "PAPER_APPLICATION_BIND_SESSION_INVALID"
    monkeypatch.setattr(PaperSessionStore, "record_control", original_record)

    pending_state = deepcopy(app._runtime._ledger.snapshot())
    assert len(pending_state["calendar_bindings"]) == 2
    assert len(pending_state["policy_bindings"]) == 2
    _meta_before, rows_before, head_before, _ = store._read_verified()
    observation = _profile_observation(profile, lease)

    plan = _prepare(app, resources)
    assert plan is not None and plan.control_present is False
    assert plan.scope_id.startswith("daily-scope-")
    assert plan.receipt["version"] == pending_state["version"]
    # The proof is read-only: no Session handle or profile byte moved.
    assert store._read_verified()[2] == head_before
    _assert_profile_unchanged(profile, lease, observation)

    outcome = _commit_daily_scope_session_recovery(plan)
    assert outcome == {
        "status": "SESSION_BINDING_RECONCILED",
        "scope_id": plan.scope_id,
        "command_key": plan.command_key,
        "control_created": True,
        "ledger_version": pending_state["version"],
        "ledger_binding_hash": _ledger_binding(pending_state),
        "broker_capability": False,
        "live_capability": False,
    }
    _meta_after, rows_after, head_after, _ = store._read_verified()
    assert head_after[0] == head_before[0] + 1
    assert len(rows_after) == len(rows_before) + 1
    assert store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=plan.command_key,
    ) == plan.receipt
    assert app._runtime._ledger.snapshot() == pending_state
    assert dict(market._qualification_source_rights_issued) == rights_before

    # Idempotence: nothing is left to prove, and a stale plan refuses in
    # front of the write without touching the Session again.
    assert _prepare(app, resources) is None
    session_bytes = (profile / PaperSessionStore.FILE_NAME).read_bytes()
    with pytest.raises(DailyScopeSessionRecoveryError) as stale:
        _commit_daily_scope_session_recovery(plan)
    assert stale.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
    assert (profile / PaperSessionStore.FILE_NAME).read_bytes() == session_bytes
    assert app._runtime._ledger.snapshot() == pending_state

    bootstrap.close()
    lease.assert_owner()
    reopened = create_bootstrap_application(profile, lease)
    try:
        status = reopened.open_paper_application(command_key="controlled-pending-record-reopen")
        actual = reopened.paper_application
        current_resources = reopened._paper_resources
        current = read_daily_scope_lineage(
            scheduler=actual._scheduler, ledger=actual._runtime._ledger,
            store=current_resources.snapshot_store, root_spec=actual.spec,
        )
        assert current.current is current.root
        assert actual.spec.account_configuration_digest == root_spec.account_configuration_digest
        assert actual.spec.policy.manifest() == root_spec.policy.manifest()
        assert actual.spec.calendar_id == root_spec.calendar_id
        reopened_schedule = actual._scheduler.status()
        assert (reopened_schedule["schedule_id"], reopened_schedule["manifest_version"]) == (
            scheduler_before["schedule_id"], scheduler_before["manifest_version"],
        )
        assert actual._runtime._ledger.snapshot() == pending_state
        assert status["status"] == "NOT_READY"
        assert not current_resources.model_ready and not current_resources.data_ready
        assert not current_resources.paper_fill_ready
    finally:
        reopened.close()


def test_recorded_control_without_refresh_repairs_via_original_replay(
    publication_host, monkeypatch,
):
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    profile = app._profile_dir  # kept for readable owner references
    store = app._runtime._session_store
    scheduler_before = app._scheduler.status()
    _meta0, rows0, head0, _ = store._read_verified()
    pending_state_head = None

    original_refresh = _interrupt_at_metadata_refresh(monkeypatch)
    with pytest.raises(PaperApplicationError) as failure:
        _publish(app, resources, clock, monkeypatch)
    assert failure.value.code == "PAPER_APPLICATION_BIND_SESSION_INVALID"
    monkeypatch.setattr(PaperSessionStore, "_refresh_ledger_binding", original_refresh)

    pending_state = deepcopy(app._runtime._ledger.snapshot())
    meta_stale, rows_stale, head_stale, _ = store._read_verified()
    # The CONTROL row and its jobs anchor already advanced; only the original
    # metadata refresh failed, so the recorded handle must not be duplicated.
    assert head_stale[0] == head0[0] + 1
    assert len(rows_stale) == len(rows0) + 1
    assert meta_stale["ledger_binding_hash"] != _ledger_binding(pending_state)
    pending_state_head = head_stale

    plan = _prepare(app, resources)
    assert plan is not None and plan.control_present is True
    outcome = _commit_daily_scope_session_recovery(plan)
    assert outcome["control_created"] is False
    meta_after, rows_after, head_after, _ = store._read_verified()
    assert head_after == pending_state_head
    assert len(rows_after) == len(rows_stale)
    assert meta_after["ledger_binding_hash"] == _ledger_binding(pending_state)
    assert store.load_control_receipt(
        action="BIND_EXECUTION_POLICY", control_key=plan.command_key,
    ) == plan.receipt
    assert app._runtime._ledger.snapshot() == pending_state
    assert app._scheduler.status() == scheduler_before
    assert _prepare(app, resources) is None


@pytest.mark.parametrize(
    ("case", "expected_code"),
    (
        ("incomplete", "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_INCOMPLETE"),
        ("foreign", "DAILY_SCOPE_SESSION_RECOVERY_CONFIG_MISMATCH"),
        ("orphan", "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_MISMATCH"),
        ("tampered", "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_MISMATCH"),
        ("stage", "DAILY_SCOPE_SESSION_RECOVERY_STAGE_UNSUPPORTED"),
    ),
)
def test_pending_bind_evidence_refusals_take_no_writes(
    publication_host, monkeypatch, case, expected_code,
):
    bootstrap, app, resources, _market, _settings, clock, _scope = publication_host
    ledger = app._runtime._ledger
    kwargs = {}

    if case == "incomplete":
        _raw_pending_bind(
            app,
            command_key="daily-scope-bind-" + hashlib.sha256(
                b"CONTROLLED_MISSING_TASK_IDENTITY",
            ).hexdigest(),
            policy_id="CONTROLLED-MISSING-POLICY",
            calendar_id="CONTROLLED-MISSING-CALENDAR",
        )
    elif case == "stage":
        policy_id = "CONTROLLED-STAGE-POLICY"
        _raw_pending_bind(
            app, command_key="daily-scope-parent-" + policy_id,
            policy_id=policy_id, calendar_id="CONTROLLED-STAGE-CALENDAR",
        )
    elif case == "foreign":
        foreign = dict(
            inspect_account_configuration(app._profile_dir)["configuration"],
            digest="0" * 64,
        )
        kwargs = {"configuration": foreign}
    elif case == "orphan":
        policy = _fresh_policy(app, "CONTROLLED-ORPHAN-POLICY")
        calendar_id = "CONTROLLED-ORPHAN-CALENDAR"
        parent_manifest = canonical(app.spec.policy.manifest())
        fields = {
            "schema_id": SCHEMA_ID,
            "account_id": app.spec.account_id,
            "root_configuration_digest": app.spec.account_configuration_digest,
            "parent_scope_id": "daily-scope-" + "ab" * 32,
            "parent_policy_id": app.spec.policy.policy_id,
            "parent_policy_digest": hashlib.sha256(parent_manifest.encode("utf-8")).hexdigest(),
            "policy_id": policy.policy_id,
            "calendar_id": calendar_id,
            "universe_id": "daily-universe-" + "cd" * 32,
            "source_state_digest": "0" * 64,
            "calendar_proposal_ref": "snapshot-content:sha256:" + "0" * 64,
            "universe_proposal_ref": None,
            "source_authority": False,
            "activation_authority": False,
        }
        _binding, binding_json = _build_binding(fields)
        archive_daily_scope_task_identity(resources.snapshot_store, binding_json)
        adoption._register_and_bind(
            ledger, policy, calendar_id, app.spec.calendar_days,
            command_key="daily-scope-bind-" + _binding["scope_id"],
        )
    elif case == "tampered":
        original_record = _interrupt_at_session_record(monkeypatch)
        with pytest.raises(PaperApplicationError):
            _publish(app, resources, clock, monkeypatch)
        monkeypatch.setattr(PaperSessionStore, "record_control", original_record)
        # Rewrite the stale hash beyond any provable append-only delta.
        state = ledger.snapshot()
        app._runtime._session_store._refresh_ledger_binding(
            dict(state, policy_bindings={}),
        )
    else:  # pragma: no cover - parametrization is fixed above
        raise AssertionError(case)

    observation = _profile_observation(app._profile_dir, app._profile_lease)
    ledger_before = deepcopy(ledger.snapshot())
    scheduler_before = app._scheduler.status()
    with pytest.raises(DailyScopeSessionRecoveryError) as refusal:
        _prepare(app, resources, **kwargs)
    assert refusal.value.code == expected_code
    # Refused strictly before any write: Session, Ledger, Scheduler, root
    # configuration and every profile byte stay exactly as they were.
    assert ledger.snapshot() == ledger_before
    assert app._scheduler.status() == scheduler_before
    _assert_profile_unchanged(app._profile_dir, app._profile_lease, observation)
