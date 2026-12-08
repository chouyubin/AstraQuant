"""CONTROLLED narrow Session recovery refusals for committed /11 BINDs."""
from copy import deepcopy
import hashlib

import pytest

import aq_next.daily_scope_adoption as adoption
from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy
from aq_next.daily_scope_exit_archive import archive_daily_held_exit_binding
from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
from aq_next.paper_account_config import _preset_policy_risk_terms
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.ledger import canonical
from aq_next.daily_scope_session import (
    DailyScopeSessionRecoveryError,
)
from test_daily_scope_parent_session import _consume_original_risk_preset
from test_daily_scope_session import _prepare
from test_daily_scope_adoption import publication_host
from test_daily_source_consumer_binding import daily_source_host  # noqa: F401
from test_paper_application_config6_static_open import (
    _assert_profile_unchanged, _profile_observation,
)


def _pending_exit_bind(app, resources, *, calendar_id=None):
    ledger = app._runtime._ledger
    approved, _workspace = _consume_original_risk_preset(app, resources)
    scope = read_daily_scope_lineage(
        scheduler=app._scheduler, ledger=ledger,
        store=resources.snapshot_store, root_spec=app.spec,
    ).current
    risk = scope.policy
    if _preset_policy_risk_terms(approved.manifest()) != _preset_policy_risk_terms(risk.manifest()):
        risk = _rebuild_daily_scope_risk_policy(scope, approved, root_policy=app.spec.policy)
        adoption._register_and_bind(
            ledger, risk, scope.calendar_id, scope.trading_days,
            command_key="controlled-held-exit-risk-projection", application=app,
        )

    origins = ("O-CONTROLLED-ARCHIVE-ONLY",)
    held_ids = ("CN.SH.600000",)
    selected_calendar = calendar_id or scope.calendar_id
    identity = hashlib.sha256(canonical({
        "configuration_digest": app.spec.account_configuration_digest,
        "scope_id": scope.scope_id,
        "original_policy": canonical(app.spec.policy.manifest()),
        "risk_policy": risk.manifest(),
        "origin_order_ids": origins,
        "held_instrument_ids": held_ids,
    }).encode("utf-8")).hexdigest()
    policy = build_daily_held_exit_policy(
        original_daily_policy=app.spec.policy,
        current_risk_policy=risk,
        held_instrument_ids=held_ids,
        policy_id="daily-held-exit-" + identity,
        calendar_id=selected_calendar,
        calendar_digest=hashlib.sha256(
            canonical(list(scope.trading_days)).encode("utf-8")
        ).hexdigest(),
        scope_id=scope.scope_id,
        configuration_id=app.spec.account_configuration_digest,
    )
    archive = archive_daily_held_exit_binding(
        resources.snapshot_store,
        account_id=app.spec.account_id,
        configuration_digest=app.spec.account_configuration_digest,
        scope_id=scope.scope_id,
        origin_order_ids=origins,
        execution_policy=policy,
        trading_days=scope.trading_days,
    )
    command_key = "daily-held-exit-bind-" + archive.binding_id.removeprefix(
        "daily-held-exit-binding-"
    )
    original_record = PaperSessionStore.record_control

    def interrupt(self, *, action, control_key, receipt, ledger_state):
        if action == "BIND_EXECUTION_POLICY" and control_key == command_key:
            raise RuntimeError("CONTROLLED_HELD_EXIT_SESSION_RECORD_FAILURE")
        return original_record(
            self, action=action, control_key=control_key,
            receipt=receipt, ledger_state=ledger_state,
        )

    return policy, archive, command_key, interrupt, original_record


def _commit_interrupted_bind(
    app, policy, command_key, interrupt, original_record, *, monkeypatch, calendar_id,
):
    monkeypatch.setattr(PaperSessionStore, "record_control", interrupt)
    with pytest.raises(PaperApplicationError) as failure:
        adoption._register_and_bind(
            app._runtime._ledger, policy, calendar_id,
            tuple(app.spec.calendar_days), command_key=command_key, application=app,
        )
    assert failure.value.code == "PAPER_APPLICATION_BIND_SESSION_INVALID"
    monkeypatch.setattr(PaperSessionStore, "record_control", original_record)


def test_archive_claim_without_positive_ledger_lot_cannot_recover(publication_host, monkeypatch):
    bootstrap, app, resources, _market, _settings, _clock, _scope = publication_host
    try:
        policy, _archive, command_key, interrupt, original_record = _pending_exit_bind(app, resources)
        _commit_interrupted_bind(
            app, policy, command_key, interrupt, original_record, monkeypatch=monkeypatch,
            calendar_id=app.spec.calendar_id,
        )
        ledger = app._runtime._ledger
        pending = deepcopy(ledger.snapshot())
        assert not any(lot["quantity"] > 0 for lot in pending["lots"])
        observation = _profile_observation(app._profile_dir, app._profile_lease)
        session_head = app._runtime._session_store._read_verified()[2]
        scheduler_before = app._scheduler._read_verified()

        with pytest.raises(DailyScopeSessionRecoveryError) as refusal:
            _prepare(app, resources)

        assert refusal.value.code == "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_MISMATCH"
        assert ledger.snapshot() == pending
        assert app._runtime._session_store._read_verified()[2] == session_head
        assert app._scheduler._read_verified() == scheduler_before
        _assert_profile_unchanged(app._profile_dir, app._profile_lease, observation)
    finally:
        bootstrap.close()


def test_held_exit_recovery_rejects_a_new_calendar_append(publication_host, monkeypatch):
    bootstrap, app, resources, _market, _settings, _clock, _scope = publication_host
    try:
        policy, _archive, command_key, interrupt, original_record = _pending_exit_bind(
            app, resources, calendar_id="daily-calendar-controlled-added",
        )
        _commit_interrupted_bind(
            app, policy, command_key, interrupt, original_record, monkeypatch=monkeypatch,
            calendar_id="daily-calendar-controlled-added",
        )
        ledger = app._runtime._ledger
        pending = deepcopy(ledger.snapshot())
        observation = _profile_observation(app._profile_dir, app._profile_lease)
        session_head = app._runtime._session_store._read_verified()[2]

        with pytest.raises(DailyScopeSessionRecoveryError) as refusal:
            _prepare(app, resources)

        assert refusal.value.code == "DAILY_SCOPE_SESSION_RECOVERY_STAGE_UNSUPPORTED"
        assert ledger.snapshot() == pending
        assert app._runtime._session_store._read_verified()[2] == session_head
        _assert_profile_unchanged(app._profile_dir, app._profile_lease, observation)
    finally:
        bootstrap.close()
