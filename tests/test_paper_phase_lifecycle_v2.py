"""CONTROLLED / SELF_CHECK: original Ledger /12 cancellation and replacement.

Only isolated profiles and the existing module-controlled selection factory
are used. The App/Resources facades below are explicit test fixtures; this is
not runtime qualification, licensed data, five-role inference or product UAT.
"""
from dataclasses import replace
from types import SimpleNamespace
import hashlib
import json

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.execution.paper_order_cancellation import (
    PaperOrderCancellationError, PaperOrderCancellationOwner,
)
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.execution.round_quota_ledger import RoundQuotaAdmission
from aq_next.paper_application import (
    _PolicyBoundGate, require_issued_paper_application,
)
import aq_next.paper_runtime_resources as resources_module
import aq_next.providers.budgeted as budgeted_module
from aq_next.paper_runtime_resources import PaperRuntimeResourceError
from aq_next.persistence.ledger import (
    LedgerError, PaperLedgerStore, canonical, canonical_instrument_identity,
    _remaining_sellable_for_phase_selection,
)
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_phase_order_v2_consumer import (
    ControlledClock, _terms,
)
from test_paper_phase_evidence_v1 import TARGET
import test_paper_phase_selection_source as selection_fixture
import test_paper_account_config_v6_static as config6_fixture
from test_paper_application_config6_static_open import _make_account


def _fixture(tmp_path, monkeypatch, phase_id="OPEN_AUCTION"):
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")
    monkeypatch.setattr(config6_fixture, "TRADING_DAYS", (TARGET, "2026-09-15"))
    def unavailable_clock(*_args, **_kwargs):
        raise PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_TEST_UNAVAILABLE")

    def forbidden(*_args, **_kwargs):
        raise AssertionError("controlled cancellation fixture attempted external access")

    monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
    monkeypatch.setattr(resources_module, "_verify_model_inference", forbidden)
    monkeypatch.setattr(ObservedPaperMarketData, "probe", forbidden)
    monkeypatch.setattr(ObservedPaperMarketData, "snapshot", forbidden)
    monkeypatch.setattr(
        phase.PhaseEvidenceProviderRegistry, "issue_phase_evidence", forbidden,
    )
    monkeypatch.setattr(budgeted_module, "_default_opener", forbidden)
    profile, lease, bootstrap, _body = _make_account(
        tmp_path, monkeypatch, "isolated-cancellation-lifecycle",
        explicit_grant=True,
    )
    bootstrap.open_paper_application(command_key="cancellation-lifecycle-open")
    bootstrap.bind_execution_policy(command_key="cancellation-lifecycle-bind")
    app = bootstrap.paper_application
    resources = bootstrap._paper_resources
    policy = app.spec.policy
    policy_manifest = policy.manifest()
    block = phase.validate_phase_manifest_block(
        json.loads(policy.phase_execution_json),
        expected_minute_source_ids=tuple(
            policy_manifest["minute_bar_source"]["provider_contract_ids"]
        ),
        expected_minute_participation_rate=(
            policy_manifest["partial_fill"]["participation_rate"]
        ),
    )
    start = {
        "OPEN_AUCTION": "09:18:00",
        "CLOSE_AUCTION": "14:58:00",
        "FIXED_PRICE_MATCH": "14:58:00",
    }[phase_id]
    clock = ControlledClock(start)
    store = app._runtime._ledger
    # Keep the factory-issued runtime, Ledger, and Resource object identities.
    # Only their test clock is controlled so these cases can reach the original
    # cancellation consumer without external clock or market access.
    store.clock = clock
    resources.ledger_clock = clock
    app._runtime.resume("phase-v2-resume")
    assert app._runtime.read_ledger() == store.snapshot()
    policy_store = SimpleNamespace(read=lambda _account: {
        "risk_policy_version": 1, "policy": {"rules": {}, "mode": "NORMAL"},
    })
    gate = _PolicyBoundGate(
        PaperRiskGate(), policy_store, store.snapshot()["account_id"], ledger=store,
        locks=SimpleNamespace(active=lambda: []),
    )
    store.risk_admission_validator = gate.validate_admission
    assert require_issued_paper_application(app) is app
    owner = app._paper_order_cancellation_owner
    assert type(owner) is PaperOrderCancellationOwner
    assert owner._application is app
    assert owner._resources is resources
    assert owner._profile_lease is lease
    assert owner._runtime is app._runtime
    assert owner._ledger is store
    return store, clock, policy, block, gate, owner, lease, bootstrap


def _selection(store, clock, policy, gate, terms, key, *, action="ACCEPT", old_id=None, cancellation=None):
    state = store.snapshot()
    source = "MANUAL" if action == "ACCEPT" else "REPLACE"
    context = RiskOrderContext.capture(
        state, clock(), request={
            "terms": terms.persisted(), "expected_version": state["version"],
            "round_key": "controlled-lifecycle-round", "source": source,
            "exclude_order_id": old_id,
        }, policy_version=1,
    )
    admission = RoundQuotaAdmission.from_payload({
        "account_id": state["account_id"], "ledger_version": state["version"],
        "round_key": "controlled-lifecycle-round", "trading_day": TARGET,
        "risk_policy_version": 1, "caps": {}, "input_digest": context.digest,
    })
    gate.bind_admission_inputs(admission, context.body, source)
    order_id = "O-" + hashlib.sha256(key.encode()).hexdigest()[:24]
    binding = gate.phase_selection_binding(
        admission, terms=terms.persisted(), action=action, command_key=key,
        account_id=state["account_id"], order_id=order_id,
        expected_ledger_version=state["version"],
        **({"replaced_order_id": old_id, "cancellation_resolution": cancellation}
           if action == "REPLACE" else {}),
    )
    manifest = policy.manifest()
    prep = phase.PhaseOrderSelectionPreparationRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind=binding["action_kind"], account_id=state["account_id"],
        order_id=order_id, expected_ledger_version=state["version"],
        instrument_id=canonical_instrument_identity(terms.instrument_id), target_date=TARGET,
        candidate_phase_id=terms.phase_id,
        order_kind="CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
        policy_digest=hashlib.sha256(canonical(manifest).encode()).hexdigest(),
        phase_manifest_digest=terms.phase_manifest_digest, resources_scope_digest="3" * 64,
    )
    hhmmss = clock.value.strftime("%H:%M:%S")
    ctx = selection_fixture._context(prep, hhmmss=hhmmss)
    ctx = replace(ctx, market_context=replace(ctx.market_context, clock=clock()))
    registry, calls, _ = selection_fixture._registry(prep, ctx)
    prepared = registry.prepare_phase_order_selection_context(prep)
    request = phase.PhaseOrderSelectionRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
        selection_contract_id=phase.PHASE_ORDER_SELECTION_CONTRACT_ID,
        action_kind=binding["action_kind"], account_id=state["account_id"], order_id=order_id,
        expected_ledger_version=state["version"], instrument_id=prep.instrument_id,
        target_date=TARGET, order_kind=prep.order_kind, side=terms.side,
        position_effect="INCREASE" if terms.side == "BUY" else "REDUCE",
        quantity=terms.quantity,
        remaining_sellable=_remaining_sellable_for_phase_selection(state, terms, exclude_order_id=old_id),
        limit_price=terms.limit_price, candidate_phase_id=terms.phase_id,
        policy_digest=prep.policy_digest, phase_manifest_digest=prep.phase_manifest_digest,
        acceptance_binding_digest=binding["acceptance_binding_digest"],
    )
    resolution = registry.issue_phase_order_selection(request, prepared_context=prepared)
    assert resolution.status == "QUALIFIED"
    return admission, resolution, registry


def _accepted(fixture, key="accepted-phase-order"):
    store, clock, policy, block, gate, _owner, _lease, bootstrap = fixture
    terms = replace(
        _terms(policy, block, "OPEN_AUCTION"),
        calendar_id=bootstrap.paper_application.spec.calendar_id,
    )
    admission, selection, _ = _selection(store, clock, policy, gate, terms, key)
    receipt = store.accept(key, store.snapshot()["version"], terms,
                           risk_admission=admission, phase_selection=selection)
    gate.clear_admission_inputs()
    return terms, receipt["order_id"]


def test_cancel_commits_before_window_and_replays_after_revoke_and_restart(tmp_path, monkeypatch):
    fixture = _fixture(tmp_path, monkeypatch)
    store, clock, policy, _, _, owner, lease, bootstrap = fixture
    try:
        _, order_id = _accepted(fixture)
        version = store.snapshot()["version"]
        resolution = owner.issue_paper_order_cancellation(command_key="cancel", order_id=order_id,
                                                           expected_version=version)
        receipt = store.cancel("cancel", version, order_id, cancellation_owner=owner,
                               cancellation_resolution=resolution)
        assert receipt["must_commit_before"].endswith("09:20:00+08:00")
        state = store.snapshot()
        assert state["orders"][order_id]["fill_progress"]["cancelled_quantity"] == 100
        assert state["available_cash"] == "100000.00"
        owner.revoke_paper_order_cancellation(resolution.capability)
        clock.set("09:26:00")
        assert store.cancel("cancel", version, order_id) == receipt
        for kwargs in ({"expected_version": version + 1, "order_id": order_id},
                       {"expected_version": version, "order_id": "different-order"}):
            with pytest.raises(LedgerError, match="IDEMPOTENCY_CONFLICT"):
                store.cancel("cancel", **kwargs)
        def no_current_clock():
            raise AssertionError("receipt replay requested current clock")
        reopened = PaperLedgerStore(store.path, policies={policy.policy_id: policy},
                calendars={
                    bootstrap.paper_application.spec.calendar_id:
                    bootstrap.paper_application.spec.calendar_days
                },
            profile_lease=store.profile_lease, clock=no_current_clock)
        assert reopened.cancel("cancel", version, order_id) == receipt
        assert reopened.snapshot() == state
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("failure", ["revoke", "window", "copy"])
def test_cancel_final_guard_rolls_back_reservation(tmp_path, monkeypatch, failure):
    fixture = _fixture(tmp_path, monkeypatch)
    store, clock, _, _, _, owner, lease, bootstrap = fixture
    try:
        _, order_id = _accepted(fixture)
        before = store.snapshot()
        resolution = owner.issue_paper_order_cancellation(command_key="cancel-race", order_id=order_id,
                                                           expected_version=before["version"])
        if failure == "copy":
            import copy
            resolution = replace(resolution, capability=copy.copy(resolution.capability))
        def fault(point):
            if point == "after_command":
                if failure == "revoke":
                    owner.revoke_paper_order_cancellation(resolution.capability)
                elif failure == "window":
                    clock.set("09:20:00")
        store.fault = fault
        with pytest.raises(LedgerError, match="NOT_CURRENT|FREEZE_REACHED"):
            store.cancel("cancel-race", before["version"], order_id,
                         cancellation_owner=owner, cancellation_resolution=resolution)
        assert store.snapshot() == before
        assert store.command_receipt("cancel-race")["status"] == "ABSENT"
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("failure", [None, "cancel-revoked", "source-revoked", "binding"])
def test_atomic_manual_replace_and_exact_receipt_replay(tmp_path, monkeypatch, failure):
    fixture = _fixture(tmp_path, monkeypatch)
    store, clock, policy, _, gate, owner, lease, bootstrap = fixture
    try:
        terms, old_id = _accepted(fixture)
        before = store.snapshot()
        cancellation = owner.issue_paper_order_cancellation(command_key="replace", order_id=old_id,
            expected_version=before["version"], action_kind="REPLACE_OLD")
        terms = replace(terms, quantity=200)
        admission, selection, registry = _selection(store, clock, policy, gate, terms, "replace",
            action="REPLACE", old_id=old_id, cancellation=cancellation)
        def fault(point):
            if point == "after_command":
                if failure == "cancel-revoked":
                    owner.revoke_paper_order_cancellation(cancellation.capability)
                elif failure == "source-revoked":
                    registry.revoke_phase_order_selection(selection.capability)
        store.fault = fault
        if failure == "binding":
            terms = replace(terms, quantity=1000, limit_price="1000.00")
        if failure is not None:
            with pytest.raises(LedgerError):
                store.replace("replace", before["version"], old_id, terms,
                    risk_admission=admission, phase_selection=selection,
                    cancellation_owner=owner, cancellation_resolution=cancellation)
            assert store.snapshot() == before
            assert store.command_receipt("replace")["status"] == "ABSENT"
            return
        receipt = store.replace("replace", before["version"], old_id, terms,
            risk_admission=admission, phase_selection=selection,
            cancellation_owner=owner, cancellation_resolution=cancellation)
        after = store.snapshot()
        assert after["orders"][old_id]["state"] == "REPLACED"
        assert after["orders"][old_id]["fill_progress"]["cancelled_quantity"] == 100
        assert after["orders"][receipt["order_id"]]["terms"]["quantity"] == 200
        assert after["cash"] == before["cash"]
        owner.revoke_paper_order_cancellation(cancellation.capability)
        registry.revoke_phase_order_selection(selection.capability)
        gate.clear_admission_inputs()
        clock.set("09:26:00")
        assert store.replace("replace", before["version"], old_id, terms, risk_admission=admission) == receipt
        assert store.snapshot() == after
    finally:
        bootstrap.close()
        lease.close()


@pytest.mark.parametrize("phase_id,hhmmss,code", [
    ("OPEN_AUCTION", "09:20:00", "CANCELLATION_WINDOW_CLOSED"),
    ("CLOSE_AUCTION", "14:58:00", "CANCELLATION_NOT_ACCEPTED_IN_AUCTION"),
    ("FIXED_PRICE_MATCH", "12:00:00", "CLOCK_PHASE_UNCERTAIN"),
    ("FIXED_PRICE_MATCH", "15:30:00", "FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"),
])
def test_cancellation_legal_windows_do_not_guess_endpoints(tmp_path, monkeypatch, phase_id, hhmmss, code):
    fixture = _fixture(tmp_path, monkeypatch, phase_id)
    store, clock, policy, block, _, owner, lease, bootstrap = fixture
    try:
        terms = replace(
            _terms(policy, block, phase_id),
            calendar_id=bootstrap.paper_application.spec.calendar_id,
        )
        clock.set(hhmmss)
        with pytest.raises(PaperOrderCancellationError, match=code):
            owner._phase_cancel_window(terms, clock())
        assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    finally:
        bootstrap.close()
        lease.close()
