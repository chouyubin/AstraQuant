"""SOURCE/CONTROLLED: full original Runtime intent binding in a Risk scope.

No production qualification or source rights are created by these fixtures.
"""
import hashlib
import json
import threading
import weakref
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
from types import SimpleNamespace

import pytest

from aq_next.execution.paper_risk_gate import PaperRiskGate, RiskOrderContext
from aq_next.execution.round_quota_ledger import RoundQuotaAdmission
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.research.decision_pipeline import research_intent_payload
from aq_next.paper_application import _PolicyBoundGate
from aq_next.data.snapshots import SnapshotStore
import aq_next.data.paper_phase_evidence as phase
from aq_next.persistence.ledger import (
    LedgerError, canonical, canonical_instrument_identity,
    _remaining_sellable_for_phase_selection, fixed_price_acceptance_windows,
)
from aq_next.providers.budgeted import EvidenceOrigin, ModelCompletion, ModelLocation
from aq_next.runtime import (
    ApplicationRuntime, ApplicationRuntimeError, _fingerprint,
    _automatic_phase_intent_material,
)
from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET, _open_store, _terms
from test_paper_partial_coordinator_v6 import _valuation_resolver
from test_runtime_chain import _snapshot_payload
import test_paper_phase_selection_source as selection_fixture


def _gate(store, **kwargs):
    return _PolicyBoundGate(
        PaperRiskGate(), SimpleNamespace(read=lambda _account: {
            "risk_policy_version": 1, "policy": {"rules": {}, "mode": "NORMAL"},
        }), store.snapshot()["account_id"], ledger=store,
        locks=SimpleNamespace(active=lambda: []), **kwargs,
    )


def _risk_scope(gate, store, clock, terms, *, round_key="controlled-auto-task"):
    state = store.snapshot()
    context = RiskOrderContext.capture(
        state, clock(), request={
            "terms": terms.persisted(), "expected_version": state["version"],
            "round_key": round_key, "source": "AUTO", "exclude_order_id": None,
        }, policy_version=1,
    )
    admission = RoundQuotaAdmission.from_payload({
        "account_id": state["account_id"], "ledger_version": state["version"],
        "round_key": round_key, "trading_day": terms.target_date,
        "risk_policy_version": 1, "caps": {}, "input_digest": context.digest,
    })
    gate.bind_admission_inputs(admission, context.body, "AUTO")
    return admission


def _read(gate, store, admission, terms, key="controlled-auto-command"):
    return gate.phase_selection_binding(
        admission, terms=terms.persisted(), action="ACCEPT", command_key=key,
        account_id=store.snapshot()["account_id"],
        order_id="O-" + hashlib.sha256(key.encode()).hexdigest()[:24],
        expected_ledger_version=admission.ledger_version,
    )


def test_public_auto_risk_input_without_original_runtime_scope_cannot_bind(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(tmp_path, profile_lease=lease)
    terms = _terms(policy, block, "OPEN_AUCTION")
    gate = _gate(store)
    admission = _risk_scope(gate, store, clock, terms)
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_NOT_READY"):
        _read(gate, store, admission, terms)
    assert store.snapshot() == before


class _ControlledModel:
    """A local deterministic response; never real five-role/model evidence."""
    def __init__(self, action="BUY"):
        self.action = action

    def complete(self, request_id, messages, **_kwargs):
        binding = json.loads(messages[1]["content"].split("\n", 1)[0])
        content = {
            "task_id": binding["task_id"], "snapshot_id": binding["snapshot_id"],
            "strategy_version": binding["strategy_version"],
            "intents": [{
                "instrument_id": instrument, "action": self.action,
                "target_weight_bps": 0 if self.action == "EXIT" else 100,
                "rationale": "controlled original-owner scope fixture",
                "evidence_refs": [binding["evidence_refs"][0]],
                "counter_evidence": ["controlled response is not model qualification"],
                "invalidation_conditions": ["snapshot or owner changes"],
            } for instrument in binding["instruments"]],
        }
        return ModelCompletion(
            request_id, json.dumps(content), 12, Decimal("0"),
            EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL,
            "CONTROLLED_INTENT_SCOPE", "CONTROLLED_INTENT_SCOPE", False,
        )


class _SeamedControlledModel(_ControlledModel):
    """The controlled client also exposes the original pre-dispatch seam.

    ``ApplicationRuntime`` composes its live phase-capability check into the
    exact model send by overriding ``_execute_prepared`` on the original
    ``BudgetedModelClient``.  A stand-in client without that method cannot run
    a typed reference-phase research at all, so this client provides the same
    method and routes every send through it; the guard result is honoured
    exactly as the product client honours it.
    """

    def complete(self, request_id, messages, **kwargs):
        prepared = super().complete(request_id, messages, **kwargs)
        return self._execute_prepared(request_id, prepared)

    def _execute_prepared(self, request_id, prepared, *, pre_dispatch_guard=None, **_kwargs):
        if pre_dispatch_guard is not None:
            code = pre_dispatch_guard()
            if code is not None:
                raise ApplicationRuntimeError(
                    code, "controlled model dispatch guard rejected the request",
                )
        return prepared


_SCHEDULERS: list = []


@pytest.fixture(autouse=True)
def _close_bound_schedulers():
    """Release every scheduler this test created, however the test ended."""
    try:
        yield
    finally:
        _close_schedulers()


def _close_schedulers():
    while _SCHEDULERS:
        scheduler = _SCHEDULERS.pop()
        try:
            scheduler.close()
        except Exception:  # a closed scheduler must never mask the test result
            pass


@pytest.fixture
def owned_runtime(tmp_path, isolated_profile_lease_factory, monkeypatch):
    return _build_owned_runtime(tmp_path, isolated_profile_lease_factory, monkeypatch)


def _bind_scheduler(runtime, profile, lease):
    """Give the runtime the emergency-latch owner the product always binds.

    ``ApplicationRuntime`` refuses every trading-surface call until an original
    ``PaperScheduler`` on the *same* lease is bound, because only the scheduler
    can answer whether the durable emergency latch is set.  The fixtures used to
    skip that step, so they measured a state the product never runs in.
    """
    from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest

    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=ScheduleManifest(
            schedule_id="controlled-auto-phase", version=1, calendar_id=CALENDAR_ID,
            trading_days=(TARGET,), run_times=("10:00:00",),
            window_start="09:30:00", window_end="14:55:00", freeze_time="15:00:00",
        ),
        command_key="controlled-auto-phase-create",
        runner=lambda _task: {},
    )
    _SCHEDULERS.append(scheduler)
    runtime.bind_emergency_control_owner(scheduler)
    return scheduler


def _bind_controlled_phase_owner(runtime, coordinator, clock, policy, *, instrument="600000.SH"):
    """Bind the CONTROLLED typed phase valuation owner the product binds at open.

    ``ApplicationRuntime`` refuses to build a reference-phase valuation request
    unless the App/Resources owner the product installed at Paper open time is
    still installed.  The fixtures used to skip that step, so reference-phase
    research measured a state the product never runs in.  Nothing here grants a
    public source right: the Registry and every issued valuation stay CONTROLLED.
    """
    from aq_next.data.paper_market_data import ObservedPaperMarketData
    if clock.value.strftime("%H:%M:%S") == "14:58:00":
        from test_close_auction_valuation_runtime import _controlled_close_registry

        state = runtime._ledger.snapshot()
        registry, valuation_state = _controlled_close_registry(
            policy_digest=_fingerprint(policy.manifest()), scope_digest="3" * 64,
            account_id=state["account_id"], version=state["version"],
            symbols=(canonical_instrument_identity(instrument),),
        )
    else:
        from test_paper_phase_valuation import controlled_registry

        registry, valuation_state = controlled_registry(price="10.00")
    owner = ObservedPaperMarketData((instrument,), clock, phase_evidence_registry=registry)
    owner.bind_runtime(runtime)
    # Test observations only; the issued evidence class stays CONTROLLED.
    owner.selection = registry
    owner.state = valuation_state
    scope_reader = lambda: "3" * 64
    coordinator._phase_selection_resolver = owner
    coordinator._phase_selection_resources_scope_digest = scope_reader
    application = SimpleNamespace(
        _runtime=runtime, _profile_lease=runtime.profile_lease,
        _spec=SimpleNamespace(policy=policy),
    )
    resources = SimpleNamespace(
        snapshot_store=runtime._snapshot_store,
        snapshot_resolver=owner.snapshot,
        ledger_clock=clock,
    )
    runtime._bind_phase_valuation_consumer(application, resources, owner, scope_reader)
    return owner


def _controlled_import(runtime, payload, phase_id, *, previous_trading_day="2026-09-11"):
    """Import the unchanged controlled bytes at a cutoff valid for this phase."""
    cutoffs = {
        "OPEN_AUCTION": f"{previous_trading_day}T18:00:00+08:00",
        "CLOSE_AUCTION": f"{TARGET}T14:58:00+08:00",
        "FIXED_PRICE_MATCH": f"{TARGET}T15:05:00+08:00",
    }
    return runtime.import_snapshot(
        payload, cutoff=datetime.fromisoformat(cutoffs[phase_id]), synthetic=True,
    )


def _build_owned_runtime(
    tmp_path, isolated_profile_lease_factory, monkeypatch, *, phase_id="OPEN_AUCTION",
    action="BUY", intent_expiry="09:25:00", with_session=False,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(tmp_path, profile_lease=lease, phase_id=phase_id)
    if phase_id == "FIXED_PRICE_MATCH":
        # Original automatic routing selects PAF only after the 15:05 start.
        clock.set("15:07:00")
    monkeypatch.setattr("aq_next.persistence.ledger._current_minute_bar_provider_contract_ids",
                        lambda: {"minute.v7.contract"})
    monkeypatch.setattr("aq_next.data.paper_market_data.registered_minute_bar_source_provider_contract_ids",
                        lambda: ("minute.v7.contract",))
    coordinator = PaperCoordinator(store, tmp_path / "auto-jobs.sqlite3", profile_lease=lease)
    runtime_factory = ApplicationRuntime
    session_kwargs = {}
    if with_session:
        from aq_next.paper_session import create_paper_runtime
        runtime_factory = create_paper_runtime
        session_kwargs = {"profile_lease": lease, "configuration_digest": "c" * 64}
    runtime = runtime_factory(
        profile_dir=tmp_path, snapshot_store=SnapshotStore(tmp_path / "imports", profile_lease=lease),
        budget_client=_SeamedControlledModel(action), ledger=store, coordinator=coordinator,
        strategy_version="controlled-auto-phase@1", research_clock=lambda: clock.value,
        decision_schema_version=2, valuation_resolver=_valuation_resolver(store, clock),
        **session_kwargs,
    )
    _bind_scheduler(runtime, tmp_path, lease)
    gate = _gate(store, automatic_intent_runtime=runtime)
    coordinator.risk_gate = gate
    store.risk_admission_validator = gate.validate_admission
    payload = json.dumps(_snapshot_payload()).replace("600519", "600000")
    payload = payload.replace("2026-09-14", "2026-09-11").replace("2026-09-13", "2026-09-10")
    _bind_controlled_phase_owner(runtime, coordinator, clock, policy)
    snapshot = _controlled_import(runtime, payload, phase_id)
    result = runtime.research_snapshot(
        snapshot, task_id="controlled-auto-task",
        expires_at=datetime.fromisoformat(f"{TARGET}T{intent_expiry}+08:00"),
        symbols=("600000.SH",), mode="PAPER",
    )
    binding = runtime._result_snapshot_bindings[result.result_id]
    terms = replace(
        _terms(policy, block, phase_id, side="BUY" if action in {"BUY", "ADD"} else "SELL"),
        strategy_id=result.task.strategy_version,
        decision_at=result.research_completed_at, knowledge_cutoff=binding["snapshot_cutoff"],
    )
    if phase_id == "FIXED_PRICE_MATCH":
        start, end = next((start, end) for start, end in fixed_price_acceptance_windows(
            terms.instrument_id, TARGET,
        ) if start <= clock.value < end)
        terms = replace(terms, expires_at=f"{TARGET}T15:30:00+08:00",
                        market_session_start=start.isoformat(), market_session_end=end.isoformat())
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")
    return runtime, coordinator, store, clock, policy, gate, result, terms


def _accept(runtime, result, policy):
    return runtime.accept_intent(
        result, instrument_id=result.intents[0].instrument_id,
        target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
    )


def _controlled_selection(store, clock, policy, gate, admission, terms, key):
    binding = _read(gate, store, admission, terms, key)
    kind = "CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
    prep = phase.PhaseOrderSelectionPreparationRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
        action_kind="AUTOMATIC", account_id=store.snapshot()["account_id"],
        order_id="O-" + hashlib.sha256(key.encode()).hexdigest()[:24],
        expected_ledger_version=admission.ledger_version,
        instrument_id=canonical_instrument_identity(terms.instrument_id), target_date=TARGET,
        candidate_phase_id=terms.phase_id, order_kind=kind,
        policy_digest=_fingerprint(policy.manifest()),
        phase_manifest_digest=terms.phase_manifest_digest, resources_scope_digest="3" * 64,
    )
    close = (
        {"official_close": selection_fixture._official_close(),
         "close_status": selection_fixture._security()}
        if kind == "CLOSING_PRICE" else {}
    )
    context = selection_fixture._context(prep, hhmmss=clock.value.strftime("%H:%M:%S"), **close)
    context = replace(context, market_context=replace(context.market_context, clock=clock()))
    if close:
        context = replace(context, market_context=replace(context.market_context, security=close["close_status"]))
    registry, _calls, _rights = selection_fixture._registry(prep, context)
    prepared = registry.prepare_phase_order_selection_context(prep)
    request = phase.PhaseOrderSelectionRequest(
        schema_id=phase.PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
        selection_contract_id=phase.PHASE_ORDER_SELECTION_CONTRACT_ID,
        action_kind="AUTOMATIC", account_id=prep.account_id, order_id=prep.order_id,
        expected_ledger_version=prep.expected_ledger_version,
        instrument_id=prep.instrument_id, target_date=TARGET, order_kind=kind, side=terms.side,
        position_effect="INCREASE" if terms.side == "BUY" else "REDUCE", quantity=terms.quantity,
        remaining_sellable=_remaining_sellable_for_phase_selection(store.snapshot(), terms),
        limit_price=terms.limit_price, candidate_phase_id=terms.phase_id,
        policy_digest=prep.policy_digest, phase_manifest_digest=prep.phase_manifest_digest,
        acceptance_binding_digest=binding["acceptance_binding_digest"],
    )
    selection = registry.issue_phase_order_selection(request, prepared_context=prepared)
    assert selection.status == "QUALIFIED"
    return selection



def _accept_with_original_jobs_scope(runtime, coordinator, store, result, terms, admission, selection):
    """Binding unit fixture: original signed Jobs owner, explicit controlled plan.

    Sizing integration is tested through the actual Coordinator in the separate
    automatic-phase module. This helper supplies no production source rights.
    """
    scope = runtime._automatic_phase_intent_inputs.value
    request = {
        "intent": research_intent_payload(scope.intent), "target_date": TARGET,
        "policy_id": terms.policy_id, "calendar_id": terms.calendar_id,
        "research_version": admission.ledger_version,
        "decision_at": scope.result.research_completed_at,
        "knowledge_cutoff": scope.snapshot_binding["snapshot_cutoff"],
    }
    plan = coordinator._saved_plan(scope.command_key, request, lambda: {
        "decision_schema_version": 2, "expected_version": admission.ledger_version,
        "terms": terms.persisted(),
        "valid_until": min(
            datetime.fromisoformat(scope.intent.expires_at),
            store.clock().upper + timedelta(minutes=5),
        ).isoformat(),
    })
    with coordinator._automatic_weight_plan_scope(scope.command_key, request, plan):
        receipt = store.accept(scope.command_key, admission.ledger_version, terms,
                               risk_admission=admission, phase_selection=selection)
    assert coordinator._automatic_weight_plan_inputs.__dict__ == {}
    return receipt


def test_original_result_scope_binds_full_v2_chain_and_clears_after_submit(owned_runtime, monkeypatch):
    runtime, coordinator, store, clock, policy, gate, result, terms = owned_runtime
    observed = []

    def submit(actual_intent, **kwargs):
        assert actual_intent is result.intents[0]
        assert set(kwargs) == {
            "target_date", "policy_id", "calendar_id", "expected_version",
            "decision_at", "knowledge_cutoff",
        }
        scope = runtime._automatic_phase_intent_inputs.value
        assert scope.result is result and scope.intent is actual_intent
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        binding = _read(gate, store, admission, terms, scope.command_key)
        assert binding["action_kind"] == "AUTOMATIC"
        payload = {
            "schema_id": "AQN-PAPER-PHASE-ACCEPTANCE-BINDING/2", "action_kind": "AUTOMATIC",
            "ledger_action": "ACCEPT", "risk_source": "AUTO", "account_id": scope.account_id,
            "command_key_digest": hashlib.sha256(scope.command_key.encode()).hexdigest(),
            "order_id": "O-" + hashlib.sha256(scope.command_key.encode()).hexdigest()[:24],
            "expected_ledger_version": admission.ledger_version,
            "terms_digest": _fingerprint(terms.persisted()),
            "execution_policy_digest": _fingerprint(policy.manifest()),
            "phase_manifest_digest": terms.phase_manifest_digest,
            "risk_order_context_digest": admission.input_digest,
            "round_quota_admission_input_digest": admission.input_digest,
            "intent_binding_digest": _fingerprint(_automatic_phase_intent_material(scope)),
            "replacement_binding": None,
        }
        assert binding["acceptance_binding_digest"] == _fingerprint(payload)
        before = store.snapshot()
        selection = _controlled_selection(store, clock, policy, gate, admission, terms, scope.command_key)
        receipt = _accept_with_original_jobs_scope(
            runtime, coordinator, store, result, terms, admission, selection,
        )
        assert store.snapshot()["version"] == before["version"] + 1
        observed.append((binding, admission, scope.command_key))
        valuation = _valuation_resolver(store, clock)((actual_intent.instrument_id,), TARGET)
        return dict(receipt, sizing={
            "target_weight_bps": 100, "instrument_id": actual_intent.instrument_id,
            "held_quantity": 0, "pending_same_side_quantity": 0, "pending_opposite_side_quantity": 0,
            "desired_delta": 100, "planned_quantity": 100, "clipping_reason": None,
            "net_equity": "100000.00", "target_value": "1000.00", "target_shares": 100,
            "valuation_digest": valuation["digest"],
        })

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    receipt = _accept(runtime, result, policy)
    assert receipt["state"] == "ACCEPTED" and len(observed) == 1
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_NOT_READY"):
        _read(gate, store, observed[0][1], terms, observed[0][2])
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    gate.clear_admission_inputs()


@pytest.mark.parametrize("change", ["foreign-runtime", "foreign-result", "foreign-intent", "snapshot", "scope-ended", "risk-context"])
def test_changed_original_chain_or_scope_refuses_before_any_ledger_write(
    owned_runtime, monkeypatch, change,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = owned_runtime
    before = store.snapshot()

    def submit(_intent, **_kwargs):
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        if change == "foreign-runtime":
            foreign = ApplicationRuntime(
                profile_dir=runtime._profile_dir, snapshot_store=runtime._snapshot_store,
                budget_client=runtime._budget_client, ledger=store, coordinator=coordinator,
                strategy_version=runtime._strategy_version, research_clock=runtime._research_clock,
                decision_schema_version=2,
            )
            gate._automatic_intent_runtime_ref = weakref.ref(foreign)
        elif change == "foreign-result":
            object.__setattr__(scope, "result", replace(result, result_id="f" * 64))
        elif change == "foreign-intent":
            object.__setattr__(scope, "intent", replace(result.intents[0]))
        elif change == "snapshot":
            runtime._result_snapshot_bindings[result.result_id] = dict(scope.snapshot_binding)
        elif change == "scope-ended":
            runtime._automatic_phase_intent_inputs.__dict__.clear()
        else:
            admission = _risk_scope(gate, store, clock, terms, round_key="foreign-risk-round")
        _read(gate, store, admission, terms, scope.command_key)
        raise AssertionError("invalid chain reached an acceptance")

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_NOT_READY|PHASE_SELECTION_INTENT_BINDING_INVALID"):
        _accept(runtime, result, policy)
    assert store.snapshot() == before
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()


def test_original_ledger_final_fence_refuses_changed_runtime_chain_and_rolls_back(
    owned_runtime, monkeypatch,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = owned_runtime
    before = store.snapshot()

    def submit(_intent, **_kwargs):
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        selection = _controlled_selection(store, clock, policy, gate, admission, terms, scope.command_key)

        def change_after_command(point):
            if point == "after_command":
                runtime._result_snapshot_bindings[result.result_id] = dict(scope.snapshot_binding)

        store.fault = change_after_command
        return _accept_with_original_jobs_scope(
            runtime, coordinator, store, result, terms, admission, selection,
        )

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_INVALID"):
        _accept(runtime, result, policy)
    assert store.snapshot() == before
    assert store.command_receipt("intent-" + hashlib.sha256(
        (result.task.task_id + ":" + result.intents[0].instrument_id).encode()
    ).hexdigest())["status"] == "ABSENT"
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()


def test_other_thread_cannot_reuse_the_original_runtime_submit_scope(owned_runtime, monkeypatch):
    runtime, coordinator, store, clock, policy, gate, result, terms = owned_runtime
    before = store.snapshot()
    errors = []

    def submit(_intent, **_kwargs):
        scope = runtime._automatic_phase_intent_inputs.value

        def cross_thread():
            try:
                ApplicationRuntime._automatic_phase_intent_binding(
                    runtime, risk_owner=gate, terms=terms.persisted(),
                    command_key=scope.command_key, account_id=scope.account_id,
                    expected_ledger_version=scope.expected_version, round_key=result.task.task_id,
                )
            except LedgerError as exc:
                errors.append(exc.code)

        worker = threading.Thread(target=cross_thread)
        worker.start()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert errors == ["PHASE_SELECTION_INTENT_BINDING_NOT_READY"]
        raise LedgerError("PHASE_SELECTION_INTENT_BINDING_NOT_READY")

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_NOT_READY"):
        _accept(runtime, result, policy)
    assert store.snapshot() == before
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}


@pytest.mark.parametrize("action", ["BUY", "ADD", "REDUCE", "EXIT"])
def test_all_v2_action_directions_bind_only_the_original_issued_intent(
    tmp_path, isolated_profile_lease_factory, monkeypatch, action,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = _build_owned_runtime(
        tmp_path, isolated_profile_lease_factory, monkeypatch, action=action,
    )
    before = store.snapshot()
    observed = []

    def submit(intent, **_kwargs):
        assert intent is result.intents[0] and intent.action == action
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        observed.append(_read(gate, store, admission, terms, scope.command_key))
        wrong = replace(terms, side="SELL" if terms.side == "BUY" else "BUY")
        admission = _risk_scope(gate, store, clock, wrong, round_key=result.task.task_id)
        with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_INVALID"):
            _read(gate, store, admission, wrong, scope.command_key)
        raise LedgerError("CONTROLLED_SCOPE_COMPLETE")

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="CONTROLLED_SCOPE_COMPLETE"):
        _accept(runtime, result, policy)
    assert observed[0]["action_kind"] == "AUTOMATIC"
    assert store.snapshot() == before
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()


def test_paf_execution_endpoint_is_independent_of_fresh_intent_ttl(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = _build_owned_runtime(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
        phase_id="FIXED_PRICE_MATCH", intent_expiry="15:29:00",
    )
    before = store.snapshot()
    observed = []

    def submit(_intent, **_kwargs):
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        observed.append(_read(gate, store, admission, terms, scope.command_key))
        for changed in (
            replace(terms, expires_at=f"{TARGET}T15:31:00+08:00"),
            replace(terms, phase_manifest_digest="f" * 64),
        ):
            admission = _risk_scope(gate, store, clock, changed, round_key=result.task.task_id)
            with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_INVALID"):
                _read(gate, store, admission, changed, scope.command_key)
        clock.set("15:29:00")
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_INVALID"):
            _read(gate, store, admission, terms, scope.command_key)
        raise LedgerError("CONTROLLED_SCOPE_COMPLETE")

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="CONTROLLED_SCOPE_COMPLETE"):
        _accept(runtime, result, policy)
    assert len(observed) == 1
    assert store.snapshot() == before
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()


def test_final_original_ledger_scope_refuses_intent_ttl_reached_after_selection(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = _build_owned_runtime(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
        phase_id="FIXED_PRICE_MATCH", intent_expiry="15:29:00",
    )
    before = store.snapshot()

    def submit(_intent, **_kwargs):
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        selection = _controlled_selection(store, clock, policy, gate, admission, terms, scope.command_key)

        def reach_ttl_after_command(point):
            if point == "after_command":
                clock.set("15:29:00")

        store.fault = reach_ttl_after_command
        return _accept_with_original_jobs_scope(
            runtime, coordinator, store, result, terms, admission, selection,
        )

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    # This controlled jobs plan expires before the intent. The original
    # immutable plan fence must reject first; neither deadline is extended.
    with pytest.raises(LedgerError, match="PAPER_WEIGHT_PLAN_EXPIRED"):
        _accept(runtime, result, policy)
    assert store.snapshot() == before
    assert store.command_receipt("intent-" + hashlib.sha256(
        (result.task.task_id + ":" + result.intents[0].instrument_id).encode()
    ).hexdigest())["status"] == "ABSENT"
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()


def test_source_final_revalidation_reaching_intent_ttl_keeps_original_ledger_and_session(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    runtime, coordinator, store, clock, policy, gate, result, terms = _build_owned_runtime(
        tmp_path, isolated_profile_lease_factory, monkeypatch,
        phase_id="FIXED_PRICE_MATCH", intent_expiry="15:29:00", with_session=True,
    )
    # Preserve the existing Session's explicit preparation before the final
    # acceptance attempt; the rejected attempt may not create an ACCEPTANCE.
    def prepare_only(_intent, **_kwargs):
        raise LedgerError("CONTROLLED_PREPARED_ONLY")
    monkeypatch.setattr(coordinator, "submit_intent", prepare_only)
    with pytest.raises(LedgerError, match="CONTROLLED_PREPARED_ONLY"):
        _accept(runtime, result, policy)
    before = store.snapshot()
    session_before = runtime._session_store.load()
    assert any(row[1] == "ACCEPTANCE_PREPARED" for row in session_before[1])
    advanced = []

    def submit(_intent, **kwargs):
        scope = runtime._automatic_phase_intent_inputs.value
        admission = _risk_scope(gate, store, clock, terms, round_key=result.task.task_id)
        selection = _controlled_selection(store, clock, policy, gate, admission, terms, scope.command_key)
        registry = selection.capability._registry
        after_command = []
        original_revalidate = phase.PhaseEvidenceProviderRegistry.revalidate_phase_order_selection

        def reach_ttl_after_original_source_revalidation(self, *args, **call_kwargs):
            value = original_revalidate(self, *args, **call_kwargs)
            if self is registry and after_command:
                clock.set("15:29:00")
                advanced.append("final source revalidated")
            return value

        monkeypatch.setattr(phase.PhaseEvidenceProviderRegistry, "revalidate_phase_order_selection",
                            reach_ttl_after_original_source_revalidation)
        store.fault = lambda point: after_command.append(point) if point == "after_command" else None
        with kwargs["admission_commit_guard"]():
            return _accept_with_original_jobs_scope(
            runtime, coordinator, store, result, terms, admission, selection,
        )

    monkeypatch.setattr(coordinator, "submit_intent", submit)
    with pytest.raises(LedgerError, match="PHASE_SELECTION_INTENT_BINDING_INVALID"):
        _accept(runtime, result, policy)
    assert advanced == ["final source revalidated"]
    assert store.snapshot() == before
    assert runtime._session_store.load() == session_before
    assert store.command_receipt("intent-" + hashlib.sha256(
        (result.task.task_id + ":" + result.intents[0].instrument_id).encode()
    ).hexdigest())["status"] == "ABSENT"
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    gate.clear_admission_inputs()
