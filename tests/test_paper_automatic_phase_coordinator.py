"""SOURCE/CONTROLLED original Runtime -> Coordinator -> Risk -> Ledger.

The local model and source-owner fixtures are explicit controlled inputs.
They do not qualify production data rights, five roles, clock or user UAT.
"""
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_phase_orders import PAPER_PHASE_ORDER_CONTRACT_ID
from aq_next.persistence.ledger import LedgerError, canonical, canonical_instrument_identity
from aq_next.runtime import ApplicationRuntime
from test_automatic_phase_intent_binding import _ControlledModel, _gate
from test_paper_partial_coordinator_v6 import _valuation_resolver
from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET, _open_store
from test_runtime_chain import _snapshot_payload
import test_paper_phase_selection_source as selection_fixture


def _marks(store, clock):
    original = _valuation_resolver(store, clock)
    def resolve(symbols, target_date):
        value = original(symbols, target_date)
        value["clock_origin"] = clock().origin
        value.pop("digest")
        value["digest"] = hashlib.sha256(canonical(value).encode()).hexdigest()
        return value
    return resolve

def _controlled_snapshot_for(runtime, day, phase_id, *, previous_trading_day):
    """Import the unchanged controlled bytes at a cutoff valid for this phase."""
    if phase_id == "OPEN_AUCTION":
        cutoff_text = f"{previous_trading_day}T18:00:00+08:00"
    elif phase_id == "CLOSE_AUCTION":
        cutoff_text = f"{day}T14:58:00+08:00"
    elif phase_id == "FIXED_PRICE_MATCH":
        cutoff_text = f"{day}T15:05:00+08:00"
    else:
        raise AssertionError(f"unexpected controlled phase: {phase_id}")
    return runtime.import_snapshot(
        json.dumps(runtime._controlled_test_snapshot_payload),
        cutoff=datetime.fromisoformat(cutoff_text),
        source_origin=SourceOrigin.OBSERVED_FREE,
    )


def _install_controlled_close_valuation_owner(registry, *, valuation_price, source_guard):
    """Add the typed CLOSE owner to this file's local controlled Registry."""
    import test_close_auction_valuation as close_fixture

    evidence_owner = registry._evidence_entry.evidence_owner
    contract = evidence_owner.provider_contract
    selection_entry = getattr(registry, "_selection_entry", None)
    selection_owner = getattr(selection_entry, "owner", None)
    owner_identity = (selection_owner.owner_identity if selection_owner is not None
                      else evidence_owner.owner_identity)
    state = {"preflights": 0, "reads": 0, "revalidations": 0}

    def assert_source_enabled():
        if source_guard.get("disabled") is True:
            raise AssertionError("receipt replay must not read close valuation source")

    def preflight_close(request):
        assert_source_enabled()
        state["preflights"] += 1
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest,
            owner_identity=owner_identity,
            resources_owner_identity=owner_identity,
            clock_owner_identity=owner_identity,
            configuration_digest=selection_fixture.HASH_G,
            resource_binding_digest=request.resources_scope_digest,
            source_use_rights_digest=selection_fixture.HASH_E,
            source_context_digest=selection_fixture.HASH_D,
            clock_binding_digest=selection_fixture.HASH_F,
            source_generation=2, owner_generation=3, rights_generation=4,
            revocation_generation=5, risk_max_quote_age_s=30,
            valid_from=request.requested_at.lower.isoformat(),
            valid_until=f"{request.target_date}T14:59:59.999999+08:00",
        )

    def read_close(request, owner_state, *, deadline):
        assert_source_enabled()
        assert type(deadline) is float
        state["reads"] += 1
        payload = close_fixture._payload_for(request, owner_state)
        payload["provider_id"] = contract.provider_id
        payload["provider_contract_id"] = contract.provider_contract_id
        for mark in payload["marks"]:
            mark["price"] = valuation_price
        return payload

    def revalidate_close(request, payload, owner_state):
        assert_source_enabled()
        state["revalidations"] += 1
        return preflight_close(request)

    close_registry = phase._controlled_phase_evidence_registry_for_tests(
        contract, acquisition_authority=evidence_owner.acquisition_authority,
        owner_identity=evidence_owner.owner_identity,
        source_clock=evidence_owner.source_clock,
        preflight=evidence_owner.preflight,
        preflight_terminal=evidence_owner.preflight_terminal,
        preflight_terminal_v2=evidence_owner.preflight_terminal_v2,
        validate_source=evidence_owner.validate_source,
        validate_terminal_source=evidence_owner.validate_terminal_source,
        validate_terminal_source_v2=evidence_owner.validate_terminal_source_v2,
        revalidate=evidence_owner.revalidate,
        revalidate_counter_chain=evidence_owner.revalidate_counter_chain,
        revalidate_counter_chain_snapshot=evidence_owner.revalidate_counter_chain_snapshot,
        counter_chain_commit_fence=evidence_owner.counter_chain_commit_fence,
        revalidate_terminal=evidence_owner.revalidate_terminal,
        revalidate_terminal_v2=evidence_owner.revalidate_terminal_v2,
        revoke=evidence_owner.revoke,
        inspect_runtime_capability=evidence_owner.inspect_runtime_capability,
        preflight_valuation=evidence_owner.preflight_valuation,
        read_valuation=evidence_owner.read_valuation,
        revalidate_valuation=evidence_owner.revalidate_valuation,
        preflight_close_auction_valuation=preflight_close,
        read_close_auction_valuation=read_close,
        revalidate_close_auction_valuation=revalidate_close,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    close_owner = close_registry._evidence_entry.evidence_owner
    if selection_owner is None:
        return close_registry, state

    # Preserve the existing selection owner and replace only the controlled
    # evidence owner inside the same provider contract and Registry identity.
    entry = phase._PhaseSelectionCatalogEntry(
        provider_contract=contract, owner=selection_owner, evidence_owner=close_owner,
        _token=phase._CONTROLLED_TEST_TOKEN,
    )
    registry._selection_entry = entry
    registry._evidence_entry = entry
    registry._is_controlled_evidence_registry = True
    return registry, state


def _bind_controlled_phase_owner(runtime, coordinator, clock, policy, instrument, *,
                                 empty_selection=False, valuation_price="10.00",
                                 bind_consumer=True, close_valuation_owner=False,
                                 bind_protective_quote=False, extra_instruments=()):
    """Bind one CONTROLLED typed market owner before reference-phase research."""
    from types import SimpleNamespace

    from aq_next.data.paper_market_data import ObservedPaperMarketData
    from test_paper_phase_valuation import controlled_registry

    calls = selection_fixture._Counter()
    source_guard = {"disabled": False}
    if empty_selection:
        # The typed valuation owner is available for the research reference,
        # while the absent selection entry keeps order admission fail-closed.
        registry, valuation_state = controlled_registry(
            price=valuation_price, source_guard=source_guard,
        )
    else:
        owner_identity = object()

        def context_for(request):
            if source_guard["disabled"]:
                raise AssertionError("receipt replay must not read phase selection source")
            phase_id = request.candidate_phase_id
            context = selection_fixture._context(
                request, hhmmss=clock.value.strftime("%H:%M:%S"),
                official_close=(selection_fixture._official_close(request.instrument_id)
                                if phase_id == "FIXED_PRICE_MATCH" else None),
                close_status=(selection_fixture._security(request.instrument_id)
                              if phase_id == "FIXED_PRICE_MATCH" else None),
            )
            if phase_id == "OPEN_AUCTION":
                context = replace(context, previous_close=replace(
                    context.previous_close, price=Decimal(valuation_price), raw_value=valuation_price,
                ))
            return context

        def read_context(request):
            if source_guard["disabled"]:
                raise AssertionError("receipt replay must not read phase selection source")
            calls.reader += 1
            return context_for(request)

        contract = selection_fixture._contract(
            read_context, instrument_id=canonical_instrument_identity(instrument),
        )

        def preflight(request):
            if source_guard["disabled"]:
                raise AssertionError("receipt replay must not preflight phase selection source")
            calls.preflight += 1
            context = context_for(request)
            return selection_fixture._state(
                request, owner_identity=owner_identity,
                clock=context.market_context.clock,
            )

        def revalidate(preparation, request, source_context, issued_state):
            if source_guard["disabled"]:
                raise AssertionError("receipt replay must not revalidate phase selection source")
            calls.revalidate += 1
            return issued_state

        def revoke(_capability):
            calls.revoke += 1

        selection = phase._controlled_phase_selection_registry_for_tests(
            contract, owner_identity=owner_identity, preflight=preflight,
            revalidate=revalidate, revoke=revoke,
            _test_token=phase._CONTROLLED_TEST_TOKEN,
        )
        registry, valuation_state = controlled_registry(
            price=valuation_price, selection=selection, source_guard=source_guard,
        )

    close_state = None
    if close_valuation_owner:
        registry, close_state = _install_controlled_close_valuation_owner(
            registry, valuation_price=valuation_price, source_guard=source_guard,
        )

    owner = ObservedPaperMarketData(
        (instrument, *extra_instruments), clock, phase_evidence_registry=registry,
    )
    if bind_protective_quote:
        class ControlledIntradayQuoteProvider:
            provider_id = "controlled.original-close-quote"

            def fetch_intraday(self, symbols, *, minutes=1):
                assert minutes == 1
                return tuple({
                    "instrument_id": canonical_instrument_identity(symbol),
                    "event_time": clock.value.isoformat(),
                    "close": "10.50",
                    "volume": 100,
                    "source": "CONTROLLED_ORIGINAL_OBSERVED_QUOTE",
                } for symbol in symbols)

        owner.provider = ControlledIntradayQuoteProvider()
    owner.bind_runtime(runtime)
    # These references are test observations only. The underlying registry
    # and every issued valuation still carry CONTROLLED evidence class.
    owner.selection = registry
    owner.state = valuation_state
    owner._controlled_test_close_valuation_state = close_state
    owner._controlled_test_selection_calls = calls
    owner._controlled_test_source_guard = source_guard
    scope_reader = lambda: "3" * 64
    coordinator._phase_selection_resolver = owner
    coordinator._phase_selection_resources_scope_digest = scope_reader
    if bind_protective_quote:
        coordinator._price_resolver = owner.price_for
    application = SimpleNamespace(
        _runtime=runtime, _profile_lease=runtime.profile_lease,
        _spec=SimpleNamespace(policy=policy),
    )
    resources = SimpleNamespace(
        snapshot_store=runtime._snapshot_store,
        snapshot_resolver=owner.snapshot,
        ledger_clock=clock,
    )
    owner._controlled_test_application = application
    owner._controlled_test_resources = resources
    owner._controlled_test_scope_reader = scope_reader
    if bind_consumer:
        runtime._bind_phase_valuation_consumer(application, resources, owner, scope_reader)
    return owner, calls, valuation_state


_SCHEDULERS: list = []


@pytest.fixture(autouse=True)
def _close_bound_schedulers():
    """Close every scheduler this test bound; a leaked one holds a profile lock."""
    try:
        yield
    finally:
        while _SCHEDULERS:
            scheduler = _SCHEDULERS.pop()
            try:
                scheduler.close()
            except Exception:  # a closed scheduler must never mask the test result
                pass


def _bind_controlled_emergency_owner(runtime, profile, lease):
    """Bind the scheduler that owns the durable emergency latch.

    ``ApplicationRuntime`` refuses every trading-surface call -- and every
    research call that can reach one -- until an original ``PaperScheduler`` on
    the *same* Lease object is bound (``PAPER_EMERGENCY_STOP_OWNER_UNAVAILABLE``),
    because only the scheduler can answer whether the latch was pulled.  This
    controlled fixture used to stop at a bare runtime, so the guard fired before
    the behaviour under test was ever reached.
    """
    from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest

    manifest = ScheduleManifest(
        schedule_id="controlled-phase-emergency-owner",
        version=1,
        calendar_id=CALENDAR_ID,
        trading_days=(TARGET,),
        run_times=("10:00:00",),
        window_start="09:15:00",
        window_end="15:25:00",
        freeze_time="15:30:00",
    )
    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=manifest,
        command_key="controlled-phase-emergency-owner-create",
        runner=lambda _task: {},
    )
    runtime.bind_emergency_control_owner(scheduler)
    _SCHEDULERS.append(scheduler)
    return scheduler


def _profile(tmp_path, monkeypatch, lease, phase_id, instrument, *, source_failure=None,
             initial_weight=1000, with_session=False, calendar=None,
             valuation_price="10.00", extra_instruments=(),
             close_valuation_owner=None, bind_protective_quote=None,
             automatic_add_rule=None):
    if calendar is None:
        store, clock, policy, block = _open_store(tmp_path, profile_lease=lease, phase_id=phase_id)
    else:
        from test_paper_phase_order_v2_consumer import _policy_and_manifest, ControlledClock
        from aq_next.persistence.ledger import PaperLedgerStore
        policy, block = _policy_and_manifest()
        if automatic_add_rule is not None:
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

            policy = paper_default_policy_from_manifest({
                **json.loads(canonical(policy.manifest())), "automatic_add_rules": [automatic_add_rule],
            })
        clock = ControlledClock("09:18:00")
        store = PaperLedgerStore(
            tmp_path / f"phase-v2-{phase_id.lower()}.sqlite3",
            policies={policy.policy_id: policy}, calendars={CALENDAR_ID: tuple(calendar)},
            profile_lease=lease, clock=clock,
        )
        store.initialize("phase-v2-controlled-account", "100000.00", origin="PAPER_DEFAULT")
        store.control("phase-v2-resume", 0, "resume")
    clock.set({"OPEN_AUCTION": "09:18:00", "CLOSE_AUCTION": "14:58:00",
               "FIXED_PRICE_MATCH": "15:07:00"}[phase_id])
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")
    monkeypatch.setattr("aq_next.persistence.ledger._current_minute_bar_provider_contract_ids",
                        lambda: {"minute.v7.contract"})
    monkeypatch.setattr("aq_next.data.paper_market_data.registered_minute_bar_source_provider_contract_ids",
                        lambda: ("minute.v7.contract",))
    coordinator = PaperCoordinator(
        store, tmp_path / "automatic-jobs.sqlite3", profile_lease=lease,
        valuation_resolver=_marks(store, clock),
    )

    class Model(_ControlledModel):
        action = "BUY"
        weight = initial_weight

        def _execute_prepared(self, request_id, prepared, *, pre_dispatch_guard=None, **_kwargs):
            # Model the existing pre-dispatch seam locally; no provider or
            # budget service is invoked by this deterministic test client.
            if pre_dispatch_guard is not None:
                code = pre_dispatch_guard()
                if code is not None:
                    from aq_next.runtime import ApplicationRuntimeError
                    raise ApplicationRuntimeError(code, "controlled model dispatch guard rejected the request")
            return prepared

        def complete(self, *args, **kwargs):
            response = super().complete(*args, **kwargs)
            body = json.loads(response.content)
            for item in body["intents"]:
                item["target_weight_bps"] = self.weight
                item["action"] = self.action
            prepared = replace(response, content=json.dumps(body))
            return self._execute_prepared(args[0], prepared)

    runtime_factory = ApplicationRuntime
    session_kwargs = {}
    if with_session:
        from aq_next.paper_session import create_paper_runtime
        runtime_factory = create_paper_runtime
        session_kwargs = {"profile_lease": lease, "configuration_digest": "c" * 64}
    runtime = runtime_factory(
        profile_dir=tmp_path, snapshot_store=SnapshotStore(tmp_path / "imports", profile_lease=lease),
        budget_client=Model(), ledger=store, coordinator=coordinator,
        strategy_version="controlled-original-auto-phase@1", research_clock=lambda: clock.value,
        decision_schema_version=2, valuation_resolver=_marks(store, clock),
        **session_kwargs,
    )
    gate = _gate(store, automatic_intent_runtime=runtime)
    coordinator.risk_gate = gate
    coordinator.risk_gate_required = True
    store.require_risk_admission = True
    store.require_current_risk_policy = True
    store.risk_admission_validator = gate.validate_admission
    scheduler = _bind_controlled_emergency_owner(runtime, tmp_path, lease)
    if close_valuation_owner is None:
        close_valuation_owner = phase_id == "CLOSE_AUCTION"
    if bind_protective_quote is None:
        bind_protective_quote = phase_id == "CLOSE_AUCTION"
    _bind_controlled_phase_owner(
        runtime, coordinator, clock, policy, instrument,
        empty_selection=source_failure == "empty", valuation_price=valuation_price,
        close_valuation_owner=(close_valuation_owner and source_failure != "missing_close"),
        bind_protective_quote=bind_protective_quote,
        extra_instruments=extra_instruments,
    )
    payload = _snapshot_payload()
    payload = json.loads(json.dumps(payload).replace("2026-09-14", "2026-09-11")
                         .replace("2026-09-13", "2026-09-10"))
    target = canonical_instrument_identity(instrument)
    original = payload["instruments"][0]["instrument_id"]
    payload["instruments"] = [dict(payload["instruments"][0], instrument_id=target,
                                    symbol=instrument, exchange="SSE" if ".SH." in target else "SZSE")]
    for key in ("raw", "research_adjusted"):
        payload["prices"][key] = [dict(row, instrument_id=target)
                                   for row in payload["prices"][key] if row["instrument_id"] == original]
    for key in ("financials", "event_responses"):
        payload[key] = [dict(row, instrument_id=target) for row in payload[key]
                        if row["instrument_id"] == original]
    runtime._controlled_test_snapshot_payload = payload
    snapshot = _controlled_snapshot_for(
        runtime, TARGET, phase_id, previous_trading_day="2026-09-11",
    )
    result = runtime.research_snapshot(
        snapshot, task_id="controlled-auto-stage", symbols=(instrument,), mode="PAPER",
        expires_at=datetime.fromisoformat(f"{TARGET}T15:29:00+08:00"),
    )
    valuation_context = getattr(runtime._phase_valuation_run, "context", None)
    if valuation_context is not None and valuation_context.get("result") is not None:
        if phase_id == "CLOSE_AUCTION":
            assert valuation_context["result"].status == "CONTROLLED"
        else:
            assert valuation_context["result"].evidence_class == "CONTROLLED"
    calls, key = _bind_source(
        coordinator, store, clock, policy, result, block, phase_id, instrument,
        source_failure=source_failure,
    )
    return runtime, coordinator, store, clock, policy, result, calls, key


def _bind_source(coordinator, store, clock, policy, result, block, phase_id, instrument, *, source_failure=None):
    from aq_next.data.paper_market_data import ObservedPaperMarketData

    owner = coordinator._phase_selection_resolver
    if type(owner) is not ObservedPaperMarketData or owner._runtime is None:
        raise AssertionError("the original typed market owner must remain bound")
    if source_failure == "empty" and getattr(owner.selection, "_selection_entry", None) is not None:
        raise AssertionError("the empty-source test must keep its selection catalog empty")
    calls = owner._controlled_test_selection_calls
    calls.reader = calls.preflight = calls.revalidate = calls.revoke = 0
    target = canonical_instrument_identity(instrument)
    intent = result.intents[0]
    if intent.instrument_id != target:
        raise AssertionError("controlled selection scope must match the issued intent")
    key = "intent-" + hashlib.sha256((intent.task_id + ":" + intent.instrument_id).encode()).hexdigest()
    return calls, key


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"])
@pytest.mark.parametrize("instrument", ["600000.SH", "000001.SZ", "300001.SZ", "688001.SH"])
def test_original_automatic_intent_selects_phase_once_and_replays_without_source(
    tmp_path, monkeypatch, isolated_profile_lease_factory, phase_id, instrument,
):
    lease = isolated_profile_lease_factory(tmp_path)
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, lease, phase_id, instrument,
    )
    close_state = None
    final_preflight = []
    issued_close_revalidations = 0
    if phase_id == "CLOSE_AUCTION":
        owner = coordinator._phase_selection_resolver
        close_state = owner._controlled_test_close_valuation_state
        assert close_state["reads"] == 1
        issued_close_revalidations = close_state["revalidations"]
        original_final_guard = coordinator._assert_automatic_weight_plan_current

        def capture_final_guard(**kwargs):
            revalidations_before = close_state["revalidations"]
            outcome = original_final_guard(**kwargs)
            active_plan = getattr(coordinator._automatic_weight_plan_inputs, "value", None)
            plan = json.loads(active_plan.plan_body)
            close_view = plan["valuation"]
            bound = coordinator._close_auction_valuation_results.get(close_view["digest"])
            assert close_view["schema"] == "AQN-PAPER-CLOSE-AUCTION-VALUATION/1"
            assert type(bound) is tuple and len(bound) == 2
            assert bound[0].capability._registry is bound[1]._registry
            final_preflight.append(close_state["revalidations"] - revalidations_before)
            return outcome

        coordinator._assert_automatic_weight_plan_current = capture_final_guard
    receipt = runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
                                   target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    if close_state is not None:
        assert final_preflight and all(count > 0 for count in final_preflight)
    assert receipt["state"] == "ACCEPTED"
    state = store.snapshot()
    order = state["orders"][receipt["order_id"]]
    terms = order["terms"]
    assert terms["phase_id"] == phase_id
    assert terms["instrument_id"] == result.intents[0].instrument_id
    assert order["risk_admission"]["round_key"] == result.task.task_id
    assert terms["knowledge_cutoff"] == runtime._result_snapshot_bindings[result.result_id]["snapshot_cutoff"]
    assert terms["strategy_id"] == result.task.strategy_version
    assert int(terms["quantity"]) > 0
    if phase_id == "CLOSE_AUCTION":
        expected_limit = "10.56" if terms["side"] == "BUY" else "10.44"
        assert terms["limit_price"] == expected_limit
        assert terms["limit_price"] != "10.00"
        assert close_state["revalidations"] > issued_close_revalidations
    if phase_id == "FIXED_PRICE_MATCH":
        assert terms["limit_price"] == "10.00"
        assert terms["phase_order_contract_id"] == PAPER_PHASE_ORDER_CONTRACT_ID
    assert calls.reader == 1
    observed = (calls.reader, calls.preflight, calls.revalidate, clock.calls)
    if close_state is not None:
        observed_close = tuple(close_state[key] for key in ("preflights", "reads", "revalidations"))
    source_guard = coordinator._phase_selection_resolver._controlled_test_source_guard
    source_guard["disabled"] = True
    try:
        replay = runtime.accept_intent(
            result, instrument_id=result.intents[0].instrument_id,
            target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
        )
    finally:
        source_guard["disabled"] = False
    assert replay == receipt
    assert (calls.reader, calls.preflight, calls.revalidate, clock.calls) == observed
    if close_state is not None:
        assert tuple(close_state[key] for key in ("preflights", "reads", "revalidations")) == observed_close
    assert store.snapshot() == state
    assert store.command_receipt(key)["status"] == "COMMITTED"
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}
    if close_state is not None:
        from aq_next.data.paper_phase_valuation import CloseAuctionValuationError

        close_resolution, prepared = next(iter(coordinator._close_auction_valuation_results.values()))
        close_view = coordinator._bound_close_auction_valuation(
            close_resolution, prepared, clock(),
        )
        assert close_view["schema"] == "AQN-PAPER-CLOSE-AUCTION-VALUATION/1"
        assert close_view["evidence_class"] == "CONTROLLED"
        assert {row["price"] for row in close_view["marks"]} == {"10.00"}
        tampered_close_view = json.loads(canonical(close_view))
        tampered_close_view["marks"][0]["price"] = "999.00"

        class RiskGateSpy:
            calls = 0

            def evaluate(self, *_args, **_kwargs):
                self.calls += 1
                return {"allowed": True}

        original_gate = coordinator.risk_gate
        gate_spy = RiskGateSpy()
        coordinator.risk_gate = gate_spy
        forged_key = "close-projection-schema-only"
        tampered_key = "close-projection-tampered"
        expired_key = "close-projection-expired"
        try:
            with pytest.raises(LedgerError, match="CLOSE_AUCTION_VALUATION_BINDING_MISMATCH"):
                coordinator._prepare_risk_admission(
                    forged_key, state["version"], terms, source="AUTO",
                    round_key=result.task.task_id,
                    valuation={"schema": close_view["schema"], "digest": "f" * 64},
                )
            with pytest.raises(LedgerError, match="CLOSE_AUCTION_VALUATION_BINDING_MISMATCH"):
                coordinator._prepare_risk_admission(
                    tampered_key, state["version"], terms, source="AUTO",
                    round_key=result.task.task_id, valuation=tampered_close_view,
                )
            clock.set("14:59:01")
            with pytest.raises(CloseAuctionValuationError, match="CLOSE_AUCTION_VALUATION_EXPIRED"):
                coordinator._prepare_risk_admission(
                    expired_key, state["version"], terms, source="AUTO",
                    round_key=result.task.task_id, valuation=close_view,
                )
        finally:
            coordinator.risk_gate = original_gate
        assert gate_spy.calls == 0
        assert store.command_receipt(forged_key)["status"] == "ABSENT"
        assert store.command_receipt(tampered_key)["status"] == "ABSENT"
        assert store.command_receipt(expired_key)["status"] == "ABSENT"
        assert store.snapshot() == state


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"])
@pytest.mark.parametrize("instrument", ["600000.SH", "000001.SZ", "300001.SZ", "688001.SH"])
def test_original_automatic_cash_buy_add_reduce_exit_with_t1_and_session(
    tmp_path, monkeypatch, isolated_profile_lease_factory, phase_id, instrument,
):
    """Four fresh issued model fixtures drive the original financial owners.

    The model emits each action as controlled test input before research; no
    issued intent/result is rewritten. This does not prove production roles.
    """
    import test_paper_phase_evidence_v1 as evidence_fixture
    import test_paper_phase_order_v2_consumer as event_fixture
    from aq_next.paper_session import recover_paper_runtime
    from aq_next.persistence.ledger import PaperLedgerStore

    days = (TARGET, "2026-09-15", "2026-09-16", "2026-09-17", "2026-09-18")
    # Bind one exact tranche in the original policy before any order. The
    # controlled mark covers the first lot's fill price and entry fees.
    rule = {
        "reason": "PLANNED_TRANCHE",
        "account_id": "phase-v2-controlled-account",
        "instrument_id": canonical_instrument_identity(instrument),
        "strategy_id": "controlled-original-auto-phase@1",
        "task_id": f"controlled-cash-add-{days[1]}",
        "target_date": days[1],
        "target_weight_bps": 800,
        "eligible_from": f"{days[0]}T00:00:00+08:00",
    }
    lease = isolated_profile_lease_factory(tmp_path)
    runtime, coordinator, store, clock, policy, result, calls, _key = _profile(
        tmp_path, monkeypatch, lease, phase_id, instrument,
        initial_weight=500, with_session=True, calendar=days,
        valuation_price="10.02" if phase_id == "OPEN_AUCTION" else "10.00",
        automatic_add_rule=rule if phase_id == "OPEN_AUCTION" else None,
        close_valuation_owner=phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"},
        bind_protective_quote=phase_id in {"OPEN_AUCTION", "CLOSE_AUCTION"},
    )
    block = phase.validate_phase_manifest_block(
        policy.manifest()["phase_execution"],
        expected_minute_source_ids=("minute.v7.contract",),
        expected_minute_participation_rate="0.10",
    )
    snapshot = next(iter(runtime._issued_snapshots.values()))[0]
    original_builder = event_fixture.make_evidence

    def scoped_event(request, **kwargs):
        kwargs["record_id"] = "controlled-cycle-" + request.target_date
        if request.phase_id == "FIXED_PRICE_MATCH":
            kwargs["event_start"] = f"{request.target_date}T15:08:00+08:00"
            kwargs["event_end"] = f"{request.target_date}T15:09:00+08:00"
        raw, parsed, provider, pre, post = original_builder(request, **kwargs)
        if request.phase_id == "CLOSE_AUCTION":
            # Keep the independent controlled match price marketable against
            # the 10.50 observed planning quote's BUY and SELL protective limits.
            raw["event"]["price_evidence"]["price"] = "10.52"
            raw["event"]["price_evidence"]["raw_value"] = "10.52"
        return raw, parsed, replace(provider, exchanges=(request.exchange,)), pre, post

    monkeypatch.setattr(event_fixture, "make_evidence", scoped_event)
    held, total_fees, receipts = [], Decimal("0"), []
    for index, (action, weight) in enumerate((("BUY", 500), ("ADD", 800),
                                            ("REDUCE", 300), ("EXIT", 0))):
        day = days[index]
        monkeypatch.setattr(event_fixture, "TARGET", day)
        monkeypatch.setattr(evidence_fixture, "TARGET", day)
        monkeypatch.setattr(selection_fixture, "DAY", day)
        monkeypatch.setattr(selection_fixture, "PREVIOUS", days[index - 1] if index else "2026-09-11")
        clock.set({"OPEN_AUCTION": "09:18:00", "CLOSE_AUCTION": "14:58:00",
                   "FIXED_PRICE_MATCH": "15:07:00"}[phase_id])
        if index:
            runtime._budget_client.action = action
            runtime._budget_client.weight = weight
            daily_snapshot = _controlled_snapshot_for(
                runtime, day, phase_id, previous_trading_day=days[index - 1],
            )
            result = runtime.research_snapshot(
                daily_snapshot, task_id=f"controlled-cash-{action.lower()}-{day}",
                symbols=(instrument,), mode="PAPER",
                expires_at=datetime.fromisoformat(f"{day}T15:29:00+08:00"),
            )
            calls, _key = _bind_source(coordinator, store, clock, policy, result, block, phase_id, instrument)
        assert result.intents[0].action == action
        accepted = runtime.accept_intent(
            result, instrument_id=result.intents[0].instrument_id, target_date=day,
            policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
        )
        assert accepted["state"] == "ACCEPTED", (action, accepted)
        if action == "ADD":
            key = "intent-" + hashlib.sha256((
                result.task.task_id + ":" + result.intents[0].instrument_id
            ).encode()).hexdigest()
            _request, plan = coordinator._existing_plan_record(key)
            assert plan["sizing"]["add_rule"] == rule
            assert "add_rule" not in accepted["sizing"]
            frozen = store.snapshot()
            assert runtime.accept_intent(
                result, instrument_id=result.intents[0].instrument_id, target_date=day,
                policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
            ) == accepted
            assert store.snapshot() == frozen
        order_id = accepted["order_id"]
        order = store.snapshot()["orders"][order_id]
        assert order["terms"]["side"] == ("BUY" if index < 2 else "SELL")
        if phase_id == "CLOSE_AUCTION":
            expected_limit = "10.56" if index < 2 else "10.44"
            assert order["terms"]["limit_price"] == expected_limit
            assert order["terms"]["limit_price"] != "10.00"
        assert order["risk_admission"]["round_key"] == result.task.task_id
        assert calls.reader == 1
        market, registry, source_calls = event_fixture._market(store, clock)
        if phase_id == "FIXED_PRICE_MATCH":
            clock.set("15:10:00")
            base = market.resolve_phase_order_v2(store.snapshot(), order_id)
        else:
            base = event_fixture._resolve_empty(market, store, order_id, clock, phase_id)
        resolution, rights = event_fixture._controlled_resolution(monkeypatch, {}, base, quantity=10000)
        before = store.snapshot()
        command_key = f"controlled-cash-fill-{index}"
        receipt = runtime.confirm_phase_order_v2(
            command_key=command_key, order_id=order_id, resolution=resolution,
        )
        assert receipt["state"] == "FILLED"
        assert receipt["result"]["fill_quantity"] == order["terms"]["quantity"]
        fees = Decimal(receipt["result"]["fees"])
        gross = Decimal(receipt["result"]["gross"])
        after = store.snapshot()
        assert Decimal(after["cash"]) == Decimal(before["cash"]) + (-gross if index < 2 else gross) - fees
        if index < 2:
            assert any(lot["sellable_date"] == days[index + 1] for lot in after["lots"])
        rights["active"] = False
        observed = (rights["calls"], clock.calls)
        assert runtime.confirm_phase_order_v2(command_key=command_key, order_id=order_id) == receipt
        assert (rights["calls"], clock.calls) == observed
        assert store.snapshot() == after
        assert source_calls == [] and registry.contracts == ()
        held.append(sum(lot["quantity"] for lot in after["lots"]))
        total_fees += fees
        receipts.append((command_key, order_id, receipt))

        if index == 0:
            # Advance within the day after the actual fill; the fresh original
            # intent cannot sell this day's new lot even in a later phase.
            later_phase, later_time = {
                "OPEN_AUCTION": ("CLOSE_AUCTION", "14:58:00"),
                "CLOSE_AUCTION": ("FIXED_PRICE_MATCH", "15:07:00"),
                "FIXED_PRICE_MATCH": ("FIXED_PRICE_MATCH", "15:11:00"),
            }[phase_id]
            clock.set(later_time)
            runtime._budget_client.action = "EXIT"
            runtime._budget_client.weight = 0
            t1_snapshot = _controlled_snapshot_for(
                runtime, day, later_phase,
                previous_trading_day="2026-09-11" if index == 0 else days[index - 1],
            )
            t1_result = runtime.research_snapshot(
                t1_snapshot, task_id="controlled-cash-same-day-exit", symbols=(instrument,), mode="PAPER",
                expires_at=datetime.fromisoformat(f"{day}T15:29:00+08:00"),
            )
            _bind_source(coordinator, store, clock, policy, t1_result, block, later_phase, instrument)
            no_order = runtime.accept_intent(
                t1_result, instrument_id=t1_result.intents[0].instrument_id,
                target_date=day, policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
            )
            assert no_order["state"] == "NO_ORDER"
            assert no_order["reason"] in {"T1_UNAVAILABLE", "SELL_LOT_CONSTRAINT"}
            assert all(lot["sellable_date"] > day for lot in after["lots"])
            assert store.snapshot() == after

    assert 0 < held[0] < held[1] and 0 < held[2] < held[1] and held[3] == 0
    state = store.snapshot()
    assert len(state["orders"]) == 4
    assert all(len(order["fill_progress"]["fills"]) == 1 for order in state["orders"].values())
    assert Decimal(state["cash"]) == Decimal("100000.00") - total_fees
    assert Decimal(state["realized_pnl"]) == -total_fees
    assert all(lot["quantity"] == 0 and Decimal(lot["cost"]) == 0 for lot in state["lots"])
    assert state["available_cash"] == state["cash"]
    session_before = runtime._session_store.load()
    assert len([row for row in session_before[1] if row[1] == "CONFIRMATION"]) == 4
    (tmp_path / "controlled-cash-cycle.json").write_text(json.dumps({
        "classification": "SOURCE/CONTROLLED", "phase_id": phase_id, "instrument": instrument,
        "profile": str(tmp_path), "pid": os.getpid(), "calendar": list(days),
        "policy": policy.manifest(), "actions": ["BUY", "ADD", "REDUCE", "EXIT"],
        "held_quantities": held, "total_fees": format(total_fees, ".2f"),
        "t1_refusal": no_order, "state": state, "session": session_before,
        "receipts": receipts, "production_phase_catalog_empty": True,
        "actual_five_model_roles": False,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    def forbidden():
        raise AssertionError("cold committed receipt replay cannot read live clock or model")
    reopened_store = PaperLedgerStore(
        store.path, policies={policy.policy_id: policy}, calendars={CALENDAR_ID: days},
        profile_lease=lease, clock=forbidden,
    )
    reopened_coordinator = PaperCoordinator(reopened_store, coordinator.jobs_path, profile_lease=lease)
    reopened = recover_paper_runtime(
        profile_dir=tmp_path, profile_lease=lease,
        snapshot_store=SnapshotStore(tmp_path / "imports", profile_lease=lease),
        budget_client=object(), ledger=reopened_store, coordinator=reopened_coordinator,
        strategy_version="controlled-original-auto-phase@1", configuration_digest="c" * 64,
        research_clock=forbidden, decision_schema_version=2,
    )
    for key, order_id, receipt in receipts:
        assert reopened.confirm_phase_order_v2(command_key=key, order_id=order_id) == receipt
    assert reopened_store.snapshot() == state
    assert reopened._session_store.load() == session_before
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}

    if phase_id == "FIXED_PRICE_MATCH" and instrument == "688001.SH":
        stopped = runtime.stop("controlled-cash-stop-after-exit", cancel_pending=False)
        stopped_state = store.snapshot()
        stopped_session = runtime._session_store.load()
        assert stopped_state["new_enabled"] is False
        candidate_root = Path(__file__).resolve().parents[1]
        dependency_roots = sorted({
            str(Path(entry).resolve()) for entry in sys.path
            if entry and Path(entry).is_dir()
            and ("site-packages" in entry.lower() or "dist-packages" in entry.lower())
        })
        child_cache = tmp_path / "new-process-external-pycache"
        child_cache.mkdir()
        assert list(child_cache.iterdir()) == []
        child_env = {}
        safe_system_keys = {"PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP"}
        for name in os.environ:
            if name.upper() in safe_system_keys:
                child_env[name] = os.environ[name]
        child_env.update({
            "PYTHONPATH": os.pathsep.join((
                str(candidate_root / "src"), *dependency_roots,
            )),
            "PYTHONPYCACHEPREFIX": str(child_cache),
            "PYTHONDONTWRITEBYTECODE": "1",
            "PYTHONNOUSERSITE": "1",
            "PYTHONUTF8": "1",
            "PYTHONIOENCODING": "utf-8",
        })
        inputs = {
            "profile": str(tmp_path), "ledger": str(store.path), "jobs": str(coordinator.jobs_path),
            "policy": policy.manifest(), "calendar": list(days), "calendar_id": CALENDAR_ID,
            "state": stopped_state, "session": stopped_session,
            "receipts": receipts, "stop_receipt": stopped,
            "account_id": "phase-v2-controlled-account",
            "candidate_root": str(candidate_root), "test_root": str(tmp_path.resolve()),
            "external_pycache": str(child_cache.resolve()),
            "dependency_roots": dependency_roots,
            "child_environment_keys": sorted(child_env),
        }
        input_path = tmp_path / "controlled-new-process-input.json"
        input_path.write_text(json.dumps(inputs, ensure_ascii=False), encoding="utf-8")
        # Release only this disposable test's original Lease. The child must
        # acquire the same profile normally and cannot reuse a parent object.
        lease.close()
        child_code = r'''
import hashlib, json, os, sys
from pathlib import Path
network_attempts = []
def network_guard(event, args):
    if event == "socket.connect":
        address = args[1]
        network_attempts.append(repr(address))
        if not isinstance(address, tuple) or address[0] not in {"127.0.0.1", "::1", "localhost"}:
            raise AssertionError("controlled recovery cannot use an external service")
sys.addaudithook(network_guard)
import aq_next.data.paper_phase_evidence as phase
from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest
from aq_next.paper_session import recover_paper_runtime
from aq_next.persistence.ledger import LedgerError, OrderTerms, PaperLedgerStore, canonical_instrument_identity
from aq_next.persistence.profile_lease import ProfileLease
data = json.loads(Path(sys.argv[1]).read_text(encoding="utf-8"))
profile = Path(data["profile"]).resolve()
candidate_root = Path(data["candidate_root"]).resolve()
candidate_src = (candidate_root / "src").resolve()
test_root = Path(data["test_root"]).resolve()
external_pycache = Path(data["external_pycache"]).resolve()
assert profile.is_relative_to(test_root)
assert external_pycache.is_dir() and list(external_pycache.iterdir()) == []
assert set(os.environ) == set(data["child_environment_keys"])
assert not any(any(token in key.upper() for token in ("ACCOUNT", "BROKER", "TOKEN", "SECRET", "PROFILE"))
               for key in os.environ)
dependency_roots = tuple(Path(root).resolve() for root in data["dependency_roots"])
def forbidden():
    raise AssertionError("new-process history replay must not sample source/model/clock")
with ProfileLease.acquire(profile) as lease:
    policy = paper_default_policy_from_manifest(data["policy"])
    ledger = PaperLedgerStore(Path(data["ledger"]), policies={policy.policy_id: policy},
        calendars={data["calendar_id"]: tuple(data["calendar"])}, profile_lease=lease, clock=forbidden)
    coordinator = PaperCoordinator(ledger, Path(data["jobs"]), profile_lease=lease)
    runtime = recover_paper_runtime(profile_dir=profile, profile_lease=lease,
        snapshot_store=SnapshotStore(profile / "imports", profile_lease=lease),
        budget_client=object(), ledger=ledger, coordinator=coordinator,
        strategy_version="controlled-original-auto-phase@1", configuration_digest="c" * 64,
        research_clock=forbidden, decision_schema_version=2)
    for key, order_id, receipt in data["receipts"]:
        assert runtime.confirm_phase_order_v2(command_key=key, order_id=order_id) == receipt
    assert runtime.stop("controlled-cash-stop-after-exit", cancel_pending=False) == data["stop_receipt"]
    assert ledger.snapshot() == data["state"]
    assert json.loads(json.dumps(runtime._session_store.load())) == data["session"]
    assert ledger.snapshot()["new_enabled"] is False
    assert ledger.snapshot()["account_id"] == data["account_id"] == "phase-v2-controlled-account"
    source_probe_key = "controlled-post-recovery-source-probe"
    try:
        coordinator._prepare_phase_order_context(
            command_key=source_probe_key, snapshot=ledger.snapshot(),
            policy_manifest=policy.manifest(),
            instrument_id=canonical_instrument_identity("688001.SH"),
            target_date=data["calendar"][0], phase_id="FIXED_PRICE_MATCH",
            order_kind="CLOSING_PRICE", action_kind="AUTOMATIC",
        )
    except LedgerError as exc:
        source_probe = {"code": exc.code}
        assert exc.code == "PHASE_SELECTION_RESOLVER_NOT_READY"
    else:
        raise AssertionError("recovered coordinator without source owner must refuse new execution")
    assert coordinator._phase_selection_resolver is None
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    assert ledger.command_receipt(source_probe_key)["status"] == "ABSENT"
    imports = {}
    dependencies = {}
    for name, module in tuple(sys.modules.items()):
        path = getattr(module, "__file__", None)
        if name.startswith("aq_next") and path and Path(path).is_file():
            resolved = Path(path).resolve()
            assert resolved == candidate_src or candidate_src in resolved.parents, (name, resolved)
            imports[name] = {"path": str(resolved),
                "sha256": hashlib.sha256(resolved.read_bytes()).hexdigest()}
        elif path and Path(path).is_file():
            resolved = Path(path).resolve()
            if any(resolved == root or root in resolved.parents for root in dependency_roots):
                dependencies[name] = {"path": str(resolved),
                    "sha256": hashlib.sha256(resolved.read_bytes()).hexdigest()}
    assert {"aq_next.execution.coordinator", "aq_next.persistence.ledger",
            "aq_next.paper_session"}.issubset(imports)
    assert all(any(Path(dep["path"]).resolve() == root or root in Path(dep["path"]).resolve().parents
                   for root in dependency_roots) for dep in dependencies.values())
    assert list(external_pycache.rglob("*.pyc")) == []
    recovery_output = {"pid": os.getpid(), "parent_pid": os.getppid(),
        "account_id": ledger.snapshot()["account_id"], "state": ledger.snapshot(),
        "session": runtime._session_store.load(), "imports": imports,
        "dependencies": dependencies, "dependency_roots": [str(root) for root in dependency_roots],
        "receipt_count": len(data["receipts"]), "stop_preserved": True,
        "source_probe": source_probe,
        "network_attempts": network_attempts,
        "classification": "SOURCE/CONTROLLED/RECOVERY"}
lease_probe_key = "controlled-post-recovery-without-lease"
lease_probe_terms = OrderTerms(
    instrument_id=canonical_instrument_identity("688001.SH"), side="BUY", quantity=1,
    target_date=data["calendar"][0], decision_at=f"{data['calendar'][0]}T14:00:00+08:00",
    knowledge_cutoff=f"{data['calendar'][0]}T14:00:00+08:00", policy_id=policy.policy_id,
    calendar_id=data["calendar_id"], strategy_id="controlled-recovery-lease-probe", limit_price="1.00",
)
try:
    ledger.accept(lease_probe_key, data["state"]["version"], lease_probe_terms)
except LedgerError as exc:
    lease_probe = {"code": exc.code}
    assert exc.code == "PROFILE_LEASE_NOT_OWNER"
else:
    raise AssertionError("closed profile Lease must refuse a new Ledger command")
with ProfileLease.acquire(profile) as verification_lease:
    verification_store = PaperLedgerStore(
        Path(data["ledger"]), policies={policy.policy_id: policy},
        calendars={data["calendar_id"]: tuple(data["calendar"])},
        profile_lease=verification_lease, clock=forbidden,
    )
    assert verification_store.snapshot() == data["state"]
    assert verification_store.command_receipt(lease_probe_key)["status"] == "ABSENT"
recovery_output["lease_probe"] = lease_probe
print(json.dumps(recovery_output, ensure_ascii=False))
'''
        result = subprocess.run(
            [sys.executable, "-B", "-c", child_code, str(input_path)],
            cwd=Path(__file__).resolve().parents[1], env=child_env,
            capture_output=True, text=True, encoding="utf-8", timeout=60,
        )
        (tmp_path / "new-process-stdout.log").write_text(result.stdout, encoding="utf-8")
        (tmp_path / "new-process-stderr.log").write_text(result.stderr, encoding="utf-8")
        assert result.returncode == 0, result.stderr
        recovery = json.loads(result.stdout)
        assert recovery["pid"] != os.getpid()
        assert recovery["state"] == stopped_state
        assert recovery["session"] == json.loads(json.dumps(stopped_session))
        assert recovery["imports"] and recovery["stop_preserved"] is True
        assert recovery["account_id"] == "phase-v2-controlled-account"
        assert recovery["source_probe"]["code"] == "PHASE_SELECTION_RESOLVER_NOT_READY"
        assert recovery["lease_probe"]["code"] == "PROFILE_LEASE_NOT_OWNER"
        assert recovery["network_attempts"] == []
        for imported in recovery["imports"].values():
            assert hashlib.sha256(Path(imported["path"]).read_bytes()).hexdigest() == imported["sha256"]
            resolved = Path(imported["path"]).resolve()
            assert resolved == (candidate_root / "src").resolve() or (candidate_root / "src").resolve() in resolved.parents
        for dependency in recovery["dependencies"].values():
            assert hashlib.sha256(Path(dependency["path"]).read_bytes()).hexdigest() == dependency["sha256"]
            resolved = Path(dependency["path"]).resolve()
            assert any(resolved == Path(root).resolve() or Path(root).resolve() in resolved.parents
                       for root in recovery["dependency_roots"])
        assert list(child_cache.iterdir()) == []
        parent_imports = {}
        parent_dependencies = {}
        candidate_src = (candidate_root / "src").resolve()
        for name, module in tuple(sys.modules.items()):
            module_path = getattr(module, "__file__", None)
            if name.startswith("aq_next") and module_path and Path(module_path).is_file():
                resolved = Path(module_path).resolve()
                assert resolved == candidate_src or candidate_src in resolved.parents, (name, resolved)
                parent_imports[name] = {"path": str(resolved),
                    "sha256": hashlib.sha256(resolved.read_bytes()).hexdigest()}
            elif module_path and Path(module_path).is_file():
                resolved = Path(module_path).resolve()
                if any(resolved == Path(root).resolve() or Path(root).resolve() in resolved.parents
                       for root in dependency_roots):
                    parent_dependencies[name] = {"path": str(resolved),
                        "sha256": hashlib.sha256(resolved.read_bytes()).hexdigest()}
        assert {"aq_next.execution.coordinator", "aq_next.persistence.ledger",
                "aq_next.paper_session"}.issubset(parent_imports)
        for dependency in parent_dependencies.values():
            resolved = Path(dependency["path"]).resolve()
            assert any(resolved == Path(root).resolve() or Path(root).resolve() in resolved.parents
                       for root in dependency_roots)
        (tmp_path / "parent-import-provenance.json").write_text(json.dumps({
            "pid": os.getpid(), "child_pid": recovery["pid"],
            "candidate_root": str(candidate_root.resolve()),
            "candidate_src": str(candidate_src),
            "imports": parent_imports, "dependencies": parent_dependencies,
            "dependency_roots": dependency_roots,
            "child_external_pycache": str(child_cache.resolve()),
            "child_external_pycache_after_exit": sorted(str(p) for p in child_cache.rglob("*")),
            "child_external_pycache_status": "EMPTY",
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        (tmp_path / "new-process-recovery.json").write_text(json.dumps(recovery, indent=2), encoding="utf-8")
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_original_close_rejects_concurrent_fill_after_typed_valuation(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    """A real concurrent Ledger fill invalidates a typed CLOSE plan at commit."""
    import test_paper_phase_order_v2_consumer as event_fixture

    close_instrument = "600000.SH"
    concurrent_instrument = "688001.SH"
    runtime, coordinator, store, clock, policy, _initial, _calls, _key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path),
        "CLOSE_AUCTION", close_instrument, initial_weight=500, with_session=True,
        extra_instruments=(concurrent_instrument,),
    )
    payload = runtime._controlled_test_snapshot_payload
    primary_id = payload["instruments"][0]["instrument_id"]
    concurrent_id = canonical_instrument_identity(concurrent_instrument)
    payload["instruments"].append(dict(
        payload["instruments"][0], instrument_id=concurrent_id,
        symbol=concurrent_instrument, exchange="SSE",
    ))
    for collection in ("raw", "research_adjusted"):
        extra_rows = [
            dict(row, instrument_id=concurrent_id)
            for row in payload["prices"][collection]
            if row["instrument_id"] == primary_id
        ]
        payload["prices"][collection].extend(extra_rows)
    for collection in ("financials", "event_responses"):
        extra_rows = [
            dict(row, instrument_id=concurrent_id)
            for row in payload[collection]
            if row["instrument_id"] == primary_id
        ]
        payload[collection].extend(extra_rows)
    # This payload now has a distinct instrument universe from the original
    # runtime fixture snapshot already imported by _profile.
    payload["revision_id"] = "stage10-two-instrument-r1"

    concurrent_snapshot = _controlled_snapshot_for(
        runtime, TARGET, "CLOSE_AUCTION", previous_trading_day="2026-09-11",
    )
    concurrent_result = runtime.research_snapshot(
        concurrent_snapshot, task_id="controlled-concurrent-buy-688001",
        symbols=(concurrent_instrument,), mode="PAPER",
        expires_at=datetime.fromisoformat(f"{TARGET}T15:29:00+08:00"),
    )
    _, concurrent_key = _bind_source(
        coordinator, store, clock, policy, concurrent_result, None,
        "CLOSE_AUCTION", concurrent_instrument,
    )
    accepted = runtime.accept_intent(
        concurrent_result, instrument_id=concurrent_result.intents[0].instrument_id,
        target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
    )
    assert accepted["state"] == "ACCEPTED"
    concurrent_order_id = accepted["order_id"]
    after_accept = store.snapshot()
    assert after_accept["account_id"] == "phase-v2-controlled-account"
    assert not any(
        lot["instrument_id"] == concurrent_id and lot["quantity"] > 0
        for lot in after_accept["lots"]
    )

    close_snapshot = _controlled_snapshot_for(
        runtime, TARGET, "CLOSE_AUCTION", previous_trading_day="2026-09-11",
    )
    close_result = runtime.research_snapshot(
        close_snapshot, task_id="controlled-close-race-old-plan",
        symbols=(close_instrument,), mode="PAPER",
        expires_at=datetime.fromisoformat(f"{TARGET}T15:29:00+08:00"),
    )
    _, close_key = _bind_source(
        coordinator, store, clock, policy, close_result, None,
        "CLOSE_AUCTION", close_instrument,
    )
    expected_version = runtime._result_expected_versions[close_result.result_id]
    assert expected_version == after_accept["version"]
    close_owner_state = coordinator._phase_selection_resolver._controlled_test_close_valuation_state
    revalidations_before_accept = close_owner_state["revalidations"]
    original_accept = store.accept
    race = {}
    fill_key = "controlled-race-concurrent-fill-688001"

    def accept_after_concurrent_fill(*args, **kwargs):
        command_key = args[0] if args else kwargs["key"]
        if command_key == close_key:
            assert not race
            plan_scope = coordinator._automatic_weight_plan_inputs.value
            plan = json.loads(plan_scope.plan_body)
            assert plan["expected_version"] == expected_version
            assert plan["valuation"]["schema"] == "AQN-PAPER-CLOSE-AUCTION-VALUATION/1"
            old_mark_ids = {
                row["instrument_id"] for row in plan["valuation"]["marks"]
            }
            assert concurrent_id not in old_mark_ids
            assert close_owner_state["revalidations"] > revalidations_before_accept

            market, _registry, source_calls = event_fixture._market(store, clock)
            base = event_fixture._resolve_empty(
                market, store, concurrent_order_id, clock, "CLOSE_AUCTION",
            )
            resolution, rights = event_fixture._controlled_resolution(
                monkeypatch, {}, base, quantity=10000,
            )
            before_fill = store.snapshot()
            fill = runtime.confirm_phase_order_v2(
                command_key=fill_key, order_id=concurrent_order_id,
                resolution=resolution,
            )
            rights["active"] = False
            after_fill = store.snapshot()
            held_ids = {
                lot["instrument_id"] for lot in after_fill["lots"]
                if lot["quantity"] > 0
            }
            assert fill["state"] == "FILLED"
            assert after_fill["version"] == before_fill["version"] + 1
            assert concurrent_id in held_ids
            assert canonical_instrument_identity(close_instrument) not in held_ids
            assert concurrent_id not in old_mark_ids
            assert held_ids.isdisjoint(old_mark_ids)
            assert after_fill["version"] == expected_version + 1
            assert source_calls == []
            race.update(
                expected_version=expected_version,
                ledger_version_after_concurrent_fill=after_fill["version"],
                typed_registry_revalidations=close_owner_state["revalidations"],
                old_plan_mark_ids=sorted(old_mark_ids),
                concurrent_fill=fill,
                concurrent_fill_command_status=store.command_receipt(fill_key)["status"],
                concurrent_accept_command_status=store.command_receipt(concurrent_key)["status"],
                state_after_concurrent_fill=after_fill,
                held_ids_after_concurrent_fill=sorted(held_ids),
            )
        return original_accept(*args, **kwargs)

    monkeypatch.setattr(store, "accept", accept_after_concurrent_fill)
    with pytest.raises(LedgerError, match="VERSION_CONFLICT"):
        runtime.accept_intent(
            close_result, instrument_id=close_result.intents[0].instrument_id,
            target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID,
        )

    final_state = store.snapshot()
    assert race
    assert final_state == race["state_after_concurrent_fill"]
    assert final_state["account_id"] == "phase-v2-controlled-account"
    assert store.command_receipt(close_key)["status"] == "ABSENT"
    assert store.command_receipt(concurrent_key)["status"] != "ABSENT"
    assert store.command_receipt(fill_key)["status"] != "ABSENT"
    assert not any(
        order["terms"]["instrument_id"] == canonical_instrument_identity(close_instrument)
        for order in final_state["orders"].values()
    )
    (tmp_path / "stage10-close-ledger-race.json").write_text(json.dumps({
        "classification": "CONTROLLED",
        "source_revalidated_before_concurrent_fill": race["typed_registry_revalidations"],
        "old_plan_expected_version": race["expected_version"],
        "ledger_version_after_concurrent_fill": race["ledger_version_after_concurrent_fill"],
        "version_delta_from_old_plan": race["ledger_version_after_concurrent_fill"] - race["expected_version"],
        "old_plan_marks": race["old_plan_mark_ids"],
        "concurrent_fill_command_status": race["concurrent_fill_command_status"],
        "concurrent_accept_command_status": race["concurrent_accept_command_status"],
        "concurrent_held_instrument_ids": race["held_ids_after_concurrent_fill"],
        "stale_mark_coverage_excludes_new_holdings": True,
        "old_close_command_status": store.command_receipt(close_key)["status"],
        "final_version": final_state["version"],
        "final_account_id": final_state["account_id"],
        "rejected_as": "VERSION_CONFLICT",
    }, ensure_ascii=False, indent=2), encoding="utf-8")


def test_original_auto_empty_source_refuses_without_order_or_source_read(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path),
        "OPEN_AUCTION", "600000.SH", source_failure="empty",
    )
    before = store.snapshot()
    with pytest.raises(LedgerError, match="PHASE_SUBMISSION_SOURCE_NOT_READY"):
        runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
                              target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    assert store.snapshot() == before
    assert store.command_receipt(key)["status"] == "ABSENT"
    assert calls.reader == calls.preflight == calls.revalidate == 0
    assert runtime._automatic_phase_intent_inputs.__dict__ == {}


def test_original_automatic_close_without_typed_owner_still_refuses(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    from aq_next.runtime import ApplicationRuntimeError

    with pytest.raises(ApplicationRuntimeError, match="CLOSE_AUCTION_VALUATION_RESOLUTION_NOT_CURRENT"):
        _profile(
            tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path),
            "CLOSE_AUCTION", "600000.SH", source_failure="missing_close",
        )
