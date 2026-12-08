"""CONTROLLED CLOSE/1 Runtime and Coordinator consumers; no provider or trade."""
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from threading import Lock, local
from types import SimpleNamespace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.equity_disclosures import DisclosureProviderContract
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_valuation import (
    CLOSE_AUCTION_SCHEMA,
    CloseAuctionValuationRequest,
    validate_issued_close_auction_valuation,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import ClockReading, canonical
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from test_close_auction_valuation import _payload_for
from test_paper_phase_evidence_v1 import FakeAdapter, make_provider
import test_paper_phase_selection_source as selection_fixture
import test_phase_valuation_runtime_consumer as runtime_fixture


DAY = "2026-09-14"
ACCOUNT = runtime_fixture.ACCOUNT
HELD = runtime_fixture.HELD
TARGET = runtime_fixture.TARGET
RIGHTS = selection_fixture.HASH_E
CONTEXT = selection_fixture.HASH_D
MANIFEST = "b" * 64


def _at(hhmmss):
    return datetime.fromisoformat(f"{DAY}T{hhmmss}+08:00")


def _controlled_close_registry(
    *, policy_digest, scope_digest, account_id=ACCOUNT, version=2,
    symbols=(HELD, TARGET), max_quote_age_s=30, mutate=None,
    selection_context=None,
):
    adapter = FakeAdapter()
    authority = DisclosureProviderContract(
        provider_contract_id="phase.provider.contract", adapter_type=FakeAdapter, adapter=adapter,
        read_evidence=lambda ref: None, read_artifact=lambda ref, digest: None,
        extract_text=lambda value: value.decode(), extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=lambda reading, digest: None,
    )
    selection_preparation = selection_context[0] if selection_context is not None else None
    selection_source_context = selection_context[1] if selection_context is not None else None

    def selection_reader(request):
        assert request == selection_preparation
        return selection_source_context

    base_contract = replace(
        make_provider(adapter), acquisition_authority=authority,
        phase_ids=("CLOSE_AUCTION",), exchanges=("SSE", "SZSE"),
        read_phase_selection_context=selection_reader if selection_context is not None else None,
    )
    owner_identity, resources_identity, clock_identity = object(), object(), object()
    state = {"reads": 0, "revalidations": 0, "preflights": 0}

    def evidence_preflight(request):
        state["preflights"] += 1
        if (request.account_id != account_id or request.ledger_version != version
                or request.instrument_ids != tuple(symbols)):
            raise ValueError("controlled request scope mismatch")
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest,
            owner_identity=owner_identity,
            resources_owner_identity=resources_identity,
            clock_owner_identity=clock_identity,
            configuration_digest=policy_digest,
            resource_binding_digest=request.resources_scope_digest,
            source_use_rights_digest=RIGHTS,
            source_context_digest=CONTEXT,
            clock_binding_digest=request.phase_manifest_digest,
            source_generation=2, owner_generation=3, rights_generation=4,
            revocation_generation=5, risk_max_quote_age_s=max_quote_age_s,
            valid_from=request.requested_at.lower.isoformat(),
            valid_until=_at("14:59:59.999999").isoformat(),
        )

    def read_close(request, owner_state, *, deadline):
        assert type(deadline) is float
        state["reads"] += 1
        payload = _payload_for(request, owner_state)
        payload["provider_id"] = base_contract.provider_id
        payload["provider_contract_id"] = base_contract.provider_contract_id
        if mutate is not None:
            mutate(payload)
        return payload

    def revalidate_close(request, payload, owner_state):
        state["revalidations"] += 1
        return evidence_preflight(request)

    evidence_registry = phase._controlled_phase_evidence_registry_for_tests(
        base_contract, acquisition_authority=authority, owner_identity=owner_identity,
        source_clock=lambda: (_ for _ in ()).throw(AssertionError("controlled path read source clock")),
        preflight=lambda request: None, validate_source=lambda *args: None,
        revalidate=lambda *args: None, revoke=lambda capability: None,
        preflight_close_auction_valuation=evidence_preflight,
        read_close_auction_valuation=read_close,
        revalidate_close_auction_valuation=revalidate_close,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    if selection_context is None:
        return evidence_registry, state

    preparation = selection_preparation
    context = selection_source_context
    selection_registry = phase._controlled_phase_selection_registry_for_tests(
        base_contract, owner_identity=owner_identity,
        preflight=lambda request: phase._controlled_phase_selection_owner_state_for_tests(
            preparation_request_digest=request.request_digest,
            owner_identity=owner_identity,
            resources_owner_identity=resources_identity,
            clock_owner_identity=clock_identity,
            configuration_digest=policy_digest,
            resources_scope_digest=request.resources_scope_digest,
            policy_digest=request.policy_digest,
            phase_manifest_digest=request.phase_manifest_digest,
            source_use_rights_digest=RIGHTS,
            source_context_digest=None,
            clock=context.market_context.clock,
            trusted_clock_digest=phase._phase_selection_clock_digest(context.market_context.clock),
            clock_binding_digest=request.phase_manifest_digest,
            calibration_generation=2, source_generation=2, provider_generation=2,
            owner_generation=3, rights_generation=4, revocation_generation=5,
            valid_from=_at("14:57:00").isoformat(),
            valid_until=_at("14:59:59.999999").isoformat(),
        ),
        revalidate=lambda prep, request, source_context, issued: issued,
        revoke=lambda capability: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    # Use one exact provider-contract object and Registry identity for both
    # existing selection and new CLOSE valuation owner bindings.
    entry = phase._PhaseSelectionCatalogEntry(
        provider_contract=base_contract,
        owner=selection_registry._selection_entry.owner,
        evidence_owner=evidence_registry._evidence_entry.evidence_owner,
        _token=phase._CONTROLLED_TEST_TOKEN,
    )
    selection_registry._contracts = (base_contract,)
    selection_registry._selection_entry = entry
    selection_registry._evidence_entry = entry
    selection_registry._is_controlled_evidence_registry = True
    state["combined_registry"] = selection_registry
    return selection_registry, state


def _runtime_for_close(*, max_quote_age_s=30, mutate=None, empty_registry=False):
    moment = _at("14:58:00")
    clock = runtime_fixture._Clock(moment)
    ledger = runtime_fixture._Ledger(clock)
    policy, _ = runtime_fixture._policy_and_manifest()
    scope_reader = runtime_fixture._ScopeReader()
    policy_digest = __import__("hashlib").sha256(canonical(policy.manifest()).encode()).hexdigest()
    if empty_registry:
        registry = phase.PhaseEvidenceProviderRegistry()
        source_state = {"reads": 0, "revalidations": 0}
    else:
        registry, source_state = _controlled_close_registry(
            policy_digest=policy_digest, scope_digest=scope_reader.digest,
            symbols=tuple(sorted((HELD, TARGET))), max_quote_age_s=max_quote_age_s,
            mutate=mutate,
        )
    owner = ObservedPaperMarketData(
        ("600000.SH", "688001.SH"), clock, phase_evidence_registry=registry,
    )
    runtime = object.__new__(ApplicationRuntime)
    runtime._ledger = ledger
    runtime._coordinator = None
    runtime._snapshot_store = object()
    runtime.profile_lease = object()
    runtime._phase_valuation_binding = None
    runtime._phase_valuation_run = local()
    runtime._phase_valuation_display_lock = Lock()
    runtime._phase_valuation_display_result = None
    runtime._valuation_resolver = lambda *_args: (_ for _ in ()).throw(AssertionError("legacy resolver used"))
    runtime._verify_issued_snapshot = lambda snap: None
    coordinator = SimpleNamespace(
        _phase_selection_resolver=owner,
        _phase_selection_resources_scope_digest=scope_reader,
    )
    runtime._coordinator = coordinator
    owner._runtime = runtime
    resources = SimpleNamespace(
        snapshot_store=runtime._snapshot_store,
        snapshot_resolver=owner.snapshot,
        ledger_clock=clock,
    )
    application = SimpleNamespace(
        _runtime=runtime, _profile_lease=runtime.profile_lease,
        _spec=SimpleNamespace(policy=policy),
    )
    runtime._bind_phase_valuation_consumer(application, resources, owner, scope_reader)
    snapshot = runtime_fixture._snapshot(moment)
    return runtime, owner, registry, source_state, snapshot, clock, policy, scope_reader


def test_runtime_close_uses_complete_held_plus_target_set_and_exposes_only_valuation_evidence():
    runtime, _owner, registry, source_state, snapshot, _clock, _policy, _scope = _runtime_for_close()
    entries, refs = runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    assert len(entries) == len(refs) == 1
    context = runtime._phase_valuation_run.context
    assert type(context["request"]) is CloseAuctionValuationRequest
    assert context["request"].instrument_ids == tuple(sorted((HELD, TARGET)))
    assert context["value"]["schema"] == CLOSE_AUCTION_SCHEMA
    assert context["value"]["instrument_ids"] == [HELD, TARGET]
    value = entries[0]["value"]
    assert value["mark_price_kind"] == "CLOSE_AUCTION_INDICATIVE_REFERENCE"
    assert value["mark_source_phase"] == "CLOSE_AUCTION"
    assert value["mark_finality_state"] == "PRE_FINAL"
    assert value["mark_use"] == "VALUATION_ONLY"
    assert "price" not in value and "cash" not in value and "quantity" not in value
    assert context["result"].capability._registry is registry
    assert source_state["reads"] == 1


def test_runtime_close_revalidates_fixed_expiry_without_legacy_fallback():
    runtime, _owner, _registry, source_state, snapshot, clock, _policy, _scope = _runtime_for_close(
        max_quote_age_s=120,
    )
    runtime._weighted_position_evidence(
        snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
        state=runtime._ledger.snapshot(), target_date=DAY,
    )
    context = runtime._phase_valuation_run.context
    initial_expiry = context["result"].payload["valid_until"]
    clock.reading = ClockReading(_at("14:58:50"), _at("14:58:50"), clock.reading.origin)
    runtime._assert_phase_valuation_current(snapshot, context=context)
    assert context["result"].payload["valid_until"] == initial_expiry
    clock.reading = ClockReading(_at("14:59:01"), _at("14:59:01"), clock.reading.origin)
    with pytest.raises(ApplicationRuntimeError, match="CLOSE_AUCTION_VALUATION_EXPIRED"):
        runtime._assert_phase_valuation_current(snapshot, context=context)
    assert source_state["reads"] == 1
    assert source_state["revalidations"] >= 2


def test_runtime_close_rejects_stale_source_as_of_under_same_risk_age_without_fallback():
    def make_stale(payload):
        payload["marks"][0]["source_as_of"] = _at("14:57:00").isoformat()
        payload["marks"][0]["publisher_available_at"] = _at("14:57:01").isoformat()
        payload["marks"][0]["acquired_at"] = _at("14:57:02").isoformat()

    runtime, _owner, _registry, source_state, snapshot, _clock, _policy, _scope = _runtime_for_close(
        max_quote_age_s=30, mutate=make_stale,
    )
    with pytest.raises(ApplicationRuntimeError, match="CLOSE_AUCTION_VALUATION_RESOLUTION_NOT_CURRENT"):
        runtime._weighted_position_evidence(
            snapshot, (TARGET,), now=snapshot.knowledge_cutoff,
            state=runtime._ledger.snapshot(), target_date=DAY,
        )
    assert source_state["reads"] == 1
    assert not getattr(runtime._phase_valuation_run, "context", None)


def test_coordinator_binds_close_resolution_to_same_prepared_selection_registry():
    monkeypatch = pytest.MonkeyPatch()
    monkeypatch.setattr(selection_fixture, "DAY", DAY)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")
    try:
        policy, block = runtime_fixture._policy_and_manifest()
        policy_digest = __import__("hashlib").sha256(canonical(policy.manifest()).encode()).hexdigest()
        scope = "3" * 64
        preparation = phase.PhaseOrderSelectionPreparationRequest(
            schema_id=phase.PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
            action_kind="AUTOMATIC", account_id=ACCOUNT, order_id="order.controlled.close",
            expected_ledger_version=2, instrument_id=TARGET, target_date=DAY,
            candidate_phase_id="CLOSE_AUCTION", order_kind="LIMIT",
            policy_digest=policy_digest, phase_manifest_digest=block.manifest_digest,
            resources_scope_digest=scope,
        )
        context = selection_fixture._context(preparation, hhmmss="14:58:00")
        context = replace(context, provider_contract_id="phase.provider.contract")
        registry, _state = _controlled_close_registry(
            policy_digest=policy_digest, scope_digest=scope,
            symbols=tuple(sorted((HELD, TARGET))), selection_context=(preparation, context),
        )
        prepared = registry.prepare_phase_order_selection_context(preparation)
        request = CloseAuctionValuationRequest(
            ACCOUNT, 2, tuple(sorted((HELD, TARGET))), DAY, "CLOSE_AUCTION",
            policy_digest, block.manifest_digest, scope,
            ClockReading(_at("14:58:00"), _at("14:58:00"), "CONTROLLED_TRUSTED_CLOCK"),
        )
        resolution = registry.issue_close_auction_valuation(request)
        marks = PaperCoordinator._bound_close_auction_valuation(
            object.__new__(PaperCoordinator), resolution, prepared, request.requested_at,
            exact_request=request,
        )
        assert marks["schema"] == CLOSE_AUCTION_SCHEMA
        assert marks["instrument_ids"] == [HELD, TARGET]
        assert marks["marks"][0]["finality_state"] == "PRE_FINAL"
        assert prepared.context.official_close is None
        assert validate_issued_close_auction_valuation(
            resolution, request, request.requested_at,
        )["phase_id"] == "CLOSE_AUCTION"
    finally:
        monkeypatch.undo()
