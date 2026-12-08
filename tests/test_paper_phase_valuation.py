"""SOURCE/CONTROLLED dated references; no real source or model qualification."""
from dataclasses import replace
from datetime import datetime, timedelta
from decimal import Decimal
import copy
import hashlib
import json
from types import SimpleNamespace

import pytest
import aq_next.data.paper_phase_evidence as phase
from aq_next.data.equity_disclosures import DisclosureProviderContract
from aq_next.data.paper_phase_valuation import (
    SCHEMA, PhaseValuationRequest, PhaseValuationError, PhaseValuationResult,
    validate_phase_valuation_payload, validate_issued_valuation,
)
from aq_next.persistence.ledger import ClockReading, canonical
from test_paper_phase_evidence_v1 import make_provider, FakeAdapter

DAY = "2026-09-14"
PREVIOUS = "2026-09-11"
A, B, C = "a" * 64, "b" * 64, "c" * 64


def request_for(phase_id="FIXED_PRICE_MATCH", symbols=("CN.SH.600000",)):
    moment = datetime.fromisoformat(f"{DAY}T{'09:18:00' if phase_id == 'OPEN_AUCTION' else '15:07:00'}+08:00")
    return PhaseValuationRequest("account.controlled", 2, symbols, DAY, phase_id, A, B, "3" * 64,
                                 ClockReading(moment, moment, "CONTROLLED_CLOCK"))


def payload_for(request, *, price="10.00"):
    at = request.requested_at.lower
    previous = PREVIOUS if request.target_date == DAY else (at.date() - timedelta(days=1)).isoformat()
    reference_date = previous if request.phase_id == "OPEN_AUCTION" else request.target_date
    event = f"{reference_date}T15:00:00+08:00"
    return dict(schema=SCHEMA, request_digest=request.request_digest,
                account_id=request.account_id, ledger_version=request.ledger_version,
                instrument_ids=list(request.instrument_ids), target_date=request.target_date, phase_id=request.phase_id,
                provider_id="phase.provider", provider_contract_id="phase.provider.contract",
                clock_origin=request.requested_at.origin, verified_at=at.isoformat(),
                valid_until=(at + timedelta(seconds=120)).isoformat(), source_use_rights_digest=B,
                source_context_digest=C,
                marks=[dict(instrument_id=s, price=price, price_basis="RAW",
                            price_kind="PREVIOUS_CLOSE" if request.phase_id == "OPEN_AUCTION" else "OFFICIAL_CLOSE",
                            provider_id="phase.provider", event_time=event, reference_date=reference_date,
                            previous_trading_date=previous if request.phase_id == "OPEN_AUCTION" else None,
                            available_at=event, raw_row_digest=A, status="TRADABLE", status_digest=B,
                            corporate_actions_digest=C, corporate_actions_status="NO_UNAPPLIED_ACTIONS",
                            coverage_start=event, coverage_end=at.isoformat()) for s in request.instrument_ids])


def controlled_registry(*, mutate=None, price="10.00", selection=None, source_guard=None):
    adapter = FakeAdapter()
    authority = DisclosureProviderContract(
        provider_contract_id="phase.provider.contract", adapter_type=FakeAdapter, adapter=adapter,
        read_evidence=lambda ref: None, read_artifact=lambda ref, digest: None,
        extract_text=lambda value: value.decode(), extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=lambda reading, digest: None,
    )
    contract = replace(make_provider(adapter), acquisition_authority=authority, exchanges=("SSE", "SZSE"))
    owner_id, resource_id, clock_id = object(), object(), object()
    if selection is not None:
        original_owner = selection._selection_entry.owner
        original = original_owner.provider_contract
        authority = replace(authority, provider_contract_id=original.provider_contract_id,
                            adapter_type=original.adapter_type, adapter=original.adapter)
        contract = replace(original, acquisition_authority=authority)
        owner_id = resource_id = clock_id = original_owner.owner_identity
        selection = phase._controlled_phase_selection_registry_for_tests(
            contract, owner_identity=owner_id, preflight=original_owner.preflight,
            revalidate=original_owner.revalidate, revoke=original_owner.revoke,
            _test_token=phase._CONTROLLED_TEST_TOKEN,
        )
    state = {"rights": 1, "revoked": False, "reads": 0, "revalidates": 0,
             "source_guard": source_guard}

    def assert_source_enabled():
        if source_guard is not None and source_guard.get("disabled") is True:
            raise AssertionError("receipt replay must not read or revalidate phase source")

    def preflight(request):
        assert_source_enabled()
        if state["revoked"]:
            raise PhaseValuationError("CONTROLLED_RIGHTS_REVOKED")
        if selection is None:
            profile = {
                "configuration_digest": A,
                "source_use_rights_digest": B,
                "clock_binding_digest": A,
                "source_generation": 1,
                "owner_generation": 1,
                "rights_generation": 1,
                "revocation_generation": 0,
                "source_context_digest": C,
            }
        else:
            # Runtime valuation is requested during research, before the
            # Coordinator prepares selection. Derive this controlled valuation
            # owner's state from the same fixture contract and shared owner
            # identity without reading any prepared selection capability.
            import test_paper_phase_selection_source as selection_fixture

            profile = {
                "configuration_digest": selection_fixture.HASH_G,
                "source_use_rights_digest": selection_fixture.HASH_E,
                "clock_binding_digest": selection_fixture.HASH_F,
                "source_generation": 2,
                "owner_generation": 3,
                "rights_generation": 4,
                "revocation_generation": 5,
                "source_context_digest": selection_fixture.HASH_D,
            }
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest, owner_identity=owner_id,
            resources_owner_identity=resource_id, clock_owner_identity=clock_id,
            configuration_digest=profile["configuration_digest"],
            resource_binding_digest=request.resources_scope_digest,
            source_use_rights_digest=profile["source_use_rights_digest"],
            source_context_digest=profile["source_context_digest"],
            clock_binding_digest=profile["clock_binding_digest"],
            source_generation=profile["source_generation"],
            owner_generation=profile["owner_generation"],
            rights_generation=profile["rights_generation"] + state["rights"] - 1,
            revocation_generation=profile["revocation_generation"],
            valid_from=request.requested_at.lower.isoformat(),
            valid_until=(request.requested_at.upper + timedelta(seconds=120)).isoformat(),
        )

    def read(request, owner_state, *, deadline):
        assert_source_enabled()
        assert isinstance(deadline, float)
        state["reads"] += 1
        value = payload_for(request, price=price)
        value["provider_id"] = contract.provider_id
        value["provider_contract_id"] = contract.provider_contract_id
        value["source_use_rights_digest"] = owner_state.source_use_rights_digest
        value["source_context_digest"] = owner_state.source_context_digest
        for mark in value["marks"]:
            mark["provider_id"] = contract.provider_id
        if mutate:
            mutate(value)
        return value

    def revalidate(request, payload, issued):
        assert_source_enabled()
        state["revalidates"] += 1
        return preflight(request)

    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract, acquisition_authority=authority, owner_identity=owner_id,
        source_clock=lambda: (_ for _ in ()).throw(AssertionError("no acquisition in local validation")),
        preflight=lambda request: None, validate_source=lambda *args: None,
        revalidate=lambda *args: None, revoke=lambda capability: None,
        preflight_valuation=preflight, read_valuation=read, revalidate_valuation=revalidate,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    if selection is not None:
        # One original registry and exact same source-owner identity for both
        # selection and valuation. Private factory remains CONTROLLED only.
        entry = phase._PhaseSelectionCatalogEntry(
            provider_contract=contract, owner=selection._selection_entry.owner,
            evidence_owner=registry._evidence_entry.evidence_owner, _token=phase._CONTROLLED_TEST_TOKEN)
        selection._selection_entry = selection._evidence_entry = entry
        selection._is_controlled_evidence_registry = True
        registry = selection
    return registry, state


class ControlledValuationFacade:
    """Test-only façade over the original selection and evidence registry APIs."""
    def __init__(self, selection, *, price="10.00"):
        self.registry, self.state = controlled_registry(price=price, selection=selection)
        self.selection = self.registry

    def __getattr__(self, name):
        return getattr(self.selection, name)

    def phase_valuation_marks(self, request):
        return self.registry.issue_phase_valuation(request)


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "FIXED_PRICE_MATCH"])
def test_controlled_full_portfolio_references_preserve_historical_times(phase_id):
    request = request_for(phase_id, ("CN.SH.600000", "CN.SZ.000001"))
    registry, state = controlled_registry()
    result = registry.issue_phase_valuation(request)
    value = validate_issued_valuation(result, request.requested_at)
    assert result.evidence_class == "CONTROLLED"
    assert value["instrument_ids"] == list(request.instrument_ids)
    assert all(row["event_time"].endswith("T15:00:00+08:00") for row in value["marks"])
    assert all(row["event_time"] != value["verified_at"] for row in value["marks"])
    assert state["reads"] == 1
    value["marks"][0]["price"] = "999.00"
    assert result.as_dict()["marks"][0]["price"] == "10.00"
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


@pytest.mark.parametrize("change", [
    lambda x: x.update(ledger_version=True),
    lambda x: x.update(account_id="another"),
    lambda x: x.update(phase_id="OPEN_AUCTION"),
    lambda x: x.update(request_digest="0" * 64),
    lambda x: x.update(clock_origin="foreign"),
    lambda x: x.update(extra=True),
    lambda x: x["marks"].pop(),
    lambda x: x["marks"].append(copy.deepcopy(x["marks"][0])),
    lambda x: x["marks"][0].update(price="NaN"),
    lambda x: x["marks"][0].update(price="-1"),
    lambda x: x["marks"][0].update(price="10.001"),
    lambda x: x["marks"][0].update(price_basis="ADJUSTED"),
    lambda x: x["marks"][0].update(price_kind="RECENT_TRADE"),
    lambda x: x["marks"][0].update(event_time=f"{DAY}T15:07:00+08:00"),
    lambda x: x["marks"][0].update(available_at=f"{DAY}T15:08:00+08:00"),
    lambda x: x["marks"][0].update(status="UNKNOWN"),
    lambda x: x["marks"][0].update(status="SUSPENDED"),
    lambda x: x["marks"][0].update(corporate_actions_status="UNKNOWN"),
    lambda x: x["marks"][0].update(corporate_actions_digest=None),
    lambda x: x["marks"][0].update(coverage_end=f"{DAY}T15:06:00+08:00"),
    lambda x: x["marks"][0].update(raw_row_digest="x" * 64),
    lambda x: x.update(valid_until=f"{DAY}T15:12:01+08:00"),
    lambda x: x.update(verified_at=f"{DAY}T15:08:00+08:00"),
])
def test_malformed_or_incomplete_owner_reports_never_issue(change):
    registry, _ = controlled_registry(mutate=change)
    with pytest.raises((ValueError, KeyError)):
        registry.issue_phase_valuation(request_for())
    assert registry._issued_phase_valuations == {}


def test_previous_close_requires_exact_owner_verified_previous_trading_day():
    request = request_for("OPEN_AUCTION")
    value = payload_for(request)
    value["marks"][0]["previous_trading_date"] = "2026-09-10"
    with pytest.raises(PhaseValuationError, match="PREVIOUS_CLOSE"):
        validate_phase_valuation_payload(value, request, request.requested_at)


def test_public_catalog_never_invokes_reader_and_forged_result_rejected():
    request = request_for()
    registry = phase.PhaseEvidenceProviderRegistry((make_provider(),))
    with pytest.raises(PhaseValuationError, match="SOURCE_NOT_READY"):
        registry.issue_phase_valuation(request)
    with pytest.raises(PhaseValuationError, match="CAPABILITY_PRIVATE"):
        PhaseValuationResult(request, canonical(payload_for(request)), registry, "SOURCE_QUALIFIED", _token=object())
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        validate_issued_valuation(payload_for(request), request.requested_at)


@pytest.mark.parametrize("change,code", [("rights", "GENERATION_CHANGED"), ("revoked", "RIGHTS_REVOKED"),
                                         ("expiry", "VERIFICATION_STALE"), ("rollback", "BINDING_MISMATCH")])
def test_commit_revalidation_rejects_rights_change_expiry_or_clock_rollback(change, code):
    request = request_for()
    registry, state = controlled_registry()
    result = registry.issue_phase_valuation(request)
    reading = request.requested_at
    if change == "rights":
        state["rights"] += 1
    elif change == "revoked":
        state["revoked"] = True
    else:
        delta = timedelta(seconds=120 if change == "expiry" else -1)
        reading = ClockReading(reading.lower + delta, reading.upper + delta, reading.origin)
    with pytest.raises(PhaseValuationError, match=code):
        validate_issued_valuation(result, reading)
    assert state["reads"] == 1


def test_foreign_registry_and_copied_capability_are_not_current():
    import copy
    request = request_for()
    registry, _ = controlled_registry()
    result = registry.issue_phase_valuation(request)
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        registry.revalidate_phase_valuation(copy.copy(result), request.requested_at)
    other, _ = controlled_registry()
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        other.revalidate_phase_valuation(result, request.requested_at)


def test_original_market_owner_refuses_missing_held_security_before_reader():
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
    request = request_for()
    registry, state = controlled_registry()
    market = ObservedPaperMarketData(("600000.SH", "000001.SZ"), lambda: request.requested_at)
    market._phase_evidence_registry = registry
    market._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: dict(
        account_id=request.account_id, version=request.ledger_version,
        lots=[dict(instrument_id="CN.SZ.000001", quantity=100)])))
    with pytest.raises(PaperMarketDataError, match="MARK_SET_INVALID"):
        market.phase_valuation_marks(request)
    assert state["reads"] == 0


def _risk_snapshot(request, *, held=True):
    return dict(account_id=request.account_id, version=request.ledger_version,
                cash="1000.00", available_cash="1000.00", initial_cash="2000.00", orders={},
                lots=[dict(instrument_id=request.instrument_ids[0], quantity=100, cost="900.00",
                           sellable_date=request.target_date)] if held else [])


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "FIXED_PRICE_MATCH"])
def test_original_risk_keeps_reference_time_and_revalidates_owner_at_commit(phase_id):
    from aq_next.execution.paper_risk_gate import RiskOrderContext, PaperRiskGate
    request = request_for(phase_id)
    registry, state = controlled_registry()
    result = registry.issue_phase_valuation(request)
    terms = dict(instrument_id=request.instrument_ids[0], target_date=DAY, phase_id=phase_id,
                 side="BUY", quantity=100, limit_price="10.00")
    inputs = RiskOrderContext.capture(_risk_snapshot(request), request.requested_at,
        request=dict(terms=terms, expected_version=request.ledger_version, round_key="controlled.round"),
        policy_version=1, valuation=result.as_dict(), phase_valuation=result)
    assert inputs.facts()["nav"]["nav"] == "2000.00"
    assert inputs.facts()["quote_at"] == result.as_dict()["marks"][0]["event_time"]
    assert inputs.gate(PaperRiskGate(), {"max_quote_age_s": 300}).freshness_provider("quote") is True
    later = ClockReading(request.requested_at.lower + timedelta(seconds=61),
                         request.requested_at.upper + timedelta(seconds=61), request.requested_at.origin)
    with pytest.raises(PhaseValuationError, match="VERIFICATION_STALE"):
        inputs.at_clock(later, quote_max_age_s=60)
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        RiskOrderContext(inputs.body).at_clock(request.requested_at)
    state["revoked"] = True
    with pytest.raises(PhaseValuationError, match="RIGHTS_REVOKED"):
        inputs.at_clock(request.requested_at)


def test_original_risk_rejects_reference_set_without_unheld_target():
    from aq_next.execution.paper_risk_gate import RiskOrderContext
    request = request_for()
    registry, _ = controlled_registry()
    result = registry.issue_phase_valuation(request)
    terms = dict(instrument_id="CN.SZ.000001", target_date=DAY, phase_id=request.phase_id,
                 side="BUY", quantity=100, limit_price="10.00")
    with pytest.raises(PhaseValuationError, match="BINDING_MISMATCH"):
        # ValueError from the original risk boundary is equally a rejection.
        try:
            RiskOrderContext.capture(_risk_snapshot(request), request.requested_at,
                request=dict(terms=terms, expected_version=request.ledger_version, round_key="controlled.round"),
                policy_version=1, valuation=result.as_dict(), phase_valuation=result)
        except ValueError as exc:
            raise PhaseValuationError(str(exc)) from exc


def test_reference_capability_cannot_be_rewritten_after_issuance():
    request = request_for()
    registry, _ = controlled_registry()
    result = registry.issue_phase_valuation(request)
    value = json.loads(result.body)
    value["marks"][0]["price"] = "11.00"
    object.__setattr__(result, "body", canonical(value))
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        validate_issued_valuation(result, request.requested_at)


def test_registered_source_phase_and_exchange_scope_enforced_before_read():
    request = request_for(symbols=("CN.SZ.000001",))
    registry, state = controlled_registry()
    contract = registry._evidence_entry.provider_contract
    object.__setattr__(contract, "exchanges", ("SSE",))
    with pytest.raises(PhaseValuationError, match="SOURCE_SCOPE_MISMATCH"):
        registry.issue_phase_valuation(request)
    assert state["reads"] == 0


@pytest.mark.parametrize("fault", ["policy", "resources", "registry", "legacy", "legacy_result", "legacy_saved_plan"])
def test_original_coordinator_rejects_wrong_scope_or_legacy_reference(
    tmp_path, monkeypatch, isolated_profile_lease_factory, fault,
):
    from test_paper_automatic_phase_coordinator import _profile
    from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET
    from aq_next.persistence.ledger import LedgerError
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path), "OPEN_AUCTION", "600000.SH")
    facade = coordinator._phase_selection_resolver
    if fault == "legacy":
        # Keep the original typed owner bound, but remove its typed valuation
        # method so the Coordinator rejects the legacy-reference path.
        facade.phase_valuation_marks = None
        expected = "PHASE_VALUATION_SOURCE_NOT_READY"
    elif fault == "legacy_result":
        facade.phase_valuation_marks = lambda request: coordinator._valuation_resolver(request.instrument_ids, request.target_date)
        expected = "PHASE_VALUATION_BINDING_MISMATCH"
    elif fault == "legacy_saved_plan":
        original_saved = coordinator._saved_plan
        def legacy_loaded_plan(*args):
            value = original_saved(*args)
            if "terms" in value:
                value = copy.deepcopy(value)
                value["valuation"]["schema"] = "AQN-PAPER-VALUATION-MARKS/1"
            return value
        monkeypatch.setattr(coordinator, "_saved_plan", legacy_loaded_plan)
        expected = "PHASE_VALUATION_REFERENCE_REQUIRED"
    elif fault == "registry":
        foreign, _ = controlled_registry()
        facade.phase_valuation_marks = foreign.issue_phase_valuation
        expected = "PHASE_VALUATION_BINDING_MISMATCH"
    else:
        original = facade.phase_valuation_marks
        field = "policy_digest" if fault == "policy" else "resources_scope_digest"
        facade.phase_valuation_marks = lambda request: original(replace(request, **{field: "f" * 64}))
        expected = "PHASE_VALUATION_BINDING_MISMATCH"
    before = store.snapshot()
    with pytest.raises(LedgerError, match=expected):
        runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
                              target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    assert store.snapshot() == before
    assert store.command_receipt(key)["status"] == "ABSENT"


def test_original_final_risk_commit_rejects_reference_rights_revocation(
    tmp_path, monkeypatch, isolated_profile_lease_factory,
):
    from test_paper_automatic_phase_coordinator import _profile
    from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET
    from aq_next.persistence.ledger import LedgerError
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path), "FIXED_PRICE_MATCH", "600000.SH")
    facade = coordinator._phase_selection_resolver
    original = store.accept
    def revoke_then_accept(*args, **kwargs):
        facade.state["revoked"] = True
        return original(*args, **kwargs)
    monkeypatch.setattr(store, "accept", revoke_then_accept)
    before = store.snapshot()
    with pytest.raises(LedgerError, match="RIGHTS_REVOKED"):
        runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
                              target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    assert store.snapshot() == before
    assert store.command_receipt(key)["status"] == "ABSENT"


@pytest.mark.parametrize("after_read", [False, True])
def test_one_absolute_batch_deadline_rejects_before_or_after_owner_read(monkeypatch, after_read):
    import aq_next.data.paper_phase_valuation as valuation_module
    ticks = iter([0.0, 1.0, 24.0] if after_read else [0.0, 24.0])
    monkeypatch.setattr(valuation_module, "_monotonic", lambda: next(ticks))
    registry, state = controlled_registry()
    with pytest.raises(PhaseValuationError, match="DEADLINE_EXCEEDED"):
        registry.issue_phase_valuation(request_for())
    assert state["reads"] == int(after_read)
    assert registry._issued_phase_valuations == {}


@pytest.mark.parametrize("change_version", [False, True])
def test_original_market_owner_values_all_nine_or_rejects_version_change(change_version):
    from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
    symbols = tuple(f"60000{i}.SH" for i in range(9))
    ids = tuple(f"CN.SH.60000{i}" for i in range(9))
    request = request_for(symbols=ids)
    ledger = dict(account_id=request.account_id, version=request.ledger_version,
                  lots=[dict(instrument_id=s, quantity=100) for s in ids[:-1]])
    def mutate(_):
        if change_version:
            ledger["version"] += 1
    registry, state = controlled_registry(mutate=mutate)
    class Clock:
        def __call__(self):
            return request.requested_at
        def commit_reading(self):
            return request.requested_at
    market = ObservedPaperMarketData(symbols, Clock())
    market._phase_evidence_registry = registry
    market._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: copy.deepcopy(ledger)))
    if change_version:
        with pytest.raises(PaperMarketDataError, match="LEDGER_VERSION_CHANGED"):
            market.phase_valuation_marks(request)
    else:
        result = market.phase_valuation_marks(request)
        assert result.as_dict()["instrument_ids"] == list(ids)
        assert len(result.as_dict()["marks"]) == 9
    assert state["reads"] == 1


def test_controlled_source_label_cannot_be_promoted_by_rewriting_object():
    request = request_for()
    registry, _ = controlled_registry()
    result = registry.issue_phase_valuation(request)
    object.__setattr__(result, "evidence_class", "SOURCE_QUALIFIED")
    with pytest.raises(PhaseValuationError, match="CAPABILITY_NOT_CURRENT"):
        validate_issued_valuation(result, request.requested_at)


@pytest.mark.parametrize("rebind", [False, True])
def test_saved_unaccepted_plan_retry_keeps_exact_reference_owner(
    tmp_path, monkeypatch, isolated_profile_lease_factory, rebind,
):
    from test_paper_automatic_phase_coordinator import _profile, _bind_source, _bind_controlled_phase_owner
    from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET
    from aq_next.persistence.ledger import LedgerError
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path), "OPEN_AUCTION", "600000.SH")
    original_risk_valuation = coordinator._risk_valuation
    def interrupted(*args, **kwargs):
        raise LedgerError("CONTROLLED_PRE_ACCEPT_INTERRUPTION")
    monkeypatch.setattr(coordinator, "_risk_valuation", interrupted)
    before = store.snapshot()
    def submit():
        return runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
            target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    with pytest.raises(LedgerError, match="CONTROLLED_PRE_ACCEPT_INTERRUPTION"):
        submit()
    assert store.snapshot() == before
    assert store.command_receipt(key)["status"] == "ABSENT"
    monkeypatch.setattr(coordinator, "_risk_valuation", original_risk_valuation)
    if rebind:
        block = phase.validate_phase_manifest_block(
            policy.manifest()["phase_execution"], expected_minute_source_ids=("minute.v7.contract",),
            expected_minute_participation_rate="0.10")
        _bind_source(coordinator, store, clock, policy, result, block, "OPEN_AUCTION", "600000.SH")
        from aq_next.runtime import ApplicationRuntimeError
        replacement, _, _ = _bind_controlled_phase_owner(
            runtime, coordinator, clock, policy, "600000.SH", bind_consumer=False,
        )
        with pytest.raises(ApplicationRuntimeError, match="PHASE_VALUATION_BINDING_MISMATCH"):
            runtime._bind_phase_valuation_consumer(
                replacement._controlled_test_application,
                replacement._controlled_test_resources,
                replacement,
                replacement._controlled_test_scope_reader,
            )
        # The original Coordinator/Ledger boundary reports this exact code.
        with pytest.raises(LedgerError, match="PHASE_VALUATION_BINDING_MISMATCH"):
            submit()
        assert store.snapshot() == before
        assert store.command_receipt(key)["status"] == "ABSENT"
    else:
        assert submit()["state"] == "ACCEPTED"


@pytest.mark.parametrize("phase_id", ["OPEN_AUCTION", "FIXED_PRICE_MATCH"])
def test_valuation_and_selection_cannot_disagree_on_target_reference(
    tmp_path, monkeypatch, isolated_profile_lease_factory, phase_id,
):
    from test_paper_automatic_phase_coordinator import _profile
    from test_paper_phase_order_v2_consumer import CALENDAR_ID, TARGET
    from aq_next.persistence.ledger import LedgerError
    runtime, coordinator, store, clock, policy, result, calls, key = _profile(
        tmp_path, monkeypatch, isolated_profile_lease_factory(tmp_path), phase_id, "600000.SH",
        valuation_price="11.00")
    selected_registry = coordinator._phase_selection_resolver.selection
    before = store.snapshot()
    with pytest.raises(LedgerError, match="SELECTION_REFERENCE_MISMATCH"):
        runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
            target_date=TARGET, policy_id=policy.policy_id, calendar_id=CALENDAR_ID)
    assert store.snapshot() == before


def test_valuation_data_request_identity_binds_every_held_lot_and_target():
    import aq_next.data.paper_phase_valuation as valuation_module

    request = request_for(symbols=("CN.SH.600000", "CN.SH.600036", "CN.SZ.000001"))
    registry, _ = controlled_registry()
    contract = registry._evidence_entry.provider_contract
    request_id, identity = valuation_module._data_provider_call_identity(
        request, contract, {"source_id": "controlled.source", "revision": 1},
    )

    assert request_id.startswith("phase-valuation-data:")
    assert identity["instrument_ids"] == list(request.instrument_ids)
    assert identity["request_digest"] == request.request_digest
    assert identity["ledger_version"] == request.ledger_version
    assert identity["source_config_sha256"] == hashlib.sha256(
        canonical({"source_id": "controlled.source", "revision": 1}).encode("utf-8")
    ).hexdigest()

    target_only = request_for(symbols=("CN.SH.600000",))
    target_id, _target_identity = valuation_module._data_provider_call_identity(
        target_only, contract, {"source_id": "controlled.source", "revision": 1},
    )
    assert target_id != request_id
