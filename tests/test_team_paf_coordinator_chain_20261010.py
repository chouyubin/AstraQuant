"""D1 cumulative PAF commit refusal through the original Coordinator/Ledger."""

from contextlib import contextmanager
import threading

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore
from test_paper_phase_order_v2_consumer import (
    CALENDAR_ID,
    TARGET,
    _accept,
    _controlled_resolution,
    _market,
    _open_store,
    _resolve_empty,
)
import test_paper_phase_selection_source as selection_fixture


@pytest.fixture(autouse=True)
def _bind_shared_selection_fixture_date(monkeypatch):
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")


def _cumulative_order(tmp_path, lease):
    store, clock, policy, block = _open_store(
        tmp_path,
        profile_lease=lease,
        phase_id="FIXED_PRICE_MATCH",
        fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    _terms, order_id = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key="team-paf-coordinator-accept",
    )
    market, registry, source_calls = _market(store, clock)
    resolution = _resolve_empty(
        market, store, order_id, clock, "FIXED_PRICE_MATCH",
    )
    return store, clock, policy, order_id, registry, source_calls, resolution


def test_original_coordinator_rejects_owner_not_ready_without_ledger_or_receipt_change(
    tmp_path, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, policy, order_id, _registry, source_calls, resolution = (
        _cumulative_order(tmp_path, lease)
    )
    before = store.snapshot()
    coordinator = PaperCoordinator(
        store, tmp_path / "jobs-paf-not-ready.sqlite3", profile_lease=lease,
    )

    with pytest.raises(LedgerError, match="PAF_COUNTER_CHAIN_QUALIFICATION_UNAVAILABLE"):
        coordinator.confirm_phase_order_v2(
            "team-paf-not-ready-confirm", before["version"], order_id, resolution,
        )

    assert store.snapshot() == before
    assert store.command_receipt("team-paf-not-ready-confirm")["status"] == "ABSENT"
    assert source_calls == []

    def forbidden_clock():
        raise AssertionError("read-only cold recovery must not request a market clock")

    reopened = PaperLedgerStore(
        store.path,
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=lease,
        clock=forbidden_clock,
    )
    assert reopened.snapshot() == before
    assert reopened.command_receipt("team-paf-not-ready-confirm")["status"] == "ABSENT"


def test_generic_controlled_event_cannot_be_upgraded_to_paf_chain(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, _clock, _policy, order_id, _registry, source_calls, unavailable = (
        _cumulative_order(tmp_path, lease)
    )
    before = store.snapshot()
    with pytest.raises(phase.PhaseEvidenceError, match="PHASE_COUNTER_CHAIN_INVALID"):
        _controlled_resolution(monkeypatch, {}, unavailable, quantity=1500)

    assert store.snapshot() == before
    assert store.command_receipt("team-paf-generic-confirm")["status"] == "ABSENT"
    assert source_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}

# Controlled positive owner-to-Ledger cases carried forward from the reviewed candidate.

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import hashlib
from types import SimpleNamespace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_counter_chain_owner import AtomicPhaseCounterChainSnapshot
from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt, DisclosureProviderContract
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.data.paper_phase_evidence import (
    PHASE_BASELINE_SCHEMA,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    PhaseCounterChainOwnerRead,
    PhaseEvidenceProviderRegistry,
    validate_phase_counter_baseline,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_phase_orders import consume_cumulative_paf_counter_chain
from aq_next.persistence.ledger import (
    PAPER_PHASE_COUNTER_CHAIN_COMMIT_SCHEMA_ID,
    ClockReading,
    LedgerError,
    PaperLedgerStore,
    _phase_v2_counter_chain_projection,
)

from test_paper_phase_evidence_v1 import (
    HASH_A,
    TARGET,
    FakeAdapter,
    _at,
    _refs,
    make_evidence,
    make_provider,
)
from test_paper_phase_order_v2_consumer import (
    CALENDAR_ID,
    INSTRUMENT,
    _accept,
    _open_store,
)
import test_paper_phase_selection_source as selection_fixture


_ARTIFACT = b"controlled PAF physical event payload"
_ARTIFACT_SHA256 = hashlib.sha256(_ARTIFACT).hexdigest()
_OWNER_VALUES = {
    "configuration_digest": "1" * 64,
    "source_use_rights_digest": "3" * 64,
    "source_context_digest": "4" * 64,
    "clock_binding_digest": "5" * 64,
    "source_generation": 7,
    "owner_generation": 8,
    "rights_generation": 3,
    "revocation_generation": 4,
    "valid_from": "2026-10-04T08:00:00+08:00",
    "valid_until": "2026-10-04T10:00:00+08:00",
}


@pytest.fixture(autouse=True)
def _bind_selection_fixture_date(monkeypatch):
    monkeypatch.setattr(selection_fixture, "DAY", TARGET)
    monkeypatch.setattr(selection_fixture, "PREVIOUS", "2026-09-11")


def _controlled_registry(monkeypatch):
    adapter = FakeAdapter()
    base_contract = make_provider(adapter, phase_id="FIXED_PRICE_MATCH")
    records_by_request: dict[str, str] = {}
    requests_by_request: dict[str, object] = {}
    evidence_by_request: dict[str, object] = {}
    receipts: dict[str, DisclosureEvidenceReceipt] = {}
    artifact_refs: dict[str, bytes] = {}
    acquisition_counts: dict[str, int] = {}
    counters = {
        "owner_revalidations": 0,
        "pair_revalidations": 0,
        "counter_reads": 0,
        "chain_revalidations": [],
        "chain_observations": [],
        "source_clock_calls": 0,
        "owner_state_errors": [],
        "atomic_snapshot_reads": 0,
        "legacy_chain_reads": 0,
    }
    owner_identity = object()
    resources_identity = object()
    clock_identity = object()

    def owner_state(request):
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest,
            owner_identity=owner_identity,
            resources_owner_identity=resources_identity,
            clock_owner_identity=clock_identity,
            resource_binding_digest="2" * 64,
            **_OWNER_VALUES,
        )

    owner_mutation_lock = threading.RLock()

    def counter_chain_commit_fence(
        _capability, request, issued_state, _owner_read, _immutable_snapshot,
    ):
        @contextmanager
        def held():
            with owner_mutation_lock:
                if owner_state(request) != issued_state:
                    raise RuntimeError("controlled owner generation changed before commit fence")

                class ControlledOwnerCommitFence:
                    active = True

                    def validate_before_commit(self):
                        if not self.active or owner_state(request) != issued_state:
                            raise RuntimeError("controlled owner generation changed before commit")

                fence = ControlledOwnerCommitFence()
                try:
                    yield fence
                finally:
                    fence.active = False

        return held()

    def preflight(request):
        records_by_request[request.request_digest] = f"current.{request.order_id}"
        requests_by_request[request.request_digest] = request
        try:
            return owner_state(request)
        except Exception as exc:
            counters["owner_state_errors"].append(f"{type(exc).__name__}: {exc}")
            raise

    acquisition_reading = ClockReading(
        datetime.fromisoformat("2026-10-04T09:00:01+08:00"),
        datetime.fromisoformat("2026-10-04T09:00:02+08:00"),
        "CONTROLLED_TRUSTED_CLOCK",
    )

    def source_clock():
        counters["source_clock_calls"] += 1
        return acquisition_reading

    def record_acquisition(reading, request_digest):
        sequence = acquisition_counts.get(request_digest, 0)
        acquisition_counts[request_digest] = sequence + 1
        suffix = "pre" if sequence == 0 else "post"
        prefix = records_by_request[request_digest]
        reference = f"{prefix}.{suffix}"
        receipts[reference] = DisclosureEvidenceReceipt.from_payload(
            reference,
            base_contract.provider_contract_id,
            "ACQUISITION",
            {
                "query_digest": request_digest,
                "lower": phase._instant_text(reading.lower),
                "upper": phase._instant_text(reading.upper),
                "origin": reading.origin,
            },
        )
        return reference

    authority = DisclosureProviderContract(
        provider_contract_id=base_contract.provider_contract_id,
        adapter_type=FakeAdapter,
        adapter=adapter,
        read_evidence=lambda reference: receipts.get(reference),
        read_artifact=lambda reference, digest: (
            artifact_refs.get(reference)
            if digest == _ARTIFACT_SHA256 else None
        ),
        extract_text=lambda payload: payload.decode("utf-8", errors="strict"),
        extractor_contract_id="controlled.paf.extractor@1",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=record_acquisition,
    )

    contract = replace(base_contract, acquisition_authority=authority)
    adapter.contract = {
        "provider_id": contract.provider_id,
        "provider_contract_id": contract.provider_contract_id,
        "exchanges": list(contract.exchanges),
        "phase_ids": list(contract.phase_ids),
        "issuer_resolver_contract_id": contract.issuer_resolver_contract_id,
        "evidence_schema_id": contract.evidence_schema_id,
        "source_evidence_contract_id": contract.source_evidence_contract_id,
        "rights_contract_id": contract.rights_contract_id,
        "revision_contract_id": contract.revision_contract_id,
        "volume_semantics": list(contract.volume_semantics),
    }

    def query_phase_evidence(request):
        record_id = records_by_request[request.request_digest]
        raw, _exact_request, _provider, _pre, _post = make_evidence(
            request,
            provider=contract,
            quantity=1500,
            scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
            previous_value=1000,
            session_id="session.1",
            record_id=record_id,
            source_revision_id="revision.current",
            raw_hash=_ARTIFACT_SHA256,
        )
        artifact_refs[raw["source_evidence_refs"]["raw_artifact_ref"]] = _ARTIFACT
        return raw

    adapter.query_phase_evidence = query_phase_evidence

    def physical_source_set(request):
        record_id = records_by_request[request.request_digest]
        return {
            "schema_id": phase.PHYSICAL_OBSERVATIONS_SCHEMA,
            "instrument_id": request.instrument_id,
            "target_date": request.target_date,
            "phase_id": request.phase_id,
            "complete": True,
            "reader_revision_digest": "c" * 64,
            "observation_refs": [f"{record_id}.raw"],
        }

    def validate_source(request, evidence, observation_set, raw_bytes, pre, post, issued_state):
        evidence_by_request[request.request_digest] = evidence
        value = evidence.as_dict()
        return phase._controlled_phase_evidence_source_validation_for_tests(
            request_digest=request.request_digest,
            evidence_digest=evidence.evidence_digest,
            raw_payload_sha256=value["raw_payload_sha256"],
            source_use_rights_digest=issued_state.source_use_rights_digest,
            source_context_digest=issued_state.source_context_digest,
            reader_revision_digest=observation_set["reader_revision_digest"],
            source_generation=issued_state.source_generation,
            rights_generation=issued_state.rights_generation,
            revocation_generation=issued_state.revocation_generation,
        )

    def revalidate_owner(request, evidence, issued_state):
        counters["owner_revalidations"] += 1
        return owner_state(request)

    def build_controlled_owner_read(request):
        counters["counter_reads"] += 1
        evidence = evidence_by_request[request.request_digest]
        previous_at = _at(TARGET, "15:05:01")
        previous_request = replace(
            request,
            requested_at=ClockReading(
                previous_at, previous_at, request.requested_at.origin,
            ),
            knowledge_cutoff=previous_at.isoformat(),
            query_window_end=previous_at.isoformat(),
        )
        refs = _refs("previous")
        baseline = validate_phase_counter_baseline(
            {
                "schema_id": PHASE_BASELINE_SCHEMA,
                "outcome": "BASELINE_ONLY",
                "provider_id": contract.provider_id,
                "provider_contract_id": contract.provider_contract_id,
                "issuer_id": "issuer.market",
                "exchange": previous_request.exchange,
                "instrument_id": previous_request.instrument_id,
                "target_date": previous_request.target_date,
                "phase_id": "FIXED_PRICE_MATCH",
                "request_digest": previous_request.request_digest,
                "session_id": "session.1",
                "source_record_id": "previous.row",
                "source_revision_id": "revision.previous",
                "source_revision_parent_sha256": None,
                "raw_payload_sha256": HASH_A,
                "source_as_of": f"{TARGET}T15:05:00+08:00",
                "publisher_available_at": f"{TARGET}T15:05:00+08:00",
                "acquired_at": "2026-10-04T09:00:00+08:00",
                "available_at": f"{TARGET}T15:05:00+08:00",
                "cumulative_shares": 1000,
                "unit": "SHARE",
                "rights_evidence_id": refs["rights_ref"],
                "source_evidence_refs": refs,
            },
            request=previous_request,
            provider_contract=contract,
        )
        chain_digest = hashlib.sha256(
            f"{request.request_digest}:{evidence.evidence_digest}:{baseline.baseline_digest}".encode()
        ).hexdigest()
        return PhaseCounterChainOwnerRead(
            schema_id=PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
            request_digest=request.request_digest,
            status="PRESENT",
            current_evidence=evidence,
            previous_request=previous_request,
            previous_baseline=baseline,
            counter_chain_digest=chain_digest,
            rights_receipt_digest=hashlib.sha256(
                f"rights:{request.request_digest}".encode()
            ).hexdigest(),
            coverage_digest=hashlib.sha256(
                f"coverage:{request.request_digest}".encode()
            ).hexdigest(),
            generation_scope=phase.PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
            source_generation=7,
            rights_generation=3,
            revocation_generation=4,
        )

    class ControlledAtomicSnapshotReader:
        """Controlled owner seam: one atomic read yields the exact pair."""

        def read_atomic_phase_counter_chain_snapshot(self, request_digest):
            counters["atomic_snapshot_reads"] += 1
            request = requests_by_request.get(request_digest)
            if request is None:
                return None
            owner_read = build_controlled_owner_read(request)
            return AtomicPhaseCounterChainSnapshot.from_single_read(
                snapshot_id=f"controlled-snapshot-{counters['atomic_snapshot_reads']}",
                atomic_read_id=f"controlled-atomic-read-{counters['atomic_snapshot_reads']}",
                owner_read=owner_read,
            )

    snapshot_reader = ControlledAtomicSnapshotReader()

    def legacy_counter_chain_reader(request):
        counters["legacy_chain_reads"] += 1
        return build_controlled_owner_read(request)

    def revalidate_counter_chain(request, owner_read, issued_state):
        counters["pair_revalidations"] += 1
        if (
            type(owner_read) is not PhaseCounterChainOwnerRead
            or owner_read.request_digest != request.request_digest
            or owner_read.generation_scope != phase.PHASE_COUNTER_CHAIN_GENERATION_SCOPE
            or (
                owner_read.source_generation,
                owner_read.rights_generation,
                owner_read.revocation_generation,
            ) != (
                _OWNER_VALUES["source_generation"],
                _OWNER_VALUES["rights_generation"],
                _OWNER_VALUES["revocation_generation"],
            )
        ):
            raise RuntimeError("controlled pair state changed")
        return owner_state(request)

    contract = replace(
        contract,
        read_evidence=physical_source_set,
        read_artifact=authority.read_artifact,
        # The legacy row-pair reader remains present only to prove the
        # registry uses the CONTROLLED owner's one-call atomic source.
        read_counter_chain=legacy_counter_chain_reader,
        counter_chain_snapshot_source=snapshot_reader,
    )
    # Keep the adapter and disclosure authority bound to the same exact contract.
    authority = replace(authority, adapter=adapter)
    contract = replace(contract, acquisition_authority=authority)
    adapter.contract.update({
        "provider_id": contract.provider_id,
        "provider_contract_id": contract.provider_contract_id,
        "exchanges": list(contract.exchanges),
        "phase_ids": list(contract.phase_ids),
        "issuer_resolver_contract_id": contract.issuer_resolver_contract_id,
        "evidence_schema_id": contract.evidence_schema_id,
        "source_evidence_contract_id": contract.source_evidence_contract_id,
        "rights_contract_id": contract.rights_contract_id,
        "revision_contract_id": contract.revision_contract_id,
        "volume_semantics": list(contract.volume_semantics),
    })

    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract,
        acquisition_authority=authority,
        owner_identity=owner_identity,
        source_clock=source_clock,
        preflight=preflight,
        validate_source=validate_source,
        revalidate=revalidate_owner,
        revalidate_counter_chain=revalidate_counter_chain,
        counter_chain_commit_fence=counter_chain_commit_fence,
        revoke=lambda _capability: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )

    original_chain_revalidate = PhaseEvidenceProviderRegistry.revalidate_phase_counter_chain
    original_chain_observe = PhaseEvidenceProviderRegistry.observe_phase_counter_chain

    def counted_chain_revalidate(self, capability, request):
        before_clock_calls = counters["source_clock_calls"]
        try:
            return original_chain_revalidate(self, capability, request)
        finally:
            if self is registry:
                counters["chain_revalidations"].append((
                    capability, request, before_clock_calls,
                    counters["source_clock_calls"],
                ))

    def counted_chain_observe(self, capability, request):
        if self is registry:
            counters["chain_observations"].append((capability, request))
        return original_chain_observe(self, capability, request)

    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "revalidate_phase_counter_chain",
        counted_chain_revalidate,
    )
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "observe_phase_counter_chain",
        counted_chain_observe,
    )
    return registry, counters, source_clock


def _resolve(store, clock, order_id, registry, source_clock):
    market = ObservedPaperMarketData(
        (INSTRUMENT,),
        clock,
        phase_evidence_registry=registry,
        phase_source_clock=source_clock,
    )
    market.bind_runtime(SimpleNamespace(_ledger=store))
    clock.set("15:07:00")
    return market.resolve_phase_order_v2(store.snapshot(), order_id)


def _open_paf_order(tmp_path, lease_factory, key, *, quantity=400):
    lease = lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path,
        profile_lease=lease,
        phase_id="FIXED_PRICE_MATCH",
        fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    _terms, order_id = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key=key, quantity=quantity,
    )
    return store, clock, lease, policy, order_id


def _confirm_coordinator(store, tmp_path, lease, key, order_id, resolution):
    coordinator = PaperCoordinator(
        store, tmp_path / f"jobs-{key}.sqlite3", profile_lease=lease,
    )
    snapshot = store.snapshot()
    return coordinator.confirm_phase_order_v2(
        key, snapshot["version"], order_id, resolution,
    )


def test_ledger_preserves_legacy_v3_counter_chain_receipt_projection(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    _store, clock, _lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-legacy-v3-projection",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(_store, clock, order_id, registry, source_clock)
    capability_v6 = resolution.counter_chain_capability.as_dict()
    observation_v6 = resolution.counter_chain_observation.as_dict()
    v6_only = {
        "atomic_snapshot_receipt_digest", "source_archive_schema_id",
        "source_archive_sequence", "source_archive_digest", "source_archive_pair_digest",
    }
    legacy_chain = {
        "schema_id": PAPER_PHASE_COUNTER_CHAIN_COMMIT_SCHEMA_ID,
        "capability": {key: value for key, value in capability_v6.items() if key not in v6_only},
        "observation": {
            **{key: value for key, value in observation_v6.items() if key not in v6_only},
            "schema_id": "AQN-PAPER-PHASE-COUNTER-CHAIN-OBSERVATION/2",
        },
    }

    projected = _phase_v2_counter_chain_projection(
        None,
        resolution.evidence_request,
        resolution.evidence_result.evidence,
        historical_chain=legacy_chain,
    )

    assert projected == legacy_chain


def test_actual_resolver_coordinator_ledger_commit_and_receipt_first_recovery(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, clock, lease, policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-chain-accept",
    )
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    registry, counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, clock, order_id, registry, source_clock)

    assert resolution.evidence_result.status == "PRESENT", (
        resolution.evidence_result.code, counters["owner_state_errors"],
    )
    assert type(resolution.counter_chain_capability) is phase.QualifiedPhaseCounterChainCapability
    assert type(resolution.counter_chain_observation) is phase.PhaseCounterChainObservation
    assert resolution.registry is registry
    assert resolution.evidence_result.capability._registry is registry
    assert resolution.counter_chain_capability._source_capability._registry is registry
    assert resolution.counter_chain_observation._registry is registry
    capability_projection = resolution.counter_chain_capability.as_dict()
    observation_projection = resolution.counter_chain_observation.as_dict()
    assert len(capability_projection["atomic_snapshot_receipt_digest"]) == 64
    assert capability_projection["generation_scope"] == phase.PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    assert observation_projection["generation_scope"] == phase.PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    assert capability_projection["generation_scope"] == observation_projection["generation_scope"]
    assert capability_projection["evidence_class"] == observation_projection["evidence_class"] == "CONTROLLED"
    assert capability_projection["qualification"] == "CONTROLLED"
    assert resolution.evidence_request is counters["chain_revalidations"][0][1]
    assert counters["pair_revalidations"] >= len(counters["chain_revalidations"])

    before = store.snapshot()
    receipt = _confirm_coordinator(
        store, tmp_path, lease, "paf-chain-confirm", order_id, resolution,
    )
    commit = store.snapshot()["orders"][order_id]["fill_progress"]["phase_observations"][-1]["phase_commit_v2"]
    assert commit["counter_chain"]["observation"]["increment_shares"] == 1500
    persisted_evidence = store.snapshot()["orders"][order_id]["fill_progress"]["phase_observations"][-1]["canonical_phase_evidence"]
    assert persisted_evidence["event"]["volume_evidence"]["quantity"] == 1500
    assert persisted_evidence["event"]["volume_evidence"]["raw_value"] == "2500"
    assert commit["event_capacity"] == 150
    assert commit["capacity_scope"] == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
    assert commit["fill_quantity"] == commit["allocated_capacity"] == 150
    assert receipt["state"] == "PARTIALLY_FILLED"
    assert receipt["result"]["fill_quantity"] == 150
    after = store.snapshot()
    assert Decimal(after["cash"]) == (
        Decimal(before["cash"])
        - Decimal(receipt["result"]["gross"])
        - Decimal(receipt["result"]["fees"])
    )
    progress = after["orders"][order_id]["fill_progress"]
    assert progress["filled_quantity"] == receipt["result"]["fill_quantity"]
    assert (
        progress["filled_quantity"]
        + progress["remaining_quantity"]
        + progress["cancelled_quantity"]
        == 400
    )
    assert progress["cumulative_gross"] == receipt["result"]["gross"] == "1500.00"
    assert progress["cumulative_fees"] == receipt["result"]["fees"] == "5.02"
    assert len(after["lots"]) == 1
    assert after["lots"][0]["quantity"] == 150
    assert after["lots"][0]["cost"] == "1505.02"
    assert after["lots"][0]["sellable_date"] == "2026-09-15"
    assert counters["counter_reads"] == 1
    assert counters["atomic_snapshot_reads"] == 1
    assert counters["legacy_chain_reads"] == 0
    assert counters["owner_revalidations"] >= 3
    assert len(counters["chain_revalidations"]) >= 3
    assert len(counters["chain_observations"]) >= 3
    assert counters["source_clock_calls"] >= len(counters["chain_revalidations"])
    assert all(
        capability is resolution.counter_chain_capability
        and request is resolution.evidence_request
        and clock_after > clock_before
        for capability, request, clock_before, clock_after in counters["chain_revalidations"]
    )
    assert all(
        capability is resolution.counter_chain_capability
        and request is resolution.evidence_request
        for capability, request in counters["chain_observations"]
    )

    reopened = PaperLedgerStore(
        store.path,
        policies={policy.policy_id: policy},
        calendars={CALENDAR_ID: (TARGET, "2026-09-15", "2026-09-16")},
        profile_lease=lease,
        clock=clock,
    )
    registry.revoke_phase_counter_chain(resolution.counter_chain_capability)
    registry.revoke_phase_evidence_capability(resolution.evidence_result.capability)
    revalidate_count = len(counters["chain_revalidations"])
    observe_count = len(counters["chain_observations"])
    replay_coordinator = PaperCoordinator(
        reopened, tmp_path / "jobs-reopened.sqlite3", profile_lease=lease,
    )
    replay = replay_coordinator.confirm_phase_order_v2(
        "paf-chain-confirm", before["version"], order_id, None,
    )
    assert replay == receipt
    assert reopened.snapshot() == after
    assert len(counters["chain_revalidations"]) == revalidate_count
    assert len(counters["chain_observations"]) == observe_count
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_concurrent_revoke_finishing_before_commit_fence_rolls_back(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, clock, lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-revoke-before-fence-accept",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, clock, order_id, registry, source_clock)
    before = store.snapshot()
    fence_entry = threading.Event()
    continue_fence = threading.Event()
    outcome = {"receipt": None, "error": None}
    original_context = phase.PhaseEvidenceProviderRegistry.phase_counter_chain_commit_context

    @contextmanager
    def pause_before_fence(self, capability, request):
        if self is registry:
            fence_entry.set()
            if not continue_fence.wait(10):
                raise TimeoutError("test did not release the Data commit fence")
        with original_context(self, capability, request) as fence:
            yield fence

    monkeypatch.setattr(
        phase.PhaseEvidenceProviderRegistry,
        "phase_counter_chain_commit_context",
        pause_before_fence,
    )

    def confirm():
        try:
            outcome["receipt"] = PaperCoordinator(
                store, tmp_path / "jobs-revoke-before-fence.sqlite3", profile_lease=lease,
            ).confirm_phase_order_v2(
                "paf-revoke-before-fence-confirm", before["version"], order_id, resolution,
            )
        except BaseException as exc:
            outcome["error"] = getattr(exc, "code", f"{type(exc).__name__}: {exc}")

    worker = threading.Thread(target=confirm, name="ledger-confirm-before-fence")
    worker.start()
    try:
        assert fence_entry.wait(10), "Ledger did not reach the commit-fence seam"
        # Revoke completes on this thread before the Data context acquires its fence.
        registry.revoke_phase_counter_chain(resolution.counter_chain_capability)
    finally:
        continue_fence.set()
    worker.join(15)

    assert not worker.is_alive()
    assert outcome["receipt"] is None
    assert outcome["error"] == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"
    assert store.snapshot() == before
    assert store.command_receipt("paf-revoke-before-fence-confirm")["status"] == "ABSENT"


def test_concurrent_revoke_waits_for_fenced_commit_then_receipt_replays_first(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, clock, lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-revoke-after-fence-accept",
    )
    registry, counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, clock, order_id, registry, source_clock)
    before = store.snapshot()
    final_guard_returned = threading.Event()
    release_commit = threading.Event()
    revoke_started = threading.Event()
    revoke_finished = threading.Event()
    outcome = {"receipt": None, "confirm_error": None, "revoke_error": None}
    original_transaction = store._transaction

    @contextmanager
    def pause_after_final_guard(guard=None, *, commit_context=None):
        wrapped_guard = guard
        if guard is not None:
            def paused(*args, **kwargs):
                result = guard(*args, **kwargs)
                if not final_guard_returned.is_set():
                    final_guard_returned.set()
                    if not release_commit.wait(10):
                        raise TimeoutError("test did not release the fenced commit")
                return result
            wrapped_guard = paused
        with original_transaction(guard=wrapped_guard, commit_context=commit_context) as db:
            yield db

    store._transaction = pause_after_final_guard

    coordinator = PaperCoordinator(
        store, tmp_path / "jobs-revoke-after-fence.sqlite3", profile_lease=lease,
    )

    def confirm():
        try:
            outcome["receipt"] = coordinator.confirm_phase_order_v2(
                "paf-revoke-after-fence-confirm", before["version"], order_id, resolution,
            )
        except BaseException as exc:
            outcome["confirm_error"] = getattr(exc, "code", f"{type(exc).__name__}: {exc}")

    def revoke():
        revoke_started.set()
        try:
            registry.revoke_phase_counter_chain(resolution.counter_chain_capability)
        except BaseException as exc:
            outcome["revoke_error"] = getattr(exc, "code", f"{type(exc).__name__}: {exc}")
        finally:
            revoke_finished.set()

    confirm_worker = threading.Thread(target=confirm, name="ledger-confirm-under-fence")
    confirm_worker.start()
    revoke_worker = None
    try:
        assert final_guard_returned.wait(10), "Ledger did not enter its owner/registry fence"
        assert not registry._counter_chain_commit_lock.acquire(blocking=False), (
            "Registry revoke lock must be held after the final guard"
        )
        revoke_worker = threading.Thread(target=revoke, name="counter-chain-revoke")
        revoke_worker.start()
        assert revoke_started.wait(5)
        assert not revoke_finished.wait(0.05), "cross-thread revoke bypassed the held registry fence"
    finally:
        release_commit.set()
    confirm_worker.join(15)
    if revoke_worker is not None:
        revoke_worker.join(15)

    assert not confirm_worker.is_alive()
    assert revoke_worker is not None and not revoke_worker.is_alive()
    assert outcome["confirm_error"] is None
    assert outcome["revoke_error"] is None
    receipt = outcome["receipt"]
    assert receipt is not None
    after = store.snapshot()
    assert after["version"] == before["version"] + 1
    assert after["orders"][order_id]["fill_progress"]["filled_quantity"] == 150
    assert store.command_receipt("paf-revoke-after-fence-confirm")["status"] == "COMMITTED"

    # Revocation completes after the durable commit; retry remains receipt-first.
    chain_revalidations = len(counters["chain_revalidations"])
    chain_observations = len(counters["chain_observations"])
    replay = coordinator.confirm_phase_order_v2(
        "paf-revoke-after-fence-confirm", before["version"], order_id, None,
    )
    assert replay == receipt
    assert store.snapshot() == after
    assert len(counters["chain_revalidations"]) == chain_revalidations
    assert len(counters["chain_observations"]) == chain_observations


def test_original_ledger_shares_one_cumulative_paf_interval_across_orders(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store, clock, policy, block = _open_store(
        tmp_path,
        profile_lease=lease,
        phase_id="FIXED_PRICE_MATCH",
        fixed_scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    _terms1, order1 = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key="paf-shared-accept-1", quantity=400,
    )
    _terms2, order2 = _accept(
        store, policy, block, "FIXED_PRICE_MATCH", key="paf-shared-accept-2", quantity=400,
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution1 = _resolve(store, clock, order1, registry, source_clock)
    receipt1 = _confirm_coordinator(
        store, tmp_path, lease, "paf-shared-confirm-1", order1, resolution1,
    )
    resolution2 = _resolve(store, clock, order2, registry, source_clock)
    receipt2 = _confirm_coordinator(
        store, tmp_path, lease, "paf-shared-confirm-2", order2, resolution2,
    )

    final = store.snapshot()
    observation1 = final["orders"][order1]["fill_progress"]["phase_observations"][-1]
    observation2 = final["orders"][order2]["fill_progress"]["phase_observations"][-1]
    commit1 = observation1["phase_commit_v2"]
    commit2 = observation2["phase_commit_v2"]
    assert observation1["physical_identity"] == observation2["physical_identity"]
    assert commit1["physical_identity"] == commit2["physical_identity"]
    assert commit1["event_fingerprint"] == commit2["event_fingerprint"]
    assert commit1["event_capacity"] == commit2["event_capacity"] == 150
    total = receipt1["result"]["fill_quantity"] + receipt2["result"]["fill_quantity"]
    assert total <= 150
    assert total == commit1["fill_quantity"] + commit2["fill_quantity"]


def test_revoked_exact_counter_chain_capability_blocks_original_coordinator_commit(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, clock, lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-revoke-accept",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, clock, order_id, registry, source_clock)
    before = store.snapshot()
    registry.revoke_phase_counter_chain(resolution.counter_chain_capability)

    coordinator = PaperCoordinator(
        store, tmp_path / "jobs-revoked.sqlite3", profile_lease=lease,
    )
    with pytest.raises(LedgerError, match="PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"):
        coordinator.confirm_phase_order_v2(
            "paf-revoked-confirm", before["version"], order_id, resolution,
        )
    assert store.snapshot() == before
    assert store.command_receipt("paf-revoked-confirm")["status"] == "ABSENT"


def test_consumer_revalidation_exception_revokes_issued_chain_capability(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, clock, _lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-consumer-owner-exception-accept",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, clock, order_id, registry, source_clock)
    before = store.snapshot()
    issued_capabilities = []
    original_issue = PhaseEvidenceProviderRegistry.issue_phase_counter_chain
    original_revalidate = PhaseEvidenceProviderRegistry.revalidate_phase_counter_chain

    def capture_issue(self, provider_contract_id, request):
        result = original_issue(self, provider_contract_id, request)
        if self is registry and result.capability is not None:
            issued_capabilities.append(result.capability)
        return result

    def owner_revalidation_fails(self, capability, request):
        if self is registry:
            raise phase.PhaseEvidenceError(
                "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED", "owner",
            )
        return original_revalidate(self, capability, request)

    monkeypatch.setattr(PhaseEvidenceProviderRegistry, "issue_phase_counter_chain", capture_issue)
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "revalidate_phase_counter_chain",
        owner_revalidation_fails,
    )
    readiness = consume_cumulative_paf_counter_chain(
        registry=registry,
        provider_contract_id=resolution.counter_chain_capability.provider_contract_id,
        request=resolution.evidence_request,
    )
    assert readiness.status == "NOT_READY"
    assert readiness.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    assert len(issued_capabilities) == 1
    monkeypatch.setattr(PhaseEvidenceProviderRegistry, "issue_phase_counter_chain", original_issue)
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "revalidate_phase_counter_chain",
        original_revalidate,
    )
    with pytest.raises(
        phase.PhaseEvidenceError,
        match="PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT",
    ):
        registry.revalidate_phase_counter_chain(issued_capabilities[0], resolution.evidence_request)
    assert store.snapshot() == before


def test_owner_revalidation_exception_revokes_exact_chain_before_retry(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    store, _clock, lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory, "paf-owner-exception-accept",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, store.clock, order_id, registry, source_clock)
    before = store.snapshot()
    original_revalidate = PhaseEvidenceProviderRegistry.revalidate_phase_counter_chain

    def owner_revalidation_fails(self, capability, request):
        if self is registry:
            raise RuntimeError("controlled owner revalidation failure")
        return original_revalidate(self, capability, request)

    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "revalidate_phase_counter_chain",
        owner_revalidation_fails,
    )
    coordinator = PaperCoordinator(
        store, tmp_path / "jobs-owner-exception.sqlite3", profile_lease=lease,
    )
    with pytest.raises(LedgerError, match="PHASE_CAPABILITY_REVOKED"):
        coordinator.confirm_phase_order_v2(
            "paf-owner-exception-confirm", before["version"], order_id, resolution,
        )
    monkeypatch.setattr(
        PhaseEvidenceProviderRegistry,
        "revalidate_phase_counter_chain",
        original_revalidate,
    )
    with pytest.raises(
        phase.PhaseEvidenceError,
        match="PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT",
    ):
        registry.revalidate_phase_counter_chain(
            resolution.counter_chain_capability,
            resolution.evidence_request,
        )
    assert store.snapshot() == before
    assert store.command_receipt("paf-owner-exception-confirm")["status"] == "ABSENT"


@pytest.mark.parametrize(
    "generation_field",
    ("source_generation", "rights_generation", "revocation_generation"),
)
def test_owner_generation_change_after_resolution_blocks_original_commit(
    tmp_path, isolated_profile_lease_factory, monkeypatch, generation_field,
):
    store, _clock, lease, _policy, order_id = _open_paf_order(
        tmp_path, isolated_profile_lease_factory,
        f"paf-generation-change-{generation_field}",
    )
    registry, _counters, source_clock = _controlled_registry(monkeypatch)
    resolution = _resolve(store, store.clock, order_id, registry, source_clock)
    before = store.snapshot()
    monkeypatch.setitem(_OWNER_VALUES, generation_field, _OWNER_VALUES[generation_field] + 1)
    with pytest.raises(
        phase.PhaseEvidenceError,
        match="PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED",
    ):
        registry.revalidate_phase_counter_chain(
            resolution.counter_chain_capability,
            resolution.evidence_request,
        )

    coordinator = PaperCoordinator(
        store, tmp_path / f"jobs-generation-change-{generation_field}.sqlite3",
        profile_lease=lease,
    )
    with pytest.raises(LedgerError, match="PHASE_EVIDENCE_SOURCE_OWNER_GENERATION_CHANGED"):
        coordinator.confirm_phase_order_v2(
            f"paf-generation-change-confirm-{generation_field}",
            before["version"], order_id, resolution,
        )
    assert store.snapshot() == before
    assert store.command_receipt(
        f"paf-generation-change-confirm-{generation_field}"
    )["status"] == "ABSENT"
