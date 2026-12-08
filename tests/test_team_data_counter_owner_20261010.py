from __future__ import annotations

from dataclasses import fields, replace
from datetime import datetime
import json
from pathlib import Path
import threading
from contextlib import contextmanager

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_counter_chain_owner import AtomicPhaseCounterChainSnapshot
from aq_next.data.equity_disclosures import DisclosureProviderContract
from aq_next.data.paper_phase_evidence import (
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    PhaseCounterChainOwnerRead,
    PhaseEvidenceError,
)
from aq_next.persistence.ledger import ClockReading
from test_paper_phase_counter_chain import _cumulative_chain
from test_paper_phase_evidence_v1 import FakeAdapter, make_provider, make_request


def _owner_state(
    request, *, source_generation=7, rights_generation=3, revocation_generation=4,
    valid_until="2030-01-01T00:00:00Z",
):
    owner_identity = _OWNER_IDENTITY
    return phase._controlled_phase_evidence_owner_state_for_tests(
        request_digest=request.request_digest,
        owner_identity=owner_identity,
        resources_owner_identity=_RESOURCES_IDENTITY,
        clock_owner_identity=_CLOCK_IDENTITY,
        configuration_digest="1" * 64,
        resource_binding_digest="2" * 64,
        source_use_rights_digest="3" * 64,
        source_context_digest="4" * 64,
        clock_binding_digest="5" * 64,
        source_generation=source_generation,
        owner_generation=8,
        rights_generation=rights_generation,
        revocation_generation=revocation_generation,
        valid_from="2026-01-01T00:00:00Z",
        valid_until=valid_until,
    )


def _replace_owner_state(state, **changes):
    values = {
        item.name: getattr(state, item.name)
        for item in fields(type(state))
        if item.name != "_controlled"
    }
    values.update(changes)
    return phase._controlled_phase_evidence_owner_state_for_tests(**values)


_OWNER_IDENTITY = object()
_RESOURCES_IDENTITY = object()
_CLOCK_IDENTITY = object()


def _controlled_chain(
    *, read_generations=(7, 3, 4), owner_revalidate=None,
    mutate_owner_read=None,
    valid_until="2030-01-01T00:00:00Z",
    clock_at="2026-10-04T09:00:01+08:00",
    atomic_source=True,
    archive_receipt=None,
    snapshot_revalidate=None,
    counter_chain_commit_fence=None,
    state_holder=None,
):
    request, evidence, previous_request, baseline, provider = _cumulative_chain()
    owner_read = PhaseCounterChainOwnerRead(
        schema_id=PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
        request_digest=request.request_digest,
        status="PRESENT",
        current_evidence=evidence,
        previous_request=previous_request,
        previous_baseline=baseline,
        counter_chain_digest="d" * 64,
        rights_receipt_digest="e" * 64,
        coverage_digest="f" * 64,
        generation_scope=PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
        source_generation=read_generations[0],
        rights_generation=read_generations[1],
        revocation_generation=read_generations[2],
    )
    base = make_provider(phase_id="FIXED_PRICE_MATCH")
    if mutate_owner_read is not None:
        owner_read = mutate_owner_read(owner_read, base)
    authority = DisclosureProviderContract(
        provider_contract_id=base.provider_contract_id,
        adapter_type=FakeAdapter,
        adapter=base.adapter,
        read_evidence=lambda _reference: None,
        read_artifact=lambda _reference, _digest: None,
        extract_text=lambda payload: payload.decode("utf-8"),
        extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=lambda _reading, _digest: None,
    )
    reader_calls = []

    class AtomicSnapshotReader:
        def read_atomic_phase_counter_chain_snapshot(self, exact_request_digest):
            reader_calls.append(exact_request_digest)
            if (
                owner_read.status == "PRESENT"
                and owner_read.request_digest == exact_request_digest
            ):
                sequence = len(reader_calls)
                return AtomicPhaseCounterChainSnapshot.from_single_read(
                    snapshot_id=f"controlled-snapshot-{sequence}",
                    atomic_read_id=f"controlled-atomic-read-{sequence}",
                    owner_read=owner_read,
                    **(archive_receipt or {}),
                )
            return owner_read

    snapshot_reader = AtomicSnapshotReader()
    clock_state = {"at": datetime.fromisoformat(clock_at)}
    clock_reads = []
    counter_revalidate_calls = []

    def source_clock():
        clock_reads.append(clock_state["at"])
        return ClockReading(clock_state["at"], clock_state["at"], "CONTROLLED_TRUSTED_TEST_CLOCK")

    def revalidate_pair(exact, pair, issued_state):
        counter_revalidate_calls.append((exact, pair, issued_state))
        if owner_revalidate is not None:
            return owner_revalidate(exact, pair, issued_state)
        return state

    contract = replace(
        base,
        acquisition_authority=authority,
        # The legacy callback remains present to prove issuance never falls
        # back to a non-atomic row-pair read.
        read_counter_chain=lambda exact: reader_calls.append(("legacy", exact)) or owner_read,
        counter_chain_snapshot_source=snapshot_reader if atomic_source else None,
    )
    state = _owner_state(request, valid_until=valid_until)
    if state_holder is not None:
        state_holder["state"] = state
    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract,
        acquisition_authority=authority,
        owner_identity=_OWNER_IDENTITY,
        source_clock=source_clock,
        preflight=lambda exact: state if exact.request_digest == request.request_digest else None,
        validate_source=lambda *_args: None,
        revalidate=lambda _request, _evidence, _issued: state,
        revalidate_counter_chain=revalidate_pair,
        revalidate_counter_chain_snapshot=snapshot_revalidate,
        counter_chain_commit_fence=counter_chain_commit_fence,
        revoke=lambda _capability: None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    return registry, contract, request, owner_read, state, reader_calls, clock_state, clock_reads, counter_revalidate_calls


def test_controlled_owner_issues_revalidates_and_projects_increment_without_extra_io():
    registry, _contract, request, owner_read, _state, reader_calls, _clock_state, clock_reads, pair_calls = _controlled_chain()

    result = registry.issue_phase_counter_chain(
        "phase.provider.contract", request,
    )

    assert result.status == "QUALIFIED"
    assert result.code == "CONTROLLED_QUALIFIED"
    assert result.capability is not None
    assert result.capability.as_dict()["evidence_class"] == "CONTROLLED"
    assert result.capability.as_dict()["qualification"] == "CONTROLLED"
    assert result.capability.generation_scope == PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    assert result.capability.as_dict()["generation_scope"] == PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    assert len(result.capability.atomic_snapshot_receipt_digest) == 64
    assert registry._evidence_entry.evidence_owner.counter_chain_snapshot_source is _contract.counter_chain_snapshot_source
    assert len(reader_calls) == 1
    assert len(clock_reads) == 1
    assert registry.revalidate_phase_counter_chain(result.capability, request) is result.capability
    assert len(clock_reads) == 2
    assert pair_calls[-1][1] is owner_read
    assert pair_calls[-1][1].previous_request is not None
    assert pair_calls[-1][1].previous_baseline is not None
    assert owner_read.generation_scope == PHASE_COUNTER_CHAIN_GENERATION_SCOPE

    observation = registry.observe_phase_counter_chain(result.capability, request)
    projected = observation.as_dict()
    assert projected["evidence_class"] == "CONTROLLED"
    assert projected["generation_scope"] == PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    assert projected["atomic_snapshot_receipt_digest"] == result.capability.atomic_snapshot_receipt_digest
    assert projected["previous_cumulative_shares"] == 1000
    assert projected["current_cumulative_shares"] == 1100
    assert projected["increment_shares"] == 100
    assert projected["physical_interval_start"] == "2026-09-14T07:05:00Z"
    assert projected["physical_interval_end"] == "2026-09-14T07:06:00Z"
    assert projected["event_at"] == projected["physical_interval_end"]
    assert projected["previous_source_record_id"] == "previous.row"
    assert projected["current_source_record_id"] == "current.row"
    assert len(reader_calls) == 1


def test_persistent_archive_pointer_is_bound_through_snapshot_capability_and_observation():
    archive_receipt = {
        "archive_schema_id": "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1",
        "archive_sequence": 17,
        "archive_digest": "a" * 64,
        "archive_pair_digest": "b" * 64,
    }
    archive_revalidations = []

    def revalidate_snapshot(exact, pair, snapshot, issued_state):
        archive_revalidations.append((exact, pair, snapshot))
        assert snapshot.archive_sequence == 17
        assert snapshot.archive_digest == "a" * 64
        assert snapshot.archive_pair_digest == "b" * 64
        return issued_state

    registry, _contract, request, owner_read, _state, reader_calls, *_ = _controlled_chain(
        archive_receipt=archive_receipt,
        snapshot_revalidate=revalidate_snapshot,
    )
    result = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert result.status == "QUALIFIED"
    capability = result.capability
    assert capability is not None
    fields = capability.as_dict()
    assert fields["source_archive_schema_id"] == archive_receipt["archive_schema_id"]
    assert fields["source_archive_sequence"] == 17
    assert fields["source_archive_digest"] == "a" * 64
    assert fields["source_archive_pair_digest"] == "b" * 64
    assert len(archive_revalidations) == 1

    observation = registry.observe_phase_counter_chain(capability, request).as_dict()
    assert observation["source_archive_schema_id"] == archive_receipt["archive_schema_id"]
    assert observation["source_archive_sequence"] == 17
    assert observation["source_archive_digest"] == "a" * 64
    assert observation["source_archive_pair_digest"] == "b" * 64
    assert len(archive_revalidations) == 2
    assert len(reader_calls) == 1

    baseline_receipt = AtomicPhaseCounterChainSnapshot.from_single_read(
        snapshot_id="stable-snapshot",
        atomic_read_id="stable-read",
        owner_read=owner_read,
        **archive_receipt,
    )
    changed_receipt = AtomicPhaseCounterChainSnapshot.from_single_read(
        snapshot_id="stable-snapshot",
        atomic_read_id="stable-read",
        owner_read=owner_read,
        **{**archive_receipt, "archive_digest": "c" * 64},
    )
    assert baseline_receipt.read_receipt_digest != changed_receipt.read_receipt_digest


def test_persistent_archive_snapshot_is_not_issued_without_owner_pointer_revalidation():
    registry, _contract, request, *_ = _controlled_chain(
        archive_receipt={
            "archive_schema_id": "AQN-PAPER-PHASE-SOURCE-ARCHIVE/1",
            "archive_sequence": 1,
            "archive_digest": "a" * 64,
            "archive_pair_digest": "b" * 64,
        },
    )
    result = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_ARCHIVE_REVALIDATION_NOT_IMPLEMENTED"
    assert result.capability is None


def test_issue_requires_atomic_snapshot_and_never_falls_back_to_legacy_reader():
    registry, _contract, request, _owner_read, _state, reader_calls, *_ = _controlled_chain(
        atomic_source=False,
    )

    result = registry.issue_phase_counter_chain("phase.provider.contract", request)

    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED"
    assert result.capability is None
    assert reader_calls == []


def test_issue_rejects_owner_generation_mismatch_and_stale_revalidation():
    registry, _contract, request, _owner_read, state, reader_calls, *_ = _controlled_chain(
        read_generations=(7, 99, 4),
    )

    mismatched = registry.issue_phase_counter_chain("phase.provider.contract", request)

    assert mismatched.status == "NOT_READY"
    assert mismatched.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    assert mismatched.capability is None
    assert len(reader_calls) == 1

    changed_state = _owner_state(request, rights_generation=9)
    registry, _contract, request, _owner_read, _state, _reader_calls, *_ = _controlled_chain(
        owner_revalidate=lambda _request, _evidence, _issued: changed_state,
    )
    stale = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert stale.status == "NOT_READY"
    assert stale.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    assert stale.capability is None
    assert state.rights_generation == 3


def test_pairwide_source_generation_change_for_predecessor_invalidates_capability():
    predecessor_changed = {"value": False}

    def owner_revalidate(exact, pair, issued):
        assert pair.previous_baseline.as_dict()["source_record_id"] == "previous.row"
        if predecessor_changed["value"]:
            return _owner_state(
                exact,
                source_generation=issued.source_generation + 1,
                rights_generation=issued.rights_generation,
                revocation_generation=issued.revocation_generation,
            )
        return issued

    registry, _contract, request, _owner_read, _state, _reader_calls, _clock_state, _clock_reads, _pair_calls = _controlled_chain(
        owner_revalidate=owner_revalidate,
    )
    result = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert result.capability is not None
    predecessor_changed["value"] = True
    with pytest.raises(PhaseEvidenceError) as changed_predecessor:
        registry.revalidate_phase_counter_chain(result.capability, request)
    assert changed_predecessor.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    predecessor_changed["value"] = False
    with pytest.raises(PhaseEvidenceError) as recovered_predecessor:
        registry.revalidate_phase_counter_chain(result.capability, request)
    assert recovered_predecessor.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"

    registry, _contract, request, _owner_read, _state, _reader_calls, clock_state, _clock_reads, _pair_calls = _controlled_chain(
        valid_until="2026-10-04T09:00:04+08:00",
        clock_at="2026-10-04T09:00:01+08:00",
    )
    issued = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert issued.capability is not None
    assert registry.revalidate_phase_counter_chain(issued.capability, request) is issued.capability
    clock_state["at"] = datetime.fromisoformat("2026-10-04T09:00:04+08:00")
    with pytest.raises(PhaseEvidenceError) as at_expiry:
        registry.revalidate_phase_counter_chain(issued.capability, request)
    assert at_expiry.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    clock_state["at"] = datetime.fromisoformat("2026-10-04T09:00:01+08:00")
    with pytest.raises(PhaseEvidenceError) as after_clock_recovery:
        registry.revalidate_phase_counter_chain(issued.capability, request)
    assert after_clock_recovery.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"

    registry, _contract, request, _owner_read, _state, _reader_calls, clock_state, _clock_reads, _pair_calls = _controlled_chain(
        valid_until="2026-10-04T09:00:04+08:00",
        clock_at="2026-10-04T09:00:01+08:00",
    )
    issued_after = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert issued_after.capability is not None
    clock_state["at"] = datetime.fromisoformat("2026-10-04T09:00:05+08:00")
    with pytest.raises(PhaseEvidenceError) as after_expiry:
        registry.revalidate_phase_counter_chain(issued_after.capability, request)
    assert after_expiry.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    clock_state["at"] = datetime.fromisoformat("2026-10-04T09:00:01+08:00")
    with pytest.raises(PhaseEvidenceError) as after_expiry_recovery:
        registry.revalidate_phase_counter_chain(issued_after.capability, request)
    assert after_expiry_recovery.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"

    registry, _contract, request, _owner_read, _state, _reader_calls, _clock_state, _clock_reads, _pair_calls = _controlled_chain(
        valid_until="2026-10-04T09:00:04+08:00",
        clock_at="2026-10-04T09:00:05+08:00",
    )
    issued_after = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert issued_after.status == "NOT_READY"
    assert issued_after.capability is None
    assert issued_after.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"


def test_issue_rejects_reset_counter_against_another_predecessor():
    def replace_predecessor_counter(owner_read, provider):
        baseline_payload = owner_read.previous_baseline.as_dict()
        baseline_payload["cumulative_shares"] = 1200
        incorrect_baseline = phase.validate_phase_counter_baseline(
            baseline_payload,
            request=owner_read.previous_request,
            provider_contract=provider,
        )
        return replace(owner_read, previous_baseline=incorrect_baseline)

    registry, _contract, request, _owner_read, _state, _reader_calls, *_ = _controlled_chain(
        mutate_owner_read=replace_predecessor_counter,
    )

    result = registry.issue_phase_counter_chain("phase.provider.contract", request)

    assert result.status == "ERROR"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID"
    assert result.capability is None
    assert result.counter_chain_digest is None


def test_wrong_request_and_revoked_capability_cannot_observe_chain():
    registry, _contract, request, _owner_read, _state, _reader_calls, *_ = _controlled_chain()
    result = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert result.capability is not None

    wrong_request = replace(request, order_id="other.order")
    with pytest.raises(PhaseEvidenceError) as caught:
        registry.observe_phase_counter_chain(result.capability, wrong_request)
    assert caught.value.code == "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH"

    registry.revoke_phase_counter_chain(result.capability)
    with pytest.raises(PhaseEvidenceError) as caught:
        registry.observe_phase_counter_chain(result.capability, request)
    assert caught.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"


def test_revoke_persists_local_denial_across_owner_failure_and_recovery():
    owner_state = {"available": True}

    def owner_revalidate(_request, pair, issued):
        assert pair.current_evidence is not None
        assert pair.previous_request is not None
        assert pair.previous_baseline is not None
        if not owner_state["available"]:
            raise RuntimeError("controlled owner unavailable")
        return issued

    registry, _contract, request, _owner_read, _state, _reader_calls, _clock_state, _clock_reads, pair_calls = _controlled_chain(
        owner_revalidate=owner_revalidate,
    )
    result = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert result.capability is not None

    owner_state["available"] = False
    with pytest.raises(PhaseEvidenceError) as owner_failure:
        registry.revalidate_phase_counter_chain(result.capability, request)
    assert owner_failure.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"
    calls_before_revoke = len(pair_calls)
    registry.revoke_phase_counter_chain(result.capability)
    assert len(pair_calls) == calls_before_revoke

    owner_state["available"] = True
    with pytest.raises(PhaseEvidenceError) as recovered_owner:
        registry.observe_phase_counter_chain(result.capability, request)
    assert recovered_owner.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"


def test_owner_revalidation_failure_permanently_denies_without_explicit_revoke():
    owner_state = {"available": True}

    def owner_revalidate(_request, _pair, issued):
        if not owner_state["available"]:
            raise RuntimeError("controlled owner unavailable")
        return issued

    registry, _contract, request, _owner_read, _state, _reader_calls, *_ = _controlled_chain(
        owner_revalidate=owner_revalidate,
    )
    issued = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert issued.capability is not None

    owner_state["available"] = False
    with pytest.raises(PhaseEvidenceError) as unavailable:
        registry.revalidate_phase_counter_chain(issued.capability, request)
    assert unavailable.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"

    owner_state["available"] = True
    with pytest.raises(PhaseEvidenceError) as recovered:
        registry.revalidate_phase_counter_chain(issued.capability, request)
    assert recovered.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"


@pytest.mark.parametrize("generation_name", ["rights_generation", "revocation_generation"])
def test_post_issue_rights_or_revocation_generation_change_permanently_denies(generation_name):
    generation_changed = {"value": False}

    def owner_revalidate(exact, _pair, issued):
        if not generation_changed["value"]:
            return issued
        values = {
            "source_generation": issued.source_generation,
            "rights_generation": issued.rights_generation,
            "revocation_generation": issued.revocation_generation,
        }
        values[generation_name] += 1
        return _owner_state(exact, **values)

    registry, _contract, request, _owner_read, _state, _reader_calls, *_ = _controlled_chain(
        owner_revalidate=owner_revalidate,
    )
    issued = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert issued.capability is not None

    generation_changed["value"] = True
    with pytest.raises(PhaseEvidenceError) as changed:
        registry.revalidate_phase_counter_chain(issued.capability, request)
    assert changed.value.code == "PHASE_COUNTER_CHAIN_OWNER_GENERATION_CHANGED"

    generation_changed["value"] = False
    with pytest.raises(PhaseEvidenceError) as rolled_back:
        registry.observe_phase_counter_chain(issued.capability, request)
    assert rolled_back.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"


def test_unregistered_public_registry_refuses_before_preflight_or_owner_reader():
    request = make_request(
        "FIXED_PRICE_MATCH",
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    calls = []

    class SnapshotReader:
        def read_atomic_phase_counter_chain_snapshot(self, exact_digest):
            calls.append(("atomic", exact_digest))

    provider = replace(
        make_provider(phase_id="FIXED_PRICE_MATCH"),
        read_counter_chain=lambda exact: calls.append(("legacy", exact)),
        counter_chain_snapshot_source=SnapshotReader(),
    )
    registry = phase.PhaseEvidenceProviderRegistry((provider,))

    result = registry.issue_phase_counter_chain(provider.provider_contract_id, request)

    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED"
    assert calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_v6_interface_lists_commit_fence_and_atomic_pair_contract():
    interface_path = (
        Path(__file__).parent
        / "fixtures"
        / "team_data_counter_interface_20261010.json"
    )
    interface = json.loads(interface_path.read_text(encoding="utf-8"))

    assert interface["package_id"] == "AQN-W1-PHASE-OWNER-20261010-V6"
    assert interface["interface_version"] == 6
    assert interface["observation_shape"]["fields"] == list(
        phase._PHASE_COUNTER_CHAIN_OBSERVATION_FIELDS
    )
    assert interface["observation_shape"]["fields"][1] == "evidence_class"
    assert "generation_scope" in interface["observation_shape"]["fields"]
    assert interface["owner_read_contract"]["generation_scope"] == PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    atomic_read = interface["owner_read_contract"]["atomic_snapshot_read"]
    assert "read-only" in atomic_read["read_contract"]
    assert "does not initialize" in atomic_read["read_contract"]
    assert "internal binding only" in atomic_read["authority_boundary"]
    fence = interface["commit_fence_contract"]
    assert fence["registry_context"] == (
        "PhaseEvidenceProviderRegistry.phase_counter_chain_commit_context(capability, exact_request)"
    )
    assert fence["owner_lock_order"] == ["original owner mutation fence", "registry revoke RLock"]
    assert "no source, clock, archive, reader, or network I/O" in fence["inside_fence"]


def _owner_commit_fence(lock, state_holder):
    def create(_capability, _request, expected_state, _owner_read, _snapshot):
        class OwnerFence:
            active = False

            def validate_before_commit(self):
                if not self.active or state_holder.get("state") != expected_state:
                    raise RuntimeError("owner generation changed")

        @contextmanager
        def hold():
            with lock:
                fence = OwnerFence()
                if state_holder.get("state") != expected_state:
                    raise RuntimeError("owner generation changed before fence")
                fence.active = True
                try:
                    yield fence
                finally:
                    fence.active = False

        return hold()

    return create


def _issued_commit_fence(*, fence_factory=None, owner_revalidate=None, state_holder=None):
    registry, _contract, request, _owner_read, _state, *_ = _controlled_chain(
        counter_chain_commit_fence=fence_factory,
        owner_revalidate=owner_revalidate,
        state_holder=state_holder,
    )
    resolution = registry.issue_phase_counter_chain("phase.provider.contract", request)
    assert resolution.capability is not None
    return registry, request, resolution.capability


def test_commit_fence_requires_original_owner_support_and_valid_context():
    registry, request, capability = _issued_commit_fence()
    with pytest.raises(PhaseEvidenceError) as missing:
        with registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("missing owner fence must not enter")
    assert missing.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"

    lock = threading.RLock()
    state_holder = {}

    @contextmanager
    def missing_validator(*_args):
        yield object()

    registry, request, capability = _issued_commit_fence(
        fence_factory=missing_validator,
        state_holder=state_holder,
    )
    with pytest.raises(PhaseEvidenceError) as wrong_owner_fence:
        with registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("owner fence without validator must not enter")
    assert wrong_owner_fence.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"

    registry, request, capability = _issued_commit_fence(
        fence_factory=lambda *_args: object(),
    )
    with pytest.raises(PhaseEvidenceError) as wrong_context:
        with registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("owner callback must return a context manager")
    assert wrong_context.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"

    with pytest.raises(PhaseEvidenceError) as wrong_request:
        with registry.phase_counter_chain_commit_context(capability, make_request(
            "FIXED_PRICE_MATCH", order_id="order.other",
            scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
        )):
            pytest.fail("wrong request must not enter commit fence")
    assert wrong_request.value.code == "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH"

    other_registry, _other_request, _other_capability = _issued_commit_fence()
    with pytest.raises(PhaseEvidenceError) as wrong_registry:
        with other_registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("capability from a different registry must not enter")
    assert wrong_registry.value.code == "PHASE_COUNTER_CHAIN_REGISTRY_MISMATCH"


@pytest.mark.parametrize(
    "generation_field",
    ["source_generation", "owner_generation", "rights_generation", "revocation_generation", "valid_until"],
)
def test_owner_generation_change_before_fence_fails_closed(generation_field):
    lock = threading.RLock()
    state_holder = {}

    def return_issued_then_advance(_exact, _pair, issued_state):
        call_count["value"] += 1
        if call_count["value"] == 1:
            return issued_state
        changed_value = (
            "2029-01-01T00:00:00Z"
            if generation_field == "valid_until"
            else getattr(issued_state, generation_field) + 1
        )
        state_holder["state"] = _replace_owner_state(
            issued_state, **{generation_field: changed_value},
        )
        return issued_state

    call_count = {"value": 0}
    fence_factory = _owner_commit_fence(lock, state_holder)
    registry, request, capability = _issued_commit_fence(
        fence_factory=fence_factory,
        owner_revalidate=return_issued_then_advance,
        state_holder=state_holder,
    )
    with pytest.raises(PhaseEvidenceError) as stale:
        with registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("changed owner generation must not enter commit fence")
    assert stale.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"


def test_same_thread_reentrant_revocation_is_recorded_and_rejected():
    lock = threading.RLock()
    state_holder = {}
    registry, request, capability = _issued_commit_fence(
        fence_factory=_owner_commit_fence(lock, state_holder),
        state_holder=state_holder,
    )
    with registry.phase_counter_chain_commit_context(capability, request) as fence:
        registry.revoke_phase_counter_chain(capability)
        with pytest.raises(PhaseEvidenceError) as revoked:
            fence.validate_before_commit()
    assert revoked.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"


def test_revoke_before_commit_fence_prevents_entry():
    lock = threading.RLock()
    state_holder = {}
    registry, request, capability = _issued_commit_fence(
        fence_factory=_owner_commit_fence(lock, state_holder),
        state_holder=state_holder,
    )
    registry.revoke_phase_counter_chain(capability)
    with pytest.raises(PhaseEvidenceError) as revoked:
        with registry.phase_counter_chain_commit_context(capability, request):
            pytest.fail("revoked capability must not enter commit fence")
    assert revoked.value.code == "PHASE_COUNTER_CHAIN_COMMIT_FENCE_NOT_CURRENT"


def test_registry_revocation_waits_until_fenced_commit_has_linearized():
    lock = threading.RLock()
    state_holder = {}
    registry, request, capability = _issued_commit_fence(
        fence_factory=_owner_commit_fence(lock, state_holder),
        state_holder=state_holder,
    )
    revoke_started = threading.Event()
    revoke_finished = threading.Event()

    def revoke():
        revoke_started.set()
        registry.revoke_phase_counter_chain(capability)
        revoke_finished.set()

    with registry.phase_counter_chain_commit_context(capability, request) as fence:
        fence.validate_before_commit()
        worker = threading.Thread(target=revoke)
        worker.start()
        assert revoke_started.wait(2)
        assert not revoke_finished.wait(0.05)
        # This is the test's simulated durable SQLite commit point.
        fence.validate_before_commit()
    assert revoke_finished.wait(2)
    worker.join(timeout=2)
    assert not worker.is_alive()


def test_owner_generation_mutation_waits_until_owner_fence_releases():
    lock = threading.RLock()
    state_holder = {}
    registry, request, capability = _issued_commit_fence(
        fence_factory=_owner_commit_fence(lock, state_holder),
        state_holder=state_holder,
    )
    mutation_started = threading.Event()
    mutation_finished = threading.Event()
    issued_state = state_holder["state"]

    def mutate_owner():
        mutation_started.set()
        with lock:
            state_holder["state"] = _replace_owner_state(
                state_holder["state"], source_generation=issued_state.source_generation + 1,
            )
        mutation_finished.set()

    with registry.phase_counter_chain_commit_context(capability, request) as fence:
        fence.validate_before_commit()
        worker = threading.Thread(target=mutate_owner)
        worker.start()
        assert mutation_started.wait(2)
        assert not mutation_finished.wait(0.05)
        fence.validate_before_commit()
    assert mutation_finished.wait(2)
    worker.join(timeout=2)
    assert not worker.is_alive()
    assert state_holder["state"].source_generation == issued_state.source_generation + 1
