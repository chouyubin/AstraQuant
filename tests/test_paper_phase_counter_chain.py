from __future__ import annotations

from dataclasses import replace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_evidence import (
    PHASE_BASELINE_SCHEMA,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PhaseEvidenceError,
    PhaseEvidenceProviderRegistry,
    PhaseCounterChainOwnerRead,
    validate_phase_counter_baseline,
    validate_phase_evidence,
    validate_phase_counter_chain_link,
    validate_phase_counter_chain_owner_read,
)
from test_paper_phase_evidence_v1 import (
    ACQUIRED,
    HASH_A,
    HASH_B,
    TARGET,
    _refs,
    make_evidence,
    make_provider,
    make_request,
)


def _cumulative_chain(*, current_time: str = "15:06:00", event_start=None, event_end=None):
    scope = "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
    provider = make_provider()
    previous_request = make_request(
        "FIXED_PRICE_MATCH", scope=scope, requested_time="15:05:01"
    )
    current_request = make_request(
        "FIXED_PRICE_MATCH", scope=scope, requested_time=current_time
    )
    baseline_refs = _refs("previous")
    baseline_raw = {
        "schema_id": PHASE_BASELINE_SCHEMA,
        "outcome": "BASELINE_ONLY",
        "provider_id": provider.provider_id,
        "provider_contract_id": provider.provider_contract_id,
        "issuer_id": "issuer.market",
        "exchange": previous_request.exchange,
        "instrument_id": previous_request.instrument_id,
        "target_date": TARGET,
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
        "rights_evidence_id": baseline_refs["rights_ref"],
        "source_evidence_refs": baseline_refs,
    }
    baseline = validate_phase_counter_baseline(
        baseline_raw, request=previous_request, provider_contract=provider
    )
    current_raw, current_request, provider, pre, post = make_evidence(
        current_request,
        provider=provider,
        quantity=100,
        scope=scope,
        previous_value=1000,
        session_id="session.1",
        record_id="current.row",
        source_revision_id="revision.current",
        raw_hash=HASH_B,
        event_start=event_start,
        event_end=event_end,
    )
    current = validate_phase_evidence(
        current_raw,
        request=current_request,
        provider_contract=provider,
        pre_receipt=pre,
        post_receipt=post,
    )
    return current_request, current, previous_request, baseline, provider


def test_pure_counter_chain_link_binds_exact_predecessor_and_stays_unqualified():
    request, evidence, previous_request, baseline, provider = _cumulative_chain()

    link = validate_phase_counter_chain_link(
        request, evidence, previous_request, baseline, provider_contract=provider
    )

    assert link.qualification == "UNQUALIFIED"
    assert link.request_digest == request.request_digest
    assert link.previous_request_digest == previous_request.request_digest
    assert link.as_dict()["previous_source_record_id"] == "previous.row"
    assert link.as_dict()["current_source_record_id"] == "current.row"


def test_counter_chain_rejects_shape_only_baseline_that_disagrees_with_predecessor():
    request, evidence, previous_request, baseline, provider = _cumulative_chain()
    baseline_raw = baseline.as_dict()
    baseline_raw["raw_payload_sha256"] = "c" * 64
    wrong_baseline = validate_phase_counter_baseline(
        baseline_raw, request=previous_request, provider_contract=provider
    )

    with pytest.raises(PhaseEvidenceError) as caught:
        validate_phase_counter_chain_link(
            request, evidence, previous_request, wrong_baseline,
            provider_contract=provider,
        )

    assert caught.value.code == "PHASE_COUNTER_CHAIN_PREDECESSOR_MISMATCH"


def test_counter_chain_requires_physical_window_between_observations():
    request, evidence, previous_request, baseline, provider = _cumulative_chain(
        current_time="15:07:00",
        event_start=f"{TARGET}T15:06:00+08:00",
        event_end=f"{TARGET}T15:07:00+08:00",
    )

    with pytest.raises(PhaseEvidenceError) as caught:
        validate_phase_counter_chain_link(
            request, evidence, previous_request, baseline,
            provider_contract=provider,
        )

    assert caught.value.code == "PHASE_COUNTER_CHAIN_WINDOW_MISMATCH"


def test_owner_read_dto_only_yields_unqualified_local_link():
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
        source_generation=1,
        rights_generation=2,
        revocation_generation=0,
    )

    link = validate_phase_counter_chain_owner_read(
        owner_read, request=request, provider_contract=provider
    )

    assert link.qualification == "UNQUALIFIED"
    assert owner_read.as_dict()["counter_chain_digest"] == "d" * 64


def test_empty_production_catalog_never_calls_public_atomic_or_legacy_counter_owner():
    request = make_request(
        "FIXED_PRICE_MATCH",
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    calls: list[str] = []

    class SnapshotReader:
        def read_atomic_phase_counter_chain_snapshot(self, _request_digest):
            calls.append("atomic")

    provider = replace(
        make_provider(),
        read_counter_chain=lambda _: calls.append("legacy") or None,
        counter_chain_snapshot_source=SnapshotReader(),
    )
    registry = PhaseEvidenceProviderRegistry((provider,))

    result = registry.issue_phase_counter_chain(
        provider.provider_contract_id, request
    )

    assert result.as_dict() == {
        "status": "NOT_READY",
        "request_digest": request.request_digest,
        "counter_chain_digest": None,
        "capability": None,
        "code": "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED",
    }
    assert calls == []
    assert provider.adapter.calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_counter_chain_api_only_accepts_cumulative_paf_scope():
    registry = PhaseEvidenceProviderRegistry()
    request = make_request("CONTINUOUS")

    with pytest.raises(PhaseEvidenceError) as caught:
        registry.issue_phase_counter_chain("phase.provider.contract", request)

    assert caught.value.code == "PHASE_COUNTER_CHAIN_SCOPE_INVALID"


def test_public_registry_cannot_revalidate_or_revoke_a_caller_object():
    request = make_request(
        "FIXED_PRICE_MATCH",
        scope="FIXED_SESSION_CUMULATIVE_TOTAL_SHARE",
    )
    registry = PhaseEvidenceProviderRegistry((make_provider(),))

    with pytest.raises(PhaseEvidenceError) as caught:
        registry.revalidate_phase_counter_chain(object(), request)
    assert caught.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_QUALIFIED"

    with pytest.raises(PhaseEvidenceError) as caught:
        registry.revoke_phase_counter_chain(object())
    assert caught.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_QUALIFIED"


def test_counter_chain_capability_constructor_rejects_unowned_token():
    with pytest.raises(PhaseEvidenceError) as caught:
        phase.QualifiedPhaseCounterChainCapability(
            provider_contract_id="phase.provider.contract",
            request_digest="a" * 64,
            evidence_digest="b" * 64,
            previous_request_digest="c" * 64,
            baseline_digest="d" * 64,
            counter_chain_digest="e" * 64,
            atomic_snapshot_receipt_digest="1" * 64,
            rights_receipt_digest="f" * 64,
            coverage_digest="0" * 64,
            generation_scope=PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
            source_generation=1,
            rights_generation=1,
            revocation_generation=0,
            registry_identity=phase._PRODUCTION_REGISTRY_ID,
            source_capability=object(),
            _token=phase._COUNTER_CHAIN_CAPABILITY_TOKEN,
        )
    assert caught.value.code == "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_REGISTERED"
