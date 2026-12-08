from __future__ import annotations

from dataclasses import replace
import copy
from datetime import datetime, timedelta
import hashlib

import pytest

from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt, DisclosureProviderContract
import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_evidence import (
    PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA,
    PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
    PAF_SESSION_FINALITY_V2_SCHEMA,
    PhaseEvidenceProviderRegistry,
    PhaseOrderTerminalEvidenceRequestV2,
)
from aq_next.persistence.ledger import ClockReading

from test_paper_phase_evidence_v1 import FakeAdapter, HASH_A, HASH_B, HASH_C, HASH_D, make_provider


TARGET = "2026-09-14"


def _at(day: str, value: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{value}+08:00")


def _reading(kind: str, which: str) -> ClockReading:
    if kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        times = (("15:00:02", "15:00:03"), ("15:00:04", "15:00:05"))
    else:
        times = (("15:30:02", "15:30:03"), ("15:30:04", "15:30:05"))
    index = 0 if which == "pre" else 1
    lower, upper = times[index]
    return ClockReading(_at(TARGET, lower), _at(TARGET, upper), "CONTROLLED_TERMINAL_CLOCK")


def _request(kind: str, *, exchange: str = "SSE", accepted_at: str | None = None) -> PhaseOrderTerminalEvidenceRequestV2:
    if accepted_at is None:
        accepted_at = "2026-09-14T14:59:00+08:00" if kind == "SSE_PAF_SUSPENSION_INVALIDATION" else "2026-09-14T15:06:00+08:00"
    instrument = "CN.SH.600000" if exchange == "SSE" else "CN.SZ.000001"
    return PhaseOrderTerminalEvidenceRequestV2(
        schema_id=PHASE_ORDER_TERMINAL_REQUEST_V2_SCHEMA,
        terminal_kind=kind,
        account_id="account.paper.terminal",
        order_id="order.paper.terminal",
        expected_ledger_version=9,
        command_key_digest=HASH_A,
        terms_digest=HASH_B,
        execution_policy_digest=HASH_C,
        phase_manifest_digest=HASH_D,
        phase_id="FIXED_PRICE_MATCH",
        exchange=exchange,
        instrument_id=instrument,
        target_date=TARGET,
        accepted_at=accepted_at,
        phase_accept_sequence=4,
        accepted_quantity=100,
        confirmed_filled_quantity=25,
        remaining_quantity=75,
        confirmed_fill_history_digest=HASH_A,
    )


def _security_status(request: PhaseOrderTerminalEvidenceRequestV2) -> dict[str, object]:
    next_day = (datetime.fromisoformat(request.target_date).date() + timedelta(days=1)).isoformat()
    return {
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "status": "SUSPENDED",
        "status_source_id": "controlled.official-status",
        "status_source_as_of": phase._instant_text(_at(request.target_date, "15:00:01")),
        "status_available_at": phase._instant_text(_at(request.target_date, "15:00:01")),
        "status_effective_from": phase._instant_text(_at(request.target_date, "15:00:00")),
        "status_effective_until": phase._instant_text(_at(next_day, "00:00:00")),
        "listing_date": None,
        "listing_source_id": None,
        "listing_source_as_of": None,
        "listing_available_at": None,
        "listing_effective_at": None,
        "listing_trading_days": None,
        "listing_calendar_id": None,
        "listing_calendar_source_id": None,
        "listing_calendar_source_as_of": None,
        "listing_calendar_available_at": None,
        "listing_calendar_effective_from": None,
        "listing_calendar_effective_until": None,
        "reported_status": "SUSPENDED",
    }


def _refs() -> dict[str, object]:
    return {
        "raw_artifact_ref": "terminal.v2.raw",
        "issuer_mapping_ref": "terminal.v2.issuer",
        "revision_ledger_ref": "terminal.v2.revision-ledger",
        "publisher_availability_ref": "terminal.v2.publisher",
        "rights_ref": "terminal.v2.rights",
        "query_page_refs": ["terminal.v2.event-set", "terminal.v2.page.1"],
        "acquisition_pre_ref": "terminal.v2.pre",
        "acquisition_post_ref": "terminal.v2.post",
    }


def _source_payload(request: PhaseOrderTerminalEvidenceRequestV2) -> dict[str, object]:
    refs = _refs()
    if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        source_time = "2026-09-14T15:00:01+08:00"
        status = _security_status(request)
        finality = None
    else:
        source_time = "2026-09-14T15:30:01+08:00"
        status = None
        start = max(
            datetime.fromisoformat(request.accepted_at),
            _at(request.target_date, "15:05:00"),
        )
        finality = {
            "schema_id": PAF_SESSION_FINALITY_V2_SCHEMA,
            "session_id": "controlled.session.2026-09-14",
            "finality_state": "SOURCE_SESSION_FINAL",
            "coverage_start": phase._instant_text(start),
            "coverage_end": phase._instant_text(_at(request.target_date, "15:30:00")),
            "coverage_end_inclusive": True,
            "endpoint_event_semantics": "INCLUDES_EXACT_15_30",
            "complete": True,
            "no_more_events": True,
            "revision_ledger_through": phase._instant_text(_at(request.target_date, "15:30:00")),
            "revision_ledger_through_inclusive": True,
            "publisher_available_at": source_time,
            "finalized_at": "2026-09-14T15:30:01+08:00",
            "event_set_ref": "terminal.v2.event-set",
            "event_identities": [{
                "event_fingerprint": HASH_D,
                "event_at": phase._instant_text(_at(request.target_date, "15:30:00")),
            }],
        }
        finality["event_set_digest"] = hashlib.sha256(
            phase._canonical(finality["event_identities"], "controlled.event_identities").encode("utf-8"),
        ).hexdigest()
    return {
        "schema_id": PHASE_ORDER_TERMINAL_EVIDENCE_V2_SCHEMA,
        "terminal_kind": request.terminal_kind,
        "request_digest": request.request_digest,
        "provider_id": "phase.provider",
        "provider_contract_id": "phase.provider.contract",
        "issuer_id": "controlled.market.issuer",
        "exchange": request.exchange,
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "phase_id": "FIXED_PRICE_MATCH",
        "source_record_id": "terminal.v2.record.1",
        "source_revision_id": "terminal.v2.revision.1",
        "source_revision_parent_sha256": HASH_A,
        "raw_payload_sha256": "0" * 64,
        "source_as_of": source_time,
        "publisher_available_at": source_time,
        "acquired_at": f"{request.target_date}T15:00:05+08:00" if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION" else f"{request.target_date}T15:30:05+08:00",
        "available_at": source_time,
        "rights_evidence_id": refs["rights_ref"],
        "source_evidence_refs": refs,
        "status_at_15_00": status,
        "session_finality": finality,
    }


def _raw_terminal_projection(value: dict[str, object]) -> dict[str, object]:
    raw_keys = (
        "terminal_kind", "provider_id", "provider_contract_id", "issuer_id",
        "exchange", "instrument_id", "target_date", "phase_id",
        "source_record_id", "source_revision_id", "source_revision_parent_sha256",
        "status_at_15_00", "session_finality",
    )
    projection = {name: value[name] for name in raw_keys}
    status = projection["status_at_15_00"]
    if type(status) is dict:
        normalized_status = dict(status)
        for name in (
            "status_source_as_of", "status_available_at", "status_effective_from",
            "status_effective_until", "listing_source_as_of", "listing_available_at",
            "listing_effective_at", "listing_calendar_source_as_of",
            "listing_calendar_available_at", "listing_calendar_effective_from",
            "listing_calendar_effective_until",
        ):
            if normalized_status.get(name) is not None:
                normalized_status[name] = phase._instant_text(
                    phase._instant(normalized_status[name], f"controlled.raw_status.{name}"),
                )
        projection["status_at_15_00"] = normalized_status
    finality = projection["session_finality"]
    if type(finality) is dict:
        normalized_finality = dict(finality)
        for name in (
            "coverage_start", "coverage_end", "revision_ledger_through",
            "publisher_available_at", "finalized_at",
        ):
            normalized_finality[name] = phase._instant_text(
                phase._instant(normalized_finality[name], f"controlled.raw_finality.{name}"),
            )
        normalized_finality["event_identities"] = [
            {
                "event_fingerprint": identity["event_fingerprint"],
                "event_at": phase._instant_text(
                    phase._instant(identity["event_at"], "controlled.raw_finality.event_at"),
                ),
            }
            for identity in normalized_finality["event_identities"]
        ]
        projection["session_finality"] = normalized_finality
    return projection


def _bundle(
    kind: str,
    *,
    payload_mutator=None,
    rights_change: bool = False,
    artifact_tamper: bool = False,
    terminal_owner_implemented: bool = True,
):
    adapter = FakeAdapter()
    base = replace(
        make_provider(adapter, phase_id="FIXED_PRICE_MATCH"),
        exchanges=("SSE", "SZSE"),
    )
    receipts: dict[str, DisclosureEvidenceReceipt] = {}
    raw_artifacts: dict[str, bytes] = {}
    clock_calls: list[str] = []
    reader_calls: list[PhaseOrderTerminalEvidenceRequestV2] = []
    artifact_calls: list[str] = []
    clock_iter = iter((_reading(kind, "pre"), _reading(kind, "post")))
    current_rights_generation = [5]
    clock_override: list[ClockReading] = []
    reader_revision = [HASH_D]

    def source_clock() -> ClockReading:
        clock_calls.append("clock")
        if clock_override:
            return clock_override.pop(0)
        return next(clock_iter)

    def record_acquisition(reading: ClockReading, digest: str) -> str:
        suffix = "pre" if not any(key.endswith(".pre") for key in receipts) else "post"
        reference = f"terminal.v2.{suffix}"
        receipts[reference] = DisclosureEvidenceReceipt.from_payload(
            reference,
            base.provider_contract_id,
            "ACQUISITION",
            {
                "query_digest": digest,
                "lower": phase._instant_text(reading.lower),
                "upper": phase._instant_text(reading.upper),
                "origin": reading.origin,
            },
        )
        return reference

    acquisition_authority = DisclosureProviderContract(
        provider_contract_id=base.provider_contract_id,
        adapter_type=FakeAdapter,
        adapter=adapter,
        read_evidence=lambda ref: receipts.get(ref),
        read_artifact=lambda ref, digest: None,
        extract_text=lambda raw: raw.decode("utf-8", errors="strict"),
        extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=record_acquisition,
    )

    def terminal_reader(request: PhaseOrderTerminalEvidenceRequestV2):
        reader_calls.append(request)
        payload = _source_payload(request)
        raw_record = _raw_terminal_projection(payload)
        raw_bytes = phase._canonical(raw_record, "controlled.terminal_raw").encode("utf-8")
        raw_artifacts["terminal.v2.raw"] = raw_bytes
        payload["raw_payload_sha256"] = hashlib.sha256(raw_bytes).hexdigest()
        if payload_mutator is not None:
            payload_mutator(payload)
        return payload

    def artifact_reader(ref: str, digest: str):
        artifact_calls.append(ref)
        if ref in raw_artifacts and digest == hashlib.sha256(raw_artifacts[ref]).hexdigest():
            return raw_artifacts[ref] + b"tampered" if artifact_tamper else raw_artifacts[ref]
        return None

    contract = replace(
        base,
        adapter=adapter,
        read_artifact=artifact_reader,
        acquisition_authority=acquisition_authority,
        read_phase_terminal_evidence_v2=(terminal_reader if terminal_owner_implemented else None),
    )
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
    owner_identity, resources_identity, clock_identity = object(), object(), object()
    owner_values = {
        "owner_identity": owner_identity,
        "resources_owner_identity": resources_identity,
        "clock_owner_identity": clock_identity,
        "configuration_digest": HASH_A,
        "resource_binding_digest": HASH_B,
        "source_use_rights_digest": HASH_C,
        "source_context_digest": HASH_D,
        "clock_binding_digest": HASH_A,
        "source_generation": 3,
        "owner_generation": 4,
        "rights_generation": 5,
        "revocation_generation": 6,
        "valid_from": f"{TARGET}T14:00:00+08:00",
        "valid_until": f"{TARGET}T16:00:00+08:00",
    }

    def owner_state(request):
        values = dict(owner_values)
        if rights_change:
            values["rights_generation"] = current_rights_generation[0]
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest, **values,
        )

    def source_validation(request, evidence, raw_bytes, pre, post, state):
        raw_record = phase._parse_canonical_json(raw_bytes, "controlled.terminal_raw")
        evidence_value = evidence.as_dict()
        if raw_record != _raw_terminal_projection(evidence_value):
            raise phase.PhaseEvidenceError("PHASE_TERMINAL_SOURCE_RECORD_NOT_CLOSED", "controlled.terminal_raw")
        assert pre.payload()["query_digest"] == request.request_digest
        assert post.payload()["query_digest"] == request.request_digest
        return phase._controlled_phase_evidence_source_validation_for_tests(
            request_digest=request.request_digest,
            evidence_digest=evidence.evidence_digest,
            raw_payload_sha256=evidence.as_dict()["raw_payload_sha256"],
            source_use_rights_digest=state.source_use_rights_digest,
            source_context_digest=state.source_context_digest,
            reader_revision_digest=reader_revision[0],
            source_generation=state.source_generation,
            rights_generation=state.rights_generation,
            revocation_generation=state.revocation_generation,
        )

    def revalidate(request, evidence, raw_bytes, pre, post, state):
        return owner_state(request)

    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract,
        acquisition_authority=acquisition_authority,
        owner_identity=owner_identity,
        source_clock=source_clock,
        preflight=lambda req: owner_state(req),
        validate_source=lambda *args: None,
        revalidate=lambda req, evidence, state: owner_state(req),
        revoke=lambda cap: None,
        preflight_terminal_v2=(owner_state if terminal_owner_implemented else None),
        validate_terminal_source_v2=(source_validation if terminal_owner_implemented else None),
        revalidate_terminal_v2=(revalidate if terminal_owner_implemented else None),
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    return (
        registry, contract, clock_calls, reader_calls, artifact_calls,
        adapter, owner_state, current_rights_generation, clock_override,
        reader_revision,
    )


def test_public_registry_terminal_v2_is_early_not_ready_with_zero_dispatch():
    registry, contract, clock_calls, reader_calls, artifact_calls, adapter, *_ = _bundle(
        "PAF_SESSION_FINALITY",
    )
    public = PhaseEvidenceProviderRegistry((contract,))
    result = public.issue_phase_order_terminal_evidence_v2(_request("PAF_SESSION_FINALITY"))
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_PROVIDER_NOT_READY"
    assert result.evidence is None and result.capability is None
    assert clock_calls == [] and reader_calls == [] and artifact_calls == []
    assert adapter.calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_missing_v2_owner_protocol_is_not_ready_before_clock_or_reader():
    registry, _, clock_calls, reader_calls, artifact_calls, adapter, *_ = _bundle(
        "PAF_SESSION_FINALITY", terminal_owner_implemented=False,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_SOURCE_OWNER_NOT_IMPLEMENTED"
    assert result.evidence is None and result.capability is None
    assert clock_calls == [] and reader_calls == [] and artifact_calls == []
    assert adapter.calls == []


@pytest.mark.parametrize(
    "kind",
    ["SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"],
)
def test_controlled_terminal_v2_issues_exact_owner_proof_and_revalidates_locally(kind):
    registry, _, clock_calls, reader_calls, artifact_calls, adapter, *_ = _bundle(kind)
    request = _request(kind)
    result = registry.issue_phase_order_terminal_evidence_v2(request)
    assert result.status == "QUALIFIED"
    assert result.code == "SOURCE_QUALIFIED"
    assert type(result.evidence) is phase.CanonicalPhaseOrderTerminalEvidenceV2
    assert type(result.capability) is phase.QualifiedPhaseOrderTerminalEvidenceCapabilityV2
    payload = result.evidence.as_dict()
    assert payload["terminal_kind"] == kind
    assert payload["request_digest"] == request.request_digest
    assert payload["phase_id"] == "FIXED_PRICE_MATCH"
    if kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        assert payload["status_at_15_00"]["status"] == "SUSPENDED"
        assert payload["session_finality"] is None
    else:
        assert payload["status_at_15_00"] is None
        assert payload["session_finality"]["coverage_end"] == _at(TARGET, "15:30:00").astimezone(phase._UTC).isoformat().replace("+00:00", "Z")
        assert payload["session_finality"]["coverage_end_inclusive"] is True
        assert payload["session_finality"]["endpoint_event_semantics"] == "INCLUDES_EXACT_15_30"
        assert payload["session_finality"]["event_identities"] == [{
            "event_fingerprint": HASH_D,
            "event_at": phase._instant_text(_at(TARGET, "15:30:00")),
        }]

    before = (len(clock_calls), len(reader_calls), len(artifact_calls), len(adapter.calls))
    assert registry.revalidate_phase_order_terminal_evidence_v2(result.capability, request) is result.capability
    after = (len(clock_calls), len(reader_calls), len(artifact_calls), len(adapter.calls))
    assert after == before

    foreign = PhaseEvidenceProviderRegistry(registry.contracts)
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        foreign.revalidate_phase_order_terminal_evidence_v2(result.capability, request)
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH"
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(result.capability, replace(request))
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_BINDING_MISMATCH"
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(copy.copy(result.capability), request)
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_NOT_CURRENT"

    registry.revoke_phase_order_terminal_evidence_v2(result.capability)
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(result.capability, request)
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_NOT_CURRENT"


@pytest.mark.parametrize("reading", [
    ClockReading(_at(TARGET, "15:30:00"), _at(TARGET, "15:30:00"), "CONTROLLED"),
    ClockReading(_at(TARGET, "15:29:59"), _at(TARGET, "15:30:00"), "CONTROLLED"),
    ClockReading(_at(TARGET, "15:29:59"), _at(TARGET, "15:30:01"), "CONTROLLED"),
])
def test_finality_exact_or_crossing_1530_is_unknown_and_does_not_read(reading):
    registry, _, clock_calls, reader_calls, artifact_calls, _, _, _, clock_override, _ = _bundle("PAF_SESSION_FINALITY")
    # The test owner returns this exact lower/upper pair for the only required
    # pre-read Clock call. No terminal reader runs across or at the endpoint.
    clock_override.append(reading)
    result = registry.issue_phase_order_terminal_evidence_v2(_request("PAF_SESSION_FINALITY"))
    assert result.status == "UNKNOWN"
    assert result.code == "PHASE_TERMINAL_ENDPOINT_UNKNOWN"
    assert result.evidence is None and result.capability is None
    assert len(clock_calls) == 1
    assert reader_calls == [] and artifact_calls == []


def test_terminal_clock_rollback_after_reader_never_issues_a_capability():
    registry, _, clock_calls, reader_calls, artifact_calls, adapter, _, _, clock_override, _ = _bundle(
        "PAF_SESSION_FINALITY",
    )
    clock_override.extend((
        ClockReading(_at(TARGET, "15:30:04"), _at(TARGET, "15:30:05"), "CONTROLLED"),
        ClockReading(_at(TARGET, "15:30:02"), _at(TARGET, "15:30:03"), "CONTROLLED"),
    ))
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_ACQUISITION_CLOCK_ROLLBACK"
    assert result.evidence is None and result.capability is None
    assert len(clock_calls) == 2 and len(reader_calls) == 1
    assert artifact_calls == []
    assert adapter.calls


@pytest.mark.parametrize("reading", [
    ClockReading(_at(TARGET, "15:00:00"), _at(TARGET, "15:00:00"), "CONTROLLED"),
    ClockReading(_at(TARGET, "14:59:59"), _at(TARGET, "15:00:00"), "CONTROLLED"),
    ClockReading(_at(TARGET, "14:59:59"), _at(TARGET, "15:00:01"), "CONTROLLED"),
])
def test_sse_invalidation_exact_or_crossing_1500_is_unknown_and_does_not_read(reading):
    registry, _, clock_calls, reader_calls, artifact_calls, adapter, _, _, clock_override, _ = _bundle(
        "SSE_PAF_SUSPENSION_INVALIDATION",
    )
    clock_override.append(reading)
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("SSE_PAF_SUSPENSION_INVALIDATION"),
    )
    assert result.status == "UNKNOWN"
    assert result.code == "PHASE_TERMINAL_ENDPOINT_UNKNOWN"
    assert result.evidence is None and result.capability is None
    assert len(clock_calls) == 1
    assert reader_calls == [] and artifact_calls == [] and adapter.calls == []


def test_paf_finality_requires_exact_complete_source_coverage():
    def incomplete(payload):
        payload["session_finality"]["complete"] = False

    registry, _, clock_calls, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=incomplete,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(_request("PAF_SESSION_FINALITY"))
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_SESSION_COVERAGE_INCOMPLETE"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []
    assert len(clock_calls) == 2


@pytest.mark.parametrize(
    "mutator,expected_code",
    [
        (lambda payload: payload["session_finality"].__setitem__("coverage_end_inclusive", False), "PHASE_TERMINAL_ENDPOINT_SEMANTICS_NOT_PROVEN"),
        (lambda payload: payload["session_finality"].__setitem__("event_set_digest", HASH_A), "PHASE_TERMINAL_EVENT_SET_DIGEST_MISMATCH"),
        (lambda payload: payload["session_finality"].__setitem__("event_set_ref", "missing.event.set"), "PHASE_TERMINAL_EVENT_SET_REFERENCE_MISSING"),
    ],
)
def test_paf_finality_rejects_ambiguous_endpoint_or_event_set_binding(mutator, expected_code):
    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=mutator,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(_request("PAF_SESSION_FINALITY"))
    assert result.status == "NOT_READY"
    assert result.code == expected_code
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


def test_v2_source_generation_change_revokes_capability_without_reacquisition():
    registry, _, clock_calls, reader_calls, artifact_calls, _, owner_state, rights_generation, _, _ = _bundle(
        "PAF_SESSION_FINALITY", rights_change=True,
    )
    request = _request("PAF_SESSION_FINALITY")
    result = registry.issue_phase_order_terminal_evidence_v2(request)
    assert result.status == "QUALIFIED"
    # Increment the owner generation after issuance. The final local gate must
    # reject and revoke without another Clock, source reader or raw fetch.
    # Increment the owner generation after issuance. The callback re-evaluates
    # this exact request without source or clock acquisition.
    rights_generation[0] = 7
    before = (len(clock_calls), len(reader_calls), len(artifact_calls))
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(result.capability, request)
    assert caught.value.code == "PHASE_TERMINAL_SOURCE_OWNER_GENERATION_CHANGED"
    assert (len(clock_calls), len(reader_calls), len(artifact_calls)) == before
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(result.capability, request)
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_NOT_CURRENT"


def test_sse_invalidation_is_sse_only_and_requires_source_suspended_state():
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        _request("SSE_PAF_SUSPENSION_INVALIDATION", exchange="SZSE")
    assert caught.value.code == "PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH"

    def normal_status(payload):
        payload["status_at_15_00"]["status"] = "NORMAL"

    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "SSE_PAF_SUSPENSION_INVALIDATION", payload_mutator=normal_status,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("SSE_PAF_SUSPENSION_INVALIDATION"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_SSE_STATUS_NOT_INVALIDATING"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


@pytest.mark.parametrize(
    "field,value",
    [
        ("instrument_id", "CN.SH.600001"),
        ("target_date", "2026-09-13"),
    ],
)
def test_sse_invalidation_status_must_match_exact_order_instrument_and_date(field, value):
    def mutate_status(payload):
        payload["status_at_15_00"][field] = value

    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "SSE_PAF_SUSPENSION_INVALIDATION", payload_mutator=mutate_status,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("SSE_PAF_SUSPENSION_INVALIDATION"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_CLOSE_STATUS_BINDING_INVALID"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


def test_paf_session_finality_cannot_carry_sse_suspension_status():
    def add_status(payload):
        payload["status_at_15_00"] = _security_status(
            _request("SSE_PAF_SUSPENSION_INVALIDATION"),
        )

    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=add_status,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_SESSION_FINALITY_REQUIRED"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


def test_szse_session_finality_does_not_reuse_sse_suspension_invalidation():
    registry, _, _, reader_calls, _, _, *_ = _bundle("PAF_SESSION_FINALITY")
    request = _request("PAF_SESSION_FINALITY", exchange="SZSE")
    result = registry.issue_phase_order_terminal_evidence_v2(request)
    assert result.status == "QUALIFIED"
    assert result.evidence is not None
    payload = result.evidence.as_dict()
    assert payload["exchange"] == "SZSE"
    assert payload["status_at_15_00"] is None
    assert payload["session_finality"]["endpoint_event_semantics"] == "INCLUDES_EXACT_15_30"
    assert len(reader_calls) == 1


def test_v2_request_rejects_quantity_drift_and_post_endpoint_acceptance():
    request = _request("PAF_SESSION_FINALITY")
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        replace(request, accepted_quantity=101)
    assert caught.value.code == "PHASE_TERMINAL_QUANTITY_BINDING_MISMATCH"
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        replace(request, accepted_at="2026-09-14T15:30:00+08:00")
    assert caught.value.code == "PHASE_TERMINAL_ACCEPTANCE_AFTER_ENDPOINT"


def test_v2_request_rejects_acceptance_on_a_different_shanghai_trade_date():
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        _request(
            "PAF_SESSION_FINALITY",
            accepted_at="2026-09-14T15:06:00-05:00",
        )
    assert caught.value.code == "PHASE_TERMINAL_ACCEPTANCE_DATE_MISMATCH"


@pytest.mark.parametrize(
    "mutator,expected_code",
    [
        (
            lambda payload: payload["session_finality"].__setitem__(
                "no_more_events", False,
            ),
            "PHASE_TERMINAL_SESSION_NOT_FINAL",
        ),
        (
            lambda payload: payload["session_finality"].__setitem__(
                "revision_ledger_through", phase._instant_text(_at(TARGET, "15:29:59")),
            ),
            "PHASE_TERMINAL_SESSION_COVERAGE_INVALID",
        ),
        (
            lambda payload: payload["session_finality"]["event_identities"][0].__setitem__(
                "event_at", phase._instant_text(_at(TARGET, "15:04:59")),
            ),
            "PHASE_TERMINAL_EVENT_IDENTITY_OUTSIDE_COVERAGE",
        ),
    ],
)
def test_paf_finality_rejects_missing_completion_or_event_set_closure(mutator, expected_code):
    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=mutator,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == expected_code
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


@pytest.mark.parametrize(
    "mutator",
    [
        lambda payload: payload["session_finality"]["event_identities"].append(
            dict(payload["session_finality"]["event_identities"][0]),
        ),
        lambda payload: payload["session_finality"]["event_identities"].append({
            "event_fingerprint": HASH_C,
            "event_at": phase._instant_text(_at(TARGET, "15:10:00")),
        }),
    ],
)
def test_paf_finality_rejects_duplicate_or_unsorted_event_identities(mutator):
    def mutate_and_redigest(payload):
        mutator(payload)
        identities = payload["session_finality"]["event_identities"]
        payload["session_finality"]["event_set_digest"] = hashlib.sha256(
            phase._canonical(identities, "controlled.event_identities").encode("utf-8"),
        ).hexdigest()

    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=mutate_and_redigest,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_EVENT_IDENTITIES_INVALID"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == []


def test_terminal_raw_artifact_digest_mismatch_never_issues_a_capability():
    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", artifact_tamper=True,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_RAW_ARTIFACT_DIGEST_MISMATCH"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == ["terminal.v2.raw"]


def test_owner_rejects_self_consistent_but_raw_unbound_event_identity():
    def alternate_event(payload):
        identities = payload["session_finality"]["event_identities"]
        identities[0]["event_fingerprint"] = HASH_C
        payload["session_finality"]["event_set_digest"] = hashlib.sha256(
            phase._canonical(identities, "controlled.event_identities").encode("utf-8"),
        ).hexdigest()

    registry, _, _, reader_calls, artifact_calls, *_ = _bundle(
        "PAF_SESSION_FINALITY", payload_mutator=alternate_event,
    )
    result = registry.issue_phase_order_terminal_evidence_v2(
        _request("PAF_SESSION_FINALITY"),
    )
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_TERMINAL_SOURCE_RECORD_NOT_CLOSED"
    assert result.evidence is None and result.capability is None
    assert len(reader_calls) == 1
    assert artifact_calls == ["terminal.v2.raw"]


def test_terminal_source_revision_change_revokes_without_new_clock_or_reader():
    registry, _, clock_calls, reader_calls, artifact_calls, _, _, _, _, revision_digest = _bundle(
        "PAF_SESSION_FINALITY",
    )
    request = _request("PAF_SESSION_FINALITY")
    result = registry.issue_phase_order_terminal_evidence_v2(request)
    assert result.status == "QUALIFIED"
    revision_digest[0] = HASH_C
    before = (len(clock_calls), len(reader_calls), len(artifact_calls))
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence_v2(result.capability, request)
    assert caught.value.code == "PHASE_TERMINAL_SOURCE_RECORD_CHANGED"
    assert (len(clock_calls), len(reader_calls), len(artifact_calls)) == before

