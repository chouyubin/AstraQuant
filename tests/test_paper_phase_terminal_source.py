from __future__ import annotations

from dataclasses import replace
from datetime import datetime, timedelta
import hashlib
import json

import pytest

from aq_next.data.equity_disclosures import DisclosureEvidenceReceipt, DisclosureProviderContract
import aq_next.data.paper_phase_evidence as phase
from aq_next.data.paper_phase_evidence import (
    PHASE_ORDER_TERMINAL_EVIDENCE_SCHEMA,
    PHASE_ORDER_TERMINAL_REQUEST_SCHEMA,
    PAF_SESSION_FINALITY_SCHEMA,
    PhaseEvidenceProviderRegistry,
    PhaseOrderTerminalEvidenceRequest,
    PhaseRuntimeCapabilityStatus,
)
from aq_next.persistence.ledger import ClockReading

from test_paper_phase_evidence_v1 import FakeAdapter, make_evidence, make_provider, make_request


TARGET = "2026-09-14"
HASH_A = "a" * 64
HASH_B = "b" * 64
HASH_C = "c" * 64
HASH_D = "d" * 64


def _at(day: str, value: str) -> datetime:
    return datetime.fromisoformat(f"{day}T{value}+08:00")


def _clock(day: str, lo: str, hi: str | None = None) -> ClockReading:
    return ClockReading(
        _at(day, lo), _at(day, hi or lo), "CONTROLLED_TRUSTED_CLOCK",
    )


def _status(request: phase.PhaseEvidenceRequest, available_at: datetime) -> dict[str, object]:
    next_day = (datetime.fromisoformat(request.target_date).date() + timedelta(days=1)).isoformat()
    # The terminal validator canonicalises the raw payload as strict JSON, so
    # every instant must already be a string (the v2 fixture does the same).
    return {
        "instrument_id": request.instrument_id,
        "target_date": request.target_date,
        "status": "SUSPENDED",
        "status_source_id": "controlled.official-status",
        "status_source_as_of": phase._instant_text(_at(request.target_date, "15:00:00")),
        "status_available_at": phase._instant_text(available_at),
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


def _build_owner_bundle(terminal_kind: str, *, include_runtime_inspector: bool = False):
    phase_request = make_request(
        "FIXED_PRICE_MATCH",
        requested_time="15:06:00",
        scope="FIXED_NONOVERLAP_INCREMENT_SHARE",
    )
    phase_bytes = b"controlled-phase-source-bytes"
    terminal_bytes = b"controlled-terminal-source-bytes"
    phase_raw_digest = hashlib.sha256(phase_bytes).hexdigest()
    phase_value, phase_request, base_contract, _, _ = make_evidence(
        phase_request,
        raw_hash=phase_raw_digest,
        scope="FIXED_NONOVERLAP_INCREMENT_SHARE",
    )
    adapter = FakeAdapter()
    base_contract = replace(base_contract, adapter=adapter)
    adapter.result = phase_value
    adapter.calls.clear()

    receipts: dict[str, DisclosureEvidenceReceipt] = {}
    acquisition_counts: dict[str, int] = {}
    terminal_reads: list[PhaseOrderTerminalEvidenceRequest] = []
    clock_readings = [
        _clock("2026-10-04", "08:59:59", "09:00:00"),
        _clock("2026-10-04", "09:00:01", "09:00:02"),
        _clock("2026-10-04", "09:00:03", "09:00:04"),
        _clock("2026-10-04", "09:00:05", "09:00:06"),
    ]
    clock_calls: list[int] = []

    def source_clock() -> ClockReading:
        clock_calls.append(1)
        return clock_readings.pop(0)

    def record_acquisition(reading: ClockReading, digest: str) -> str:
        sequence = acquisition_counts.get(digest, 0)
        acquisition_counts[digest] = sequence + 1
        prefix = "row.1" if digest == phase_request.request_digest else "terminal"
        suffix = "pre" if sequence == 0 else "post"
        reference = f"{prefix}.{suffix}"
        receipts[reference] = DisclosureEvidenceReceipt.from_payload(
            reference,
            base_contract.provider_contract_id,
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
        provider_contract_id=base_contract.provider_contract_id,
        adapter_type=FakeAdapter,
        adapter=adapter,
        read_evidence=lambda ref: receipts.get(ref),
        read_artifact=lambda ref, digest: None,
        extract_text=lambda raw: raw.decode("utf-8", errors="strict"),
        extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=record_acquisition,
    )

    def physical_set(request: phase.PhaseEvidenceRequest):
        return {
            "schema_id": phase.PHYSICAL_OBSERVATIONS_SCHEMA,
            "instrument_id": request.instrument_id,
            "target_date": request.target_date,
            "phase_id": request.phase_id,
            "complete": True,
            "reader_revision_digest": HASH_C,
            "observation_refs": ["row.1.raw", "terminal.raw"],
        }

    def artifact_reader(ref: str, digest: str):
        expected = {
            "row.1.raw": (phase_bytes, phase_raw_digest),
            "terminal.raw": (terminal_bytes, hashlib.sha256(terminal_bytes).hexdigest()),
        }.get(ref)
        return expected[0] if expected is not None and expected[1] == digest else None

    def terminal_reader(request: PhaseOrderTerminalEvidenceRequest):
        terminal_reads.append(request)
        pre_lower = "2026-10-04T01:00:03Z"
        status_payload = (
            _status(request.phase_request, _at("2026-10-04", "09:00:03"))
            if request.terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION"
            else None
        )
        finality = None
        if request.terminal_kind == "PAF_SESSION_FINALITY":
            finality = {
                "schema_id": PAF_SESSION_FINALITY_SCHEMA,
                "session_id": "controlled.session.2026-09-14",
                "finality_state": "SOURCE_SESSION_FINAL",
                "coverage_start": request.phase_request.query_window_start,
                "coverage_end": request.phase_request.phase_opportunity_end_at,
                "complete": True,
                "no_more_events": True,
                "revision_ledger_through": request.phase_request.phase_opportunity_end_at,
                "publisher_available_at": pre_lower,
                "finalized_at": "2026-09-14T15:30:01+08:00",
                "event_set_digest": HASH_D,
            }
        return {
            "schema_id": PHASE_ORDER_TERMINAL_EVIDENCE_SCHEMA,
            "terminal_kind": request.terminal_kind,
            "request_digest": request.request_digest,
            "phase_request_digest": request.phase_request.request_digest,
            "phase_evidence_digest": request.phase_evidence_digest,
            "provider_id": base_contract.provider_id,
            "provider_contract_id": base_contract.provider_contract_id,
            "issuer_id": "controlled.market.issuer",
            "exchange": request.phase_request.exchange,
            "instrument_id": request.phase_request.instrument_id,
            "target_date": request.phase_request.target_date,
            "phase_id": "FIXED_PRICE_MATCH",
            "source_record_id": "terminal.record.1",
            "source_revision_id": "terminal.revision.1",
            "source_revision_parent_sha256": HASH_A,
            "raw_payload_sha256": hashlib.sha256(terminal_bytes).hexdigest(),
            "source_as_of": pre_lower,
            "publisher_available_at": pre_lower,
            "acquired_at": "2026-10-04T01:00:06Z",
            "available_at": pre_lower,
            "rights_evidence_id": "terminal.rights",
            "source_evidence_refs": {
                "raw_artifact_ref": "terminal.raw",
                "issuer_mapping_ref": "terminal.issuer",
                "revision_ledger_ref": "terminal.revision-ledger",
                "publisher_availability_ref": "terminal.publisher",
                "rights_ref": "terminal.rights",
                "query_page_refs": ["terminal.page.1"],
                "acquisition_pre_ref": "terminal.pre",
                "acquisition_post_ref": "terminal.post",
            },
            "status_at_15_00": status_payload,
            "session_finality": finality,
        }

    contract = replace(
        base_contract,
        read_evidence=physical_set,
        read_artifact=artifact_reader,
        acquisition_authority=acquisition_authority,
        read_phase_terminal_evidence=terminal_reader,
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

    owner_identity = object()
    resource_identity = object()
    clock_identity = object()
    values = {
        "owner_identity": owner_identity,
        "resources_owner_identity": resource_identity,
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
        "valid_from": "2026-10-04T08:00:00+08:00",
        "valid_until": "2026-10-04T10:00:00+08:00",
    }

    def phase_state(request):
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest, **values,
        )

    def terminal_state(request):
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest, **values,
        )

    static_inspect_calls: list[int] = []

    def inspect_static(*args, **kwargs):
        static_inspect_calls.append(1)
        return PhaseRuntimeCapabilityStatus(
            "READY", "FIXED_PRICE_MATCH", HASH_A, HASH_B,
            contract.provider_contract_id, 3, 5, 6,
            ("FIXED_NONOVERLAP_INCREMENT_SHARE",),
            "CONTROLLED_STATIC_SOURCE_READY", "CONTROLLED",
        )

    def source_validation(request, evidence, observation_set, raw_bytes, pre, post, owner_state):
        value = evidence.as_dict()
        return phase._controlled_phase_evidence_source_validation_for_tests(
            request_digest=request.request_digest,
            evidence_digest=evidence.evidence_digest,
            raw_payload_sha256=value["raw_payload_sha256"],
            source_use_rights_digest=owner_state.source_use_rights_digest,
            source_context_digest=owner_state.source_context_digest,
            reader_revision_digest=observation_set["reader_revision_digest"],
            source_generation=owner_state.source_generation,
            rights_generation=owner_state.rights_generation,
            revocation_generation=owner_state.revocation_generation,
        )

    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract,
        acquisition_authority=acquisition_authority,
        owner_identity=owner_identity,
        source_clock=source_clock,
        preflight=phase_state,
        preflight_terminal=terminal_state,
        validate_source=source_validation,
        validate_terminal_source=source_validation,
        revalidate=lambda request, evidence, state: phase_state(request),
        revalidate_terminal=lambda request, evidence, state: terminal_state(request),
        revoke=lambda capability: None,
        inspect_runtime_capability=inspect_static if include_runtime_inspector else None,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    phase_result = registry.issue_phase_evidence(
        contract.provider_contract_id, phase_request, source_clock=source_clock,
    )
    assert phase_result.status == "PRESENT"
    terminal_request = PhaseOrderTerminalEvidenceRequest(
        schema_id=PHASE_ORDER_TERMINAL_REQUEST_SCHEMA,
        terminal_kind=terminal_kind,
        account_id="account.controlled.1",
        order_id=phase_request.order_id,
        expected_ledger_version=7,
        terms_digest=HASH_A,
        execution_policy_digest=phase_request.execution_policy_digest,
        phase_manifest_digest=HASH_B,
        phase_request=phase_request,
        phase_evidence_digest=phase_result.evidence.evidence_digest,
        accepted_at=phase_request.accepted_at,
        phase_accept_sequence=1,
        remaining_quantity=50,
        confirmed_fill_history_digest=HASH_C,
    )
    return registry, contract, terminal_request, phase_result, terminal_reads, clock_calls, static_inspect_calls


def test_public_empty_registry_terminal_issue_is_not_ready_and_calls_nothing():
    request = make_request(
        "FIXED_PRICE_MATCH", requested_time="15:06:00",
        scope="FIXED_NONOVERLAP_INCREMENT_SHARE",
    )
    adapter = FakeAdapter()
    contract = make_provider(adapter, phase_id="FIXED_PRICE_MATCH")
    reader_calls: list[str] = []
    provider = replace(
        contract,
        read_phase_terminal_evidence=lambda value: reader_calls.append("terminal"),
    )
    registry = PhaseEvidenceProviderRegistry((provider,))
    clock_calls: list[int] = []
    result = registry.issue_phase_evidence(
        provider.provider_contract_id, request,
        source_clock=lambda: clock_calls.append(1),
    )
    terminal_request = PhaseOrderTerminalEvidenceRequest(
        schema_id=PHASE_ORDER_TERMINAL_REQUEST_SCHEMA,
        terminal_kind="PAF_SESSION_FINALITY",
        account_id="account.paper.1",
        order_id=request.order_id,
        expected_ledger_version=0,
        terms_digest=HASH_A,
        execution_policy_digest=request.execution_policy_digest,
        phase_manifest_digest=HASH_B,
        phase_request=request,
        phase_evidence_digest=HASH_C,
        accepted_at=request.accepted_at,
        phase_accept_sequence=1,
        remaining_quantity=10,
        confirmed_fill_history_digest=HASH_D,
    )
    terminal = registry.issue_phase_order_terminal_evidence(terminal_request, result)
    assert result.status == "NOT_READY"
    assert terminal.status == "NOT_READY"
    assert terminal.capability is None and terminal.evidence is None
    assert adapter.calls == []
    assert clock_calls == []
    assert reader_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


@pytest.mark.parametrize(
    "terminal_kind",
    ["SSE_PAF_SUSPENSION_INVALIDATION", "PAF_SESSION_FINALITY"],
)
def test_controlled_terminal_owner_issues_and_revalidates_exact_local_proof(terminal_kind):
    registry, _, request, phase_result, terminal_reads, clock_calls, _ = _build_owner_bundle(terminal_kind)
    resolution = registry.issue_phase_order_terminal_evidence(request, phase_result)
    assert resolution.status == "QUALIFIED"
    assert resolution.code == "SOURCE_QUALIFIED"
    assert resolution.evidence is not None
    assert resolution.capability is not None
    assert resolution.evidence.qualification == "UNQUALIFIED"
    payload = resolution.evidence.as_dict()
    assert payload["terminal_kind"] == terminal_kind
    assert payload["phase_evidence_digest"] == phase_result.evidence.evidence_digest
    if terminal_kind == "SSE_PAF_SUSPENSION_INVALIDATION":
        assert payload["status_at_15_00"]["status"] == "SUSPENDED"
        assert payload["session_finality"] is None
    else:
        assert payload["status_at_15_00"] is None
        # The validator normalises every instant to UTC text, so compare the
        # instants rather than their textual spellings.
        assert phase._instant(
            payload["session_finality"]["coverage_end"], "coverage_end",
        ) == phase._instant(
            request.phase_request.phase_opportunity_end_at, "phase_opportunity_end_at",
        )
        assert phase._instant(
            payload["session_finality"]["finalized_at"], "finalized_at",
        ) > phase._instant(
            request.phase_request.phase_opportunity_end_at, "phase_opportunity_end_at",
        )

    before_reads = len(terminal_reads)
    before_clock = len(clock_calls)
    same = registry.revalidate_phase_order_terminal_evidence(
        resolution.capability, request, phase_result,
    )
    assert same is resolution.capability
    assert len(terminal_reads) == before_reads
    assert len(clock_calls) == before_clock

    foreign = PhaseEvidenceProviderRegistry(registry.contracts)
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        foreign.revalidate_phase_order_terminal_evidence(
            resolution.capability, request, phase_result,
        )
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_REGISTRY_MISMATCH"

    registry.revoke_phase_order_terminal_evidence(resolution.capability)
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        registry.revalidate_phase_order_terminal_evidence(
            resolution.capability, request, phase_result,
        )
    assert caught.value.code == "PHASE_TERMINAL_CAPABILITY_NOT_CURRENT"


def test_terminal_request_rejects_foreign_phase_result_and_sse_proof_for_szse():
    home = _build_owner_bundle("PAF_SESSION_FINALITY")
    registry, request, home_result, terminal_reads = home[0], home[2], home[3], home[4]
    # A real phase result issued by a *different* registry was never issued
    # here, so it must be denied before any clock, adapter or reader call. This
    # cannot be forged with ``dataclasses.replace``: ``PhaseEvidenceResult`` is
    # fail-fast bound to its request (PHASE_RESULT_BINDING_MISMATCH), so only a
    # genuinely foreign-but-valid result expresses the intended case.
    foreign = _build_owner_bundle("PAF_SESSION_FINALITY")
    denied = registry.issue_phase_order_terminal_evidence(request, foreign[3])
    assert denied.status == "NOT_READY"
    assert denied.code == "PHASE_TERMINAL_PHASE_EVIDENCE_NOT_ISSUED"
    assert terminal_reads == []
    assert home_result.evidence is not None

    # An SSE-only terminal kind cannot be bound to a SZSE phase request; the
    # fail-fast validator rejects it at construction time.
    with pytest.raises(phase.PhaseEvidenceError) as caught:
        replace(
            request,
            terminal_kind="SSE_PAF_SUSPENSION_INVALIDATION",
            phase_request=replace(
                request.phase_request, exchange="SZSE", instrument_id="CN.SZ.000001",
            ),
        )
    assert caught.value.code == "PHASE_TERMINAL_EXCHANGE_KIND_MISMATCH"


def test_static_runtime_phase_inspect_is_source_typed_but_empty_registry_stays_closed():
    request = make_request(
        "FIXED_PRICE_MATCH", requested_time="15:06:00",
        scope="FIXED_NONOVERLAP_INCREMENT_SHARE",
    )
    adapter = FakeAdapter()
    contract = make_provider(adapter, phase_id="FIXED_PRICE_MATCH")
    callback_calls: list[str] = []
    contract = replace(
        contract,
        read_phase_terminal_evidence=lambda value: callback_calls.append("terminal"),
    )
    registry = PhaseEvidenceProviderRegistry((contract,))
    clock_calls: list[int] = []
    status = registry.inspect_runtime_phase_capability(
        "FIXED_PRICE_MATCH", resources=None, application=None,
        profile_lease=None, execution_policy=None,
        configuration_digest=HASH_A, resource_binding_digest=HASH_B,
    )
    assert type(status) is PhaseRuntimeCapabilityStatus
    assert status.status == "NOT_READY"
    assert status.code == "PHASE_PROVIDER_NOT_READY"
    assert status.qualification == "NOT_QUALIFIED"
    assert status.provider_contract_id is None
    assert status.supported_scopes == ()
    assert adapter.calls == []
    assert callback_calls == []
    assert clock_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_controlled_runtime_inspection_never_calls_owner_or_returns_source_ready():
    registry, _, _, _, terminal_reads, clock_calls, static_calls = _build_owner_bundle(
        "PAF_SESSION_FINALITY", include_runtime_inspector=True,
    )
    before_clock = len(clock_calls)
    before_terminal = len(terminal_reads)
    status = registry.inspect_runtime_phase_capability(
        "FIXED_PRICE_MATCH", resources=None, application=None,
        profile_lease=None, execution_policy=None,
        configuration_digest=HASH_A, resource_binding_digest=HASH_B,
    )
    assert status.status == "NOT_READY"
    assert status.code == "PHASE_PROVIDER_NOT_READY"
    assert status.qualification == "CONTROLLED"
    assert static_calls == []
    assert len(clock_calls) == before_clock
    assert len(terminal_reads) == before_terminal

    forged = PhaseRuntimeCapabilityStatus(
        "READY", "FIXED_PRICE_MATCH", HASH_A, HASH_B,
        "controlled.provider", 3, 5, 6,
        ("FIXED_NONOVERLAP_INCREMENT_SHARE",),
        "CONTROLLED_STATIC_SOURCE_READY", "CONTROLLED",
    )
    assert type(forged) is PhaseRuntimeCapabilityStatus
    assert forged.status == "READY"
    assert forged.qualification == "CONTROLLED"
