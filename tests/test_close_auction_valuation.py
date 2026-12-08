"""CONTROLLED close-auction valuation contract checks; no live provider calls."""
from copy import copy
from dataclasses import fields, replace
from datetime import datetime, timedelta
from pathlib import Path
import os
import pickle

import pytest

import aq_next.data.paper_phase_evidence as phase
import aq_next.data.paper_phase_valuation as valuation
from aq_next.data.equity_disclosures import DisclosureProviderContract
from aq_next.data.paper_phase_valuation import (
    CLOSE_AUCTION_PAYLOAD_SCHEMA,
    CloseAuctionValuationError,
    CloseAuctionValuationRequest,
    PhaseValuationError,
    PhaseValuationRequest,
    validate_issued_close_auction_valuation,
)
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_phase_evidence_v1 import FakeAdapter, make_provider


DAY = "2026-09-14"
POLICY = "a" * 64
MANIFEST = "b" * 64
SCOPE = "c" * 64
RIGHTS = "d" * 64
CONTEXT = "e" * 64
ROW = "f" * 64
SYMBOLS = ("CN.SH.600000", "CN.SZ.000001")


def _at(value):
    return datetime.fromisoformat(f"{DAY}T{value}+08:00")


def request_for(*, account_id="account.controlled", version=7, symbols=SYMBOLS,
                lower="14:58:04", upper=None, origin="CONTROLLED_CLOCK"):
    upper = lower if upper is None else upper
    return CloseAuctionValuationRequest(
        account_id, version, tuple(symbols), DAY, "CLOSE_AUCTION", POLICY, MANIFEST, SCOPE,
        ClockReading(_at(lower), _at(upper), origin),
    )


def _payload_for(request, owner_state, *, source_as_of=None, expiry=None):
    verified = request.requested_at
    source_at = source_as_of or (verified.lower - timedelta(seconds=4))
    marks = []
    for symbol in request.instrument_ids:
        exchange = "SSE" if symbol.startswith("CN.SH.") else "SZSE"
        marks.append({
            "instrument_id": symbol,
            "exchange": exchange,
            "price": "10.00",
            "price_basis": "RAW",
            "price_kind": "CLOSE_AUCTION_INDICATIVE_REFERENCE",
            "source_phase": "CLOSE_AUCTION",
            "finality_state": "PRE_FINAL",
            "source_as_of": source_at.isoformat(),
            "publisher_available_at": (source_at + timedelta(seconds=1)).isoformat(),
            "acquired_at": (source_at + timedelta(seconds=2)).isoformat(),
            "session_id": f"{exchange}:{symbol}:{DAY}:CLOSE_AUCTION",
            "source_record_id": f"record:{symbol}",
            "source_revision_id": f"revision:{symbol}:1",
            "source_revision_parent_sha256": ROW,
            "correction_chain_digest": "1" * 64,
            "raw_row_digest": "2" * 64,
            "status": "TRADABLE",
            "status_as_of": verified.lower.isoformat(),
            "status_digest": "3" * 64,
            "corporate_actions_status": "NO_UNAPPLIED_ACTIONS",
            "corporate_actions_digest": "4" * 64,
            "coverage_start": _at("14:57:00").isoformat(),
            "coverage_end": verified.upper.isoformat(),
        })
    return {
        "schema_id": CLOSE_AUCTION_PAYLOAD_SCHEMA,
        "request_digest": request.request_digest,
        "account_id": request.account_id,
        "ledger_version": request.ledger_version,
        "instrument_ids": list(request.instrument_ids),
        "target_date": request.target_date,
        "phase_id": request.phase_id,
        "provider_id": "phase.provider",
        "provider_contract_id": "phase.provider.contract",
        "clock_origin": request.requested_at.origin,
        "verified_at": {
            "lower": verified.lower.isoformat(),
            "upper": verified.upper.isoformat(),
            "origin": verified.origin,
        },
        "valid_until": (expiry or verified.upper + timedelta(seconds=60)).isoformat(),
        "source_use_rights_digest": owner_state.source_use_rights_digest,
        "source_context_digest": owner_state.source_context_digest,
        "coverage_receipt_digest": "5" * 64,
        "marks": marks,
    }


def controlled_close_registry(*, expected_account="account.controlled", expected_version=7,
                               expected_symbols=SYMBOLS, max_quote_age_s=30,
                               resource_binding=None, mutate=None, rights="QUALIFIED",
                               generation_change=False):
    adapter = FakeAdapter()
    authority = DisclosureProviderContract(
        provider_contract_id="phase.provider.contract", adapter_type=FakeAdapter, adapter=adapter,
        read_evidence=lambda ref: None, read_artifact=lambda ref, digest: None,
        extract_text=lambda value: value.decode(), extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=lambda reading, digest: None,
    )
    contract = replace(
        make_provider(adapter), acquisition_authority=authority,
        phase_ids=("CLOSE_AUCTION",), exchanges=("SSE", "SZSE"),
    )
    owner_id, resource_id, clock_id = object(), object(), object()
    state = {
        "reads": 0, "local_revalidations": 0, "preflights": 0,
        "rights": rights, "generation": 1, "mutate": mutate,
        "generation_change": generation_change,
    }

    def preflight(request):
        state["preflights"] += 1
        if state["rights"] != "QUALIFIED":
            raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_RIGHTS_UNKNOWN", "UNKNOWN")
        if (request.account_id != expected_account or request.ledger_version != expected_version
                or request.instrument_ids != tuple(expected_symbols)):
            raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_SCOPE_MISMATCH", "NOT_READY")
        return phase._controlled_phase_evidence_owner_state_for_tests(
            request_digest=request.request_digest, owner_identity=owner_id,
            resources_owner_identity=resource_id, clock_owner_identity=clock_id,
            configuration_digest=POLICY,
            resource_binding_digest=resource_binding or request.resources_scope_digest,
            source_use_rights_digest=RIGHTS, source_context_digest=CONTEXT,
            clock_binding_digest=MANIFEST, source_generation=1, owner_generation=state["generation"],
            rights_generation=1, revocation_generation=0,
            risk_max_quote_age_s=max_quote_age_s,
            valid_from=request.requested_at.lower.isoformat(),
            valid_until=_at("14:59:59.999999").isoformat(),
        )

    def read(request, owner_state, *, deadline):
        assert type(deadline) is float
        state["reads"] += 1
        value = _payload_for(request, owner_state)
        if mutate is not None:
            mutate(value)
        return value

    def local_revalidate(request, payload, owner_state):
        state["local_revalidations"] += 1
        if state["generation_change"]:
            state["generation"] += 1
        return preflight(request)

    registry = phase._controlled_phase_evidence_registry_for_tests(
        contract, acquisition_authority=authority, owner_identity=owner_id,
        source_clock=lambda: (_ for _ in ()).throw(AssertionError("controlled path must not read a source clock")),
        preflight=lambda request: None, validate_source=lambda *args: None,
        revalidate=lambda *args: None, revoke=lambda capability: None,
        preflight_close_auction_valuation=preflight,
        read_close_auction_valuation=read,
        revalidate_close_auction_valuation=local_revalidate,
        _test_token=phase._CONTROLLED_TEST_TOKEN,
    )
    return registry, state


def _assert_denied(result, status=None):
    assert result.status in ({status} if status else {"NOT_READY", "UNKNOWN", "ERROR"})
    assert result.payload is None
    assert result.capability is None
    assert result.request_digest


def test_modules_import_from_the_full_copy_candidate_with_external_bytecode_cache():
    candidate = Path(__file__).resolve().parents[1]
    assert Path(phase.__file__).resolve().is_relative_to(candidate)
    assert Path(valuation.__file__).resolve().is_relative_to(candidate)
    assert Path(__file__).resolve().is_relative_to(candidate)
    cache = os.environ.get("PYTHONPYCACHEPREFIX")
    if cache:
        assert Path(phase.__cached__).resolve().is_relative_to(Path(cache).resolve())
        assert Path(valuation.__cached__).resolve().is_relative_to(Path(cache).resolve())


def test_close_request_is_exact_typed_and_keeps_open_paf_contract_separate():
    request = request_for()
    assert request.as_dict()["schema_id"] == "AQN-PAPER-CLOSE-AUCTION-VALUATION-REQUEST/1"
    assert request.request_digest == request.request_digest
    with pytest.raises(PhaseValuationError):
        PhaseValuationRequest(
            request.account_id, request.ledger_version, request.instrument_ids, DAY,
            "CLOSE_AUCTION", POLICY, MANIFEST, SCOPE, request.requested_at,
        )
    registry, _ = controlled_close_registry()
    with pytest.raises(PhaseValuationError, match="REQUEST_INVALID"):
        registry.issue_close_auction_valuation(dict(request.as_dict()))

    class CloseRequestSubclass(CloseAuctionValuationRequest):
        pass

    subclass = CloseRequestSubclass(
        request.account_id, request.ledger_version, request.instrument_ids, request.target_date,
        request.phase_id, request.policy_digest, request.phase_manifest_digest,
        request.resources_scope_digest, request.requested_at,
    )
    with pytest.raises(PhaseValuationError, match="REQUEST_INVALID"):
        registry.issue_close_auction_valuation(subclass)


@pytest.mark.parametrize("lower,upper", [
    ("14:56:59.999", "14:56:59.999"),
    ("14:59:59.900", "15:00:00.000"),
    ("14:59:59.900", "15:00:00.100"),
    ("15:00:00.000", "15:00:00.000"),
])
def test_request_rejects_clock_outside_close_window(lower, upper):
    with pytest.raises(PhaseValuationError, match="WINDOW"):
        request_for(lower=lower, upper=upper)


@pytest.mark.parametrize("change", [
    lambda body: body["marks"].pop(),
    lambda body: body["marks"][0].update(price_basis="ADJUSTED"),
    lambda body: body["marks"][0].update(price_kind="OFFICIAL_CLOSE"),
    lambda body: body["marks"][0].update(finality_state="FINAL"),
    lambda body: body["marks"][0].update(source_as_of=f"{DAY}T15:00:00+08:00"),
    lambda body: body["marks"][0].update(publisher_available_at=None),
    lambda body: body["marks"][0].update(status="UNKNOWN"),
    lambda body: body["marks"][0].update(status="SUSPENDED"),
    lambda body: body["marks"][0].update(corporate_actions_status="UNAPPLIED_ACTIONS"),
    lambda body: body.update(valid_until=f"{DAY}T15:00:01+08:00"),
    lambda body: body["marks"][0].update(price="10.001"),
])
def test_malformed_or_incomplete_rows_fail_closed_without_partial_payload(change):
    registry, state = controlled_close_registry(mutate=change)
    result = registry.issue_close_auction_valuation(request_for())
    _assert_denied(result, "UNKNOWN")
    assert state["reads"] == 1
    assert registry._issued_close_auction_valuations == {}


def test_positive_controlled_issue_and_local_revalidation_do_not_refetch_or_refresh_expiry():
    request = request_for()
    registry, state = controlled_close_registry()
    result = registry.issue_close_auction_valuation(request)
    assert result.status == "CONTROLLED"
    assert [field.name for field in fields(result)] == [
        "status", "request_digest", "payload", "capability", "code",
    ]
    assert result.payload["instrument_ids"] == list(SYMBOLS)
    assert result.capability.request_digest == request.request_digest
    verified = validate_issued_close_auction_valuation(result, request, request.requested_at)
    assert verified == result.payload
    body = result.capability._body
    later = ClockReading(_at("14:58:10"), _at("14:58:10"), request.requested_at.origin)
    assert registry.revalidate_close_auction_valuation(result.capability, request, later) is result.capability
    assert result.capability._body == body
    assert state["reads"] == 1
    assert state["local_revalidations"] == 3


def test_resolution_payload_tampering_is_not_current():
    request = request_for()
    registry, _ = controlled_close_registry()
    result = registry.issue_close_auction_valuation(request)
    result.payload["marks"][0]["price"] = "11.00"
    with pytest.raises(CloseAuctionValuationError, match="RESOLUTION_NOT_CURRENT"):
        validate_issued_close_auction_valuation(result, request, request.requested_at)


def test_freshness_uses_source_as_of_even_when_the_old_row_is_acquired_again():
    def old_row(body):
        row = body["marks"][0]
        row["source_as_of"] = _at("14:57:00").isoformat()
        row["publisher_available_at"] = _at("14:57:01").isoformat()
        row["acquired_at"] = _at("14:58:03").isoformat()

    registry, state = controlled_close_registry(max_quote_age_s=30, mutate=old_row)
    result = registry.issue_close_auction_valuation(request_for())
    _assert_denied(result, "UNKNOWN")
    assert state["reads"] == 1
    assert state["local_revalidations"] == 0


def test_missing_scope_rights_or_qualification_zeroes_reader_and_data_dispatch():
    request = request_for()
    mismatched_scope, scope_state = controlled_close_registry(resource_binding="9" * 64)
    result = mismatched_scope.issue_close_auction_valuation(request)
    _assert_denied(result, "NOT_READY")
    assert scope_state["reads"] == 0

    unknown_rights, rights_state = controlled_close_registry(rights="UNKNOWN")
    result = unknown_rights.issue_close_auction_valuation(request)
    _assert_denied(result, "UNKNOWN")
    assert rights_state["reads"] == 0

    adapter = FakeAdapter()
    contract = make_provider(adapter)
    calls = {"factory": 0}
    def unused_factory(**kwargs):
        calls["factory"] += 1
        raise AssertionError("unqualified catalog must not reserve or dispatch DATA")
    empty = phase.PhaseEvidenceProviderRegistry((contract,), data_usage_capability_factory=unused_factory)
    result = empty.issue_close_auction_valuation(request)
    _assert_denied(result, "NOT_READY")
    assert calls["factory"] == 0


@pytest.mark.parametrize("account,version,symbols", [
    ("other.account", 7, SYMBOLS),
    ("account.controlled", 8, SYMBOLS),
    ("account.controlled", 7, (SYMBOLS[0],)),
])
def test_owner_rejects_wrong_account_version_or_partial_held_target_union(account, version, symbols):
    registry, state = controlled_close_registry()
    result = registry.issue_close_auction_valuation(
        request_for(account_id=account, version=version, symbols=symbols),
    )
    _assert_denied(result, "NOT_READY")
    assert state["reads"] == 0


def test_capability_rejects_foreign_owner_changed_account_version_and_generation():
    request = request_for()
    registry, state = controlled_close_registry()
    result = registry.issue_close_auction_valuation(request)
    other, _ = controlled_close_registry()
    with pytest.raises(CloseAuctionValuationError, match="CAPABILITY_NOT_CURRENT"):
        other.revalidate_close_auction_valuation(result.capability, request, request.requested_at)
    with pytest.raises(CloseAuctionValuationError, match="CAPABILITY_NOT_CURRENT"):
        registry.revalidate_close_auction_valuation(
            result.capability, replace(request, account_id="other.account"), request.requested_at,
        )
    with pytest.raises(CloseAuctionValuationError, match="CAPABILITY_NOT_CURRENT"):
        registry.revalidate_close_auction_valuation(
            result.capability, replace(request, ledger_version=request.ledger_version + 1), request.requested_at,
        )
    with pytest.raises(TypeError, match="process-local"):
        pickle.dumps(result.capability)
    with pytest.raises(TypeError, match="process-local"):
        copy(result.capability)
    state["generation_change"] = True
    with pytest.raises(CloseAuctionValuationError, match="GENERATION_CHANGED"):
        registry.revalidate_close_auction_valuation(result.capability, request, request.requested_at)
    assert state["reads"] == 1


def test_quote_age_and_expiry_are_independent_on_revalidation():
    request = request_for()
    registry, state = controlled_close_registry(max_quote_age_s=30)
    result = registry.issue_close_auction_valuation(request)
    later = ClockReading(_at("14:58:35"), _at("14:58:35"), request.requested_at.origin)
    with pytest.raises(CloseAuctionValuationError, match="FRESHNESS"):
        registry.revalidate_close_auction_valuation(result.capability, request, later)

    expiry_registry, expiry_state = controlled_close_registry(max_quote_age_s=120)
    expiry_result = expiry_registry.issue_close_auction_valuation(request)
    expired = ClockReading(_at("14:59:04"), _at("14:59:04"), request.requested_at.origin)
    with pytest.raises(CloseAuctionValuationError, match="EXPIRED"):
        expiry_registry.revalidate_close_auction_valuation(expiry_result.capability, request, expired)
    assert state["reads"] == 1
    assert expiry_state["reads"] == 1


def test_no_ledger_write_for_issue_or_failure_in_isolated_temporary_profile(tmp_path):
    with ProfileLease.acquire(tmp_path) as lease:
        ledger = PaperLedgerStore(
            tmp_path / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease,
        )
        ledger.initialize("isolated-close-account", "1000.00", origin="SYNTHETIC")
        before = ledger.snapshot()
        request = request_for(account_id=before["account_id"], version=before["version"])
        registry, _ = controlled_close_registry(
            expected_account=before["account_id"], expected_version=before["version"],
        )
        issued = registry.issue_close_auction_valuation(request)
        assert issued.status == "CONTROLLED"
        assert ledger.snapshot() == before
        failed_registry, _ = controlled_close_registry(
            expected_account=before["account_id"], expected_version=before["version"],
            mutate=lambda payload: payload["marks"].pop(),
        )
        denied = failed_registry.issue_close_auction_valuation(request)
        _assert_denied(denied, "UNKNOWN")
        assert ledger.snapshot() == before
