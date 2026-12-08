from __future__ import annotations

import hashlib
import json
import sqlite3
import shutil
from dataclasses import replace
from pathlib import Path
from contextlib import contextmanager
from datetime import datetime
from types import SimpleNamespace

import pytest

import aq_next.data.paper_phase_evidence as phase
from aq_next.data.equity_disclosures import DisclosureProviderContract
from aq_next.data.paper_phase_evidence import (
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    CanonicalPhaseCounterBaseline,
    CanonicalPhaseEvidence,
    PhaseEvidenceError,
    PhaseCounterChainOwnerRead,
    PhaseEvidenceProviderRegistry,
)
from aq_next.data.paper_phase_counter_chain_owner import read_atomic_phase_counter_chain_snapshot
from aq_next.data.paper_phase_valuation import (
    SCHEMA as PHASE_VALUATION_SCHEMA,
    PhaseValuationError,
    PhaseValuationRequest,
    validate_phase_valuation_payload,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.data.paper_phase_source_archive import (
    PHASE_SOURCE_ARCHIVE_FILENAME,
    PhaseSourceArchive,
    PhaseSourceArchiveCorrupt,
    PhaseSourceArchiveNotReady,
    _cold_archive_origin_state,
    _controlled_test_token,
    verify_phase_source_archive_cold_copy_connection,
    verify_phase_source_archive_cold_connection,
)
from test_paper_phase_counter_chain import _cumulative_chain


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")


def _digest(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


@contextmanager
def _leased_sqlite(lease, path):
    with lease.operation():
        with lease.sqlite_connection_scope():
            connection = sqlite3.connect(path)
            try:
                yield connection
            finally:
                connection.close()


def _controlled_runtime_binding(lease, archive, *, account_id="controlled.account"):
    """Build only a CONTROLLED identity fence; it cannot register/issue SOURCE."""
    request, *_rest, provider = _cumulative_chain()
    authority = DisclosureProviderContract(
        provider_contract_id=provider.provider_contract_id,
        adapter_type=provider.adapter_type,
        adapter=provider.adapter,
        read_evidence=lambda _ref: None,
        read_artifact=lambda _ref, _digest: None,
        extract_text=lambda value: value.decode(),
        extractor_contract_id="controlled.extractor",
        verify_trusted_clock=lambda reading: type(reading) is ClockReading,
        record_acquisition=lambda _reading, _digest: None,
    )
    contract = replace(
        provider, acquisition_authority=authority,
        counter_chain_snapshot_source=archive,
    )
    source_clock = lambda: None
    owner = phase._PhaseEvidenceOwnerBinding(
        provider_contract=contract,
        acquisition_authority=contract.acquisition_authority,
        owner_identity=object(),
        source_clock=source_clock,
        preflight=lambda _request: None,
        validate_source=lambda *_args: None,
        revalidate=lambda *_args: None,
        revoke=lambda _capability: None,
        _token=phase._CONTROLLED_TEST_TOKEN,
    )
    entry = phase._PhaseSelectionCatalogEntry(
        provider_contract=contract,
        evidence_owner=owner,
        _token=phase._CONTROLLED_TEST_TOKEN,
    )
    registration = phase._AuditedPhaseSourceFactoryRegistration(
        provider_id=contract.provider_id,
        provider_contract_id=contract.provider_contract_id,
        contract_identity_sha256=phase._phase_provider_contract_identity_digest(contract),
        exchanges=contract.exchanges,
        phase_ids=contract.phase_ids,
        factory_version="v1",
        factory=phase._phase_provider_contract_identity_digest,
        _token=phase._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
    )
    binding = phase._PhaseSourceRuntimeBinding(
        registration=registration,
        profile_lease=lease,
        account_id=account_id,
        origin_profile_binding_sha256="a" * 64,
        configuration_digest="b" * 64,
        configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
        source_clock=source_clock,
        data_usage_capability_factory=lambda **_kwargs: None,
        provider_contract=contract,
        catalog_entry=entry,
        archive=archive,
        _token=phase._CONTROLLED_TEST_TOKEN,
    )
    return binding, request


@pytest.fixture
def archive_context(tmp_path):
    root = tmp_path / "isolated-profile"
    lease = ProfileLease.acquire(root)
    registry = PhaseEvidenceProviderRegistry()
    archive = PhaseSourceArchive(lease, registry)
    try:
        yield root, lease, registry, archive
    finally:
        archive.close()
        lease.close()


def _controlled_view(
    *, current_bytes=b"controlled-current-raw", predecessor_bytes=b"controlled-predecessor-raw",
    current_record_id=None, predecessor_record_id=None, floor_sequence=0, floor_digest="0" * 64,
):
    request, evidence, previous_request, baseline, provider = _cumulative_chain()
    current_value = evidence.as_dict()
    previous_value = baseline.as_dict()
    if current_record_id is not None:
        current_value["source_record_id"] = current_record_id
        current_value["event"]["volume_evidence"]["source_record_id"] = current_record_id
    if predecessor_record_id is not None:
        previous_value["source_record_id"] = predecessor_record_id
    previous_hash = _digest(predecessor_bytes)
    current_value["raw_payload_sha256"] = _digest(current_bytes)
    previous_value["raw_payload_sha256"] = previous_hash
    volume = current_value["event"]["volume_evidence"]
    if isinstance(volume.get("counter"), dict):
        volume["counter"]["previous_raw_payload_sha256"] = previous_hash
    current_canonical = _canonical(current_value).decode("utf-8")
    previous_canonical = _canonical(previous_value).decode("utf-8")
    evidence = CanonicalPhaseEvidence(
        current_canonical, hashlib.sha256(current_canonical.encode("utf-8")).hexdigest(),
        request.request_digest,
    )
    baseline = CanonicalPhaseCounterBaseline(
        previous_canonical, hashlib.sha256(previous_canonical.encode("utf-8")).hexdigest(),
        previous_request.request_digest,
    )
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
        source_generation=7,
        rights_generation=3,
        revocation_generation=4,
    )
    current_dict = evidence.as_dict()
    baseline_dict = baseline.as_dict()
    current_record = {
        "provider_id": provider.provider_id,
        "record_id": current_dict["source_record_id"],
        "revision_id": current_dict["source_revision_id"],
        "revision_parent_sha256": current_dict["source_revision_parent_sha256"],
        "raw_bytes": current_bytes,
        "raw_sha256": current_dict["raw_payload_sha256"],
        "event_at": current_dict["event"]["event_at"],
        "acquired_at": current_dict["acquired_at"],
        "source_available_at": None,
        "rights_receipt_digest": owner_read.rights_receipt_digest,
    }
    previous_record = {
        "provider_id": provider.provider_id,
        "record_id": baseline_dict["source_record_id"],
        "revision_id": baseline_dict["source_revision_id"],
        "revision_parent_sha256": baseline_dict["source_revision_parent_sha256"],
        "raw_bytes": predecessor_bytes,
        "raw_sha256": baseline_dict["raw_payload_sha256"],
        "event_at": None,
        "acquired_at": baseline_dict["acquired_at"],
        "source_available_at": None,
        "rights_receipt_digest": owner_read.rights_receipt_digest,
    }
    return {
        "request_digest": request.request_digest,
        "provider_id": provider.provider_id,
        "current": current_record,
        "predecessor": previous_record,
        "owner_read": owner_read,
        "rights_receipt_digest": owner_read.rights_receipt_digest,
        "rights_digest": "a" * 64,
        "revocation_digest": "b" * 64,
        "counter_chain_digest": owner_read.counter_chain_digest,
        "generation_scope": owner_read.generation_scope,
        "source_generation": owner_read.source_generation,
        "rights_generation": owner_read.rights_generation,
        "revocation_generation": owner_read.revocation_generation,
        "trusted_clock_proof": {
            "owner_digest": "c" * 64,
            "issued_at": "2026-10-10T09:00:00+00:00",
            "expires_at": "2026-10-10T09:01:00+00:00",
        },
        "archive_floor_sequence": floor_sequence,
        "archive_floor_digest": floor_digest,
    }


def test_constructor_binds_exact_profile_target_without_opening_or_initializing_database(archive_context):
    root, _lease, _registry, archive = archive_context

    assert archive.path == root / PHASE_SOURCE_ARCHIVE_FILENAME
    assert archive.path.name == "phase-source-archive.sqlite3"
    assert not archive.path.exists()
    assert not hasattr(archive, "_connection")


def test_empty_production_catalog_fails_before_clock_reader_or_sqlite_io(archive_context, monkeypatch):
    _root, lease, _registry, archive = archive_context

    def forbidden(*_args, **_kwargs):
        raise AssertionError("empty production catalog must not touch clock, filesystem, or SQLite")

    monkeypatch.setattr(sqlite3, "connect", forbidden)
    monkeypatch.setattr(Path, "is_file", forbidden)
    monkeypatch.setattr(Path, "exists", forbidden)

    with pytest.raises(PhaseSourceArchiveNotReady) as caught:
        archive.append_admitted_pair(object())
    assert caught.value.code == "PHASE_PROVIDER_NOT_READY"
    assert archive.read_atomic_phase_counter_chain_snapshot("1" * 64) is None
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_runtime_registry_empty_catalog_never_calls_lazy_data_usage_factory():
    request, *_rest, provider = _cumulative_chain()
    factory_calls = []
    clock_calls = []

    def data_factory(**kwargs):
        factory_calls.append(kwargs)
        raise AssertionError("EMPTY catalog must not initialize BudgetStore or issue a usage capability")

    def source_clock():
        clock_calls.append(True)
        raise AssertionError("EMPTY catalog must stop before trusted clock I/O")

    registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
        data_usage_capability_factory=data_factory,
        # EMPTY production catalog returns before inspecting the lease. The
        # real Resources path supplies its exact active lease for an audited
        # entry; a public empty Registry has no store to bind.
        profile_lease=object(),
    )
    result = registry.issue_phase_evidence(
        provider.provider_contract_id, request, source_clock=source_clock,
    )

    assert registry.contracts == ()
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_PROVIDER_NOT_READY"
    assert factory_calls == []
    assert clock_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}
    assert phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG == {}


def test_empty_runtime_factory_catalog_does_not_inspect_any_runtime_argument():
    class TouchTrap:
        def __getattribute__(self, _name):
            raise AssertionError("EMPTY catalog inspected a runtime input")

    registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
        data_usage_capability_factory=TouchTrap(),
        profile_lease=TouchTrap(),
        source_clock=TouchTrap(),
        runtime_configuration=TouchTrap(),
    )

    assert registry.contracts == ()
    assert registry._data_usage_capability_factory is None
    assert registry._runtime_source_binding is None
    assert phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG == {}


def test_static_source_factory_descriptor_cannot_capture_runtime_owner_or_external_factory():
    request, *_rest, provider = _cumulative_chain()
    contract_digest = phase._phase_provider_contract_identity_digest(provider)

    def external_factory(**_kwargs):
        return None

    with pytest.raises(PhaseEvidenceError) as caught:
        phase._AuditedPhaseSourceFactoryRegistration(
            provider_id=provider.provider_id,
            provider_contract_id=provider.provider_contract_id,
            contract_identity_sha256=contract_digest,
            exchanges=provider.exchanges,
            phase_ids=provider.phase_ids,
            factory_version="v1",
            factory=external_factory,
            _token=phase._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
        )
    assert caught.value.code == "PHASE_SOURCE_FACTORY_NOT_MODULE_OWNED"

    captured_runtime_owner = object()

    def make_capturing_factory(owner):
        def capturing_factory(**_kwargs):
            return owner

        # Simulate accidental relabelling by runtime wiring; a factory with a
        # closure remains inadmissible even when its module name is forged.
        capturing_factory.__module__ = phase.__name__
        return capturing_factory

    with pytest.raises(PhaseEvidenceError) as caught:
        phase._AuditedPhaseSourceFactoryRegistration(
            provider_id=provider.provider_id,
            provider_contract_id=provider.provider_contract_id,
            contract_identity_sha256=contract_digest,
            exchanges=provider.exchanges,
            phase_ids=provider.phase_ids,
            factory_version="v1",
            factory=make_capturing_factory(captured_runtime_owner),
            _token=phase._PHASE_SOURCE_FACTORY_REGISTRATION_TOKEN,
        )
    assert caught.value.code == "PHASE_SOURCE_FACTORY_NOT_MODULE_OWNED"
    assert captured_runtime_owner is not None
    assert phase._AUDITED_PHASE_SOURCE_FACTORY_CATALOG == {}
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_controlled_runtime_binding_rejects_cross_lease_account_and_closed_lease(tmp_path):
    root_one = tmp_path / "runtime-profile-one"
    root_two = tmp_path / "runtime-profile-two"
    lease_one = ProfileLease.acquire(root_one)
    lease_two = ProfileLease.acquire(root_two)
    archive = PhaseSourceArchive(lease_one)
    lease_one_closed = False
    try:
        binding, _request = _controlled_runtime_binding(lease_one, archive)
        binding.assert_live_lease()
        binding.assert_request(SimpleNamespace(account_id="controlled.account"))

        with pytest.raises(PhaseEvidenceError) as caught:
            binding.assert_request(SimpleNamespace(account_id="other.account"))
        assert caught.value.code == "PHASE_SOURCE_RUNTIME_ACCOUNT_MISMATCH"

        with pytest.raises(PhaseEvidenceError) as caught:
            phase._PhaseSourceRuntimeBinding(
                registration=binding.registration,
                profile_lease=lease_two,
                account_id=binding.account_id,
                origin_profile_binding_sha256=binding.origin_profile_binding_sha256,
                configuration_digest=binding.configuration_digest,
                configuration_schema=binding.configuration_schema,
                source_clock=binding.source_clock,
                data_usage_capability_factory=binding.data_usage_capability_factory,
                provider_contract=binding.provider_contract,
                catalog_entry=binding.catalog_entry,
                archive=archive,
                _token=phase._CONTROLLED_TEST_TOKEN,
            )
        assert caught.value.code == "PHASE_SOURCE_RUNTIME_BINDING_MISMATCH"

        lease_one.close()
        lease_one_closed = True
        with pytest.raises(PhaseEvidenceError) as caught:
            binding.assert_live_lease()
        assert caught.value.code == "PHASE_SOURCE_RUNTIME_LEASE_NOT_CURRENT"
    finally:
        archive.close()
        if not lease_one_closed:
            lease_one.close()
        lease_two.close()


def test_empty_catalog_blocks_counter_chain_before_clock_budget_or_reader():
    request, *_rest, provider = _cumulative_chain()
    factory_calls = []

    def data_factory(**kwargs):
        factory_calls.append(kwargs)
        raise AssertionError("EMPTY catalog must not initialize DATA usage for chain replay")

    registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
        data_usage_capability_factory=data_factory,
        profile_lease=object(),
    )

    result = registry.issue_phase_counter_chain(provider.provider_contract_id, request)

    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_NOT_IMPLEMENTED"
    assert factory_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_empty_catalog_blocks_phase_valuation_before_budget_owner_or_reader():
    at = datetime.fromisoformat("2026-10-09T15:07:00+08:00")
    request = PhaseValuationRequest(
        account_id="controlled.account",
        ledger_version=17,
        # This exact all-or-none consumer request represents a held lot plus
        # the target instrument. Runtime/Coordinator produce the set; Data
        # must preserve the complete request through every mark validation.
        instrument_ids=("CN.SH.600000", "CN.SZ.000001"),
        target_date="2026-10-09",
        phase_id="FIXED_PRICE_MATCH",
        policy_digest="a" * 64,
        phase_manifest_digest="b" * 64,
        resources_scope_digest="c" * 64,
        requested_at=ClockReading(at, at, "CONTROLLED_TEST_CLOCK"),
    )
    factory_calls = []

    def data_factory(**kwargs):
        factory_calls.append(kwargs)
        raise AssertionError("EMPTY catalog must not initialize DATA usage for valuation")

    registry = PhaseEvidenceProviderRegistry._from_runtime_resources(
        data_usage_capability_factory=data_factory,
        profile_lease=object(),
    )

    with pytest.raises(PhaseValuationError) as caught:
        registry.issue_phase_valuation(request)

    assert caught.value.code == "PHASE_VALUATION_SOURCE_NOT_READY"
    assert request.instrument_ids == ("CN.SH.600000", "CN.SZ.000001")
    assert factory_calls == []
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}

    # A missing held-lot mark cannot be silently reduced to just the target.
    partial = {
        "schema": PHASE_VALUATION_SCHEMA,
        "request_digest": request.request_digest,
        "account_id": request.account_id,
        "ledger_version": request.ledger_version,
        "instrument_ids": list(request.instrument_ids),
        "target_date": request.target_date,
        "phase_id": request.phase_id,
        "provider_id": "controlled.provider",
        "provider_contract_id": "controlled.contract",
        "clock_origin": request.requested_at.origin,
        "verified_at": at.isoformat(),
        "valid_until": "2026-10-09T15:08:00+08:00",
        "source_use_rights_digest": "d" * 64,
        "source_context_digest": "e" * 64,
        "marks": [],
    }
    with pytest.raises(PhaseValuationError) as incomplete:
        validate_phase_valuation_payload(partial, request, request.requested_at)
    assert incomplete.value.code == "PHASE_VALUATION_BINDING_MISMATCH"


def test_data_v4_reader_sees_empty_catalog_as_typed_not_ready_and_does_not_initialize(archive_context):
    root, _lease, _registry, archive = archive_context
    request, *_ = _cumulative_chain()

    result = read_atomic_phase_counter_chain_snapshot(archive, request)

    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT"
    assert result.as_owner_read(request).request_digest == request.request_digest
    assert not (root / PHASE_SOURCE_ARCHIVE_FILENAME).exists()


def test_controlled_append_is_atomic_immutable_and_preserves_both_raw_records(archive_context):
    root, lease, _registry, archive = archive_context
    view = _controlled_view()

    receipt = archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=view,
    )
    record, current_raw, predecessor_raw = archive._read_controlled_pair_for_tests(view["request_digest"])

    assert receipt.evidence_class == "CONTROLLED"
    assert receipt.qualification == "NOT_ESTABLISHED"
    assert receipt.execution_authority is False
    assert record["owner_read"]["request_digest"] == view["request_digest"]
    assert record["source_generation"] == 7
    assert record["rights_generation"] == 3
    assert record["revocation_generation"] == 4
    assert current_raw == view["current"]["raw_bytes"]
    assert predecessor_raw == view["predecessor"]["raw_bytes"]
    assert record["pair_payload"]["current"]["event_at"] == view["current"]["event_at"]
    assert record["pair_payload"]["current"]["acquired_at"] == view["current"]["acquired_at"]
    assert record["pair_payload"]["current"]["source_available_at"] is None
    assert record["pair_payload"]["predecessor"]["source_available_at"] is None
    assert Path(root / PHASE_SOURCE_ARCHIVE_FILENAME).is_file()

    with _leased_sqlite(lease, archive.path) as connection:
        rows = connection.execute(
            "SELECT record_id,revision_id,revision_parent_sha256,raw_sha256,raw_bytes "
            "FROM source_records ORDER BY record_id"
        ).fetchall()
    assert len(rows) == 2
    assert all(hashlib.sha256(bytes(row[4])).hexdigest() == row[3] for row in rows)

    duplicate_view = dict(view)
    duplicate_view["archive_floor_sequence"] = receipt.archive_sequence
    duplicate_view["archive_floor_digest"] = receipt.archive_digest
    duplicate = archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=duplicate_view,
    )
    assert duplicate.archive_sequence == receipt.archive_sequence
    assert duplicate.archive_digest == receipt.archive_digest


def test_same_record_revision_with_different_raw_bytes_fails_without_partial_pair(archive_context):
    _root, lease, _registry, archive = archive_context
    initial = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=initial)
    changed = _controlled_view(current_bytes=b"different bytes for same current record")
    changed["archive_floor_sequence"] = 1
    first = archive._read_controlled_pair_for_tests(initial["request_digest"])[0]
    changed["archive_floor_digest"] = first["archive_digest"]

    with pytest.raises(PhaseSourceArchiveCorrupt) as caught:
        archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=changed)
    assert caught.value.code == "PHASE_ARCHIVE_SAME_RECORD_DIFFERENT_BYTES"

    with _leased_sqlite(lease, archive.path) as connection:
        pair_count = connection.execute("SELECT COUNT(*) FROM pair_snapshots").fetchone()[0]
        source_count = connection.execute("SELECT COUNT(*) FROM source_records").fetchone()[0]
        head = connection.execute("SELECT last_sequence FROM archive_head WHERE singleton=1").fetchone()[0]
    assert pair_count == 1
    assert source_count == 2
    assert head == 1


def test_half_write_rolls_back_both_source_records_and_pair(archive_context):
    _root, lease, _registry, archive = archive_context
    initial = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=initial)
    failing = _controlled_view(
        current_bytes=b"new-current-which-must-rollback",
        predecessor_bytes=b"changed-existing-predecessor",
        current_record_id="new.current.row",
    )
    failing["archive_floor_sequence"] = 1
    failing["archive_floor_digest"] = archive._read_controlled_pair_for_tests(initial["request_digest"])[0]["archive_digest"]

    with pytest.raises(PhaseSourceArchiveCorrupt):
        archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=failing)

    with _leased_sqlite(lease, archive.path) as connection:
        assert connection.execute("SELECT COUNT(*) FROM pair_snapshots").fetchone()[0] == 1
        assert connection.execute("SELECT COUNT(*) FROM source_records").fetchone()[0] == 2
        assert connection.execute("SELECT last_sequence FROM archive_head WHERE singleton=1").fetchone()[0] == 1
        assert connection.execute(
            "SELECT COUNT(*) FROM source_records WHERE record_id='new.current.row'"
        ).fetchone()[0] == 0


def test_archive_head_rollback_and_closed_lease_fail_closed(archive_context):
    _root, lease, _registry, archive = archive_context
    view = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=view)
    with _leased_sqlite(lease, archive.path) as connection:
        connection.execute("UPDATE archive_head SET last_sequence=0,last_digest=? WHERE singleton=1", ("0" * 64,))
        connection.commit()

    with pytest.raises(PhaseSourceArchiveCorrupt) as caught:
        archive._read_controlled_pair_for_tests(view["request_digest"])
    assert caught.value.code == "PHASE_ARCHIVE_HEAD_REGRESSION"

    lease.close()
    with pytest.raises(PhaseSourceArchiveNotReady) as closed:
        archive._read_controlled_pair_for_tests(view["request_digest"])
    assert closed.value.code == "PROFILE_LEASE_CLOSED_OR_WRONG_ROOT"


def test_cold_inventory_absence_does_not_claim_catalog_empty_or_open_sqlite(archive_context, monkeypatch):
    _root, _lease, _registry, archive = archive_context

    def forbidden(*_args, **_kwargs):
        raise AssertionError("an absent archive must not connect to SQLite")

    monkeypatch.setattr(sqlite3, "connect", forbidden)
    result = archive.validate_cold_inventory()

    assert result.result == "ABSENT"
    assert result.archive_present is False
    assert result.phase_catalog_state == "NOT_INSPECTED"
    assert result.owner_floor_binding == "NOT_CHECKED"
    assert result.qualification == "NOT_ESTABLISHED"
    assert result.execution_authority is False


def test_cold_inventory_is_query_only_hash_stable_and_reports_controlled_separately(archive_context, monkeypatch):
    _root, _lease, _registry, archive = archive_context
    view = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=view)
    before = _digest(archive.path.read_bytes())
    original_connect = sqlite3.connect
    connections = []
    connect_calls = []
    statements = []

    def observe_connect(*args, **kwargs):
        connect_calls.append((args, kwargs))
        connection = original_connect(*args, **kwargs)
        connection.set_trace_callback(statements.append)
        connections.append(connection)
        return connection

    monkeypatch.setattr(sqlite3, "connect", observe_connect)
    result = archive.validate_cold_inventory()

    assert result.result == "COLD_STRUCTURAL_VALID"
    assert result.source_rows == 0
    assert result.controlled_rows == 1
    assert result.owner_floor_binding == "NOT_APPLICABLE"
    assert result.phase_catalog_state == "NOT_INSPECTED"
    assert result.archive_file_sha256 == before
    assert _digest(archive.path.read_bytes()) == before
    assert connections
    assert all(call[1].get("uri") is True and "mode=ro" in str(call[0][0]) for call in connect_calls)
    assert any(statement.strip().upper() == "PRAGMA QUERY_ONLY=ON" for statement in statements)
    forbidden_prefixes = ("CREATE ", "INSERT ", "UPDATE ", "DELETE ", "DROP ", "ALTER ", "REINDEX ", "VACUUM")
    assert not any(statement.lstrip().upper().startswith(forbidden_prefixes) for statement in statements)


def test_cold_inventory_refuses_sqlite_sidecar_as_not_a_cold_cut(archive_context, monkeypatch):
    _root, _lease, _registry, archive = archive_context
    view = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=view)
    sidecar = Path(str(archive.path) + "-wal")
    sidecar.write_bytes(b"controlled warm-state marker")

    def forbidden(*_args, **_kwargs):
        raise AssertionError("sidecar detection must precede SQLite open")

    monkeypatch.setattr(sqlite3, "connect", forbidden)
    result = archive.validate_cold_inventory()

    assert result.result == "UNVERIFIED"
    assert result.detail_code == "COLD_SQLITE_SIDECAR_PRESENT"
    assert result.phase_catalog_state == "NOT_INSPECTED"
    sidecar.unlink()


def test_original_registry_archive_handoff_keeps_empty_catalog_before_io(archive_context, monkeypatch):
    _root, _lease, registry, _archive = archive_context
    request, *_ = _cumulative_chain()

    def forbidden(*_args, **_kwargs):
        raise AssertionError("EMPTY catalog must stop before archive I/O")

    monkeypatch.setattr(sqlite3, "connect", forbidden)
    with pytest.raises(PhaseSourceArchiveNotReady) as caught:
        registry.archive_phase_counter_chain_pair(request)
    assert caught.value.code == "PHASE_PROVIDER_NOT_READY"
    assert phase._AUDITED_PHASE_SOURCE_CATALOG == {}


def test_archive_raw_and_external_floor_proofs_are_not_publicly_constructible():
    raw_type = getattr(phase, "_PhaseSourceArchiveRawRecord")
    with pytest.raises(PhaseEvidenceError) as raw_error:
        raw_type(
            provider_id="provider", record_id="record", revision_id="revision",
            revision_parent_sha256=None, raw_bytes=b"{}", raw_sha256=_digest(b"{}"),
            event_at=None, acquired_at=None, source_available_at=None,
            rights_receipt_digest="a" * 64, _token=object(),
        )
    assert raw_error.value.code == "PHASE_SOURCE_ARCHIVE_RAW_RECORD_PRIVATE"

    floor_type = getattr(phase, "_PhaseSourceArchiveFloorSnapshot")
    with pytest.raises(PhaseEvidenceError) as floor_error:
        floor_type(
            owner=object(), registry=object(), catalog_entry=object(), profile_lease=object(),
            sequence=0, archive_digest="0" * 64, source_generation=0,
            rights_generation=0, revocation_generation=0,
            trusted_time_floor="1970-01-01T00:00:00+00:00", store_generation=0,
            _token=object(),
        )
    assert floor_error.value.code == "PHASE_SOURCE_ARCHIVE_FLOOR_SNAPSHOT_PRIVATE"


def test_cold_connection_binds_copy_lease_separately_and_keeps_controlled_origin_unverified(
    archive_context, tmp_path,
):
    _root, _lease, _registry, archive = archive_context
    view = _controlled_view()
    archive._append_controlled_pair_for_tests(_test_token=_controlled_test_token(), view=view)
    original_bytes = archive.path.read_bytes()
    clone_root = tmp_path / "cold-clone"
    clone_root.mkdir()
    clone_path = clone_root / PHASE_SOURCE_ARCHIVE_FILENAME
    shutil.copy2(archive.path, clone_path)
    clone_lease = ProfileLease.acquire(clone_root)
    try:
        with clone_lease.operation(), clone_lease.sqlite_connection_scope():
            connection = sqlite3.connect(clone_path.as_uri() + "?mode=ro", uri=True, isolation_level=None)
            try:
                statements = []
                connection.set_trace_callback(statements.append)
                connection.execute("PRAGMA query_only=ON")
                connection.execute("PRAGMA trusted_schema=OFF")
                result = verify_phase_source_archive_cold_connection(
                    connection,
                    expected_profile_binding_hash="1" * 64,
                    expected_account_id="original-profile-account",
                    copy_profile_lease=clone_lease,
                    copy_archive_path=clone_path,
                )
            finally:
                connection.close()

        assert result.result == "COLD_STRUCTURAL_VALID"
        assert result.copy_store_binding == "MATCH"
        assert result.source_rows == 0
        assert result.controlled_rows == 1
        assert result.source_generation == 7
        assert result.rights_generation == 3
        assert result.revocation_generation == 4
        assert result.trusted_time_floor == "2026-10-10T09:00:00+00:00"
        assert result.origin_binding == "NOT_ESTABLISHED"
        assert result.external_floor_binding == "NOT_APPLICABLE"
        assert result.qualification == "NOT_ESTABLISHED"
        assert result.execution_authority is False
        forbidden_prefixes = ("CREATE ", "INSERT ", "UPDATE ", "DELETE ", "DROP ", "ALTER ", "REINDEX ", "VACUUM")
        assert not any(statement.lstrip().upper().startswith(forbidden_prefixes) for statement in statements)
        assert archive.path.read_bytes() == original_bytes
        assert clone_path.read_bytes() == original_bytes

        # A connection to the original archive cannot be presented as the
        # clone's copy scope, even if both files are byte-identical.
        with clone_lease.operation(), clone_lease.sqlite_connection_scope():
            original_connection = sqlite3.connect(
                archive.path.as_uri() + "?mode=ro", uri=True, isolation_level=None,
            )
            try:
                original_connection.execute("PRAGMA query_only=ON")
                original_connection.execute("PRAGMA trusted_schema=OFF")
                wrong_scope = verify_phase_source_archive_cold_connection(
                    original_connection,
                    expected_profile_binding_hash="1" * 64,
                    expected_account_id="original-profile-account",
                    copy_profile_lease=clone_lease,
                    copy_archive_path=clone_path,
                )
            finally:
                original_connection.close()
        assert wrong_scope.result == "FAIL"
        assert wrong_scope.copy_store_binding == "MISMATCH"
        assert wrong_scope.detail_code == "COLD_COPY_STORE_PATH_MISMATCH"

        with clone_lease.operation(), clone_lease.sqlite_connection_scope():
            caller_transaction = sqlite3.connect(
                clone_path.as_uri() + "?mode=ro", uri=True, isolation_level=None,
            )
            try:
                caller_transaction.execute("PRAGMA query_only=ON")
                caller_transaction.execute("PRAGMA trusted_schema=OFF")
                caller_transaction.execute("BEGIN")
                caller_transaction.execute("SELECT COUNT(*) FROM pair_snapshots").fetchone()
                active_scope = verify_phase_source_archive_cold_connection(
                    caller_transaction,
                    expected_profile_binding_hash="1" * 64,
                    expected_account_id="original-profile-account",
                    copy_profile_lease=clone_lease,
                    copy_archive_path=clone_path,
                )
            finally:
                caller_transaction.close()
        assert active_scope.result == "FAIL"
        assert active_scope.detail_code == "COLD_CONNECTION_TRANSACTION_ALREADY_ACTIVE"
    finally:
        clone_lease.close()


def test_cold_copy_consumer_accepts_manifest_bound_object_without_acquiring_lease(
    archive_context, tmp_path,
):
    _root, _lease, _registry, archive = archive_context
    archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=_controlled_view(),
    )
    original_bytes = archive.path.read_bytes()
    bundle_objects = tmp_path / "cold-backup" / "objects"
    bundle_objects.mkdir(parents=True)
    object_path = bundle_objects / PHASE_SOURCE_ARCHIVE_FILENAME
    shutil.copy2(archive.path, object_path)

    connection = sqlite3.connect(
        object_path.as_uri() + "?mode=ro&immutable=1", uri=True, isolation_level=None,
    )
    statements = []
    connection.set_trace_callback(statements.append)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        connection.execute("BEGIN")
        connection.execute("SELECT COUNT(*) FROM pair_snapshots").fetchone()
        result = verify_phase_source_archive_cold_copy_connection(
            connection,
            expected_profile_binding_hash="1" * 64,
            expected_account_id="original-profile-account",
            copy_archive_path=object_path,
        )
        assert connection.in_transaction
        connection.rollback()
    finally:
        connection.close()

    assert result.result == "COLD_STRUCTURAL_VALID"
    assert result.copy_store_binding == "MATCH"
    assert result.origin_binding == "NOT_ESTABLISHED"
    assert result.external_floor_binding == "NOT_APPLICABLE"
    assert result.qualification == "NOT_ESTABLISHED"
    assert result.execution_authority is False
    assert result.source_rows == 0
    assert result.controlled_rows == 1
    assert object_path.read_bytes() == original_bytes
    forbidden_prefixes = (
        "CREATE ", "INSERT ", "UPDATE ", "DELETE ", "DROP ", "ALTER ",
        "REINDEX ", "VACUUM",
    )
    assert not any(statement.lstrip().upper().startswith(forbidden_prefixes) for statement in statements)


def test_cold_copy_consumer_rejects_wrong_object_path_even_for_identical_bytes(archive_context, tmp_path):
    _root, _lease, _registry, archive = archive_context
    archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=_controlled_view(),
    )
    objects = tmp_path / "bundle" / "objects"
    objects.mkdir(parents=True)
    opened_path = objects / PHASE_SOURCE_ARCHIVE_FILENAME
    claimed_path = objects / "different-object.sqlite3"
    shutil.copy2(archive.path, opened_path)
    shutil.copy2(archive.path, claimed_path)

    connection = sqlite3.connect(
        opened_path.as_uri() + "?mode=ro&immutable=1", uri=True, isolation_level=None,
    )
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        result = verify_phase_source_archive_cold_copy_connection(
            connection,
            expected_profile_binding_hash="1" * 64,
            expected_account_id="original-profile-account",
            copy_archive_path=claimed_path,
        )
    finally:
        connection.close()

    assert result.result == "FAIL"
    assert result.detail_code == "COLD_COPY_STORE_PATH_MISMATCH"
    assert result.copy_store_binding == "MISMATCH"


def test_cold_copy_consumer_rejects_nonregular_object_and_archived_head_corruption(
    archive_context, tmp_path,
):
    _root, _lease, _registry, archive = archive_context
    archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=_controlled_view(),
    )
    objects = tmp_path / "bundle" / "objects"
    objects.mkdir(parents=True)
    object_path = objects / PHASE_SOURCE_ARCHIVE_FILENAME
    shutil.copy2(archive.path, object_path)
    nonregular_path = objects / "not-a-regular-file"
    nonregular_path.mkdir()

    connection = sqlite3.connect(
        object_path.as_uri() + "?mode=ro&immutable=1", uri=True, isolation_level=None,
    )
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        nonregular_result = verify_phase_source_archive_cold_copy_connection(
            connection,
            expected_profile_binding_hash="1" * 64,
            expected_account_id="original-profile-account",
            copy_archive_path=nonregular_path,
        )
    finally:
        connection.close()
    assert nonregular_result.result == "FAIL"
    assert nonregular_result.detail_code == "COLD_COPY_OBJECT_NOT_REGULAR"

    with sqlite3.connect(object_path) as writable:
        writable.execute(
            "UPDATE archive_head SET last_sequence=0,last_digest=? WHERE singleton=1",
            ("0" * 64,),
        )
        writable.commit()
    damaged_bytes = object_path.read_bytes()
    connection = sqlite3.connect(
        object_path.as_uri() + "?mode=ro&immutable=1", uri=True, isolation_level=None,
    )
    statements = []
    connection.set_trace_callback(statements.append)
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        damaged_result = verify_phase_source_archive_cold_copy_connection(
            connection,
            expected_profile_binding_hash="1" * 64,
            expected_account_id="original-profile-account",
            copy_archive_path=object_path,
        )
    finally:
        connection.close()

    assert damaged_result.result == "FAIL"
    assert damaged_result.detail_code == "PHASE_ARCHIVE_HEAD_REGRESSION"
    assert object_path.read_bytes() == damaged_bytes
    forbidden_prefixes = (
        "CREATE ", "INSERT ", "UPDATE ", "DELETE ", "DROP ", "ALTER ",
        "REINDEX ", "VACUUM",
    )
    assert not any(statement.lstrip().upper().startswith(forbidden_prefixes) for statement in statements)


def test_cold_copy_does_not_infer_origin_match_or_mismatch_without_source_rows(archive_context, tmp_path):
    _root, _lease, _registry, archive = archive_context
    archive._append_controlled_pair_for_tests(
        _test_token=_controlled_test_token(), view=_controlled_view(),
    )
    object_path = tmp_path / PHASE_SOURCE_ARCHIVE_FILENAME
    shutil.copy2(archive.path, object_path)
    connection = sqlite3.connect(
        object_path.as_uri() + "?mode=ro&immutable=1", uri=True, isolation_level=None,
    )
    try:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("PRAGMA trusted_schema=OFF")
        result = verify_phase_source_archive_cold_copy_connection(
            connection,
            expected_profile_binding_hash="2" * 64,
            expected_account_id="different-account-without-source-claim",
            copy_archive_path=object_path,
        )
    finally:
        connection.close()

    assert result.result == "COLD_STRUCTURAL_VALID"
    assert result.origin_binding == "NOT_ESTABLISHED"
    assert result.origin_profile_binding_sha256 is None
    assert result.origin_account_id is None
    assert result.external_floor_binding == "NOT_APPLICABLE"
    assert result.execution_authority is False


def test_origin_comparator_rejects_wrong_claim_without_creating_source_evidence():
    # This exercises the exact pure comparator used by the cold validator.
    # The in-memory untrusted claim is not persisted as an archive row and
    # does not create or qualify a SOURCE provider.
    result = _cold_archive_origin_state(
        {("2" * 64, "claimed-source-account")},
        origin_missing=False,
        expected_profile_binding_hash="1" * 64,
        expected_account_id="manifest-original-account",
    )

    assert result == (
        "MISMATCH", "PHASE_ARCHIVE_ORIGIN_MISMATCH",
        "2" * 64, "claimed-source-account",
    )
