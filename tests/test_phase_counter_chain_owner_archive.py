from __future__ import annotations

from dataclasses import replace

import pytest

from aq_next.data.paper_phase_evidence import (
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
    PhaseCounterChainOwnerRead,
)
from aq_next.data.paper_phase_counter_chain_owner import (
    AtomicPhaseCounterChainSnapshot,
    AtomicSnapshotContractError,
    read_atomic_phase_counter_chain_snapshot,
)
from test_paper_phase_counter_chain import _cumulative_chain


def _owner_read(request=None):
    if request is None:
        request, evidence, previous_request, baseline, _provider = _cumulative_chain()
    else:
        _base_request, evidence, previous_request, baseline, _provider = _cumulative_chain()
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
    return request, owner_read


class _ReadOnlySource:
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.calls = 0
        self.request_digests = []

    def read_atomic_phase_counter_chain_snapshot(self, request_digest):
        self.calls += 1
        self.request_digests.append(request_digest)
        return self.snapshot


def test_read_interface_calls_owner_once_and_preserves_full_pair_receipt():
    request, owner = _owner_read()
    snapshot = AtomicPhaseCounterChainSnapshot.from_single_read(
        snapshot_id="snapshot-7",
        atomic_read_id="sqlite-read-transaction-91",
        owner_read=owner,
    )
    source = _ReadOnlySource(snapshot)

    result = read_atomic_phase_counter_chain_snapshot(source, request)

    assert source.calls == 1
    assert source.request_digests == [request.request_digest]
    assert result.status == "PRESENT"
    assert result.snapshot is snapshot
    assert result.snapshot.as_dict()["qualification"] == "NOT_ESTABLISHED"
    assert result.as_owner_read(request) is owner
    assert not hasattr(source, "write")


def test_missing_archive_pair_returns_typed_not_ready_without_initializing_storage():
    request, _owner = _owner_read()
    source = _ReadOnlySource(None)

    result = read_atomic_phase_counter_chain_snapshot(source, request)

    assert source.calls == 1
    assert result.status == "NOT_READY"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_NOT_PRESENT"
    owner_read = result.as_owner_read(request)
    assert owner_read.status == "NOT_READY"
    assert owner_read.request_digest == request.request_digest


@pytest.mark.parametrize(
    ("status", "expected_code"),
    [
        ("UNKNOWN", "PHASE_COUNTER_CHAIN_OWNER_READ_UNKNOWN"),
        ("PARTIAL", "PHASE_COUNTER_CHAIN_OWNER_READ_PARTIAL"),
        ("ERROR", "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR"),
    ],
)
def test_typed_nonpresent_owner_outcomes_are_not_collapsed_to_missing(status, expected_code):
    request, _owner = _owner_read()
    negative_read = PhaseCounterChainOwnerRead(
        schema_id=PHASE_COUNTER_CHAIN_OWNER_READ_SCHEMA,
        request_digest=request.request_digest,
        status=status,
        current_evidence=None,
        previous_request=None,
        previous_baseline=None,
        counter_chain_digest=None,
        rights_receipt_digest=None,
        coverage_digest=None,
        generation_scope=None,
        source_generation=None,
        rights_generation=None,
        revocation_generation=None,
    )

    result = read_atomic_phase_counter_chain_snapshot(
        _ReadOnlySource(negative_read), request,
    )

    assert result.status == status
    assert result.code == expected_code
    assert result.snapshot is None
    assert result.as_owner_read(request) is negative_read


def test_present_owner_pair_without_atomic_snapshot_receipt_is_rejected():
    request, owner = _owner_read()

    result = read_atomic_phase_counter_chain_snapshot(
        _ReadOnlySource(owner), request,
    )

    assert result.status == "ERROR"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_INVALID"
    assert result.as_owner_read(request).status == "ERROR"


def test_owner_read_failure_returns_error_and_never_reuses_a_partial_pair():
    request, _owner = _owner_read()

    class BrokenSource:
        def read_atomic_phase_counter_chain_snapshot(self, request_digest):
            raise RuntimeError("synthetic owner read failure")

    result = read_atomic_phase_counter_chain_snapshot(BrokenSource(), request)
    assert result.status == "ERROR"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR"
    assert result.error_type == "RuntimeError"
    assert result.as_owner_read(request).status == "ERROR"


def test_owner_reader_lookup_failure_returns_typed_error():
    request, _owner = _owner_read()

    class BrokenReaderLookup:
        @property
        def read_atomic_phase_counter_chain_snapshot(self):
            raise RuntimeError("controlled reader lookup failure")

    result = read_atomic_phase_counter_chain_snapshot(BrokenReaderLookup(), request)
    assert result.status == "ERROR"
    assert result.code == "PHASE_COUNTER_CHAIN_OWNER_READ_ERROR"
    assert result.error_type == "RuntimeError"
    assert result.as_owner_read(request).status == "ERROR"


def test_snapshot_from_another_request_is_not_rebound():
    request, owner = _owner_read()
    snapshot = AtomicPhaseCounterChainSnapshot.from_single_read(
        snapshot_id="snapshot-8",
        atomic_read_id="sqlite-read-transaction-92",
        owner_read=owner,
    )
    wrong_request = replace(request, order_id="other.order")
    source = _ReadOnlySource(snapshot)

    result = read_atomic_phase_counter_chain_snapshot(source, wrong_request)

    assert source.calls == 1
    assert result.status == "ERROR"
    assert result.code == "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH"
    assert result.as_owner_read(wrong_request).status == "ERROR"


def test_snapshot_rejects_generation_mismatch_and_receipt_tampering():
    _request, owner = _owner_read()
    snapshot = AtomicPhaseCounterChainSnapshot.from_single_read(
        snapshot_id="snapshot-9",
        atomic_read_id="sqlite-read-transaction-93",
        owner_read=owner,
    )
    with pytest.raises(AtomicSnapshotContractError):
        replace(snapshot, rights_generation=owner.rights_generation + 1)
    with pytest.raises(AtomicSnapshotContractError):
        replace(snapshot, read_receipt_digest="0" * 64)
