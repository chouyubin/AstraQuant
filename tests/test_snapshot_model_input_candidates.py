"""CONTROLLED_SYNTHETIC coverage of non-authorizing snapshot discovery.

Only isolated import stores are used. Candidate availability is not a source
permission, completed research result, or production acceptance.
"""
from __future__ import annotations

from copy import deepcopy
import hashlib
import json
from types import SimpleNamespace

import pytest

from aq_next.data.snapshots import (
    SnapshotImportError,
    SnapshotStore,
    validate_snapshot_import_context,
)
from test_data_snapshots import CUTOFF, _json_bytes, _payload
from test_snapshot_lineage_record import CUTOFF as LINEAGE_CUTOFF, _payload as _lineage_payload


@pytest.fixture
def candidate_store(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)

    def import_document(document=None, *, cutoff=CUTOFF):
        document = deepcopy(document) if document is not None else _payload()
        raw = _json_bytes(document)
        snapshot = store.import_json(raw, knowledge_cutoff=cutoff, synthetic=True)
        return raw, snapshot

    return SimpleNamespace(
        root=tmp_path, lease=lease, store=store, import_document=import_document,
        cold=lambda: SnapshotStore(tmp_path / "imports", profile_lease=lease),
    )


def _contexts(case):
    return sorted((case.store.import_dir / "import_contexts").glob("*.json"))


def _file_state(root):
    """Capture content and write metadata, excluding read-access timestamps."""
    return {
        path.relative_to(root).as_posix(): (
            path.stat().st_size, path.stat().st_mtime_ns,
            hashlib.sha256(path.read_bytes()).hexdigest(),
        )
        for path in root.rglob("*") if path.is_file()
    }


def test_cold_v1_candidate_preserves_original_cutoff_without_research_results(candidate_store):
    case = candidate_store
    raw, snapshot = case.import_document()
    context_path, = _contexts(case)
    context_bytes = context_path.read_bytes()
    context_relative = context_path.relative_to(case.root).as_posix()
    requested_paths = []

    def read_original(relative):
        requested_paths.append(relative)
        return snapshot.stored_path.read_bytes() if relative == f"imports/{snapshot.content_hash}.json" else None

    context = validate_snapshot_import_context(
        relative_path=context_relative, raw_bytes=context_bytes, read_snapshot=read_original,
    )
    index = case.cold().list_model_input_candidates()
    candidate, = index["candidates"]

    assert index["status"] == "AVAILABLE"
    assert candidate["content_hash"] == snapshot.content_hash == hashlib.sha256(raw).hexdigest()
    assert snapshot.stored_path.read_bytes() == raw
    assert candidate["knowledge_cutoff"] == CUTOFF.isoformat()
    assert candidate["cutoff_status"] == "RECORDED"
    assert candidate["snapshot_id"] == context["snapshot_id"] == snapshot.snapshot_id
    assert candidate["revision_id"] == context["revision_id"] == snapshot.revision_id
    assert requested_paths == [f"imports/{snapshot.content_hash}.json"]
    assert candidate["model_input_authorized"] is False

    # The existing owner includes import metadata in its backup cut, rather
    # than dropping the original cutoff at a later cold restore.
    with case.lease.snapshot_barrier() as cut:
        owner = case.store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="controlled-account@v1",
        )
    assert context_relative in owner["owned_paths"]
    assert f"imports/{snapshot.content_hash}.json" in owner["owned_paths"]


def test_v2_legacy_snapshot_recovers_cutoff_from_bound_lineage(candidate_store):
    case = candidate_store
    _, snapshot = case.import_document(_lineage_payload(), cutoff=LINEAGE_CUTOFF)
    context_path, = _contexts(case)
    context_path.unlink()  # Only this test's exact metadata file; simulate legacy storage.

    candidate, = case.cold().list_model_input_candidates()["candidates"]

    assert candidate["content_hash"] == snapshot.content_hash
    assert candidate["knowledge_cutoff"] == LINEAGE_CUTOFF.isoformat()
    assert candidate["cutoff_status"] == "HISTORICAL_LINEAGE"
    assert candidate["model_input_authorized"] is False


def test_v1_missing_context_never_guesses_cutoff_from_source_or_snapshot_date(candidate_store):
    case = candidate_store
    document = _payload()
    document["source"]["origin"] = "OBSERVED_FREE"
    document["snapshot_at"] = CUTOFF.isoformat()
    _, snapshot = case.import_document(document)
    context_path, = _contexts(case)
    context_path.unlink()  # Deliberately remove only the isolated metadata file.

    candidate, = case.cold().list_model_input_candidates()["candidates"]

    assert candidate["snapshot_at"] == CUTOFF.isoformat()
    assert candidate["knowledge_cutoff"] is None
    assert candidate["cutoff_status"] == "CUTOFF_UNVERIFIED"
    assert candidate["model_input_authorized"] is False
    assert snapshot.stored_path.exists()
    assert _contexts(case) == []  # Discovery did not invent or persist metadata.


def test_scope_describes_zero_and_missing_fields_without_values_or_authorization(candidate_store):
    case = candidate_store
    document = _payload()
    document["financials"][0]["fields"] = {"net_profit": "0.00"}
    document["financials"] = document["financials"][:1]
    document["prices"]["raw"][0]["amount_cny"] = "0.00"
    case.import_document(document)

    candidate, = case.cold().list_model_input_candidates()["candidates"]

    assert candidate["domain_fields"]["FINANCIAL"] == ["net_profit"]
    assert "amount_cny" in candidate["domain_fields"]["MARKET"]
    assert "turnover_rate_pct" not in candidate["domain_fields"]["MARKET"]
    assert candidate["instrument_ids"] == ["CN.SH.600519", "CN.SZ.000001"]
    assert candidate["provider_id"] == "USER_SELECTED_JSON"
    assert candidate["model_input_authorized"] is False
    serialized = json.dumps(candidate)
    assert '"value"' not in serialized
    assert '"records"' not in serialized
    assert "1500.00" not in serialized and "0.00" not in serialized
    assert set(candidate) == {
        "snapshot_id", "revision_id", "content_hash", "snapshot_at", "knowledge_cutoff",
        "cutoff_status", "provider_id", "instrument_ids", "domain_fields", "model_input_authorized",
    }


def test_changed_context_and_missing_original_are_rejected(candidate_store):
    case = candidate_store
    _, snapshot = case.import_document()
    context_path, = _contexts(case)
    original_context = context_path.read_bytes()
    context_relative = context_path.relative_to(case.root).as_posix()
    context_path.write_bytes(original_context + b"\n")

    with pytest.raises(SnapshotImportError, match="SNAPSHOT_IMPORT_CONTEXT_INVALID"):
        case.cold().list_model_input_candidates()

    context_path.write_bytes(original_context)
    with pytest.raises(SnapshotImportError, match="SNAPSHOT_IMPORT_CONTEXT_INVALID"):
        validate_snapshot_import_context(
            relative_path=context_relative, raw_bytes=original_context, read_snapshot=lambda _: None,
        )

    snapshot.stored_path.unlink()  # Exact isolated file; orphan context must not become EMPTY.
    with pytest.raises(SnapshotImportError):
        case.cold().list_model_input_candidates()


def test_candidate_limit_reports_truncation_and_read_does_not_write(candidate_store):
    case = candidate_store
    expected = []
    for index in range(3):
        document = _payload()
        document["snapshot_id"] = f"CONTROLLED-SNAPSHOT-{index}"
        document["revision_id"] = f"CONTROLLED-SNAPSHOT-{index}-r1"
        document["snapshot_at"] = f"2026-09-15T16:0{index}:00+08:00"
        _, snapshot = case.import_document(document)
        expected.append(snapshot.snapshot_id)
    before = _file_state(case.store.import_dir)
    directory_times = {path: path.stat().st_mtime_ns for path in (
        case.store.import_dir, case.store.import_dir / "import_contexts",
    )}

    limited = case.cold().list_model_input_candidates(limit=2)
    complete = case.cold().list_model_input_candidates(limit=3)

    assert limited["status"] == complete["status"] == "AVAILABLE"
    assert limited["truncated"] is True
    assert complete["truncated"] is False
    assert [row["snapshot_id"] for row in limited["candidates"]] == list(reversed(expected))[:2]
    assert len(complete["candidates"]) == 3
    assert _file_state(case.store.import_dir) == before
    assert {path: path.stat().st_mtime_ns for path in directory_times} == directory_times


def test_empty_store_and_invalid_limits_do_not_create_imports_or_metadata(candidate_store):
    case = candidate_store
    assert not case.store.import_dir.exists()

    empty = case.cold().list_model_input_candidates()

    assert empty["status"] == "EMPTY"
    assert empty["candidates"] == []
    assert empty["truncated"] is False
    for invalid in (0, 65, True, "1"):
        with pytest.raises(SnapshotImportError, match="SNAPSHOT_CANDIDATE_LIMIT_INVALID"):
            case.cold().list_model_input_candidates(limit=invalid)
    assert not case.store.import_dir.exists()
