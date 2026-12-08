from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3

import pytest

from aq_next.data.snapshots import (
    EventResponseStatus,
    PriceBasis,
    SCHEMA_VERSION,
    SnapshotImportError,
    SnapshotStatus,
    SnapshotStore,
    SourceOrigin,
)
from aq_next.paper_profile import profile_binding


CUTOFF = datetime.fromisoformat("2026-09-15T18:00:00+08:00")


def _bar(instrument_id: str, close: str) -> dict:
    return {
        "instrument_id": instrument_id,
        "trade_date": "2026-09-15",
        "available_at": "2026-09-15T15:05:00+08:00",
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": 1000,
    }


def _payload() -> dict:
    instruments = [
        {"instrument_id": "CN.SH.600519", "symbol": "600519.SH", "name": "贵州茅台", "exchange": "SSE"},
        {"instrument_id": "CN.SZ.000001", "symbol": "000001.SZ", "name": "平安银行", "exchange": "SZSE"},
    ]
    raw = [_bar("CN.SH.600519", "1500.00"), _bar("CN.SZ.000001", "11.00")]
    adjusted = deepcopy(raw)
    for row in adjusted:
        row["adjustment_version"] = "QFQ-20260915-v1"
    return {
        "schema": SCHEMA_VERSION,
        "snapshot_id": "MS-20260915",
        "revision_id": "MS-20260915-r1",
        "supersedes": None,
        "snapshot_at": "2026-09-15T16:00:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {
            "provider_id": "USER_SELECTED_JSON",
            "origin": "OBSERVED",
            "locator": "https://must-not-be-opened.invalid/feed.json",
        },
        "instruments": instruments,
        "calendar": [
            {"exchange": "SSE", "trade_date": "2026-09-15", "is_trading_day": True, "available_at": "2026-09-14T18:00:00+08:00"},
            {"exchange": "SZSE", "trade_date": "2026-09-15", "is_trading_day": True, "available_at": "2026-09-14T18:00:00+08:00"},
        ],
        "prices": {"raw": raw, "research_adjusted": adjusted},
        "financials": [
            {
                "instrument_id": item["instrument_id"],
                "period_end": "2026-06-30",
                "published_at": "2026-08-30T18:00:00+08:00",
                "available_at": "2026-08-30T18:01:00+08:00",
                "fields": {"revenue": "100.00", "net_profit": "10.00"},
            }
            for item in instruments
        ],
        "event_responses": [
            {
                "instrument_id": item["instrument_id"],
                "status": "NO_EVENT",
                "available_at": "2026-09-15T16:00:00+08:00",
                "coverage_start": "2026-09-15",
                "coverage_end": "2026-09-15",
                "events": [],
            }
            for item in instruments
        ],
    }


def _json_bytes(payload: dict) -> bytes:
    return json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")


def _codes(snapshot) -> set[str]:
    return {issue.code for issue in snapshot.issues}


def _snapshot_store_cut_root_identity(profile_lease) -> dict[str, str]:
    volume_id, file_id = profile_lease._root_identity
    return {
        "profile_binding_sha256": profile_binding(profile_lease.profile_root),
        "volume_id": str(volume_id),
        "file_id": str(file_id),
    }


def _copy_snapshot_store(import_dir, cold_root):
    cold_import_dir = cold_root / "imports"
    shutil.copytree(import_dir, cold_import_dir)
    return cold_import_dir / ".snapshot-store.sqlite3"


def test_imports_multi_exchange_snapshot_and_keeps_raw_bytes(tmp_path, *, isolated_profile_lease_factory):
    raw_bytes = _json_bytes(_payload())
    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(raw_bytes, knowledge_cutoff=CUTOFF)

    assert snapshot.status is SnapshotStatus.READY
    assert {item.exchange for item in snapshot.instruments} == {"SSE", "SZSE"}
    assert {item.basis for item in snapshot.raw_prices} == {PriceBasis.RAW}
    assert {item.basis for item in snapshot.research_prices} == {PriceBasis.RESEARCH_ADJUSTED}
    assert snapshot.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert snapshot.source.declared_origin == "OBSERVED"
    assert snapshot.real_data_eligible is False
    assert snapshot.content_hash == hashlib.sha256(raw_bytes).hexdigest()
    assert snapshot.stored_path.read_bytes() == raw_bytes
    assert snapshot.raw_bar("CN.SH.600519", snapshot.raw_prices[0].trade_date).close == snapshot.raw_prices[0].close


def test_payload_locator_is_metadata_only_and_selected_file_is_explicit(tmp_path, *, isolated_profile_lease_factory):
    raw_bytes = _json_bytes(_payload())
    selected = tmp_path / "chosen-input.json"
    selected.write_bytes(raw_bytes)
    store = SnapshotStore(tmp_path / "project-imports", profile_lease=isolated_profile_lease_factory(tmp_path))

    snapshot = store.import_selected_file(selected, knowledge_cutoff=CUTOFF)

    assert snapshot.status is SnapshotStatus.READY
    assert snapshot.source.locator.endswith("must-not-be-opened.invalid/feed.json")
    assert snapshot.source.selected_path == str(selected.resolve())
    assert list((tmp_path / "project-imports").glob("*.json")) == [snapshot.stored_path]


def test_synthetic_origin_comes_from_ingress_not_payload(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["source"]["origin"] = "IMPORTED_UNVERIFIED"

    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(
        _json_bytes(payload), knowledge_cutoff=CUTOFF, synthetic=True
    )

    assert snapshot.source.origin is SourceOrigin.SYNTHETIC
    assert snapshot.source.declared_origin == "IMPORTED_UNVERIFIED"
    assert snapshot.real_data_eligible is False


def test_missing_calendar_financial_and_equity_evidence_blocks_without_defaults(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["calendar"] = []
    payload["financials"] = []
    payload["event_responses"] = []

    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert snapshot.status is SnapshotStatus.BLOCKED
    assert {"CALENDAR_MISSING", "FINANCIALS_MISSING", "EQUITY_EVIDENCE_MISSING"} <= _codes(snapshot)
    assert snapshot.calendar == ()
    assert snapshot.financials == ()
    assert snapshot.event_responses == ()


def test_future_available_record_is_excluded_and_blocks_dependent_instrument(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["financials"][0]["available_at"] = "2026-09-16T09:00:00+08:00"
    payload["financials"][0]["published_at"] = "2026-09-16T08:59:00+08:00"

    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert snapshot.status is SnapshotStatus.BLOCKED
    assert "FUTURE_DATA_EXCLUDED" in _codes(snapshot)
    assert "FINANCIALS_MISSING" in _codes(snapshot)
    assert {row.instrument_id for row in snapshot.financials} == {"CN.SZ.000001"}


def test_event_present_no_event_empty_and_error_remain_distinct(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["event_responses"][0] = {
        "instrument_id": "CN.SH.600519",
        "status": "PRESENT",
        "available_at": "2026-09-15T16:00:00+08:00",
        "events": [{
            "event_id": "DIV-600519-2026",
            "event_type": "CASH_DIVIDEND",
            "effective_date": "2026-09-15",
            "record_date": "2026-09-14",
            "available_at": "2026-09-14T18:00:00+08:00",
            "fields": {"cash_per_share": "1.00"},
        }],
    }
    present = SnapshotStore(tmp_path / "present", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)
    assert present.status is SnapshotStatus.READY
    assert {row.status for row in present.event_responses} == {EventResponseStatus.PRESENT, EventResponseStatus.NO_EVENT}

    empty_payload = _payload()
    empty_payload["event_responses"][0] = {
        "instrument_id": "CN.SH.600519", "status": "EMPTY_RESPONSE",
        "available_at": "2026-09-15T16:00:00+08:00", "events": [],
    }
    empty = SnapshotStore(tmp_path / "empty", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(empty_payload), knowledge_cutoff=CUTOFF)
    assert "EMPTY_RESPONSE" in _codes(empty)

    error_payload = _payload()
    error_payload["event_responses"][0] = {
        "instrument_id": "CN.SH.600519", "status": "ERROR",
        "available_at": "2026-09-15T16:00:00+08:00", "events": [], "error": "timeout",
    }
    error = SnapshotStore(tmp_path / "error", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(error_payload), knowledge_cutoff=CUTOFF)
    assert "SOURCE_ERROR" in _codes(error)


def test_revision_supersedes_retains_old_bytes_and_never_overwrites(tmp_path, *, isolated_profile_lease_factory):
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    first_bytes = _json_bytes(_payload())
    first = store.import_json(first_bytes, knowledge_cutoff=CUTOFF)
    revised_payload = _payload()
    revised_payload["revision_id"] = "MS-20260915-r2"
    revised_payload["supersedes"] = "MS-20260915-r1"
    revised_payload["prices"]["raw"][0]["close"] = "1501.00"
    revised_payload["prices"]["raw"][0]["high"] = "1501.00"
    revised_bytes = _json_bytes(revised_payload)
    revised = store.import_json(revised_bytes, knowledge_cutoff=CUTOFF)

    assert first.stored_path != revised.stored_path
    assert first.stored_path.read_bytes() == first_bytes
    assert revised.stored_path.read_bytes() == revised_bytes
    assert revised.supersedes == first.revision_id

    conflicting = deepcopy(revised_payload)
    conflicting["snapshot_id"] = "different-content-with-same-revision"
    with pytest.raises(SnapshotImportError, match="REVISION_CONFLICT") as error:
        store.import_json(_json_bytes(conflicting), knowledge_cutoff=CUTOFF)
    assert error.value.code == "REVISION_CONFLICT"



def test_local_model_read_scope_reuses_only_verified_revision_metadata(tmp_path, isolated_profile_lease_factory, monkeypatch):
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    original = store.import_json(_json_bytes(_payload()), knowledge_cutoff=CUTOFF)
    parse = SnapshotStore._parse_snapshot
    calls = []

    def count(self, raw, **kwargs):
        calls.append((hashlib.sha256(raw).hexdigest(), kwargs["knowledge_cutoff"]))
        return parse(self, raw, **kwargs)

    monkeypatch.setattr(SnapshotStore, "_parse_snapshot", count)
    for _ in range(2):
        with store._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
            assert store.load_imported_snapshot(original.content_hash, knowledge_cutoff=CUTOFF).revision_id == original.revision_id
    assert len(calls) == 5

    reopened = SnapshotStore(store.import_dir, profile_lease=store._profile_lease)
    with reopened._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
        assert reopened.load_imported_snapshot(original.content_hash, knowledge_cutoff=CUTOFF).revision_id == original.revision_id
    assert len(calls) == 8


def test_local_model_revision_memo_is_bounded_and_prunes_missing_paths(tmp_path, isolated_profile_lease_factory, monkeypatch):
    from aq_next.data import snapshots

    monkeypatch.setattr(snapshots, "_MODEL_INPUT_CANDIDATE_SCAN_LIMIT", 2)
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    original = store.import_json(_json_bytes(_payload()), knowledge_cutoff=CUTOFF)
    other_paths = []
    for suffix in ("other-a", "other-b"):
        payload = _payload()
        payload.update(snapshot_id=suffix, revision_id=suffix)
        other_paths.append(store.import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF).stored_path)
    with store._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
        pass
    assert len(store._local_model_revisions) == 2
    old = next(path for path in other_paths if path in store._local_model_revisions)
    old.unlink()
    with store._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
        pass
    assert set(store._local_model_revisions) == set(store.import_dir.glob("*.json"))


@pytest.mark.parametrize("changed", ["conflict", "tampered"])
def test_local_model_read_scope_checks_added_conflict_and_changed_bytes(tmp_path, isolated_profile_lease_factory, changed):
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    original = store.import_json(_json_bytes(_payload()), knowledge_cutoff=CUTOFF)
    revision = _payload()
    revision.update(revision_id="MS-20260915-r2", supersedes=original.revision_id)
    newer = store.import_json(_json_bytes(revision), knowledge_cutoff=CUTOFF)
    with store._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
        pass
    code = "REVISION_CONFLICT" if changed == "conflict" else "IMMUTABLE_STORE_CONFLICT"
    with pytest.raises(SnapshotImportError, match=code):
        with store._local_model_snapshot_read_scope(original.content_hash, CUTOFF):
            if changed == "conflict":
                revision["snapshot_id"] = "conflicting-history"
                raw = _json_bytes(revision)
                (store.import_dir / (hashlib.sha256(raw).hexdigest() + ".json")).write_bytes(raw)
            else:
                newer.stored_path.write_bytes(newer.stored_path.read_bytes() + b" ")


def test_unknown_superseded_revision_is_rejected(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["revision_id"] = "MS-20260915-r2"
    payload["supersedes"] = "missing-r1"

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert error.value.code == "SUPERSEDES_NOT_FOUND"


@pytest.mark.parametrize(
    "mutate",
    [
        lambda payload: payload["instruments"][0].update(symbol="000001.SZ"),
        lambda payload: payload["prices"]["raw"][0].update(instrument_id="CN.SH.999999"),
    ],
)
def test_wrong_symbol_or_uncatalogued_subject_is_rejected(tmp_path, mutate, *, isolated_profile_lease_factory):
    payload = _payload()
    mutate(payload)

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert error.value.code == "SUBJECT_MISMATCH"


@pytest.mark.parametrize(
    ("container", "basis"),
    [("raw", "RESEARCH_ADJUSTED"), ("research_adjusted", "RAW")],
)
def test_raw_and_adjusted_basis_cannot_be_mixed(tmp_path, container, basis, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["prices"][container][0]["basis"] = basis

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert error.value.code == "PRICE_BASIS_MIXED"


def test_financial_null_is_not_converted_to_zero(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["financials"][0]["fields"]["net_profit"] = None

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)

    assert error.value.code == "STRUCTURE_INVALID"


def test_timestamps_require_timezone_and_calendar_is_not_inferred(tmp_path, *, isolated_profile_lease_factory):
    payload = _payload()
    payload["prices"]["raw"][0]["available_at"] = "2026-09-15T15:05:00"
    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(tmp_path / "no-tz", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(payload), knowledge_cutoff=CUTOFF)
    assert error.value.code == "TIMEZONE_REQUIRED"

    no_calendar = _payload()
    no_calendar["calendar"] = no_calendar["calendar"][1:]
    snapshot = SnapshotStore(tmp_path / "no-calendar", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(_json_bytes(no_calendar), knowledge_cutoff=CUTOFF)
    assert snapshot.status is SnapshotStatus.BLOCKED
    assert "CALENDAR_MISSING" in _codes(snapshot)


def test_snapshot_store_v8_owner_row_recomputes_initialized_semantic_state(
    tmp_path, *, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    snapshot = store.import_json(_json_bytes(_payload()), knowledge_cutoff=CUTOFF)
    root_identity = _snapshot_store_cut_root_identity(lease)

    with lease.snapshot_barrier() as cut:
        generation = cut.generation
        live_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="controlled-account@v1",
        )

    cold_path = _copy_snapshot_store(store.import_dir, tmp_path / "cold-bundle")
    cold_row = SnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=cold_path,
        expected_account_id="controlled-account@v1",
        source_root_identity=root_identity,
        profile_lease_generation=generation,
    )

    assert set(live_row) == {
        "owner_id", "schema_id", "schema_version", "owned_paths",
        "disposition", "head_sha256", "validation_result",
    }
    assert live_row == cold_row
    assert live_row["owner_id"] == "SnapshotStore"
    assert live_row["disposition"] == "INITIALIZED"
    assert live_row["validation_result"] == "PASS"
    context_bytes = json.dumps({
        "schema_id": "AQN-SNAPSHOT-IMPORT-CONTEXT/1", "content_hash": snapshot.content_hash,
        "snapshot_id": snapshot.snapshot_id, "revision_id": snapshot.revision_id,
        "knowledge_cutoff": CUTOFF.isoformat(),
    }, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
    context_hash = hashlib.sha256(context_bytes).hexdigest()
    assert (store.import_dir / "import_contexts" / f"{context_hash}.json").read_bytes() == context_bytes
    assert live_row["owned_paths"] == sorted([
        "imports/.snapshot-store.sqlite3",
        f"imports/{snapshot.content_hash}.json",
        f"imports/import_contexts/{context_hash}.json",
    ])


def test_snapshot_store_v8_file_absence_is_owner_proven_and_read_only(
    tmp_path, *, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    root_identity = _snapshot_store_cut_root_identity(lease)

    with lease.snapshot_barrier() as cut:
        generation = cut.generation
        live_row = store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="controlled-account@v1",
        )

    staged_path = tmp_path / "cold-bundle" / "imports" / ".snapshot-store.sqlite3"
    cold_row = SnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=staged_path,
        expected_account_id="controlled-account@v1",
        source_root_identity=root_identity,
        profile_lease_generation=generation,
    )
    absence_record = {
        "schema_id": live_row["schema_id"],
        "owner_id": "SnapshotStore",
        "disposition": "NOT_INITIALIZED",
        "absence_kind": "FILE_ABSENT",
        "owned_path": "imports/.snapshot-store.sqlite3",
        "account_id": "controlled-account@v1",
        "source_root_identity": root_identity,
        "profile_lease_generation": generation,
    }

    assert live_row == cold_row
    assert live_row["owned_paths"] == []
    assert live_row["disposition"] == "NOT_INITIALIZED"
    assert live_row["head_sha256"] == hashlib.sha256(json.dumps(
        absence_record, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")).hexdigest()
    assert not store.import_dir.exists()
    assert not staged_path.parent.exists()
    assert not staged_path.exists()


def test_snapshot_store_v8_rejects_lazy_store_partial_and_empty_database_states(
    tmp_path, *, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    import_dir = tmp_path / "imports"
    import_dir.mkdir()
    sidecar = import_dir / ".snapshot-store.sqlite3-wal"
    sidecar.write_bytes(b"orphaned sidecar")
    store = SnapshotStore(import_dir, profile_lease=lease)

    with lease.snapshot_barrier() as cut:
        with pytest.raises(SnapshotImportError) as sidecar_error:
            store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="controlled-account@v1",
            )
    assert sidecar_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_STATE_UNVERIFIED"
    assert sidecar.exists()
    assert not (import_dir / ".snapshot-store.sqlite3").exists()

    sidecar.unlink()
    db_path = import_dir / ".snapshot-store.sqlite3"
    with sqlite3.connect(db_path) as db:
        db.execute(
            "CREATE TABLE store_lock "
            "(singleton INTEGER PRIMARY KEY CHECK(singleton = 1))"
        )
    with lease.snapshot_barrier() as cut:
        with pytest.raises(SnapshotImportError) as empty_error:
            store.capture_profile_backup_v8_cut_owner_row(
                snapshot_cut=cut, expected_account_id="controlled-account@v1",
            )
    assert empty_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_EMPTY"


@pytest.mark.parametrize("mutation", ["schema", "snapshot-bytes", "sidecar"])
def test_snapshot_store_v8_cold_recompute_rejects_semantic_mutations(
    tmp_path, mutation, *, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    snapshot = store.import_json(_json_bytes(_payload()), knowledge_cutoff=CUTOFF)
    root_identity = _snapshot_store_cut_root_identity(lease)
    with lease.snapshot_barrier() as cut:
        generation = cut.generation
        store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=cut, expected_account_id="controlled-account@v1",
        )
    cold_path = _copy_snapshot_store(store.import_dir, tmp_path / "cold-bundle")

    if mutation == "schema":
        with sqlite3.connect(cold_path) as db:
            db.execute(
                "CREATE TRIGGER unexpected_store_trigger AFTER INSERT ON store_lock "
                "BEGIN SELECT 1; END"
            )
    elif mutation == "snapshot-bytes":
        snapshot_path = cold_path.parent / f"{snapshot.content_hash}.json"
        snapshot_path.write_bytes(snapshot_path.read_bytes() + b" ")
    else:
        Path(str(cold_path) + "-wal").write_bytes(b"unexpected sidecar")

    with pytest.raises(SnapshotImportError):
        SnapshotStore.recompute_profile_backup_v8_cut_owner_row(
            cold_owned_path=cold_path,
            expected_account_id="controlled-account@v1",
            source_root_identity=root_identity,
            profile_lease_generation=generation,
        )


def test_snapshot_store_lazy_absence_reads_do_not_initialize_database(
    tmp_path, *, isolated_profile_lease_factory,
):
    lease = isolated_profile_lease_factory(tmp_path)
    import_dir = tmp_path / "imports"
    store = SnapshotStore(import_dir, profile_lease=lease)

    with pytest.raises(SnapshotImportError) as missing_error:
        store.load_imported_snapshot("0" * 64, knowledge_cutoff=CUTOFF)
    assert missing_error.value.code == "IMPORT_NOT_FOUND"
    assert not import_dir.exists()

    import_dir.mkdir()
    with pytest.raises(SnapshotImportError) as migration_error:
        store.load_imported_snapshot("0" * 64, knowledge_cutoff=CUTOFF)
    assert migration_error.value.code == "STORE_MIGRATION_REQUIRED"
    assert not (import_dir / ".snapshot-store.sqlite3").exists()
