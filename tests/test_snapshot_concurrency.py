from __future__ import annotations

from datetime import datetime
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
import hashlib
import json
import multiprocessing
import os
from pathlib import Path
import shutil
import sqlite3
import threading
import time
import uuid

import pytest

from aq_next.data.snapshots import (
    SnapshotImportError,
    SnapshotStore,
    SourceOrigin,
    _snapshot_store_v8_live_root_identity,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


CUTOFF = datetime.fromisoformat("2026-09-14T18:00:00+08:00")


def _payload(*, revision: str = "r1", supersedes: str | None = None, locator: str = "fixture") -> bytes:
    price = {
        "instrument_id": "CN.SH.600519",
        "trade_date": "2026-09-14",
        "available_at": "2026-09-14T17:00:00+08:00",
        "open": "10.00",
        "high": "10.20",
        "low": "9.90",
        "close": "10.10",
        "volume": 100,
    }
    document = {
        "schema": "AQN-MARKET-SNAPSHOT/0.1",
        "snapshot_id": "snapshot-a",
        "revision_id": revision,
        "supersedes": supersedes,
        "snapshot_at": "2026-09-14T17:30:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {"provider_id": "fixture", "origin": "SYNTHETIC", "locator": locator},
        "instruments": [{
            "instrument_id": "CN.SH.600519",
            "symbol": "600519.SH",
            "name": "fixture",
            "exchange": "SSE",
        }],
        "calendar": [{
            "exchange": "SSE",
            "trade_date": "2026-09-14",
            "is_trading_day": True,
            "available_at": "2026-09-13T18:00:00+08:00",
        }],
        "prices": {
            "raw": [price],
            "research_adjusted": [{**price, "adjustment_version": "fixture@1"}],
        },
        "financials": [{
            "instrument_id": "CN.SH.600519",
            "period_end": "2026-06-30",
            "published_at": "2026-08-30T18:00:00+08:00",
            "available_at": "2026-08-30T18:01:00+08:00",
            "fields": {"revenue": "1.00"},
        }],
        "event_responses": [{
            "instrument_id": "CN.SH.600519",
            "status": "NO_EVENT",
            "available_at": "2026-09-14T17:00:00+08:00",
            "coverage_start": "2026-09-14",
            "coverage_end": "2026-09-14",
            "events": [],
        }],
    }
    return json.dumps(document, ensure_ascii=False, separators=(",", ":")).encode()


def _same_root_lease_worker(profile_root: str, results) -> None:
    try:
        lease = ProfileLease.acquire(profile_root)
    except ProfileLeaseError as exc:
        results.put(("rejected", exc.code))
        return
    try:
        results.put(("acquired",))
    finally:
        lease.close()


def _import_worker(profile_root: str, directory: str, raw: bytes, start, results) -> None:
    start.wait(10)
    lease = ProfileLease.acquire(profile_root)
    try:
        snapshot = SnapshotStore(directory, profile_lease=lease).import_json(raw, knowledge_cutoff=CUTOFF)
        results.put(("ok", snapshot.content_hash))
    except SnapshotImportError as exc:
        results.put(("error", exc.code, str(exc.__cause__)))
    finally:
        lease.close()


def _crash_import_worker(profile_root: str, directory: str, raw: bytes, publish_first: bool) -> None:
    import aq_next.data.snapshots as snapshots

    real_replace = snapshots.os.replace
    lease = ProfileLease.acquire(profile_root)

    def crash_replace(source, destination):
        if publish_first:
            real_replace(source, destination)
        os._exit(74 if publish_first else 73)

    snapshots.os.replace = crash_replace
    SnapshotStore(directory, profile_lease=lease).import_json(raw, knowledge_cutoff=CUTOFF)


def _join(process, timeout: float = 15) -> None:
    process.join(timeout)
    assert not process.is_alive(), "snapshot subprocess did not terminate"


def test_same_lease_threads_publish_only_one_same_revision_content(tmp_path, isolated_profile_lease_factory):
    from aq_next.data.snapshots import SnapshotImportError

    lease = isolated_profile_lease_factory(tmp_path)
    directory = tmp_path / "imports"
    stores = [SnapshotStore(directory, profile_lease=lease) for _ in range(2)]
    start = threading.Event()

    def import_payload(store, raw):
        start.wait(10)
        try:
            snapshot = store.import_json(raw, knowledge_cutoff=CUTOFF)
            return ("ok", snapshot.content_hash)
        except SnapshotImportError as exc:
            return ("error", exc.code)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [
            executor.submit(import_payload, store, raw)
            for store, raw in zip(stores, (_payload(locator="one"), _payload(locator="two")))
        ]
        start.set()
        outcomes = [future.result(timeout=15) for future in futures]

    assert sorted(item[0] for item in outcomes) == ["error", "ok"]
    assert [item[1] for item in outcomes if item[0] == "error"] == ["REVISION_CONFLICT"]
    published = list(directory.glob("*.json"))
    assert len(published) == 1
    assert hashlib.sha256(published[0].read_bytes()).hexdigest() == published[0].stem


def test_second_process_cannot_acquire_an_active_profile_lease(tmp_path):
    context = multiprocessing.get_context("spawn")
    results = context.Queue()
    lease = ProfileLease.acquire(tmp_path)
    sentinel = tmp_path / "sentinel.bin"
    try:
        with lease.commit_operation():
            sentinel.write_bytes(b"parent-owned-profile-bytes")
        before = sentinel.read_bytes()
        profile_before = _tree_inventory(tmp_path)
        child = context.Process(
            target=_same_root_lease_worker,
            args=(str(tmp_path), results),
        )
        child.start()
        _join(child)
        assert child.exitcode == 0
        assert results.get(timeout=2) == ("rejected", "PROFILE_IN_USE")
        assert sentinel.read_bytes() == before
        assert not (tmp_path / "imports").exists()
        assert _tree_inventory(tmp_path) == profile_before
    finally:
        lease.close()

    start = context.Event()
    continuation = context.Queue()
    raw = _payload()
    worker = context.Process(
        target=_import_worker,
        args=(str(tmp_path), str(tmp_path / "imports"), raw, start, continuation),
    )
    worker.start()
    start.set()
    _join(worker)
    assert worker.exitcode == 0
    assert continuation.get(timeout=2) == ("ok", hashlib.sha256(raw).hexdigest())

    reopened_lease = ProfileLease.acquire(tmp_path)
    try:
        loaded = SnapshotStore(tmp_path / "imports", profile_lease=reopened_lease).load_imported_snapshot(
            hashlib.sha256(raw).hexdigest(), knowledge_cutoff=CUTOFF
        )
        assert loaded.stored_path.read_bytes() == raw
    finally:
        reopened_lease.close()


def test_dependent_revision_waits_for_atomic_parent_publication(tmp_path, monkeypatch, isolated_profile_lease_factory):
    import aq_next.data.snapshots as snapshots

    lease = isolated_profile_lease_factory(tmp_path)
    directory = tmp_path / "imports"
    store = SnapshotStore(directory, profile_lease=lease)
    entered, release = threading.Event(), threading.Event()
    real_replace = snapshots.os.replace

    def delayed_replace(source, destination):
        entered.set()
        if not release.wait(10):
            raise TimeoutError("test did not release atomic publication")
        return real_replace(source, destination)

    monkeypatch.setattr(snapshots.os, "replace", delayed_replace)
    with ThreadPoolExecutor(max_workers=2) as executor:
        parent = executor.submit(store.import_json, _payload(), knowledge_cutoff=CUTOFF)
        assert entered.wait(10)
        child = executor.submit(
            store.import_json,
            _payload(revision="r2", supersedes="r1"),
            knowledge_cutoff=CUTOFF,
        )
        time.sleep(0.2)
        assert not child.done(), "dependent import must wait for the original owner commit"
        assert list(directory.glob("*.json")) == []
        release.set()
        assert parent.result(timeout=10).revision_id == "r1"
        assert child.result(timeout=10).revision_id == "r2"
    assert len(list(directory.glob("*.json"))) == 2


@pytest.mark.parametrize("publish_first", [False, True])
def test_process_crash_before_or_after_replace_is_recoverable(tmp_path, publish_first):
    context = multiprocessing.get_context("spawn")
    profile = tmp_path / ("after" if publish_first else "before")
    directory = profile / "imports"
    raw = _payload()
    process = context.Process(
        target=_crash_import_worker,
        args=(str(profile), str(directory), raw, publish_first),
    )
    process.start()
    _join(process)
    assert process.exitcode == (74 if publish_first else 73)
    published_before_retry = list(directory.glob("*.json"))
    assert len(published_before_retry) == (1 if publish_first else 0)

    lease = ProfileLease.acquire(profile)
    try:
        recovered = SnapshotStore(directory, profile_lease=lease).import_json(
            raw, knowledge_cutoff=CUTOFF
        )
    finally:
        lease.close()
    assert recovered.stored_path.read_bytes() == raw
    assert recovered.content_hash == hashlib.sha256(raw).hexdigest()
    assert len(list(directory.glob("*.json"))) == 1
    assert list(directory.glob(".snapshot-pending-*.tmp")) == []


def test_reload_revalidates_bytes_and_cannot_restore_synthetic_authority(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    raw = _payload()
    imported = store.import_json(raw, knowledge_cutoff=CUTOFF, synthetic=True)
    assert imported.source.origin is SourceOrigin.SYNTHETIC
    mtimes = {path.name: path.stat().st_mtime_ns for path in (tmp_path / "imports").iterdir()}
    directory_mtime = (tmp_path / "imports").stat().st_mtime_ns

    loaded = store.load_imported_snapshot(imported.content_hash, knowledge_cutoff=CUTOFF)
    assert loaded.content_hash == imported.content_hash
    assert loaded.stored_path == imported.stored_path
    assert loaded.stored_path.read_bytes() == raw
    assert loaded.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert loaded.source.declared_origin == "SYNTHETIC"
    assert {path.name: path.stat().st_mtime_ns for path in (tmp_path / "imports").iterdir()} == mtimes
    assert (tmp_path / "imports").stat().st_mtime_ns == directory_mtime

    imported.stored_path.write_bytes(b"tampered")
    with pytest.raises(SnapshotImportError) as error:
        store.load_imported_snapshot(imported.content_hash, knowledge_cutoff=CUTOFF)
    assert error.value.code == "IMMUTABLE_STORE_CONFLICT"


def test_reload_does_not_initialize_or_modify_a_legacy_store(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    directory = tmp_path / "legacy"
    directory.mkdir()
    raw = _payload()
    stored = directory / f"{hashlib.sha256(raw).hexdigest()}.json"
    stored.write_bytes(raw)
    directory_mtime = directory.stat().st_mtime_ns
    stored_mtime = stored.stat().st_mtime_ns

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(directory, profile_lease=lease).load_imported_snapshot(
            stored.stem, knowledge_cutoff=CUTOFF
        )
    assert error.value.code == "STORE_MIGRATION_REQUIRED"
    assert directory.stat().st_mtime_ns == directory_mtime
    assert stored.stat().st_mtime_ns == stored_mtime
    assert [path.name for path in directory.iterdir()] == [stored.name]


def test_existing_duplicate_revision_and_invalid_stored_json_fail_closed(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    duplicate_dir = tmp_path / "duplicates"
    duplicate_dir.mkdir()
    for raw in (_payload(locator="one"), _payload(locator="two")):
        (duplicate_dir / f"{hashlib.sha256(raw).hexdigest()}.json").write_bytes(raw)
    with pytest.raises(SnapshotImportError) as duplicate:
        SnapshotStore(duplicate_dir, profile_lease=lease).import_json(
            _payload(revision="r2"), knowledge_cutoff=CUTOFF
        )
    assert duplicate.value.code == "REVISION_CONFLICT"
    assert len(list(duplicate_dir.glob("*.json"))) == 2

    invalid_dir = tmp_path / "invalid"
    invalid_dir.mkdir()
    invalid = b'{"schema":"AQN-MARKET-SNAPSHOT/0.1"}'
    (invalid_dir / f"{hashlib.sha256(invalid).hexdigest()}.json").write_bytes(invalid)
    with pytest.raises(SnapshotImportError) as corrupt:
        SnapshotStore(invalid_dir, profile_lease=lease).import_json(
            _payload(), knowledge_cutoff=CUTOFF
        )
    assert corrupt.value.code == "IMMUTABLE_STORE_INVALID"
    assert len(list(invalid_dir.glob("*.json"))) == 1


def test_snapshot_hard_link_and_stale_temporary_link_are_rejected(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    base = store.import_json(_payload(revision="base"), knowledge_cutoff=CUTOFF)
    external = tmp_path / "external.json"
    raw = _payload()
    external.write_bytes(raw)
    external_before = external.read_bytes()
    linked = store.import_dir / f"{hashlib.sha256(raw).hexdigest()}.json"
    os.link(external, linked)

    with pytest.raises(SnapshotImportError) as load_error:
        store.load_imported_snapshot(linked.stem, knowledge_cutoff=CUTOFF)
    assert load_error.value.code == "IMMUTABLE_STORE_INVALID"
    with pytest.raises(SnapshotImportError) as import_error:
        store.import_json(_payload(revision="next", supersedes="base"), knowledge_cutoff=CUTOFF)
    assert import_error.value.code == "IMMUTABLE_STORE_INVALID"
    assert external.read_bytes() == external_before
    assert base.stored_path.read_bytes() == _payload(revision="base")

    linked.unlink()
    stale = store.import_dir / ".snapshot-pending-linked.tmp"
    os.link(external, stale)
    with pytest.raises(SnapshotImportError) as stale_error:
        store.import_json(_payload(revision="next", supersedes="base"), knowledge_cutoff=CUTOFF)
    assert stale_error.value.code == "STORE_PATH_UNSAFE"
    assert external.read_bytes() == external_before
    assert stale.exists()


def test_snapshot_and_lock_database_symlinks_are_rejected_when_supported(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    raw = _payload()
    external_json = tmp_path / "external.json"
    external_json.write_bytes(raw)
    imports = tmp_path / "imports"
    store = SnapshotStore(imports, profile_lease=lease)
    store.import_json(_payload(revision="base"), knowledge_cutoff=CUTOFF)
    linked_json = imports / f"{hashlib.sha256(raw).hexdigest()}.json"
    try:
        os.symlink(external_json, linked_json)
    except OSError as exc:
        pytest.skip(f"platform cannot create test symlinks: {exc}")
    with pytest.raises(SnapshotImportError) as snapshot_error:
        store.load_imported_snapshot(linked_json.stem, knowledge_cutoff=CUTOFF)
    assert snapshot_error.value.code == "IMMUTABLE_STORE_INVALID"
    assert external_json.read_bytes() == raw

    linked_json.unlink()
    lock_database = imports / ".snapshot-store.sqlite3"
    lock_database.unlink()
    external_database = tmp_path / "external.sqlite3"
    with sqlite3.connect(external_database) as connection:
        connection.execute("CREATE TABLE sentinel(value TEXT)")
    tables_before = _sqlite_tables(external_database)
    os.symlink(external_database, lock_database)
    with pytest.raises(ProfileLeaseError) as lock_error:
        store.import_json(_payload(revision="next", supersedes="base"), knowledge_cutoff=CUTOFF)
    assert lock_error.value.code == "PROFILE_STORE_PATH_INVALID"
    assert _sqlite_tables(external_database) == tables_before


def test_lock_database_hard_link_and_import_directory_link_are_rejected(tmp_path, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    external_database = tmp_path / "external.sqlite3"
    with sqlite3.connect(external_database) as connection:
        connection.execute("CREATE TABLE sentinel(value TEXT)")
    tables_before = _sqlite_tables(external_database)
    imports = tmp_path / "imports"
    imports.mkdir()
    os.link(external_database, imports / ".snapshot-store.sqlite3")
    database_before = external_database.read_bytes()
    profile_before = _tree_inventory(tmp_path)
    with pytest.raises(ProfileLeaseError) as lock_error:
        SnapshotStore(imports, profile_lease=lease).import_json(
            _payload(), knowledge_cutoff=CUTOFF
        )
    assert lock_error.value.code == "PROFILE_STORE_PATH_INVALID"
    assert external_database.read_bytes() == database_before
    assert _sqlite_tables(external_database) == tables_before
    assert _tree_inventory(tmp_path) == profile_before

    external_directory = tmp_path / "external-directory"
    external_directory.mkdir()
    linked_directory = tmp_path / "linked-directory"
    try:
        os.symlink(external_directory, linked_directory, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"platform cannot create test directory symlinks: {exc}")
    profile_before = _tree_inventory(tmp_path)
    with pytest.raises(ProfileLeaseError) as directory_error:
        SnapshotStore(linked_directory, profile_lease=lease)
    assert directory_error.value.code == "PROFILE_STORE_PATH_INVALID"
    assert list(external_directory.iterdir()) == []
    assert _tree_inventory(tmp_path) == profile_before


def test_snapshot_store_successor_semantics_match_across_roots_under_one_target_cut(
    tmp_path, isolated_profile_lease_factory,
):
    source_root = tmp_path / "source"
    source_lease = isolated_profile_lease_factory(source_root)
    source_store = SnapshotStore(source_root / "imports", profile_lease=source_lease)
    source_snapshot = source_store.import_json(_payload(), knowledge_cutoff=CUTOFF)

    with source_lease.snapshot_barrier() as source_cut:
        source_generation = source_cut.generation
        source_root_identity = _snapshot_store_v8_live_root_identity(source_lease)
        source_store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=source_cut,
            expected_account_id="controlled-account@v1",
        )

    bundle_imports = tmp_path / "signed-source-bundle" / "imports"
    shutil.copytree(source_store.import_dir, bundle_imports)
    source_projection = SnapshotStore.recompute_profile_backup_v8_owner_successor_semantic_projection(
        cold_owned_path=bundle_imports / ".snapshot-store.sqlite3",
        expected_account_id="controlled-account@v1",
        source_root_identity=source_root_identity,
        profile_lease_generation=source_generation,
    )
    tampered_imports = tmp_path / "tampered-source-bundle" / "imports"
    shutil.copytree(bundle_imports, tampered_imports)
    tampered_snapshot = tampered_imports / f"{source_snapshot.content_hash}.json"
    tampered_snapshot.write_bytes(tampered_snapshot.read_bytes() + b" ")
    with pytest.raises(SnapshotImportError):
        SnapshotStore.recompute_profile_backup_v8_owner_successor_semantic_projection(
            cold_owned_path=tampered_imports / ".snapshot-store.sqlite3",
            expected_account_id="controlled-account@v1",
            source_root_identity=source_root_identity,
            profile_lease_generation=source_generation,
        )

    target_root = tmp_path / "target"
    target_imports = target_root / "imports"
    shutil.copytree(bundle_imports, target_imports)
    target_lease = isolated_profile_lease_factory(target_root)
    target_store = SnapshotStore(target_imports, profile_lease=target_lease)
    with target_lease.snapshot_barrier() as target_cut:
        target_before = _tree_inventory(target_root)
        target_projection = target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
            expected_account_id="controlled-account@v1",
        )
        wrong_account_projection = target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
            expected_account_id="different-account@v1",
        )
        assert wrong_account_projection != target_projection

        foreign_lease = isolated_profile_lease_factory(tmp_path / "foreign-root")
        with foreign_lease.snapshot_barrier() as foreign_cut:
            with pytest.raises(SnapshotImportError) as foreign_lease_error:
                target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
                    target_profile_lease=foreign_lease,
                    target_snapshot_cut=foreign_cut,
                    expected_account_id="controlled-account@v1",
                )
            assert foreign_lease_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_LEASE_REQUIRED"
            with pytest.raises(SnapshotImportError) as foreign_cut_error:
                target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
                    target_profile_lease=target_lease,
                    target_snapshot_cut=foreign_cut,
                    expected_account_id="controlled-account@v1",
                )
            assert foreign_cut_error.value.code == "PROFILE_SNAPSHOT_CUT_INVALID"

        with pytest.raises(ProfileLeaseError) as mutation_error:
            target_store.import_json(
                _payload(revision="r2", supersedes="r1"),
                knowledge_cutoff=CUTOFF,
            )
        assert mutation_error.value.code == "PROFILE_SNAPSHOT_BUSY"
        assert _tree_inventory(target_root) == target_before

    assert source_projection == target_projection
    assert source_projection["snapshot_objects"] == [{
        "content_sha256": source_snapshot.content_hash,
        "cutoff_kind": "NOT_PERSISTED_IN_SNAPSHOT",
        "knowledge_cutoff": None,
        "raw_size": len(_payload()),
        "revision_id": "r1",
        "snapshot_id": "snapshot-a",
        "supersedes": None,
    }]
    assert "source_root_identity" not in source_projection
    assert "profile_lease_generation" not in source_projection
    assert _snapshot_store_v8_live_root_identity(target_lease) != source_root_identity
    with pytest.raises(SnapshotImportError) as stale_cut_error:
        target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
            expected_account_id="controlled-account@v1",
        )
    assert stale_cut_error.value.code == "PROFILE_SNAPSHOT_CUT_INVALID"


def test_snapshot_store_owner_successor_callback_is_sealed_to_current_target_cut(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    """Synthetic Authority context exercises owner sealing, not production acceptance."""
    from aq_next.persistence import profile_cut_authority
    from aq_next.persistence.profile_backup import (
        MANIFEST_SCHEMA_V8,
        ProfileBackupCutEvidence,
        ProfileBackupOwnerEvidence,
        ProfileBackupRootIdentity,
    )
    from aq_next.persistence.profile_cut_authority import (
        ProfileCutReceipt,
        ProfileRestoreTargetGrant,
        _make_profile_cut_revalidation,
    )

    monkeypatch.setattr(
        profile_cut_authority,
        "_assert_profile_cut_revalidation_issued",
        lambda value: value,
    )

    profile_id = "controlled-profile@v1"
    account_id = "controlled-account@v1"
    source_root = tmp_path / "source-owner-proof"
    source_lease = isolated_profile_lease_factory(source_root)
    source_store = SnapshotStore(source_root / "imports", profile_lease=source_lease)
    source_store.import_json(_payload(), knowledge_cutoff=CUTOFF)
    with source_lease.snapshot_barrier() as source_cut:
        source_generation = source_cut.generation
        source_identity = _snapshot_store_v8_live_root_identity(source_lease)
        source_owner_state = source_store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=source_cut,
            expected_account_id=account_id,
        )

    bundle_dir = tmp_path / "controlled-source-bundle"
    bundle_imports = bundle_dir / "imports"
    shutil.copytree(source_store.import_dir, bundle_imports)
    source_owner_state_cold = SnapshotStore.recompute_profile_backup_v8_cut_owner_row(
        cold_owned_path=bundle_imports / ".snapshot-store.sqlite3",
        expected_account_id=account_id,
        source_root_identity=source_identity,
        profile_lease_generation=source_generation,
    )
    assert source_owner_state_cold == source_owner_state
    source_owner_row = ProfileBackupOwnerEvidence(
        owner_id=source_owner_state_cold["owner_id"],
        schema_id=source_owner_state_cold["schema_id"],
        schema_version=source_owner_state_cold["schema_version"],
        owned_paths=tuple(source_owner_state_cold["owned_paths"]),
        head_sha256=source_owner_state_cold["head_sha256"],
        disposition=source_owner_state_cold["disposition"],
        validation_result=source_owner_state_cold["validation_result"],
    )
    source_root = ProfileBackupRootIdentity(**source_identity)
    manifest_sha256 = "a" * 64
    inventory_sha256 = "b" * 64
    owner_evidence_sha256 = "c" * 64
    cut_id = str(uuid.uuid4())
    authority_id = str(uuid.uuid4())
    key_id = "d" * 64
    receipt = ProfileCutReceipt(
        schema_id="AQN-PROFILE-CUT-RECEIPT/1",
        scope="CONTROLLED_TEST",
        authority_id=authority_id,
        key_id=key_id,
        cut_id=cut_id,
        cut_generation=1,
        issued_sequence=1,
        manifest_schema=MANIFEST_SCHEMA_V8,
        manifest_sha256=manifest_sha256,
        inventory_sha256=inventory_sha256,
        profile_id=profile_id,
        account_id=account_id,
        profile_binding_sha256=source_root.profile_binding_sha256,
        source_volume_id=source_root.volume_id,
        source_file_id=source_root.file_id,
        lease_cut_generation=source_generation,
        owner_evidence_sha256=owner_evidence_sha256,
        signature="e" * 64,
    )
    source_evidence = ProfileBackupCutEvidence(
        manifest_schema=MANIFEST_SCHEMA_V8,
        manifest_sha256=manifest_sha256,
        inventory_sha256=inventory_sha256,
        profile_id=profile_id,
        account_id=account_id,
        profile_binding_sha256=source_root.profile_binding_sha256,
        source_root_identity=source_root,
        lease_cut_generation=source_generation,
        owners=(source_owner_row,),
        owner_evidence_sha256=owner_evidence_sha256,
    )
    revalidation = _make_profile_cut_revalidation(
        receipt=receipt,
        source_evidence=source_evidence,
        authority_sequence=1,
        cut_generation=1,
        allow_controlled_test=True,
    )

    target_root = tmp_path / "controlled-target"
    target_imports = target_root / "imports"
    shutil.copytree(bundle_imports, target_imports)
    target_lease = isolated_profile_lease_factory(target_root)
    target_root_stat = target_root.stat()
    target_identity = _snapshot_store_v8_live_root_identity(target_lease)
    cut_receipt_sha256 = hashlib.sha256(
        json.dumps(
            asdict(receipt),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
        ).encode("utf-8")
    ).hexdigest()
    grant = ProfileRestoreTargetGrant(
        schema_id="AQN-PROFILE-RESTORE-TARGET-GRANT/1",
        scope="CONTROLLED_TEST",
        authority_id=authority_id,
        key_id=key_id,
        grant_id=str(uuid.uuid4()),
        cut_id=cut_id,
        cut_receipt_sha256=cut_receipt_sha256,
        cut_generation=receipt.cut_generation,
        source_manifest_sha256=manifest_sha256,
        profile_id=profile_id,
        account_id=account_id,
        source_profile_binding=source_root.profile_binding_sha256,
        target_profile_binding=target_identity["profile_binding_sha256"],
        staging_root_device=int(target_root_stat.st_dev),
        staging_root_file_id=int(target_root_stat.st_ino),
        destination_path_sha256="f" * 64,
        destination_parent_device=int(target_root_stat.st_dev),
        destination_parent_file_id=int(target_root_stat.st_ino),
        marker_sha256="1" * 64,
        issued_sequence=1,
        signature="2" * 64,
    )

    with target_lease.snapshot_barrier() as target_cut:
        for invalid_grant in (
            replace(grant, scope="PRODUCTION"),
            replace(grant, authority_id=str(uuid.uuid4())),
            replace(grant, key_id="3" * 64),
        ):
            with pytest.raises(SnapshotImportError) as grant_error:
                SnapshotStore.verify_profile_backup_v8_owner_successor(
                    authority_verified_cut_evidence=revalidation,
                    authority_verified_owner_row=source_owner_row,
                    restore_target_grant=invalid_grant,
                    bundle_dir=bundle_dir,
                    target_profile_lease=target_lease,
                    target_snapshot_cut=target_cut,
                )
            assert grant_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_CONTEXT_INVALID"

        for invalid_evidence in (
            replace(source_evidence, inventory_sha256="4" * 64),
            replace(source_evidence, owner_evidence_sha256="5" * 64),
        ):
            invalid_revalidation = _make_profile_cut_revalidation(
                receipt=receipt,
                source_evidence=invalid_evidence,
                authority_sequence=1,
                cut_generation=1,
                allow_controlled_test=True,
            )
            with pytest.raises(SnapshotImportError) as evidence_error:
                SnapshotStore.verify_profile_backup_v8_owner_successor(
                    authority_verified_cut_evidence=invalid_revalidation,
                    authority_verified_owner_row=source_owner_row,
                    restore_target_grant=grant,
                    bundle_dir=bundle_dir,
                    target_profile_lease=target_lease,
                    target_snapshot_cut=target_cut,
                )
            assert evidence_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_CONTEXT_INVALID"

        row = SnapshotStore.verify_profile_backup_v8_owner_successor(
            authority_verified_cut_evidence=revalidation,
            authority_verified_owner_row=source_owner_row,
            restore_target_grant=grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
        )
        SnapshotStore.assert_profile_backup_v8_owner_successor_row_current(
            row,
            authority_verified_cut_evidence=revalidation,
            restore_target_grant=grant,
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
        )
        assert row.stable_target_semantic_head == row.checkpoint_row.target_owner_head_sha256
        assert row.current_target_proof_head != row.stable_target_semantic_head
        assert row.checkpoint_row.path_rebindings == ()
        with pytest.raises(SnapshotImportError) as replaced_error:
            SnapshotStore.assert_profile_backup_v8_owner_successor_row_current(
                replace(row),
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=grant,
                target_profile_lease=target_lease,
                target_snapshot_cut=target_cut,
            )
        assert replaced_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_INVALID"

        foreign_lease = isolated_profile_lease_factory(tmp_path / "foreign-target")
        with foreign_lease.snapshot_barrier() as foreign_cut:
            with pytest.raises(SnapshotImportError) as foreign_error:
                SnapshotStore.assert_profile_backup_v8_owner_successor_row_current(
                    row,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=grant,
                    target_profile_lease=foreign_lease,
                    target_snapshot_cut=foreign_cut,
                )
            assert foreign_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_INVALID"

    with pytest.raises(SnapshotImportError) as stale_error:
        SnapshotStore.assert_profile_backup_v8_owner_successor_row_current(
            row,
            authority_verified_cut_evidence=revalidation,
            restore_target_grant=grant,
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
        )
    assert stale_error.value.code == "PROFILE_BACKUP_SNAPSHOT_STORE_OWNER_SUCCESSOR_PROOF_STALE"


def test_snapshot_store_successor_semantics_preserve_file_absence_without_creation(
    tmp_path, isolated_profile_lease_factory,
):
    source_root = tmp_path / "source-absent"
    source_lease = isolated_profile_lease_factory(source_root)
    source_store = SnapshotStore(source_root / "imports", profile_lease=source_lease)
    with source_lease.snapshot_barrier() as source_cut:
        source_generation = source_cut.generation
        source_root_identity = _snapshot_store_v8_live_root_identity(source_lease)
        source_store.capture_profile_backup_v8_cut_owner_row(
            snapshot_cut=source_cut,
            expected_account_id="controlled-account@v1",
        )

    cold_owner_path = tmp_path / "absent-bundle" / "imports" / ".snapshot-store.sqlite3"
    source_projection = SnapshotStore.recompute_profile_backup_v8_owner_successor_semantic_projection(
        cold_owned_path=cold_owner_path,
        expected_account_id="controlled-account@v1",
        source_root_identity=source_root_identity,
        profile_lease_generation=source_generation,
    )

    target_root = tmp_path / "target-absent"
    target_lease = isolated_profile_lease_factory(target_root)
    target_store = SnapshotStore(target_root / "imports", profile_lease=target_lease)
    with target_lease.snapshot_barrier() as target_cut:
        target_projection = target_store.capture_profile_backup_v8_owner_successor_semantic_projection(
            target_profile_lease=target_lease,
            target_snapshot_cut=target_cut,
            expected_account_id="controlled-account@v1",
        )

    assert source_projection == target_projection
    assert source_projection["disposition"] == "NOT_INITIALIZED"
    assert source_projection["absence_kind"] == "FILE_ABSENT"
    assert not source_store.import_dir.exists()
    assert not cold_owner_path.parent.exists()
    assert not target_store.import_dir.exists()


def _sqlite_tables(path: Path) -> list[str]:
    with sqlite3.connect(f"{path.resolve().as_uri()}?mode=ro", uri=True) as connection:
        return [row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name"
        )]


def _tree_inventory(root: Path) -> tuple[tuple[object, ...], ...]:
    """Capture path identity, metadata, and regular-file bytes without following links."""
    def marker(value: os.stat_result) -> tuple[int, ...]:
        return (
            value.st_dev,
            value.st_ino,
            value.st_mode,
            value.st_nlink,
            value.st_size,
            value.st_mtime_ns,
            value.st_ctime_ns,
        )

    records: list[tuple[object, ...]] = [(".", "directory", marker(root.stat()), "")]
    pending = [root]
    while pending:
        parent = pending.pop()
        with os.scandir(parent) as entries:
            for entry in sorted(entries, key=lambda item: item.name):
                path = Path(entry.path)
                relative = path.relative_to(root).as_posix()
                info = entry.stat(follow_symlinks=False)
                if entry.is_symlink():
                    kind = "symlink"
                    detail = os.readlink(entry.path)
                elif entry.is_dir(follow_symlinks=False):
                    kind = "directory"
                    detail = ""
                    pending.append(path)
                elif entry.is_file(follow_symlinks=False):
                    kind = "file"
                    try:
                        detail = hashlib.sha256(path.read_bytes()).hexdigest()
                    except PermissionError:
                        # ProfileLease deliberately keeps its lock file opened
                        # with restrictive sharing while the lease is active.
                        detail = "unreadable-permission-denied"
                else:
                    kind = "other"
                    detail = ""
                records.append((relative, kind, marker(info), detail))
    return tuple(sorted(records, key=lambda item: str(item[0])))


@pytest.mark.parametrize("suffix", ["-journal", "-wal", "-shm"])
@pytest.mark.parametrize("link_kind", ["hardlink", "symlink"])
def test_snapshot_sqlite_sidecar_link_never_changes_external_bytes(tmp_path, suffix, link_kind, isolated_profile_lease_factory):
    lease = isolated_profile_lease_factory(tmp_path)
    imports = tmp_path / f"imports-{suffix[1:]}-{link_kind}"
    imports.mkdir()
    external = tmp_path / f"external-{suffix[1:]}-{link_kind}"
    external.write_bytes(b"EXTERNAL-SENTINEL")
    linked = Path(str(imports / ".snapshot-store.sqlite3") + suffix)
    if link_kind == "hardlink":
        os.link(external, linked)
    else:
        try:
            os.symlink(external, linked)
        except OSError as exc:
            pytest.skip(f"platform cannot create test symlinks: {exc}")
    before = external.read_bytes()

    with pytest.raises(SnapshotImportError) as error:
        SnapshotStore(imports, profile_lease=lease).import_json(
            _payload(), knowledge_cutoff=CUTOFF
        )
    assert error.value.code == "STORE_PATH_UNSAFE"
    assert external.read_bytes() == before
    assert linked.exists() or linked.is_symlink()

def test_snapshotstore_import_rejects_commit_during_held_snapshot_cut(
    tmp_path, isolated_profile_lease_factory
):
    lease = isolated_profile_lease_factory(tmp_path)
    imports = tmp_path / "imports"
    store = SnapshotStore(imports, profile_lease=lease)

    with lease.snapshot_barrier(timeout_seconds=4.0) as cut:
        lease.assert_snapshot_cut(cut)
        with ThreadPoolExecutor(max_workers=1) as executor:
            future = executor.submit(
                store.import_json,
                b"invalid-json-is-never-read",
                knowledge_cutoff=CUTOFF,
            )
            with pytest.raises(ProfileLeaseError) as blocked:
                future.result(timeout=10)
        assert blocked.value.code == "PROFILE_SNAPSHOT_BUSY"
        assert not imports.exists()
    assert not imports.exists()


def test_snapshotstore_retained_store_rejects_write_after_lease_close(tmp_path):
    lease = ProfileLease.acquire(tmp_path)
    imports = tmp_path / "imports"
    store = SnapshotStore(imports, profile_lease=lease)
    lease.close()

    with pytest.raises(ProfileLeaseError) as closed:
        store.import_json(
            b"invalid-json-is-never-read",
            knowledge_cutoff=CUTOFF,
        )
    assert closed.value.code == "PROFILE_LEASE_NOT_OWNER"
    assert not imports.exists()


def test_snapshotstore_close_waits_for_admitted_import_commit(tmp_path):
    lease = ProfileLease.acquire(tmp_path)
    store = SnapshotStore(tmp_path / "imports", profile_lease=lease)
    entered_publish = threading.Event()
    release_publish = threading.Event()
    close_started = threading.Event()
    close_finished = threading.Event()
    original_publish = store._publish_atomic

    def blocked_publish(path, raw_bytes):
        entered_publish.set()
        if not release_publish.wait(timeout=5):
            raise AssertionError("test did not release the admitted SnapshotStore commit")
        return original_publish(path, raw_bytes)

    def close_lease():
        close_started.set()
        try:
            lease.close()
        finally:
            close_finished.set()

    store._publish_atomic = blocked_publish
    with ThreadPoolExecutor(max_workers=2) as executor:
        write_future = executor.submit(
            store.import_json,
            _payload(),
            knowledge_cutoff=CUTOFF,
        )
        assert entered_publish.wait(timeout=5)
        close_future = executor.submit(close_lease)
        assert close_started.wait(timeout=5)
        deadline = time.monotonic() + 5
        while lease.lifecycle_state != "CLOSING" and time.monotonic() < deadline:
            time.sleep(0.001)
        assert lease.lifecycle_state == "CLOSING"
        assert not close_finished.is_set()
        release_publish.set()
        imported = write_future.result(timeout=10)
        close_future.result(timeout=10)

    assert imported.content_hash == hashlib.sha256(_payload()).hexdigest()
    assert close_finished.is_set()
    with pytest.raises(ProfileLeaseError) as closed:
        store.import_json(b"invalid-json-is-never-read", knowledge_cutoff=CUTOFF)
    assert closed.value.code == "PROFILE_LEASE_NOT_OWNER"
