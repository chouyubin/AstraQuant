"""Exercise the original account and backup owners using only disposable data."""

from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

import pytest

from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.document_library import DocumentLibrary
from aq_next.persistence.profile_auxiliary_backup import (
    ProfileAuxiliaryBackupError,
    validate_optional_sqlite,
)
from aq_next.persistence.profile_backup import capture_profile_backup_v8, verify_profile_backup
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_restore_stage import (
    restore_profile_backup_to_stage,
    verify_restore_pending_marker,
)
from aq_next.research.context_bundle import AccountReferences, ThreadInput, build_chat_context

from test_profile_backup_http import _prepare_controlled_source


def test_v8_backup_restores_owned_research_document_for_search_and_citation(tmp_path, monkeypatch):
    data_root = tmp_path / "user-data"
    data_root.mkdir()
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(data_root))
    source_name, account_id = _prepare_controlled_source(data_root, seed_history_fill=False)
    source = data_root / source_name
    bundles = data_root / "bundles"
    bundles.mkdir()
    authority = ProfileCutAuthority.open()
    authority.initialize()

    database = "research-documents.sqlite3"
    with ProfileLease.acquire(source) as lease:
        before_import = capture_profile_backup_v8(
            profile_lease=lease, destination_parent=bundles, profile_cut_authority=authority,
            timeout_seconds=10,
        )
        assert before_import.status == "COMPLETE", before_import.issues
        assert not (source / database).exists()
        legacy = verify_profile_backup(
            before_import.bundle_path, expected_manifest_sha256=before_import.manifest_sha256,
        )
        assert legacy.status == "PASS", legacy.issues
        orphan_wal = source / f"{database}-wal"
        orphan_wal.write_bytes(b"isolated orphan sidecar fixture")
        try:
            orphaned = capture_profile_backup_v8(
                profile_lease=lease, destination_parent=bundles, profile_cut_authority=authority,
                timeout_seconds=10,
            )
            assert orphaned.status == "INCOMPLETE"
            assert "PROFILE_BACKUP_UNKNOWN_FILE" in orphaned.issues
        finally:
            orphan_wal.unlink()
        secret_name = "chat-model-services.dpapi"
        (source / secret_name).write_bytes(b"fixture only, never a credential")
        document = DocumentLibrary(source / database, account_id=account_id).import_bytes(
            "fixture-research.md", b"# Notes\n\nSynthetic citation for REL-02.\n",
        )

        receipt = capture_profile_backup_v8(
            profile_lease=lease, destination_parent=bundles, profile_cut_authority=authority,
            timeout_seconds=10,
        )

    bundle = Path(receipt.bundle_path)
    manifest = json.loads((bundle / "manifest.json").read_text(encoding="utf-8"))
    assert receipt.status == "COMPLETE", (receipt.issues, manifest["unclassified"])
    assert receipt.cut_receipt is not None
    cold = verify_profile_backup(bundle, expected_manifest_sha256=receipt.manifest_sha256)
    assert cold.status == "PASS", cold.issues
    row, = [item for item in manifest["objects"] if item["relative_path"] == database]
    assert row["class_id"] == "SQLITE_RESEARCH_DOCUMENTS"
    assert row["capture_method"] == "SQLITE_BACKUP_API"
    assert row["validator_results"][0]["result"] == "PASS"
    assert not (bundle / secret_name).exists()

    target = data_root / "restored-profile"
    restore_profile_backup_to_stage(
        target_profile_id=receipt.cut_receipt.profile_id, bundle_dir=bundle,
        destination_profile_root=target, expected_manifest_sha256=receipt.manifest_sha256,
        profile_cut_authority=authority, cut_receipt=receipt.cut_receipt,
    )
    assert verify_restore_pending_marker(target) == "PENDING"
    assert (target / database).is_file()
    assert not (target / secret_name).exists()
    with ProfileLease.acquire(target) as lease:
        bootstrap = create_bootstrap_application(target, lease)
        try:
            restored_account = bootstrap.account_setup()["account"]["account_id"]
            assert restored_account == account_id
            # Exercise the same library and context builder used by Home while
            # the restored profile remains under its ordinary execution fence.
            library = DocumentLibrary(target / database, account_id=restored_account)
            hit, = library.search("REL-02", document_ids=(document.id,))
            assert (hit.document_id, hit.title, hit.page, hit.first_line, hit.last_line) == (
                document.id, document.title, None, 1, 3,
            )
            context = build_chat_context(
                account_id=restored_account, thread=ThreadInput(restored_account, "fixture-thread"),
                question="What do my notes say?", role="synthesizer", model_scope="local",
                references=AccountReferences(restored_account, (hit,)),
            )
            reference, = context.payload["untrusted_context"]["references"]
            assert reference["document_id"] == document.id
            assert "Synthetic citation for REL-02." in reference["snippet"]
            assert DocumentLibrary(target / database, account_id="another-account").search("REL-02") == []
        finally:
            bootstrap.close()

    # Even with matching object and manifest hashes, an invalid index fails
    # the cold owner check before publication to another restore destination.
    copied_db = bundle / database
    with closing(sqlite3.connect(copied_db)) as db, db:
        db.execute("UPDATE document_chunks SET searchable = 'stale index'")
    rewritten = copied_db.read_bytes()
    row["artifact_bytes"] = len(rewritten)
    row["artifact_sha256"] = hashlib.sha256(rewritten).hexdigest()
    updated_manifest = json.dumps(manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    (bundle / "manifest.json").write_bytes(updated_manifest)
    rejected = verify_profile_backup(bundle, expected_manifest_sha256=hashlib.sha256(updated_manifest).hexdigest())
    assert rejected.status == "FAIL"
    assert "PROFILE_BACKUP_RESEARCH_DOCUMENT_RECORD_INVALID" in rejected.issues


@pytest.mark.parametrize(("sql", "code"), [
    ("CREATE TABLE foreign_store (body TEXT)", "PROFILE_BACKUP_RESEARCH_DOCUMENT_SCHEMA_INVALID"),
    ("UPDATE document_chunks SET account_id = 'different-account'",
     "PROFILE_BACKUP_RESEARCH_DOCUMENT_REFERENCE_INVALID"),
])
def test_research_documents_backup_rejects_unowned_schema_or_chunks(tmp_path, sql, code):
    database = tmp_path / "research-documents.sqlite3"
    DocumentLibrary(database, account_id="fixture-account").import_bytes("note.txt", b"Synthetic text")
    with closing(sqlite3.connect(database)) as db, db:
        db.execute(sql)

    with pytest.raises(ProfileAuxiliaryBackupError, match=code):
        validate_optional_sqlite(database, database.name)
