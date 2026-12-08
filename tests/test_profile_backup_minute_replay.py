"""V8 minute datasets: original owner bytes and partial capture/cold checks."""
from copy import deepcopy
import hashlib
import json
from pathlib import Path

import pytest

from aq_next import runtime_paths
from aq_next.data import minute_replay_imports as owner
from aq_next.persistence import profile_backup as backup
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import ProfileLease
from test_minute_replay_imports import _payload
from test_minute_replay_spreadsheet import _entry, _xlsx_bytes
from test_profile_backup import _write_profile
from test_custom_http_source_evidence import controlled_service, _import_chain, _json_bytes


V8 = backup.MANIFEST_SCHEMA_V8
DIRECTORY = "minute-replay-datasets/mrd_" + "a" * 32


def make_dataset(root, *, xlsx=False):
    root.mkdir()
    with ProfileLease.acquire(root) as lease:
        store = owner.MinuteReplayImportStore(root, profile_lease=lease)
        payload = {"label": "controlled workbook", "entries": [_entry(_xlsx_bytes())]} if xlsx else _payload()
        summary = store.import_dataset(payload)
    return root / "minute-replay-datasets" / summary["dataset_id"]


def copied_records(source, bundle):
    rows = []
    for file in sorted(source.iterdir()):
        relative = f"minute-replay-datasets/{source.name}/{file.name}"
        class_id, format_id = backup._classify(relative, set(), V8)
        copied = backup._copy_exact(file, bundle / relative, backup._Deadline(30))
        rows.append({"relative_path": relative, "class_id": class_id, "format_id": format_id,
                     "capture_method": "EXACT_BYTES", "validator_results": [], **copied})
    return rows


def test_closed_v8_minute_namespace_and_older_versions():
    expected = {
        "dataset.json": ("MINUTE_REPLAY_DATASET_MANIFEST", "MINUTE_REPLAY_JSON"),
        "entry-0000.csv": ("MINUTE_REPLAY_CSV", "MINUTE_REPLAY_CSV"),
        "workbook-0063.xlsx": ("MINUTE_REPLAY_XLSX", "MINUTE_REPLAY_XLSX"),
    }
    assert backup._structural_directory("minute-replay-datasets", set(), V8)
    assert backup._structural_directory(DIRECTORY, set(), V8)
    for name, pair in expected.items():
        relative = DIRECTORY + "/" + name
        assert backup._classify(relative, set(), V8) == pair
        for schema in (backup.MANIFEST_SCHEMA, backup.MANIFEST_SCHEMA_V7):
            assert backup._classify(relative, set(), schema) is None
            assert not backup._structural_directory(DIRECTORY, set(), schema)
    for relative in (DIRECTORY + "/nested/entry-0000.csv", DIRECTORY + "/../dataset.json",
                     DIRECTORY.replace("mrd_a", "mrd_A") + "/dataset.json",
                     DIRECTORY + "/entry-1.csv", DIRECTORY + "/secret.json",
                     "minute-replay-datasets/.import-abc/dataset.json"):
        assert backup._classify(relative, set(), V8) is None
    assert not backup._structural_directory(DIRECTORY + "/nested", set(), V8)
    assert not backup._structural_directory("minute-replay-datasets/.import-abc", set(), V8)


@pytest.mark.parametrize("xlsx", [False, True])
def test_original_import_capture_and_cold_use_same_owner_without_store_startup(tmp_path, monkeypatch, xlsx):
    root = tmp_path / "source"
    directory = make_dataset(root, xlsx=xlsx)
    _write_profile(root)  # Public identity fixture only; no Ledger or account registration.
    bundles = tmp_path / "bundles"
    bundles.mkdir()
    user_data = tmp_path / "isolated-user-data"
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)
    authority = ProfileCutAuthority.open(tmp_path / "authority")
    authority.initialize()
    original_bytes = {file.name: file.read_bytes() for file in directory.iterdir()}
    original_validator, calls = owner.validate_minute_replay_dataset, []

    def validate(*args):
        calls.append(args[0])
        return original_validator(*args)

    def forbidden(*args, **kwargs):
        pytest.fail("backup/cold must not construct a live minute data Store")

    monkeypatch.setattr(owner, "validate_minute_replay_dataset", validate)
    monkeypatch.setattr(owner.MinuteReplayImportStore, "__init__", forbidden)
    with ProfileLease.acquire(root) as lease:
        receipt = backup.capture_profile_backup_v8(profile_lease=lease, destination_parent=bundles,
                                                  profile_cut_authority=authority, timeout_seconds=30)
    assert receipt.manifest_installed and receipt.status == "INCOMPLETE"
    assert receipt.cut_receipt is None
    bundle = Path(receipt.bundle_path)
    manifest = json.loads((bundle / "manifest.json").read_bytes())
    rows = [row for row in manifest["objects"] if row["relative_path"].startswith("minute-replay-datasets/")]
    assert len(rows) == (3 if xlsx else 2)
    for row in rows:
        assert row["capture_method"] == "EXACT_BYTES"
        assert (bundle / row["relative_path"]).read_bytes() == original_bytes[Path(row["relative_path"]).name]
        assert len(row["validator_results"]) == 1
        result = row["validator_results"][0]
        assert result["result"] == "PASS"
        assert result["facts"]["rights_status"] == "UNKNOWN"
        assert result["facts"]["execution_authority"] is False
        assert result["facts"]["paper_data_eligible"] is False
        assert result["facts"]["model_input_authorized"] is False
    cold = backup.verify_profile_backup(bundle, expected_manifest_sha256=receipt.manifest_sha256)
    assert cold.restore_eligible is False and cold.authenticity == "HASH_MATCH_ONLY"
    assert calls == [directory.name, directory.name]
    for code in (*receipt.issues, *cold.issues):
        assert "MINUTE_REPLAY" not in code and code not in {
            "PROFILE_BACKUP_UNKNOWN_DIRECTORY", "PROFILE_BACKUP_UNKNOWN_FILE",
            "PROFILE_BACKUP_OBJECT_VALIDATION_FAILED"}, code
    assert {file.name: file.read_bytes() for file in directory.iterdir()} == original_bytes
    assert not list(root.rglob("*.sqlite3"))


@pytest.mark.parametrize("change", [
    "missing_payload", "orphan_payload", "changed_bytes", "changed_and_rehashed",
    "bad_length", "bad_method", "missing_manifest", "wrong_class", "wrong_dataset_id",
])
def test_cold_dataset_requires_exact_declared_hashes_and_owner_references(tmp_path, change):
    directory = make_dataset(tmp_path / "source")
    bundle = tmp_path / "bundle"
    bundle.mkdir()
    rows = copied_records(directory, bundle)
    csv_row = next(row for row in rows if row["class_id"] == "MINUTE_REPLAY_CSV")
    csv_path = bundle / csv_row["relative_path"]
    if change == "missing_payload":
        rows.remove(csv_row)  # Still on disk, but undeclared bytes are unavailable.
    elif change == "orphan_payload":
        orphan = deepcopy(csv_row)
        orphan["relative_path"] = orphan["relative_path"].replace("entry-0000", "entry-9999")
        (bundle / orphan["relative_path"]).write_bytes(csv_path.read_bytes())
        rows.append(orphan)
    elif change in {"changed_bytes", "changed_and_rehashed"}:
        raw = csv_path.read_bytes().replace(b",100\n", b",200\n")
        csv_path.write_bytes(raw)
        if change == "changed_and_rehashed":
            csv_row.update(artifact_sha256=hashlib.sha256(raw).hexdigest(), artifact_bytes=len(raw))
    elif change == "bad_length":
        csv_row["artifact_bytes"] += 1
    elif change == "bad_method":
        csv_row["capture_method"] = "SQLITE_BACKUP_API"
    elif change == "wrong_class":
        csv_row["class_id"] = "IMMUTABLE_IMPORT_PAYLOAD"
    elif change == "missing_manifest":
        rows = [csv_row]
    elif change == "wrong_dataset_id":
        wrong = "mrd_" + "b" * 32
        for row in rows:
            old = bundle / row["relative_path"]
            row["relative_path"] = row["relative_path"].replace(directory.name, wrong)
            new = bundle / row["relative_path"]
            new.parent.mkdir(exist_ok=True)
            new.write_bytes(old.read_bytes())
    result = backup._minute_replay_cold_closure(bundle, rows, backup._Deadline(30))
    assert result["issues"]
    assert all(row["result"] == "FAIL" for row in result["validator_results"].values())


def test_capture_rejects_empty_dataset_and_unknown_child_directory(tmp_path, monkeypatch):
    root = tmp_path / "source"
    root.mkdir()
    _write_profile(root)
    (root / DIRECTORY).mkdir(parents=True)
    nested = root / "minute-replay-datasets" / ".import-unpublished"
    nested.mkdir()
    (nested / "dataset.json").write_bytes(b"{}")
    bundles, user_data = tmp_path / "bundles", tmp_path / "isolated-user-data"
    bundles.mkdir()
    user_data.mkdir()
    monkeypatch.setattr(runtime_paths, "user_data_dir", lambda: user_data)
    authority = ProfileCutAuthority.open(tmp_path / "authority")
    authority.initialize()
    with ProfileLease.acquire(root) as lease:
        receipt = backup.capture_profile_backup_v8(profile_lease=lease, destination_parent=bundles,
                                                  profile_cut_authority=authority, timeout_seconds=30)
    assert receipt.status == "INCOMPLETE"
    assert {"PROFILE_BACKUP_MINUTE_REPLAY_MANIFEST_MISSING", "PROFILE_BACKUP_UNKNOWN_DIRECTORY",
            "PROFILE_BACKUP_UNKNOWN_FILE"} <= set(receipt.issues)
    assert not (Path(receipt.bundle_path) / "minute-replay-datasets").exists()


def test_custom_response_evidence_is_cold_recomputed_and_never_in_validator_facts(
    tmp_path, controlled_service, monkeypatch,
):
    chain = _import_chain(controlled_service, milliseconds=True)
    bundle = tmp_path / "cold-custom-bundle"
    bundle.mkdir()
    rows = copied_records(chain["directory"], bundle)

    def forbidden(*args, **kwargs):
        pytest.fail("cold bundle must not reopen a Store or fetch a response")

    monkeypatch.setattr(owner.MinuteReplayImportStore, "__init__", forbidden)
    monkeypatch.setattr("aq_next.data.custom_http._default_opener", forbidden)
    result = backup._minute_replay_cold_closure(bundle, rows, backup._Deadline(30))
    assert result["issues"] == []
    assert chain["state"]["calls"] == 1
    for validation in result["validator_results"].values():
        assert validation["result"] == "PASS"
        assert validation["facts"]["rights_status"] == "UNKNOWN"
        assert validation["facts"]["paper_data_eligible"] is False
        assert "body_base64" not in json.dumps(validation)
        assert "row_bindings" not in json.dumps(validation)

    # Rewrite the outer hashes/ID consistently, retaining the original response
    # and CSV. Only the original response mapping/binding validator can reject.
    original_manifest = next(row for row in rows if row["class_id"] == "MINUTE_REPLAY_DATASET_MANIFEST")
    manifest = json.loads((bundle / original_manifest["relative_path"]).read_bytes())
    manifest["source_provenance"]["normalized_mapping"]["close"] = "alternate_close"
    digest = owner.MinuteReplayImportStore._content_digest(manifest["entries"], manifest["source_provenance"])
    manifest.update(content_digest=digest, dataset_id="mrd_" + digest[:32])
    bad_bundle = tmp_path / "cold-custom-remapped"
    bad_bundle.mkdir()
    bad_rows = deepcopy(rows)
    for original, changed in zip(rows, bad_rows):
        raw = (_json_bytes(manifest) if original["class_id"] == "MINUTE_REPLAY_DATASET_MANIFEST"
               else (bundle / original["relative_path"]).read_bytes())
        changed["relative_path"] = original["relative_path"].replace(chain["directory"].name, manifest["dataset_id"])
        changed.update(artifact_sha256=hashlib.sha256(raw).hexdigest(), artifact_bytes=len(raw))
        target = bad_bundle / changed["relative_path"]
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw)
    rejected = backup._minute_replay_cold_closure(bad_bundle, bad_rows, backup._Deadline(30))
    assert rejected["issues"]
    assert all(row["result"] == "FAIL" for row in rejected["validator_results"].values())
    assert chain["state"]["calls"] == 1
