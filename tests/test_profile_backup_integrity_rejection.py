"""Cold, isolated integrity checks; no full-cut or restore qualification."""

import hashlib
import json
from pathlib import Path

import pytest

from aq_next.persistence import profile_backup as backup
from test_profile_backup import (
    _capture, _isolated_test_lease, _save_public_model_and_mcp_settings,
    _forbid_backup_secret_reads,
)


def _rewrite(receipt, mutate):
    path = Path(receipt.bundle_path) / "manifest.json"
    body = json.loads(path.read_bytes())
    mutate(body)
    raw = json.dumps(body, sort_keys=True, separators=(",", ":")).encode() + b"\n"
    path.write_bytes(raw)
    return hashlib.sha256(raw).hexdigest()


@pytest.mark.parametrize("relative,invalid", [
    ("settings.json", "duplicate"), ("mcp-servers.json", "duplicate"),
    ("settings.json", "secret"), ("mcp-servers.json", "secret"),
])
def test_public_configuration_cold_validation_rejects_forged_pass(tmp_path, _isolated_test_lease, monkeypatch, relative, invalid):
    root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    public, _sentinels = _save_public_model_and_mcp_settings(root, _lease)
    document = json.loads(public[relative])
    if invalid == "secret":
        document["secret_values"] = {"key": "must-not-copy"}
        raw = json.dumps(document).encode()
    else:
        # Escaped duplicate names must be rejected at the original parsing boundary.
        key = "team_model_config" if relative == "settings.json" else "servers"
        escaped = "\\u%04x%s" % (ord(key[0]), key[1:])
        raw = (json.dumps(document)[:-1] + ',"' + escaped + '":' + json.dumps(document[key]) + '}').encode()
    bundle = Path(receipt.bundle_path)
    (bundle / relative).write_bytes(raw)

    def forge(body):
        body["objects"].append({
            "relative_path": relative,
            "class_id": "PUBLIC_MODEL_SETTINGS" if relative == "settings.json" else "PUBLIC_MCP_SETTINGS",
            "format_id": "PUBLIC_FILE", "capture_method": "EXACT_BYTES",
            "validator_results": [{"validator_id": "forged", "result": "PASS"}],
            "artifact_bytes": len(raw), "artifact_sha256": hashlib.sha256(raw).hexdigest(),
        })
    expected = _rewrite(receipt, forge)
    with monkeypatch.context() as guard:
        _forbid_backup_secret_reads(guard)
        result = backup.verify_profile_backup(bundle, expected_manifest_sha256=expected)
    assert result.status != "PASS" and not result.restore_eligible
    assert any(code.startswith("PROFILE_BACKUP_PUBLIC_") for code in result.issues)
    assert "must-not-copy" not in repr(result)


@pytest.mark.parametrize("schema", [backup.MANIFEST_SCHEMA, backup.MANIFEST_SCHEMA_V2,
                                    backup.MANIFEST_SCHEMA_V3, backup.MANIFEST_SCHEMA_V4])
@pytest.mark.parametrize("field,value", [("profile_id", "another-profile"),
                                         ("account_id", "another-account"),
                                         ("profile_binding_sha256", "0" * 64),
                                         ("profile_id", None), ("account_id", None)])
def test_source_identity_must_match_captured_profile(tmp_path, _isolated_test_lease, schema, field, value):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    def mutate(body):
        body["schema"] = schema
        body["source"][field] = value
    expected = _rewrite(receipt, mutate)
    result = backup.verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=expected)
    assert result.status == "FAIL"
    assert "PROFILE_BACKUP_SOURCE_FACT_MISMATCH" in result.issues
    assert result.authenticity == "HASH_MATCH_ONLY"
    assert result.restore_eligible is False


@pytest.mark.parametrize("mutation,code", [
    (lambda b: b.update(schema=[]), "PROFILE_BACKUP_MANIFEST_INVALID"),
    (lambda b: b["objects"].append({"relative_path": []}), "PROFILE_BACKUP_MANIFEST_INVALID"),
    (lambda b: b["objects"][0].update(validator_results=[None]), "PROFILE_BACKUP_MANIFEST_INVALID"),
    (lambda b: b["source"].update(profile_id=[]), "PROFILE_BACKUP_MANIFEST_INVALID"),
    (lambda b: b["source"].update(profile_binding_sha256="short"), "PROFILE_BACKUP_MANIFEST_INVALID"),
    (lambda b: b["cut"].update(asserted_before_inventory=1), "PROFILE_BACKUP_CUT_INVALID"),
    (lambda b: b["cut"].update(asserted_before_manifest=False), "PROFILE_BACKUP_CUT_INVALID"),
    (lambda b: b["cut"].update(token_serialized=0), "PROFILE_BACKUP_CUT_INVALID"),
    (lambda b: b["cut"].update(contract_id="unknown"), "PROFILE_BACKUP_CUT_INVALID"),
    (lambda b: b["cut"].update(extra=True), "PROFILE_BACKUP_CUT_INVALID"),
    (lambda b: b["objects"].append(dict(b["objects"][0])), "PROFILE_BACKUP_MANIFEST_DUPLICATE_OBJECT"),
    (lambda b: b["objects"].append(dict(b["objects"][0], relative_path=b["objects"][0]["relative_path"].upper())),
     "PROFILE_BACKUP_MANIFEST_DUPLICATE_OBJECT"),
])
def test_malformed_inventory_rejected_before_object_reads(tmp_path, _isolated_test_lease, monkeypatch, mutation, code):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    expected = _rewrite(receipt, mutation)
    original_open = Path.open
    opened = []
    def observe(path, *args, **kwargs):
        opened.append(path.name)
        assert path.name == "manifest.json", "preflight must precede object reads"
        return original_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, "open", observe)
    with pytest.raises(backup.ProfileBackupError, match=f"^{code}$"):
        backup.verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=expected)
    assert opened == ["manifest.json"]


@pytest.mark.parametrize("relative", ["", ".", "./paper.sqlite3", "paper.sqlite3/",
                                      "imports//payload.json", "../paper.sqlite3", "/paper.sqlite3",
                                      "C:paper.sqlite3", "paper.sqlite3:stream", "paper\\file", "bad\x00name"])
def test_noncanonical_paths_rejected_before_object_reads(tmp_path, _isolated_test_lease, monkeypatch, relative):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    expected = _rewrite(receipt, lambda b: b["objects"][0].update(relative_path=relative))
    def forbidden(*_args, **_kwargs):
        pytest.fail("noncanonical path reached object hashing")
    monkeypatch.setattr(backup, "_sha256_file", forbidden)
    with pytest.raises(backup.ProfileBackupError, match="^PROFILE_BACKUP_PATH_ESCAPE$"):
        backup.verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=expected)


def test_absent_profile_still_checks_source_against_captured_ledger(tmp_path, _isolated_test_lease):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    def mutate(body):
        body["objects"] = [row for row in body["objects"] if row["relative_path"] != "paper-profile.json"]
        body["source"] = {"profile_id": None, "account_id": "other-account", "profile_binding_sha256": None}
    expected = _rewrite(receipt, mutate)
    (Path(receipt.bundle_path) / "paper-profile.json").unlink()
    result = backup.verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=expected)
    assert result.status == "FAIL"
    assert "PROFILE_BACKUP_SOURCE_FACT_MISMATCH" in result.issues
    assert result.restore_eligible is False


@pytest.mark.parametrize("schema", [backup.MANIFEST_SCHEMA, backup.MANIFEST_SCHEMA_V2,
                                    backup.MANIFEST_SCHEMA_V3, backup.MANIFEST_SCHEMA_V4])
def test_unchanged_identity_remains_incomplete_not_restore_qualified(tmp_path, _isolated_test_lease, schema):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    expected = _rewrite(receipt, lambda body: body.update(schema=schema))
    result = backup.verify_profile_backup(receipt.bundle_path, expected_manifest_sha256=expected)
    assert result.status == "INCOMPLETE"
    assert "PROFILE_BACKUP_SOURCE_FACT_MISMATCH" not in result.issues
    assert result.restore_eligible is False
    assert backup._ENTRY_CLOSURE_QUALIFIED is False


@pytest.mark.parametrize("target_location", ["outside", "inside", "ordinary"])
def test_registry_ancestry_is_guarded_before_any_payload_read(tmp_path, _isolated_test_lease, monkeypatch, target_location):
    _root, _lease, receipt = _capture(tmp_path, _isolated_test_lease)
    bundle = Path(receipt.bundle_path)
    if target_location == "outside":
        target = tmp_path / "outside-registry"
    elif target_location == "inside":
        target = bundle / "alias-target"
    else:
        target = bundle / "backtest"
    target.mkdir()
    raw = b'{"schema_version":1,"request_key_formula":"v1","runs":{}}'
    registry = target / "backtest-runs.json"
    registry.write_bytes(raw)
    if target_location != "ordinary":
        try:
            (bundle / "backtest").symlink_to(target, target_is_directory=True)
        except (NotImplementedError, OSError) as exc:
            pytest.skip(f"host cannot create controlled directory symlink: {exc}")
    def mutate(body):
        body["objects"].append({
            "relative_path": "backtest/backtest-runs.json",
            "class_id": "BACKTEST_RUN_REGISTRY", "format_id": "PUBLIC_FILE",
            "capture_method": "EXACT_BYTES", "validator_results": [],
            "artifact_bytes": len(raw), "artifact_sha256": hashlib.sha256(raw).hexdigest(),
        })
    expected = _rewrite(receipt, mutate)
    original_open = Path.open
    opened = []
    def observe(path, *args, **kwargs):
        if path.name == "backtest-runs.json":
            opened.append(str(path))
        return original_open(path, *args, **kwargs)
    monkeypatch.setattr(Path, "open", observe)
    if target_location == "ordinary":
        result = backup.verify_profile_backup(bundle, expected_manifest_sha256=expected)
        assert result.status == "INCOMPLETE"
        assert result.restore_eligible is False
        assert opened
    else:
        with pytest.raises(backup.ProfileBackupError, match="^PROFILE_BACKUP_BUNDLE_UNSAFE$"):
            backup.verify_profile_backup(bundle, expected_manifest_sha256=expected)
        assert opened == []
