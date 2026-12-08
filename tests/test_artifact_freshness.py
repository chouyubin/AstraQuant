"""Artifact-source checks against an isolated Git repository and byte fixtures."""
import hashlib
import importlib.util
import json
from pathlib import Path
import subprocess

import pytest


spec = importlib.util.spec_from_file_location(
    "artifact_freshness", Path(__file__).resolve().parents[1] / "scripts/check_artifact_freshness.py"
)
checker = importlib.util.module_from_spec(spec)
spec.loader.exec_module(checker)


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def snapshot_digest(entries):
    return digest(json.dumps(entries, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode())


def write_release_policy(root, paths):
    path = root / "packaging/release-sources.json"
    path.parent.mkdir(exist_ok=True)
    path.write_text(json.dumps({
        "schema_version": 1, "paths": sorted(paths),
        "license_companions": [{"source": "vendor/TRADINGAGENTS-LICENSE", "output": "TRADINGAGENTS-LICENSE.txt"}],
    }, indent=2) + "\n", encoding="utf-8")
    return digest(path.read_bytes())


@pytest.fixture
def artifact(tmp_path, monkeypatch):
    root = tmp_path / "repo"
    root.mkdir()

    def git(*args):
        return subprocess.check_output(["git", "-C", str(root), *args], stderr=subprocess.PIPE).strip()

    git("init", "-q")
    source = root / "src/aq_next/desktop.py"
    source.parent.mkdir(parents=True)
    source.write_bytes(b"value = 'committed'\n")
    license_source = root / "vendor/TRADINGAGENTS-LICENSE"
    license_source.parent.mkdir()
    license_source.write_bytes(b"controlled license fixture")
    git("add", "src", "vendor")
    git("-c", "user.name=Artifact Test", "-c", "user.email=artifact@example.invalid", "commit", "-qm", "fixture")
    package = root / "dist/fixture"
    package.mkdir(parents=True)
    (package / "AstraQuant-Next-Simulation-x64.exe").write_bytes(b"controlled hash fixture, not executable")
    (package / "TRADINGAGENTS-LICENSE.txt").write_bytes(b"controlled license fixture")
    manifest = {
        "build_id": "fixture", "git_head": git("rev-parse", "HEAD").decode(),
        "source_origin": "WORKSPACE", "executable": "AstraQuant-Next-Simulation-x64.exe",
        "sha256": digest((package / "AstraQuant-Next-Simulation-x64.exe").read_bytes()),
        "source_files": [{"path": "src/aq_next/desktop.py", "sha256": digest(source.read_bytes())},
                         {"path": "vendor/TRADINGAGENTS-LICENSE", "sha256": digest(license_source.read_bytes())}],
        "companions": [{"path": "TRADINGAGENTS-LICENSE.txt", "source_path": "vendor/TRADINGAGENTS-LICENSE",
                        "sha256": digest((package / "TRADINGAGENTS-LICENSE.txt").read_bytes())}],
        "user_paper_uat": "NOT_READY", "native_ui": "UNVERIFIED",
    }
    manifest["source_manifest_sha256"] = snapshot_digest(manifest["source_files"])
    manifest["release_manifest_path"] = "packaging/release-sources.json"
    manifest["release_manifest_sha256"] = write_release_policy(root, [entry["path"] for entry in manifest["source_files"]])
    monkeypatch.setattr(checker, "PROJECT_ROOT", root)
    monkeypatch.setattr(checker, "DIST", root / "dist")

    def run():
        path = package / "build-manifest.json"
        path.write_text(json.dumps(manifest), encoding="utf-8")
        return checker.report("fixture", path, verbose=True)

    return root, source, package, manifest, run


def test_workspace_matches_dirty_and_untracked_reviewed_bytes(artifact, capsys):
    root, source, _, manifest, run = artifact
    source.write_bytes(b"value = 'reviewed workspace edit'\n")
    added = root / "src/aq_next/new_feature.py"
    added.write_bytes(b"new_feature = True\n")
    manifest["source_files"] = [{"path": p.relative_to(root).as_posix(), "sha256": digest(p.read_bytes())}
                                for p in (source, added, root / "vendor/TRADINGAGENTS-LICENSE")]
    manifest["source_manifest_sha256"] = snapshot_digest(manifest["source_files"])
    manifest["release_manifest_sha256"] = write_release_policy(root, [entry["path"] for entry in manifest["source_files"]])
    assert run() == 0
    out = capsys.readouterr().out
    assert "N/A (explicit workspace snapshot)" in out
    assert "ARTIFACT_SOURCE_MATCH=PASS" in out
    assert "user_paper_uat=NOT_READY" in out


@pytest.mark.parametrize("origin", [None, "GIT_COMMIT"])
def test_legacy_commit_manifest_keeps_commit_validation(artifact, origin):
    _, _, _, manifest, run = artifact
    if origin is None:
        manifest.pop("source_origin")
        manifest.pop("source_manifest_sha256")
        manifest.pop("companions")
    else:
        manifest["source_origin"] = origin
    assert run() == 0


@pytest.mark.parametrize("failure", ["changed_source", "missing_source", "changed_exe", "missing_exe",
                                    "snapshot_hash", "duplicate_source", "empty_source", "unknown_origin",
                                    "changed_license", "missing_license", "missing_companions"])
def test_invalid_or_stale_artifact_returns_failure(artifact, failure, capsys):
    _, source, package, manifest, run = artifact
    if failure == "changed_source":
        source.write_bytes(b"changed after freeze\n")
    elif failure == "missing_source":
        source.unlink()
    elif failure == "changed_exe":
        (package / manifest["executable"]).write_bytes(b"changed executable")
    elif failure == "missing_exe":
        (package / manifest["executable"]).unlink()
    elif failure == "snapshot_hash":
        manifest["source_manifest_sha256"] = "0" * 64
    elif failure in {"duplicate_source", "empty_source"}:
        manifest["source_files"] = manifest["source_files"] * 2 if failure == "duplicate_source" else []
        manifest["source_manifest_sha256"] = snapshot_digest(manifest["source_files"])
    elif failure == "unknown_origin":
        manifest["source_origin"] = "IMPLICIT_WORKSPACE"
    elif failure == "changed_license":
        (package / "TRADINGAGENTS-LICENSE.txt").write_bytes(b"changed license")
    elif failure == "missing_license":
        (package / "TRADINGAGENTS-LICENSE.txt").unlink()
    else:
        manifest.pop("companions")
    assert run() == 1
    assert "ARTIFACT_SOURCE_MATCH=FAIL" in capsys.readouterr().out


def test_commit_mode_rejects_workspace_bytes_even_when_current_matches(artifact, capsys):
    _, source, _, manifest, run = artifact
    source.write_bytes(b"dirty is not committed\n")
    manifest["source_origin"] = "GIT_COMMIT"
    manifest["source_files"][0]["sha256"] = digest(source.read_bytes())
    manifest["source_manifest_sha256"] = snapshot_digest(manifest["source_files"])
    assert run() == 1
    assert "manifest hash != recorded commit" in capsys.readouterr().out


def test_untracked_commit_entry_still_checks_current_source(artifact, capsys):
    root, _, _, manifest, run = artifact
    extra = root / "src/aq_next/untracked.py"
    extra.write_bytes(b"current bytes\n")
    manifest["source_origin"] = "GIT_COMMIT"
    manifest["source_files"].append({"path": extra.relative_to(root).as_posix(), "sha256": digest(b"old bytes\n")})
    manifest["source_manifest_sha256"] = snapshot_digest(manifest["source_files"])
    assert run() == 1
    out = capsys.readouterr().out
    assert "absent at recorded commit" in out
    assert "changed since recorded snapshot      : 1" in out


@pytest.mark.parametrize("declared", [True, False])
def test_workspace_added_production_source_invalidates_old_artifact(artifact, declared, capsys):
    root, _, _, manifest, run = artifact
    assert run() == 0
    added = root / "src/aq_next/added_after_build.py"
    added.write_bytes(b"new implementation\n")
    if declared:
        write_release_policy(root, [entry["path"] for entry in manifest["source_files"]]
                             + [added.relative_to(root).as_posix()])
    assert run() == 1
    assert "current release policy and file set  : False" in capsys.readouterr().out


def test_workspace_rejects_omission_even_with_updated_policy_digest(artifact):
    root, _, _, manifest, run = artifact
    added = root / "src/aq_next/added_after_build.py"
    added.write_bytes(b"new implementation\n")
    manifest["release_manifest_sha256"] = write_release_policy(
        root, [entry["path"] for entry in manifest["source_files"]] + [added.relative_to(root).as_posix()])
    assert run() == 1


def test_workspace_requires_the_recorded_policy_bytes(artifact):
    root, _, _, _, run = artifact
    policy = root / "packaging/release-sources.json"
    policy.write_bytes(policy.read_bytes() + b"\n")
    assert run() == 1
