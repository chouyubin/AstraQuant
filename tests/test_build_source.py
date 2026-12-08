"""Build provenance uses the commit, even in a dirty development worktree."""
import hashlib
import importlib.util
from pathlib import Path
import subprocess

import pytest
from test_freeze_workspace import write_release_manifest


spec = importlib.util.spec_from_file_location(
    "freeze_source", Path(__file__).resolve().parents[1] / "packaging/freeze_source.py"
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def git(root, *args):
    return subprocess.run(["git", "-C", str(root), *args], check=True,
                          capture_output=True).stdout.strip()


def test_build_freezes_one_commit_without_untracked_or_dirty_sources(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "build").mkdir()
    source = repo / "src/aq_next"
    source.mkdir(parents=True)
    entry = source / "desktop.py"
    entry.write_text("print('committed')\n", encoding="utf-8")
    license_path = repo / module.LICENSE_PATH
    license_path.parent.mkdir()
    license_path.write_bytes(b"synthetic license")
    policy = write_release_manifest(repo)
    git(repo, "add", "src", "vendor", "packaging")
    git(repo, "-c", "user.name=Build Test", "-c", "user.email=build@example.invalid",
        "commit", "-qm", "source")
    head = git(repo, "rev-parse", "HEAD").decode()
    committed = git(repo, "show", "HEAD:src/aq_next/desktop.py") + b"\n"
    policy_sha = hashlib.sha256(module.git(repo, "show", "HEAD:packaging/release-sources.json")).hexdigest()
    policy.write_text("uncommitted invalid manifest", encoding="utf-8")
    entry.write_text("print('unreviewed dirty edit')\n", encoding="utf-8")
    prototype = source / "prototype.py"
    prototype.write_text("unreviewed = True\n", encoding="utf-8")
    before = git(repo, "status", "--porcelain", "--", "src")
    target = repo / "build/frozen"
    snapshot = module.freeze(repo, target)
    assert snapshot["git_head"] == head
    assert snapshot["source_origin"] == "GIT_COMMIT"
    assert snapshot["release_manifest_sha256"] == policy_sha
    assert (target / "aq_next/desktop.py").read_bytes() == committed
    assert not (target / "aq_next/prototype.py").exists()
    assert snapshot["source_files"] == [
        {"path": "src/aq_next/desktop.py", "sha256": hashlib.sha256(committed).hexdigest()},
        {"path": module.LICENSE_PATH.as_posix(), "sha256": hashlib.sha256(b"synthetic license").hexdigest()},
    ]
    assert git(repo, "status", "--porcelain", "--", "src") == before
    with pytest.raises(FileExistsError):
        module.freeze(repo, target)
    assert "dirty edit" in entry.read_text(encoding="utf-8")
    assert prototype.exists()


def test_committed_symlink_source_is_rejected_before_snapshot_writes(tmp_path):
    repo = tmp_path / "repo"
    repo.mkdir()
    git(repo, "init", "-q")
    (repo / "build").mkdir()
    blob = subprocess.run(["git", "-C", str(repo), "hash-object", "-w", "--stdin"],
        input=b"../../outside.py", check=True, capture_output=True).stdout.strip().decode()
    git(repo, "update-index", "--add", "--cacheinfo", f"120000,{blob},src/aq_next/desktop.py")
    git(repo, "-c", "user.name=Build Test", "-c", "user.email=build@example.invalid",
        "commit", "-qm", "symlink entry")
    target = repo / "build/frozen"
    with pytest.raises(ValueError, match="BUILD_SOURCE_PATH_OR_MODE_INVALID"):
        module.freeze(repo, target)
    assert not target.exists()
