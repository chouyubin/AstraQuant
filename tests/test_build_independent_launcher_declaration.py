"""Narrow build-input checks only; no product freeze, executable or installer."""
import importlib.util
from pathlib import Path, PurePosixPath
import subprocess

import pytest


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("launcher_source_policy", ROOT / "packaging/freeze_source.py")
freeze = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(freeze)


def test_exact_launcher_is_scanned_without_admitting_a_scripts_root():
    launcher = freeze.INDEPENDENT_LAUNCHER_PATH
    assert freeze.SOURCE_ROOTS == {"src", "vendor"}
    assert freeze._relative(launcher.as_posix()) == launcher
    assert freeze._production_kind(launcher) == "SOURCE"
    with pytest.raises(ValueError, match="BUILD_SOURCE_PATH_OR_MODE_INVALID"):
        freeze._relative("scripts/unrelated.ps1")
    checked = freeze._source_guard([(launcher, b"Write-Output 'independent launcher'\n")], include_hashes=False)
    assert checked["scanned_file_count"] == 1
    assert checked["findings"] == 0
    synthetic_literal = b"$api_key = 'controlled-fixture-secret-value'\n"
    with pytest.raises(ValueError, match="BUILD_SOURCE_SECRET_DETECTED"):
        freeze._source_guard([(launcher, synthetic_literal)], include_hashes=False)


def test_workspace_and_commit_keep_exact_launcher_and_exclude_other_scripts(tmp_path):
    root = tmp_path / "fixture"
    root.mkdir()

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root).strip()

    git("init", "-q")
    source = PurePosixPath("src/aq_next/desktop.py")
    launcher = freeze.INDEPENDENT_LAUNCHER_PATH
    for path, data in [(source, "print('fixture')\n"), (launcher, "Write-Output 'launcher'\n"),
                       (PurePosixPath("scripts/unrelated.ps1"), "Write-Output 'unrelated'\n")]:
        target = root.joinpath(*path.parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(data, encoding="utf-8")
    git("add", source.as_posix(), launcher.as_posix(), "scripts/unrelated.ps1")
    git("-c", "user.name=Build fixture", "-c", "user.email=build@example.invalid", "commit", "-qm", "fixture")
    declared = sorted([source, launcher], key=lambda value: value.as_posix())
    assert freeze._workspace_paths(root, declared) == declared
    committed = freeze._freeze_commit(root, git("rev-parse", "HEAD").decode("ascii"))
    assert {path for path, _data in committed} == set(declared)
