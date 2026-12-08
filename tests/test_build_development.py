"""Bounded development-builder checks; no real build, freeze, install or launch."""
from __future__ import annotations

from contextlib import nullcontext
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import shutil
import stat
import subprocess
import sys
import tempfile
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
CHECK_ROOT = ROOT / "build" / "portable-development-checks"
sys.path.insert(0, str(ROOT / "packaging"))
try:
    SPEC = importlib.util.spec_from_file_location(
        "aq_development_builder_test", ROOT / "packaging" / "build_development.py",
    )
    development = importlib.util.module_from_spec(SPEC)
    SPEC.loader.exec_module(development)
finally:
    sys.path.remove(str(ROOT / "packaging"))


class Guard:
    def __init__(self, *_args):
        self.directories = []
        self.verified = False

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def add_directory(self, directory):
        self.directories.append(directory)

    def verify(self):
        self.verified = True


@pytest.fixture
def case_directory():
    # Only tiny synthetic inputs are created; the real src/vendor remain read-only.
    CHECK_ROOT.mkdir(parents=True, exist_ok=True)
    assert CHECK_ROOT.resolve() == CHECK_ROOT.absolute(), "refuse an aliased test-output root"
    directory = Path(tempfile.mkdtemp(prefix="unit-", dir=CHECK_ROOT))
    try:
        yield directory
    finally:
        # Verify the exact freshly created target before recursive cleanup.
        resolved = directory.resolve(strict=True)
        assert resolved.parent == CHECK_ROOT.resolve()
        assert resolved == directory.absolute()
        shutil.rmtree(directory)


def owned_marker(root):
    return {
        "schema": "AQN-PORTABLE-DEVELOPMENT/1",
        "workspace": str(root),
        "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE",
        "status": "COMPLETE",
    }


def test_pypdf_collection_preserves_installed_bsd_notice_in_spec_data(tmp_path, monkeypatch):
    from importlib.metadata import distribution
    from PyInstaller.utils import hooks

    original_collect = hooks.collect_all
    requested = []

    def only_pdf(package):
        requested.append(package)
        return original_collect(package) if package == "pypdf" else ([], [], [])

    monkeypatch.setattr(hooks, "collect_all", only_pdf)
    monkeypatch.setattr(development, "spec_inputs", lambda *_args: ([], []))
    spec = development.write_spec(tmp_path, {"work": tmp_path}, [])
    namespace = {}
    # Execute only the data-collection prefix, never Analysis/PYZ/EXE or a build.
    exec(compile(spec.read_text(encoding="utf-8").split("a = Analysis(", 1)[0], str(spec), "exec"), namespace)
    assert requested == list(development.COLLECT) and requested.count("pypdf") == 1
    dist = distribution("pypdf")
    assert dist.version == "7.1.0" and dist.metadata["License-Expression"] == "BSD-3-Clause"
    license_path, = [Path(dist.locate_file(item)) for item in dist.files
                     if str(item).replace("\\", "/").endswith(".dist-info/licenses/LICENSE")]
    matching = [(Path(source), Path(target)) for source, target in namespace["datas"]
                if Path(source).is_dir() and license_path.is_relative_to(Path(source))]
    assert len(matching) == 1
    source, target = matching[0]
    assert (target / license_path.relative_to(source)).as_posix() == "pypdf-7.1.0.dist-info/licenses/LICENSE"
    assert b"Redistribution and use" in license_path.read_bytes()
    assert not namespace["binaries"]


def captured_provenance(_root, captured_at):
    return {
        "source_revision": {
            "git_head": "a" * 40, "workspace_dirty": True,
            "identity_scope": development.REVISION_SCOPE, "captured_at": captured_at,
        },
        "environment_snapshot": {
            "captured_at": captured_at, "format": "DISTRIBUTION_NAMES_VERSIONS_ONLY/1",
            "text": "Python==3.12.0\nfixture==1.0\n",
        },
    }


def test_development_layout_preserves_owned_files_and_refuses_unknown_markers_or_aliases(case_directory, monkeypatch):
    unknown = case_directory / "unknown"
    unknown_base = unknown / "build" / "portable-development"
    unknown_base.mkdir(parents=True)
    sentinel = unknown_base / "keep.txt"
    sentinel.write_text("unowned content", encoding="utf-8")
    with pytest.raises(ValueError, match="DEVELOPMENT_OUTPUT_NOT_OWNED"):
        development.prepare_layout(unknown, Guard())
    assert sentinel.read_text(encoding="utf-8") == "unowned content"
    assert not (unknown_base / "work").exists()

    for field, wrong_value in [
        ("schema", "UNRELATED/1"),
        ("workspace", str(case_directory / "another-workspace")),
        ("source_origin", "RELEASE_SNAPSHOT"),
    ]:
        root = case_directory / ("wrong-" + field)
        base = root / "build" / "portable-development"
        base.mkdir(parents=True)
        marker = {**owned_marker(root), field: wrong_value}
        marker_path = base / "development-state.json"
        marker_path.write_text(json.dumps(marker), encoding="utf-8")
        with pytest.raises(ValueError, match="DEVELOPMENT_OUTPUT_NOT_OWNED"):
            development.prepare_layout(root, Guard())
        assert json.loads(marker_path.read_text(encoding="utf-8")) == marker

    root = case_directory / "owned"
    root.mkdir()
    guard = Guard()
    layout = development.prepare_layout(root, guard)
    assert guard.verified
    assert layout["base"] == root / "build" / "portable-development"
    for name in ("work", "portable", "temp", "cache"):
        assert layout[name] == layout["base"] / name
    retained = layout["work"] / "retained.bin"
    retained.write_bytes(b"prior owned build data")
    assert development.prepare_layout(root, Guard()) == layout
    assert retained.read_bytes() == b"prior owned build data"
    extra = layout["base"] / "unrecognized.txt"
    extra.write_bytes(b"do not delete")
    with pytest.raises(ValueError, match="DEVELOPMENT_OUTPUT_UNKNOWN_ENTRY"):
        development.prepare_layout(root, Guard())
    assert extra.read_bytes() == b"do not delete"
    extra.unlink()

    outside = root / "outside-output.bin"
    outside.write_bytes(b"must survive")
    alias = layout["work"] / "hardlink.bin"
    os.link(outside, alias)
    with pytest.raises(ValueError, match="DEVELOPMENT_OUTPUT_HARDLINK_INVALID"):
        development.prepare_layout(root, Guard())
    assert outside.read_bytes() == b"must survive"
    alias.unlink()

    real_lstat = os.lstat
    for path, mode, attributes, expected in [
        (retained, stat.S_IFLNK | 0o777, 0, "DEVELOPMENT_OUTPUT_LINK_INVALID"),
        (root / "build", stat.S_IFDIR | 0o777, 0x400, "BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID"),
    ]:
        # Controlled filesystem metadata avoids requiring Windows symlink rights.
        def aliased_lstat(candidate, *args, **kwargs):
            if Path(candidate) == path:
                return SimpleNamespace(st_mode=mode, st_file_attributes=attributes, st_nlink=1)
            return real_lstat(candidate, *args, **kwargs)

        with monkeypatch.context() as patch:
            patch.setattr(os, "lstat", aliased_lstat)
            # pathlib delegates lstat to os.stat(follow_symlinks=False), so
            # cover that entry point as well as the guard's direct os.lstat.
            patch.setattr(Path, "lstat", lambda self: aliased_lstat(self))
            with pytest.raises(ValueError, match=expected):
                development.prepare_layout(root, Guard())
    assert retained.read_bytes() == b"prior owned build data"


def test_development_inputs_follow_manifest_exactly_and_reject_missing_undeclared_or_escaping_sources(case_directory, monkeypatch):
    root = case_directory / "synthetic-inputs"
    paths = sorted([
        "src/aq_next/__init__.py", "src/aq_next/desktop.py", "src/aq_next/data/lazy_worker.py",
        "src/aq_next/static/settings.html", "src/aq_next/static/js/lazy-page.js",
        "vendor/TRADINGAGENTS-LICENSE", "vendor/cli/static/welcome.txt",
        "vendor/tradingagents/__init__.py", "vendor/tradingagents/late_module.py",
    ])
    for relative in paths:
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("# synthetic declared input\n", encoding="utf-8")
    manifest_path = root / "packaging" / "release-sources.json"
    manifest_path.parent.mkdir()
    manifest = {
        "schema_version": 1, "paths": paths,
        "license_companions": [{"source": "vendor/TRADINGAGENTS-LICENSE", "output": "TRADINGAGENTS-LICENSE.txt"}],
    }
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    observed = list(paths)

    def git_listing(_root, *args):
        assert _root == root
        assert args[0] == "ls-files", "only source discovery is stubbed"
        if "-u" in args:
            return b""
        return b"\0".join(value.encode() for value in observed) + b"\0"

    monkeypatch.setattr(development.source, "git", git_listing)
    policy, declared, digest = development.workspace_binding(root)
    assert declared == [PurePosixPath(path) for path in paths]
    assert policy["paths"] == declared
    datas, modules = development.spec_inputs(root, declared)
    assert datas == [
        (str(root / "src/aq_next/static/js/lazy-page.js"), "aq_next/static/js"),
        (str(root / "src/aq_next/static/settings.html"), "aq_next/static"),
        (str(root / "vendor/cli/static/welcome.txt"), "cli/static"),
    ]
    assert modules == ["aq_next", "aq_next.data.lazy_worker", "aq_next.desktop", "tradingagents", "tradingagents.late_module"]
    (root / "src/aq_next/desktop.py").write_text("# revised synthetic input\n", encoding="utf-8")
    assert development.workspace_binding(root)[2] != digest, "workspace identity must include current source bytes"

    observed.remove("src/aq_next/data/lazy_worker.py")
    with pytest.raises(ValueError, match="BUILD_RELEASE_SOURCE_MISSING"):
        development.workspace_binding(root)
    observed.append("src/aq_next/data/lazy_worker.py")
    undeclared = root / "src/aq_next/unreviewed.py"
    undeclared.write_text("# not in release manifest\n", encoding="utf-8")
    observed.append("src/aq_next/unreviewed.py")
    with pytest.raises(ValueError, match="BUILD_SOURCE_UNDECLARED_PATH"):
        development.workspace_binding(root)
    observed.remove("src/aq_next/unreviewed.py")
    manifest["paths"] = sorted([*paths, "src/../../outside.py"])
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(ValueError, match="BUILD_SOURCE_PATH_OR_MODE_INVALID"):
        development.workspace_binding(root)
    assert not (root / "build").exists(), "input validation does not create a frozen source copy"


def test_development_subprocess_failure_invalidates_both_old_success_states(case_directory, monkeypatch, capsys):
    root = case_directory / "failure"
    root.mkdir()
    layout = development.prepare_layout(root, Guard())
    old_success = {**owned_marker(root), "executable_sha256": "old-digest"}
    package_marker = layout["portable"] / "development-build.json"
    for marker in (layout["marker"], package_marker):
        marker.write_text(json.dumps(old_success), encoding="utf-8")
    old_executable = layout["portable"] / (development.NAME + ".exe")
    old_executable.write_bytes(b"old build placeholder, never executed")
    install_manifest = layout["portable"] / "build-manifest.json"
    install_manifest.write_text(json.dumps({
        "package_preparation": development.PACKAGE_SCHEMA,
        "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE", "status": "COMPLETE",
        "build_id": "old-build", "git_head": "a" * 40,
        "executable": old_executable.name,
        "sha256": hashlib.sha256(old_executable.read_bytes()).hexdigest(),
    }), encoding="utf-8")
    monkeypatch.setattr(development.source, "OutputDirectoryGuard", Guard)
    monkeypatch.setattr(development, "build_lock", lambda _path: nullcontext())
    monkeypatch.setattr(development, "capture_build_provenance", captured_provenance)
    monkeypatch.setattr(development, "workspace_binding", lambda _root: ({"sha256": "manifest-digest"}, [], "source-digest"))
    commands = []

    def failed_subprocess(command, **kwargs):
        commands.append(command)
        revoked = json.loads(install_manifest.read_text(encoding="utf-8"))
        assert revoked["status"] == "BUILDING_OR_FAILED"
        assert all(revoked[field] is None for field in ("executable", "sha256", "git_head", "build_id"))
        assert kwargs["cwd"] == root
        assert kwargs["env"]["TEMP"] == str(layout["temp"])
        assert kwargs["env"]["PYTHONPATH"] == os.pathsep.join([str(root / "src"), str(root / "vendor")])
        assert kwargs["env"]["PYINSTALLER_CONFIG_DIR"] == str(layout["cache"] / "pyinstaller")
        return subprocess.CompletedProcess(command, 23)

    monkeypatch.setattr(development.subprocess, "run", failed_subprocess)
    with pytest.raises(RuntimeError, match="DEVELOPMENT_BUILD_STEP_FAILED:23"):
        development.build(root)
    assert len(commands) == 1
    assert commands[0][1:4] == ["-B", "-m", "PyInstaller"]
    for marker in (layout["marker"], package_marker):
        state = json.loads(marker.read_text(encoding="utf-8"))
        assert state["status"] == "FAILED"
        assert "DEVELOPMENT_BUILD_STEP_FAILED:23" in state["error"]
        assert "executable_sha256" not in state
        assert state["source_snapshot"] is False
        assert state["user_paper_uat"] == "NOT_READY"
    assert old_executable.read_bytes() == b"old build placeholder, never executed"
    assert json.loads(install_manifest.read_text(encoding="utf-8"))["status"] == "BUILDING_OR_FAILED"
    output = capsys.readouterr().out
    assert "DEVELOPMENT_BUILD=COMPLETE" not in output
    assert "EXE=" not in output


def test_incremental_literal_guard_avoids_hashes_and_still_refuses_secrets(monkeypatch):
    def forbidden_hash(*_args, **_kwargs):
        raise AssertionError("incremental source guard must not hash source bytes")

    monkeypatch.setattr(development.source.hashlib, "sha256", forbidden_hash)
    relative = PurePosixPath("src/aq_next/example.py")
    result = development.source._source_guard([(relative, b"# ordinary source\n")], include_hashes=False)
    assert result == {"policy": development.source.SECRET_POLICY, "scanned_file_count": 1, "findings": 0}
    with pytest.raises(ValueError, match="BUILD_SOURCE_SECRET_DETECTED"):
        development.source._source_guard(
            [(relative, ('api_key = "' + 'sk-' + 'x' * 48 + '"\n').encode())], include_hashes=False,
        )


def test_incremental_generation_keeps_declarations_and_detects_scan_edits(case_directory, monkeypatch):
    root = case_directory / "incremental-source"
    paths = ["src/aq_next/desktop.py", "src/aq_next/static/index.html", "vendor/TRADINGAGENTS-LICENSE"]
    for relative in paths:
        target = root / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text("# source fixture\n", encoding="utf-8")
    (root / "packaging").mkdir()
    (root / "packaging/release-sources.json").write_text(json.dumps({
        "schema_version": 1, "paths": paths,
        "license_companions": [{"source": "vendor/TRADINGAGENTS-LICENSE", "output": "TRADINGAGENTS-LICENSE.txt"}],
    }), encoding="utf-8")
    discovered = paths.copy()
    monkeypatch.setattr(development.source, "git", lambda _root, *args: b"" if "-u" in args
                        else b"\0".join(path.encode() for path in discovered) + b"\0")
    monkeypatch.setattr(development.source, "_source_manifest", lambda *_args: pytest.fail("full source hashing used"))
    _, declared, first = development.workspace_generation(root, scan_literals=True)
    assert declared == list(map(PurePosixPath, paths))
    assert development.workspace_generation(root, scan_literals=False)[2] == first
    changed = root / paths[0]
    changed.write_text("# changed source fixture\n", encoding="utf-8")
    assert development.workspace_generation(root, scan_literals=False)[2] != first
    actual_guard = development.source._source_guard

    def edited_during_scan(files, **kwargs):
        result = actual_guard(files, **kwargs)
        changed.write_text("# edited again during scanning\n", encoding="utf-8")
        return result

    monkeypatch.setattr(development.source, "_source_guard", edited_during_scan)
    with pytest.raises(RuntimeError, match="DEVELOPMENT_SOURCE_CHANGED_DURING_SCAN"):
        development.workspace_generation(root, scan_literals=True)
    discovered.remove(paths[0])
    with pytest.raises(ValueError, match="BUILD_RELEASE_SOURCE_MISSING"):
        development.workspace_generation(root, scan_literals=False)
    assert not (root / "build").exists()


@pytest.mark.parametrize("changed", [False, True])
def test_incremental_build_publishes_only_metadata_claim_and_refuses_changes(case_directory, monkeypatch, changed):
    root = case_directory / "incremental-build"
    root.mkdir()
    layout = development.prepare_layout(root, Guard())
    monkeypatch.setattr(development.source, "OutputDirectoryGuard", Guard)
    monkeypatch.setattr(development, "build_lock", lambda _path: nullcontext())
    monkeypatch.setattr(development, "capture_build_provenance", captured_provenance)
    monkeypatch.setattr(development, "workspace_binding", lambda *_args: pytest.fail("full source binding used"))
    monkeypatch.setattr(development.source, "_read_stable_file", lambda *_args: b"license")
    scans = []

    def generation(_root, *, scan_literals):
        scans.append(scan_literals)
        return {"sha256": "manifest"}, [], (2 if changed and not scan_literals else 1,)

    monkeypatch.setattr(development, "workspace_generation", generation)
    commands = []

    def compile_stub(command, *_args, **_kwargs):
        commands.append(command)
        (layout["portable"] / (development.NAME + ".exe")).write_bytes(b"controlled executable placeholder")

    monkeypatch.setattr(development, "run_step", compile_stub)
    if changed:
        with pytest.raises(RuntimeError, match="DEVELOPMENT_SOURCE_CHANGED_DURING_BUILD"):
            development.build(root, incremental=True)
    else:
        development.build(root, incremental=True)
    assert scans == [True, False]
    assert commands[1][-3:] == ["--declared-workspace", str(root), "--archive-only"]
    for path in (layout["marker"], layout["portable"] / "development-build.json"):
        state = json.loads(path.read_text(encoding="utf-8"))
        assert state["status"] == ("FAILED" if changed else "COMPLETE")
        assert state["source_change_detection"] == "FILE_VERSION_METADATA_ONLY"
        assert state["source_content_hashing"] is False
        assert "source_content_sha256" not in state and "source_unchanged_during_build" not in state
        if not changed:
            assert state["source_revision"] == captured_provenance(root, state["started_at"])["source_revision"]
            assert state["environment_snapshot"] == captured_provenance(root, state["started_at"])["environment_snapshot"]
            assert state["build_id"].startswith("dev-")
            assert state["companions"] == [{
                "path": "TRADINGAGENTS-LICENSE.txt", "source_path": "vendor/TRADINGAGENTS-LICENSE",
                "sha256": hashlib.sha256(b"license").hexdigest(),
            }]
            assert state["source_metadata_unchanged_during_build"] is True
            assert state["frozen_runtime_probe"] == "NOT_RUN"
            assert state["setup_built"] is False


@pytest.fixture
def completed_package(case_directory, monkeypatch):
    root = case_directory / "completed-package"
    root.mkdir()
    layout = development.prepare_layout(root, Guard())
    package = layout["portable"]
    executable = package / (development.NAME + ".exe")
    executable.write_bytes(b"controlled completed bytes; never executed")
    license_path = package / development.source.LICENSE_OUTPUT
    license_path.write_bytes(b"controlled license bytes")
    state = {
        **owned_marker(root), "source_snapshot": False,
        "build_id": "dev-20261026T103857Z-123456789abc",
        "started_at": "2026-10-26T10:36:16+00:00", "finished_at": "2026-10-26T10:38:57+00:00",
        "executable": str(executable), "executable_sha256": hashlib.sha256(executable.read_bytes()).hexdigest(),
        "frozen_resource_check": "PASS", "release_manifest_sha256": "c" * 64,
        "build_mode": "DEVELOPMENT_INCREMENTAL", "source_content_hashing": False,
        "source_change_detection": "FILE_VERSION_METADATA_ONLY", "source_metadata_unchanged_during_build": True,
        "companions": [{"path": license_path.name, "source_path": "vendor/TRADINGAGENTS-LICENSE",
                        "sha256": hashlib.sha256(license_path.read_bytes()).hexdigest()}],
    }
    state.update(captured_provenance(root, state["started_at"]))

    def write_state(value):
        for path in (layout["marker"], package / "development-build.json"):
            path.write_text(json.dumps(value), encoding="utf-8")

    write_state(state)
    monkeypatch.setattr(development.source, "OutputDirectoryGuard", Guard)
    monkeypatch.setattr(development, "build_lock", lambda _path: nullcontext())

    def forbidden_current_context(*_args, **_kwargs):
        pytest.fail("package preparation must use recorded build context, without compiling or reading current sources")

    monkeypatch.setattr(development.source, "git", forbidden_current_context)
    monkeypatch.setattr(development.metadata, "distributions", forbidden_current_context)
    monkeypatch.setattr(development, "capture_build_provenance", forbidden_current_context)
    monkeypatch.setattr(development, "workspace_binding", forbidden_current_context)
    monkeypatch.setattr(development, "workspace_generation", forbidden_current_context)
    monkeypatch.setattr(development.source, "_source_manifest", forbidden_current_context)
    monkeypatch.setattr(development, "run_step", forbidden_current_context)
    monkeypatch.setattr(development.subprocess, "run", forbidden_current_context)
    return SimpleNamespace(root=root, layout=layout, package=package, state=state, write_state=write_state)


@pytest.mark.parametrize("incremental", [True, False])
def test_prepare_package_preserves_captured_build_context_and_installer_contract(completed_package, incremental):
    case = completed_package
    if not incremental:
        for field in ("build_mode", "source_content_hashing", "source_change_detection", "source_metadata_unchanged_during_build"):
            case.state.pop(field)
        case.state.update(source_content_sha256="d" * 64, source_unchanged_during_build=True)
        case.write_state(case.state)
    original_bytes = {path.name: path.read_bytes() for path in case.package.iterdir()}
    manifest_path = development.prepare_package(case.root, case.package)
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest_path == case.package / "build-manifest.json"
    assert manifest["build_id"] == case.state["build_id"]
    assert manifest["git_head"] == "a" * 40
    assert manifest["source_revision"] == case.state["source_revision"]
    assert manifest["executable"] == development.NAME + ".exe"
    assert manifest["sha256"] == case.state["executable_sha256"]
    assert manifest["companions"] == case.state["companions"]
    assert manifest["built_started_at"] == case.state["started_at"]
    assert manifest["built_finished_at"] == case.state["finished_at"]
    assert manifest["source_origin"] == "DEVELOPMENT_WORKSPACE_IN_PLACE"
    assert manifest["source_snapshot"] is False
    assert manifest["source_content_hashing"] is (not incremental)
    assert manifest["source_manifest_sha256"] == (None if incremental else "d" * 64)
    assert manifest["user_paper_uat"] == "NOT_READY"
    assert manifest["real_provider"] == "UNVERIFIED"
    assert manifest["native_ui"] == "UNVERIFIED_AT_BUILD"
    assert (case.package / "environment.txt").read_bytes() == case.state["environment_snapshot"]["text"].encode()
    for name, content in original_bytes.items():
        assert (case.package / name).read_bytes() == content


def test_prepare_package_rejects_old_missing_provenance_without_backfill_or_writes(completed_package):
    case = completed_package
    for field in ("build_id", "source_revision", "companions", "environment_snapshot"):
        case.state.pop(field)
    case.write_state(case.state)
    before = {path.relative_to(case.layout["base"]): path.read_bytes()
              for path in case.layout["base"].rglob("*") if path.is_file()}
    with pytest.raises(ValueError, match="^DEVELOPMENT_PACKAGE_PROVENANCE_MISSING:build_id,source_revision,companions,environment_snapshot$"):
        development.prepare_package(case.root, case.package)
    after = {path.relative_to(case.layout["base"]): path.read_bytes()
             for path in case.layout["base"].rglob("*") if path.is_file()}
    assert after == before
    assert not (case.package / "build-manifest.json").exists()
    assert not (case.package / "environment.txt").exists()


@pytest.mark.parametrize("altered", ["development-build.json", "QuantVista-Simulation-x64.exe", "TRADINGAGENTS-LICENSE.txt"])
def test_prepare_package_rejects_mismatched_record_or_changed_payload(completed_package, altered):
    case = completed_package
    if altered == "development-build.json":
        (case.package / altered).write_text(json.dumps({**case.state, "build_id": "other-build"}), encoding="utf-8")
        error = "DEVELOPMENT_PACKAGE_BUILD_RECORD_MISMATCH"
    else:
        (case.package / altered).write_bytes(b"changed after build")
        error = "DEVELOPMENT_PACKAGE_FILE_CHANGED:"
    with pytest.raises(ValueError, match=error):
        development.prepare_package(case.root, case.package)
    assert not (case.package / "build-manifest.json").exists()
    assert not (case.package / "environment.txt").exists()


@pytest.mark.parametrize("selection", ["relative", "other"])
def test_prepare_package_requires_explicit_owned_absolute_directory(completed_package, selection):
    case = completed_package
    selected = Path("build/portable-development/portable") if selection == "relative" else case.root / "other-package"
    with pytest.raises(ValueError, match="DEVELOPMENT_PACKAGE_SELECTION_INVALID"):
        development.prepare_package(case.root, selected)
    assert not (case.package / "build-manifest.json").exists()


def test_prepare_package_refuses_hardlinked_payload(completed_package):
    case = completed_package
    executable = case.package / (development.NAME + ".exe")
    alias = case.root / "protected-alias.exe"
    os.link(executable, alias)
    expected = alias.read_bytes()
    with pytest.raises(ValueError, match="DEVELOPMENT_OUTPUT_HARDLINK_INVALID"):
        development.prepare_package(case.root, case.package)
    assert alias.read_bytes() == expected
    assert not (case.package / "build-manifest.json").exists()


@pytest.mark.parametrize("unowned", ["build-manifest.json", "environment.txt"])
def test_prepare_package_preserves_unowned_output(completed_package, unowned):
    case = completed_package
    target = case.package / unowned
    content = b'{"build_id":"unknown-formal-build"}' if unowned.endswith("json") else b"unowned environment"
    target.write_bytes(content)
    expected = "DEVELOPMENT_PACKAGE_OUTPUT_NOT_OWNED" if unowned.endswith("json") else "DEVELOPMENT_PACKAGE_ENVIRONMENT_NOT_OWNED"
    with pytest.raises(ValueError, match=expected):
        development.prepare_package(case.root, case.package)
    assert target.read_bytes() == content


def test_capture_build_provenance_records_base_revision_and_names_versions_only(case_directory, monkeypatch):
    calls = []

    def git(_root, *args):
        assert _root == case_directory
        calls.append(args)
        if args == ("rev-parse", "--verify", "HEAD"):
            return ("e" * 40 + "\n").encode()
        assert args == ("status", "--porcelain", "--untracked-files=normal", "--", "src/", "vendor/")
        return b" M src/aq_next/desktop.py\n"

    monkeypatch.setattr(development.source, "git", git)
    monkeypatch.setattr(development.metadata, "distributions", lambda: [
        SimpleNamespace(metadata={"Name": "Zulu", "Home-page": "do-not-copy-private-url"}, version="2.0"),
        SimpleNamespace(metadata={"Name": "alpha"}, version="1.0"),
        SimpleNamespace(metadata={"Name": "alpha"}, version="1.0"),
    ])
    recorded = development.capture_build_provenance(case_directory, "2026-10-26T10:36:16+00:00")
    assert recorded["source_revision"] == {
        "git_head": "e" * 40, "workspace_dirty": True,
        "identity_scope": "WORKSPACE_BASE_REVISION_NOT_CONTENT_IDENTITY", "captured_at": "2026-10-26T10:36:16+00:00",
    }
    assert recorded["environment_snapshot"] == {
        "captured_at": "2026-10-26T10:36:16+00:00", "format": "DISTRIBUTION_NAMES_VERSIONS_ONLY/1",
        "text": "Python==" + sys.version.split()[0] + "\nalpha==1.0\nZulu==2.0\n",
    }
    assert len(calls) == 2
    assert "private-url" not in json.dumps(recorded)


@pytest.mark.parametrize("name,version", [("fixture @ https://invalid.example", "1.0"), ("fixture", "1.0\nextra==2.0")])
def test_capture_build_provenance_rejects_urls_or_multiline_distribution_values(case_directory, monkeypatch, name, version):
    monkeypatch.setattr(development.source, "git", lambda _root, *args: b"a" * 40 if args[0] == "rev-parse" else b"")
    monkeypatch.setattr(development.metadata, "distributions", lambda: [SimpleNamespace(metadata={"Name": name}, version=version)])
    with pytest.raises(ValueError, match="DEVELOPMENT_BUILD_ENVIRONMENT_INVALID"):
        development.capture_build_provenance(case_directory, "2026-10-26T10:36:16+00:00")


@pytest.mark.parametrize("invalid,error", [
    ("integer-revision", "DEVELOPMENT_PACKAGE_PROVENANCE_INVALID"),
    ("extra-revision-field", "DEVELOPMENT_PACKAGE_PROVENANCE_INVALID"),
    ("environment-url", "DEVELOPMENT_PACKAGE_ENVIRONMENT_INVALID"),
    ("manifest-object", "DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID"),
    ("unknown-build-mode", "DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID"),
    ("normal-false-detection", "DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID"),
])
def test_prepare_package_rejects_invalid_provenance_types_and_source_claims_without_writes(completed_package, invalid, error):
    case = completed_package
    if invalid == "integer-revision":
        case.state["source_revision"]["git_head"] = int("1" * 40)
    elif invalid == "extra-revision-field":
        case.state["source_revision"]["unrecorded_field"] = "not part of captured provenance"
    elif invalid == "environment-url":
        case.state["environment_snapshot"]["text"] = "Python==3.12.0\nfixture @ https://invalid.example\n"
    elif invalid == "manifest-object":
        case.state["release_manifest_sha256"] = {"sha256": "c" * 64}
    elif invalid == "unknown-build-mode":
        case.state["build_mode"] = "FORMAL_RELEASE"
    else:
        case.state.pop("source_metadata_unchanged_during_build")
        case.state.update(build_mode="DEVELOPMENT", source_content_hashing=True,
                          source_content_sha256="d" * 64, source_unchanged_during_build=True,
                          source_change_detection="UNVERIFIED_CLAIM")
    case.write_state(case.state)
    before = {path.relative_to(case.layout["base"]): path.read_bytes()
              for path in case.layout["base"].rglob("*") if path.is_file()}
    with pytest.raises(ValueError, match="^" + error + "$"):
        development.prepare_package(case.root, case.package)
    after = {path.relative_to(case.layout["base"]): path.read_bytes()
             for path in case.layout["base"].rglob("*") if path.is_file()}
    assert after == before
    assert not (case.package / "build-manifest.json").exists()
    assert not (case.package / "environment.txt").exists()
