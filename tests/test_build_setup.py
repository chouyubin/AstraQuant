"""New Setup-entry boundaries using synthetic packages; no compiler/app runs."""
from __future__ import annotations

from contextlib import closing, contextmanager
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace

import pytest


ROOT = Path(__file__).resolve().parents[1]
CHECK_ROOT = ROOT / "build" / "setup-entry-checks"
EXE = "QuantVista-Simulation-x64.exe"
SETUP = "QuantVista-Setup-x64.exe"
PENDING = "QuantVista-Setup-x64.pending.exe"
LICENSE = "TRADINGAGENTS-LICENSE.txt"

sys.path.insert(0, str(ROOT / "packaging"))
try:
    SPEC = importlib.util.spec_from_file_location("aq_build_setup_test", ROOT / "packaging" / "build_setup.py")
    setup = importlib.util.module_from_spec(SPEC)
    SPEC.loader.exec_module(setup)
finally:
    sys.path.remove(str(ROOT / "packaging"))


class Guard:
    def __init__(self, *_args, **_kwargs):
        self.directories = []

    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def add_directory(self, directory):
        self.directories.append(directory)

    def verify(self):
        pass


def write_json(path, value):
    path.write_text(json.dumps(value), encoding="utf-8")


def bytes_snapshot(directory):
    return {str(path.relative_to(directory)): path.read_bytes()
            for path in directory.rglob("*") if path.is_file()}


@pytest.fixture
def case_directory():
    CHECK_ROOT.mkdir(parents=True, exist_ok=True)
    assert CHECK_ROOT.resolve() == CHECK_ROOT.absolute()
    directory = Path(tempfile.mkdtemp(prefix="unit-", dir=CHECK_ROOT))
    # Keep isolated evidence; this fixture must not delete any workspace tree.
    return directory


@pytest.fixture
def package_case(case_directory, monkeypatch):
    root = case_directory / "workspace"
    package = root / "dist" / "selected package"
    package.mkdir(parents=True)
    scripts = root / "packaging" / "setup"
    scripts.mkdir(parents=True)
    (scripts / "quantvista_setup.iss").write_text("; synthetic script; never compiled\n", encoding="utf-8")
    (package / EXE).write_bytes(b"MZ synthetic application; never executed")
    (package / LICENSE).write_bytes(b"synthetic license")
    manifest = {
        "build_id": "20261027T000000000Z-12345678", "executable": EXE,
        "sha256": hashlib.sha256((package / EXE).read_bytes()).hexdigest(),
        "git_head": "a" * 40, "source_origin": "GIT_COMMIT",
        "source_manifest_sha256": "c" * 64, "release_manifest_sha256": "d" * 64,
        "release_manifest_path": "packaging/release-sources.json",
        "companions": [{"path": LICENSE, "source_path": "vendor/TRADINGAGENTS-LICENSE",
                        "sha256": hashlib.sha256((package / LICENSE).read_bytes()).hexdigest()}],
        "user_paper_uat": "NOT_READY", "real_provider": "UNVERIFIED", "native_ui": "UNVERIFIED_AT_BUILD",
    }
    write_json(package / "build-manifest.json", manifest)
    compiler = root / "tools" / "ISCC.exe"
    compiler.parent.mkdir()
    compiler.write_bytes(b"MZ synthetic compiler; never executed")
    output = root / "dist" / "selected setup output"
    monkeypatch.setattr(setup.source, "OutputDirectoryGuard", Guard)
    monkeypatch.setattr(setup, "check_compiler", lambda selected, selected_root: "6.4.3")
    held = []

    @contextmanager
    def hold_inputs(selected_root, paths):
        assert selected_root == root
        held.append(tuple(paths))
        yield

    monkeypatch.setattr(setup, "_hold_input_files", hold_inputs)
    calls = []

    def compile_stub(command, **kwargs):
        calls.append((command, kwargs))
        assert Path(command[0]) == compiler
        assert f"/DMyPackageDirectory={package}" in command
        assert f"/DMyOutputDirectory={output}" in command
        assert "/DMyAppVersion=0.4.0-dev.20261031" in command
        assert f"/DMyPackageBuildId={manifest['build_id']}" in command
        assert f"/DMyPackageSha256={manifest['sha256'].lower()}" in command
        manifest_hash = hashlib.sha256((package / "build-manifest.json").read_bytes()).hexdigest()
        assert f"/DMyPackageManifestSha256={manifest_hash}" in command
        license_hash = manifest["companions"][0]["sha256"].lower()
        assert f"/DMyPackageLicenseSha256={license_hash}" in command
        environment_path = package / "environment.txt"
        environment_hash = (
            hashlib.sha256(environment_path.read_bytes()).hexdigest()
            if environment_path.exists() else "ABSENT"
        )
        assert f"/DMyPackageEnvironmentSha256={environment_hash}" in command
        assert "/FQuantVista-Setup-x64.pending" in command
        assert Path(command[-1]) == scripts / "quantvista_setup.iss"
        assert kwargs.get("cwd") == root
        assert not kwargs.get("shell", False)
        assert output.is_dir()
        (output / PENDING).write_bytes(b"MZ synthetic Setup; never executed")
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(setup.subprocess, "run", compile_stub)
    return SimpleNamespace(root=root, package=package, output=output, compiler=compiler,
                           manifest=manifest, held=held, calls=calls, scripts=scripts)


def invoke(case, **kwargs):
    return setup.build_setup(case.root, case.package, case.output, "0.4.0-dev.20261031",
                             iscc=case.compiler, **kwargs)


def test_setup_entry_compiles_only_the_selected_package_to_a_new_output(package_case):
    case = package_case
    before = bytes_snapshot(case.package)
    result = invoke(case)
    assert result["status"] == "COMPLETE"
    assert result["app_version"] == "0.4.0-dev.20261031"
    assert result["package_build_id"] == case.manifest["build_id"]
    assert result["source_origin"] == "GIT_COMMIT"
    assert result["git_head"] == "a" * 40
    assert result["source_freshness"] == "NOT_CHECKED"
    assert result["user_paper_uat"] == "NOT_READY"
    assert result["package_license_sha256"] == case.manifest["companions"][0]["sha256"]
    assert result["package_environment_sha256"] == "ABSENT"
    assert Path(result["setup_executable"]) == case.output / SETUP
    assert (case.output / SETUP).read_bytes().startswith(b"MZ")
    assert not (case.output / PENDING).exists()
    assert len(case.calls) == 1 and case.held
    assert case.package / "environment.txt" not in case.held[0]
    assert bytes_snapshot(case.package) == before


def test_setup_binds_and_holds_optional_environment_bytes(package_case):
    case = package_case
    environment = b"fixture-package==3.2\n"
    environment_path = case.package / "environment.txt"
    environment_path.write_bytes(environment)
    expected = hashlib.sha256(environment).hexdigest()

    result = invoke(case)

    assert result["status"] == "COMPLETE"
    assert result["package_environment_sha256"] == expected
    assert case.package / "environment.txt" in case.held[0]
    assert f"/DMyPackageEnvironmentSha256={expected}" in case.calls[0][0]


def test_setup_rejects_environment_appearing_after_absent_binding(package_case, monkeypatch):
    case = package_case
    original_compile = setup.subprocess.run

    def compile_then_unbind_environment(command, **kwargs):
        result = original_compile(command, **kwargs)
        (case.package / "environment.txt").write_bytes(b"late-unbound-environment\n")
        return result

    monkeypatch.setattr(setup.subprocess, "run", compile_then_unbind_environment)
    with pytest.raises(setup.SetupError, match="SETUP_PACKAGE_PROVENANCE_MISMATCH"):
        invoke(case)

    assert len(case.calls) == 1
    assert not (case.output / SETUP).exists()
    assert (case.output / PENDING).exists()


def test_setup_entry_check_only_leaves_package_and_output_untouched(package_case):
    case = package_case
    before = bytes_snapshot(case.root)
    result = invoke(case, check_only=True)
    assert result["status"] == "CHECKED"
    assert result["source_freshness"] == "NOT_CHECKED"
    assert case.calls == []
    assert bytes_snapshot(case.root) == before
    assert not case.output.exists()


def test_setup_entry_rejects_unvalidated_support_identity_before_compilation(package_case):
    case = package_case
    case.manifest["build_id"] = "candidate\nSYNTHETIC-SECRET-NOT-A-BUILD-ID"
    write_json(case.package / "build-manifest.json", case.manifest)
    before = bytes_snapshot(case.root)
    with pytest.raises(setup.SetupError, match="SETUP_PACKAGE_INVALID"):
        invoke(case)
    assert case.calls == [] and bytes_snapshot(case.root) == before


def test_setup_entry_missing_compiler_is_actionable_without_output(package_case, monkeypatch):
    case = package_case
    before = bytes_snapshot(case.root)
    case.compiler = case.root / "missing tools" / "ISCC.exe"
    with pytest.raises(setup.SetupError, match="SETUP_ISCC_MISSING"):
        invoke(case)
    assert case.calls == [] and bytes_snapshot(case.root) == before


def test_setup_entry_refuses_existing_output_without_overwriting_it(package_case):
    case = package_case
    case.output.mkdir()
    sentinel = case.output / SETUP
    sentinel.write_bytes(b"preserved historical setup")
    before = bytes_snapshot(case.root)
    with pytest.raises(setup.SetupError, match="SETUP_OUTPUT_EXISTS"):
        invoke(case)
    assert bytes_snapshot(case.root) == before and case.calls == []


@pytest.mark.parametrize("name", [EXE, LICENSE])
def test_setup_entry_rejects_changed_payload_before_compiler_or_output(package_case, name):
    case = package_case
    (case.package / name).write_bytes(b"changed since recorded build")
    with pytest.raises(setup.SetupError, match="SETUP_PACKAGE_HASH_MISMATCH"):
        invoke(case)
    assert case.calls == [] and not case.output.exists()


@pytest.mark.parametrize("field,value", [("source_origin", "UNKNOWN"), ("git_head", 1234),
                                          ("source_manifest_sha256", "missing"),
                                          ("release_manifest_path", "somewhere-else.json"),
                                          ("release_manifest_sha256", None)])
def test_setup_entry_rejects_unverifiable_formal_origin(package_case, field, value):
    case = package_case
    case.manifest[field] = value
    write_json(case.package / "build-manifest.json", case.manifest)
    with pytest.raises(setup.SetupError, match="SETUP_PACKAGE_(INVALID|PROVENANCE_MISMATCH)"):
        invoke(case)
    assert case.calls == [] and not case.output.exists()


@pytest.mark.parametrize("outcome,error", [("nonzero", "SETUP_COMPILER_FAILED"),
                                           ("missing", "SETUP_OUTPUT_MISSING")])
def test_setup_entry_compile_failure_never_publishes_a_successful_setup(package_case, monkeypatch, outcome, error):
    case = package_case

    def failed_compile(_command, **_kwargs):
        if outcome == "nonzero":
            (case.output / PENDING).write_bytes(b"MZ incomplete output")
        return SimpleNamespace(returncode=1 if outcome == "nonzero" else 0)

    monkeypatch.setattr(setup.subprocess, "run", failed_compile)
    with pytest.raises(setup.SetupError, match=error):
        invoke(case)
    assert (case.output / "setup-build.log").exists()
    assert not (case.output / SETUP).exists()


@pytest.fixture
def development_case(package_case, monkeypatch):
    case = package_case
    layout = setup.development.prepare_layout(case.root, Guard())
    case.package = layout["portable"]
    case.layout = layout
    (case.package / EXE).write_bytes(b"MZ synthetic development application; never executed")
    (case.package / LICENSE).write_bytes(b"synthetic development license")
    state = {
        "schema": setup.development.SCHEMA, "workspace": str(case.root),
        "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE", "status": "COMPLETE", "source_snapshot": False,
        "build_id": "dev-20261027T000000Z-123456789abc",
        "started_at": "2026-10-27T00:00:00+00:00", "finished_at": "2026-10-27T00:01:00+00:00",
        "executable": str(case.package / EXE),
        "executable_sha256": hashlib.sha256((case.package / EXE).read_bytes()).hexdigest(),
        "frozen_resource_check": "PASS", "release_manifest_sha256": "d" * 64,
        "build_mode": "DEVELOPMENT_INCREMENTAL", "source_content_hashing": False,
        "source_change_detection": "FILE_VERSION_METADATA_ONLY", "source_metadata_unchanged_during_build": True,
        "companions": [{"path": LICENSE, "source_path": "vendor/TRADINGAGENTS-LICENSE",
                        "sha256": hashlib.sha256((case.package / LICENSE).read_bytes()).hexdigest()}],
        "source_revision": {"git_head": "e" * 40, "workspace_dirty": True,
                            "identity_scope": setup.development.REVISION_SCOPE,
                            "captured_at": "2026-10-27T00:00:00+00:00"},
        "environment_snapshot": {"captured_at": "2026-10-27T00:00:00+00:00",
                                 "format": "DISTRIBUTION_NAMES_VERSIONS_ONLY/1",
                                 "text": "Python==3.12.0\nfixture==1.0\n"},
    }
    case.state = state

    def publish_state():
        write_json(layout["marker"], state)
        write_json(case.package / "development-build.json", state)

    case.publish_state = publish_state
    publish_state()
    case.lock_events = []
    case.lock_active = False

    @contextmanager
    def owned_lock(path):
        assert path == layout["base"] / "build.lock"
        assert not case.lock_active, "the same non-reentrant development lock must not be acquired twice"
        case.lock_active = True
        case.lock_events.append("acquire")
        try:
            yield
        finally:
            case.lock_events.append("release")
            case.lock_active = False

    monkeypatch.setattr(setup.development, "build_lock", owned_lock)
    original_prepare = setup.development.prepare_locked_package
    case.prepare_calls = []

    def prepare(selected_root, selected_layout, guard):
        assert case.lock_active
        case.prepare_calls.append(selected_layout)
        return original_prepare(selected_root, selected_layout, guard)

    monkeypatch.setattr(setup.development, "prepare_locked_package", prepare)

    def forbidden_current_context(*_args, **_kwargs):
        pytest.fail("Setup preparation cannot rebuild an EXE or backfill current Git/environment/source identity")

    monkeypatch.setattr(setup.development, "build", forbidden_current_context)
    monkeypatch.setattr(setup.development, "capture_build_provenance", forbidden_current_context)
    monkeypatch.setattr(setup.development, "workspace_generation", forbidden_current_context)
    monkeypatch.setattr(setup.development, "workspace_binding", forbidden_current_context)
    monkeypatch.setattr(setup.source, "git", forbidden_current_context)
    monkeypatch.setattr(setup.development.metadata, "distributions", forbidden_current_context)

    def compile_stub(command, **kwargs):
        assert case.lock_active
        assert f"/DMyPackageDirectory={case.package}" in command
        assert f"/DMyOutputDirectory={case.output}" in command
        manifest = json.loads((case.package / "build-manifest.json").read_text(encoding="utf-8"))
        assert f"/DMyPackageBuildId={manifest['build_id']}" in command
        assert f"/DMyPackageSha256={manifest['sha256'].lower()}" in command
        manifest_hash = hashlib.sha256((case.package / "build-manifest.json").read_bytes()).hexdigest()
        assert f"/DMyPackageManifestSha256={manifest_hash}" in command
        environment_hash = hashlib.sha256((case.package / "environment.txt").read_bytes()).hexdigest()
        assert f"/DMyPackageEnvironmentSha256={environment_hash}" in command
        assert manifest["git_head"] == "e" * 40
        assert manifest["source_content_hashing"] is False
        assert manifest["source_origin"] == "DEVELOPMENT_WORKSPACE_IN_PLACE"
        assert (case.package / "environment.txt").read_bytes() == state["environment_snapshot"]["text"].encode()
        case.calls.append((command, kwargs))
        (case.output / PENDING).write_bytes(b"MZ synthetic Setup; never executed")
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(setup.subprocess, "run", compile_stub)
    return case


def test_setup_entry_prepares_development_under_one_lock_through_compilation(development_case):
    case = development_case
    state_bytes = case.layout["marker"].read_bytes()
    result = invoke(case)
    assert result["status"] == "COMPLETE" and result["package_build_id"] == case.state["build_id"]
    assert result["source_origin"] == "DEVELOPMENT_WORKSPACE_IN_PLACE"
    assert case.lock_events == ["acquire", "release"]
    assert len(case.prepare_calls) == len(case.calls) == 1
    assert case.layout["marker"].read_bytes() == state_bytes
    assert (case.package / "development-build.json").read_bytes() == state_bytes


@pytest.mark.parametrize("mode", ["check-only", "missing-compiler"])
def test_setup_entry_readiness_never_prepares_or_mutates_development_package(development_case, mode):
    case = development_case
    before = bytes_snapshot(case.root)
    if mode == "missing-compiler":
        case.compiler = case.root / "missing tools" / "ISCC.exe"
        with pytest.raises(setup.SetupError, match="SETUP_ISCC_MISSING"):
            invoke(case)
    else:
        assert invoke(case, check_only=True)["status"] == "CHECKED"
    assert bytes_snapshot(case.root) == before
    assert case.lock_events == ["acquire", "release"]
    assert case.prepare_calls == case.calls == []


@pytest.mark.parametrize("invalid", ["missing-provenance", "different-record"])
def test_setup_entry_rejects_old_or_mismatched_development_provenance(development_case, invalid):
    case = development_case
    if invalid == "missing-provenance":
        case.state.pop("source_revision")
        case.publish_state()
        error_type, message = ValueError, "DEVELOPMENT_PACKAGE_PROVENANCE_MISSING"
    else:
        write_json(case.package / "development-build.json", {**case.state, "status": "FAILED"})
        error_type, message = setup.SetupError, "SETUP_PACKAGE_PROVENANCE_MISMATCH"
    before = bytes_snapshot(case.root)
    with pytest.raises(error_type, match=message):
        invoke(case)
    assert bytes_snapshot(case.root) == before
    assert case.prepare_calls == case.calls == []


@pytest.mark.parametrize("selection", ["relative-package", "relative-output", "package-output"])
def test_setup_entry_refuses_implicit_or_overlapping_paths(package_case, selection):
    case = package_case
    package = Path("dist/selected package") if selection == "relative-package" else case.package
    output = Path("dist/new setup") if selection == "relative-output" else case.output
    if selection == "package-output":
        output = case.package / "nested setup"
    with pytest.raises(setup.SetupError, match="SETUP_(ABSOLUTE_PATH_REQUIRED|OUTPUT_OVERLAPS_PACKAGE)"):
        setup.build_setup(case.root, package, output, "0.4.0", iscc=case.compiler)
    assert case.calls == [] and not case.output.exists()


def test_setup_entry_project_area_is_this_project_root(package_case):
    case = package_case
    assert setup.PROJECT_AREA == ROOT
    # Reaching package selection proves the root itself cleared the area gate.
    with pytest.raises(setup.SetupError, match="SETUP_PACKAGE_SELECTION_INVALID"):
        setup.build_setup(ROOT, case.package, case.output, "0.4.0", iscc=case.compiler)
    assert case.calls == [] and not case.output.exists()


def test_setup_entry_rejects_root_outside_the_project_area(package_case):
    case = package_case
    with pytest.raises(setup.SetupError, match="SETUP_PROJECT_AREA_REQUIRED"):
        setup.build_setup(ROOT.parent, case.package, case.output, "0.4.0", iscc=case.compiler)
    assert case.calls == [] and not case.output.exists()


@pytest.mark.parametrize("banner,exit_code,expected", [
    pytest.param(b"Inno Setup 6 Command-Line Compiler\nCompiler engine version: 6.4.3\n", 0, "6.4.3", id="engine-version"),
    pytest.param(b"unrelated command 6.4.3\n", 0, None, id="unrelated-output"),
    pytest.param(b"Inno Setup 6 Command-Line Compiler\nCompiler engine version: 6.4.3\n", 1, None, id="nonzero-banner-only"),
])
def test_setup_compiler_probe_checks_identity_and_exit_without_running_a_build(case_directory, monkeypatch, banner, exit_code, expected):
    compiler = case_directory / "ISCC.exe"
    calls = []

    def probe(command, **kwargs):
        calls.append(command)
        assert command == [str(compiler), "/?"]
        assert kwargs["cwd"] == case_directory
        assert kwargs["timeout"] == 15 and kwargs["capture_output"] is True
        return SimpleNamespace(returncode=exit_code, stdout=banner, stderr=b"")

    monkeypatch.setattr(setup.subprocess, "run", probe)
    if expected is None:
        with pytest.raises(setup.SetupError, match="SETUP_ISCC_PROBE_FAILED"):
            setup.check_compiler(compiler, case_directory)
    else:
        assert setup.check_compiler(compiler, case_directory) == expected
    assert len(calls) == 1


def test_setup_compiler_accepts_documented_inno6_help_exit_one(case_directory, monkeypatch):
    compiler = case_directory / "ISCC.exe"
    # Relevant lines from the parent's actual installed Inno Setup 6 /? result;
    # unrelated option descriptions are omitted. The test never executes ISCC.
    actual_help = SimpleNamespace(
        returncode=1,
        stdout=(b"Inno Setup 6 Command-Line Compiler\r\n"
                b"Copyright (C) 1997-2026 Jordan Russell. All rights reserved.\r\n"),
        stderr=(b"Usage:  iscc [options] scriptfile.iss\r\n"
                b"or to read from standard input:  iscc [options] -\r\n"
                b"Options:\r\n"
                b"  /?                 Show this help screen\r\n"),
    )
    calls = []

    def probe(command, **kwargs):
        calls.append(command)
        assert command == [str(compiler), "/?"]
        assert kwargs["cwd"] == case_directory
        assert kwargs["capture_output"] is True and kwargs["timeout"] == 15
        return actual_help

    monkeypatch.setattr(setup.subprocess, "run", probe)
    assert setup.check_compiler(compiler, case_directory) == "6"
    assert len(calls) == 1


@pytest.mark.skipif(os.name != "nt", reason="the new input-handle protection uses Windows sharing flags")
def test_setup_input_hold_allows_compiler_reads_but_denies_mutation(case_directory):
    selected = case_directory / "selected input.bin"
    selected.write_bytes(b"selected package bytes")
    with setup._hold_input_files(case_directory, [selected]):
        assert selected.read_bytes() == b"selected package bytes"
        with pytest.raises(PermissionError):
            selected.write_bytes(b"unvalidated replacement")
        with pytest.raises(PermissionError):
            selected.rename(case_directory / "moved input.bin")
        assert selected.read_bytes() == b"selected package bytes"
    selected.write_bytes(b"released after compilation")
    assert selected.read_bytes() == b"released after compilation"


def test_setup_entry_reprepares_the_original_next_build_invalidation_sentinel(development_case):
    case = development_case
    old_manifest, old_environment = setup.development._package_manifest(case.state, case.root, case.package)
    write_json(case.package / "build-manifest.json", old_manifest)
    (case.package / "environment.txt").write_text(old_environment, encoding="utf-8")
    # Use the real original invalidation mechanism, as a subsequent build does.
    setup.development.invalidate_prepared_package(case.layout, Guard())
    assert json.loads((case.package / "build-manifest.json").read_text())["status"] == "BUILDING_OR_FAILED"
    case.state["build_id"] = "dev-20261031T010000Z-fedcba987654"
    case.state["environment_snapshot"]["text"] = "Python==3.12.0\nfixture==2.0\n"
    case.publish_state()
    result = invoke(case)
    prepared = json.loads((case.package / "build-manifest.json").read_text(encoding="utf-8"))
    assert result["status"] == "COMPLETE" and prepared["status"] == "COMPLETE"
    assert prepared["build_id"] == case.state["build_id"] != old_manifest["build_id"]
    assert (case.package / "environment.txt").read_bytes() == case.state["environment_snapshot"]["text"].encode()
    assert case.lock_events == ["acquire", "release"] and len(case.prepare_calls) == 1


@pytest.mark.parametrize("name", [EXE, LICENSE])
def test_setup_entry_refuses_hardlinked_formal_payload_without_output(package_case, name):
    case = package_case
    alias = case.root / "protected payload alias.bin"
    os.link(case.package / name, alias)
    before = bytes_snapshot(case.root)
    with pytest.raises(setup.SetupError, match="SETUP_FILE_HARDLINK_INVALID"):
        invoke(case)
    assert bytes_snapshot(case.root) == before
    assert case.calls == [] and not case.output.exists()



def _published_baseline(case):
    build_id = "20261026T000000000Z-87654321"
    package = case.root / "dist" / build_id
    package.mkdir()
    for name in (EXE, LICENSE):
        (package / name).write_bytes((case.package / name).read_bytes())
    manifest = {**case.manifest, "build_id": build_id}
    write_json(package / "build-manifest.json", manifest)
    output = package.with_name(build_id + "-setup")
    output.mkdir()
    (output / SETUP).write_bytes(b"MZ verified fixture")
    (output / "setup-build.log").write_text(f"PACKAGE_BUILD_ID={build_id}\n", encoding="utf-8")
    return package, manifest


@pytest.mark.parametrize("explicit", [False, True])
def test_standard_release_gates_published_upgrade_before_compiler(package_case, monkeypatch, explicit):
    case = package_case
    baseline, manifest = _published_baseline(case)
    evidence = {"status": "PASSED", "baseline": manifest["build_id"],
                "candidate": case.manifest["build_id"], "scenarios": ["sandbox", "assembled"]}

    def gate(root, old_package, old_manifest, package, new_manifest):
        assert (root, old_package, old_manifest, package, new_manifest) == (
            case.root, baseline, manifest, case.package, case.manifest)
        assert not case.calls and not case.output.exists()
        return evidence

    monkeypatch.setattr(setup, "verify_used_profile_upgrade", gate)
    result = invoke(case, upgrade_from=baseline if explicit else None)
    assert result["used_profile_upgrade"] == evidence
    assert json.loads((case.output / setup.RELEASE_RECEIPT).read_text(encoding="utf-8")) == result


def test_used_profile_gate_failure_prevents_publication(package_case, monkeypatch):
    case = package_case
    _published_baseline(case)

    def reject(*args):
        raise RuntimeError("SETUP_USED_PROFILE_UPGRADE_FAILED:sandbox:RESTORE")

    monkeypatch.setattr(setup, "verify_used_profile_upgrade", reject)
    with pytest.raises(RuntimeError, match="sandbox:RESTORE"):
        invoke(case)
    assert not case.calls and not case.output.exists()
    assert invoke(case, check_only=True)["status"] == "CHECKED"


@pytest.mark.parametrize("fault", [None, "bundle_directory", "lost_weixin_extension"])
def test_isolated_upgrade_gate_checks_recoverable_used_profiles(package_case, monkeypatch, fault):
    import shutil
    import sqlite3
    import verify_used_profile_upgrade as gate

    case = package_case
    baseline, manifest = _published_baseline(case)
    reference = "preassembly-backup-12345678-1234-4234-8234-123456789abc"
    frozen_commands = []
    extension = "personal-weixin/managed-runtime/test/channel-extension/sync-cursor.json"

    def run(command, *, cwd, env, **kwargs):
        directory = Path(cwd)
        mode = directory.name
        data = Path(env["AQ_NEXT_DATA_DIR"])
        assert data == directory / "data"
        for key in ("LOCALAPPDATA", "APPDATA", "USERPROFILE", "TEMP", "TMP"):
            assert Path(env[key]).parent == directory
        profile = data / "profile"
        frozen_commands.append((mode, command[1]))
        if command[1] == "-B":
            assert Path(command[3]) == directory / "install" and command[4] == mode
            names = ("personal-weixin/state.json", "personal-weixin/connection.json",
                     "local-sandbox-paper/ledger.json")
            if mode == "assembled":
                names += ("paper-account-assembly.json", extension)
            for name in names:
                path = profile / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("synthetic data", encoding="utf-8")
            if mode == "assembled":
                with closing(sqlite3.connect(profile / "paper.sqlite3")) as connection, connection:
                    connection.execute("CREATE TABLE ledger (cash INTEGER)")
                    connection.execute("INSERT INTO ledger VALUES (88000)")
            return SimpleNamespace(returncode=0)
        if command[1] == "--aqn-restore-preassembly-upgrade":
            assert command[-1] == reference and not profile.exists()
            shutil.copytree(data / "profile-before-restore", profile)
            if fault == "lost_weixin_extension" and mode == "assembled":
                (profile / extension).unlink()
            return SimpleNamespace(returncode=0)
        assert command[1] == "--aqn-internal-native-install"
        arguments = dict(zip(command[2::2], command[3::2]))
        package = Path(arguments["--package-directory"])
        target = Path(arguments["--install-directory"])
        assert Path(command[0]) == package / EXE
        assert package.name == ("new-package" if target.exists() else "old-package")
        receipt = {
            "build_id": arguments["--expected-build-id"],
            "sha256": arguments["--expected-executable-sha256"],
            "manifest_sha256": arguments["--expected-manifest-sha256"],
        }
        if target.exists():
            old = json.loads((target / "install-receipt.json").read_text(encoding="utf-8"))
            rollback = target.with_name("install.rollback-" + "a" * 32)
            target.rename(rollback)
            receipt["upgrade"] = {"previous_build_id": old["build_id"], "previous_sha256": old["sha256"],
                                  "rollback_directory": str(rollback), "pre_upgrade_profiles": [
                                      {"bundle_ref": reference}]}
            bundle = data / "preassembly-upgrade-backups" / reference
            bundle.parent.mkdir()
            if fault == "bundle_directory":
                bundle.mkdir()
            else:
                bundle.write_bytes(b"signed synthetic backup")
        shutil.copytree(package, target)
        write_json(target / "install-receipt.json", receipt)
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(gate.subprocess, "run", run)
    if fault:
        stage = "BACKUP_RECEIPT" if fault == "bundle_directory" else "RESTORED_PROFILE_CHANGED"
        with pytest.raises(gate.UpgradeGateError, match=stage):
            gate.verify_used_profile_upgrade(case.root, baseline, manifest, case.package, case.manifest)
    else:
        result = gate.verify_used_profile_upgrade(case.root, baseline, manifest, case.package, case.manifest)
        assert result["status"] == "PASSED"
        assert [item["scenario"] for item in result["scenarios"]] == ["sandbox", "assembled"]
        assert len(frozen_commands) == 8
