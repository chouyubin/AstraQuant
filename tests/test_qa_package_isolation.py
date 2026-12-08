from __future__ import annotations

import hashlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile

import pytest


ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(ROOT / "packaging"))


def _load_runtime_hook():
    path = ROOT / "packaging" / "qa_runtime_hook.py"
    spec = importlib.util.spec_from_file_location("aq_qa_runtime_hook_test", path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def qa_hook(monkeypatch):
    monkeypatch.setattr(tempfile, "tempdir", None)
    monkeypatch.delenv("AQ_NEXT_DATA_DIR", raising=False)
    monkeypatch.delenv("AQN_QA_DATA_ROOT", raising=False)
    monkeypatch.delenv("AQN_QA_PACKAGE", raising=False)
    return _load_runtime_hook()


def _local_app_data(tmp_path: Path) -> Path:
    local = tmp_path / "Local"
    local.mkdir()
    return local


def _configure(qa_hook, monkeypatch, local: Path, *, argv=(), executable=None):
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    return qa_hook.configure_qa_runtime(
        argv=argv,
        executable=executable or local / qa_hook.EXE_NAME,
    )


def test_qa_default_root_and_no_argument_frozen_resolution(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)

    from aq_next.runtime_paths import profile_dir, user_data_dir

    assert layout.data_root == local / "AstraQuant-Next-QA"
    assert user_data_dir() == layout.data_root
    assert profile_dir() == layout.data_root / "profile"
    assert Path(os.environ["TEMP"]) == layout.temp_root
    assert Path(os.environ["TMP"]) == layout.temp_root
    assert layout.temp_root.is_dir()
    assert not qa_hook._overlap(layout.data_root, layout.install_root)

    child_env = os.environ.copy()
    child_env["LOCALAPPDATA"] = str(local)
    child_env.pop("AQ_NEXT_DATA_DIR", None)
    child_env.pop("AQN_QA_DATA_ROOT", None)
    child_env["PYTHONPATH"] = str(ROOT / "src")
    hook_path = ROOT / "packaging" / "qa_runtime_hook.py"
    script = (
        "import os, runpy, sys; "
        "sys.frozen=True; sys._MEIPASS='qa-test-extraction'; "
        "sys.argv=['QuantVista-Simulation-x64.exe']; "
        f"runpy.run_path({str(hook_path)!r}, run_name='pyi_rth_qa_runtime_hook'); "
        "print(os.environ['AQ_NEXT_DATA_DIR'])"
    )
    result = subprocess.run(
        [sys.executable, "-B", "-c", script], cwd=ROOT, env=child_env,
        capture_output=True, text=True, check=False,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == str(layout.data_root)


def test_qa_hook_marks_the_configured_process_for_qa_only_diagnostics(
    tmp_path, monkeypatch, qa_hook,
):
    local = _local_app_data(tmp_path)
    monkeypatch.setattr(sys, "_aqn_qa_package", False, raising=False)
    monkeypatch.setattr(sys, "_aqn_qa_startup_diagnostic", None, raising=False)
    environment = {"LOCALAPPDATA": str(local)}

    layout = qa_hook._activate_qa_runtime(
        environ=environment, argv=(), executable=local / qa_hook.EXE_NAME,
    )

    assert sys._aqn_qa_package is True
    assert callable(sys._aqn_qa_startup_diagnostic)
    assert environment[qa_hook.QA_DATA_ROOT_MARKER] == str(layout.data_root)
    assert environment[qa_hook.QA_PACKAGE_MARKER] == "1"


def test_qa_startup_diagnostic_redacts_exception_text_and_external_paths(
    tmp_path, monkeypatch, qa_hook,
):
    local = _local_app_data(tmp_path)
    monkeypatch.setattr(sys, "_aqn_qa_package", False, raising=False)
    monkeypatch.setattr(sys, "_aqn_qa_startup_diagnostic", None, raising=False)
    layout = qa_hook._activate_qa_runtime(
        environ={"LOCALAPPDATA": str(local)}, argv=(), executable=local / qa_hook.EXE_NAME,
    )
    external_resource = tmp_path / "outside" / "private-resource.dll"
    missing = FileNotFoundError(2, "private path and API_KEY=private", str(external_resource))
    missing.winerror = 2
    try:
        raise missing
    except FileNotFoundError as cause:
        try:
            raise RuntimeError("API_KEY=secret-value token=private-token") from cause
        except RuntimeError as error:
            sys._aqn_qa_startup_diagnostic(
                "exception", phase="webview_preflight", error=error,
            )

    log_path = layout.data_root / "logs" / "desktop-startup-diagnostic.jsonl"
    records = [json.loads(line) for line in log_path.read_text(encoding="utf-8").splitlines()]
    record = records[-1]
    serialized = json.dumps(record)
    assert "API_KEY" not in serialized
    assert "secret-value" not in serialized
    assert "private-token" not in serialized
    assert str(external_resource.parent) not in serialized
    assert record["missing_resource"] == {
        "basename": "private-resource.dll", "boundary": "OUTSIDE_QA",
    }
    assert record["exceptions"] == [
        {"class": "RuntimeError", "winerror": None},
        {"class": "FileNotFoundError", "winerror": 2},
    ]
    assert record["stack"]
    assert all("private-resource.dll" not in frame for frame in record["stack"])

    allowed_resource = layout.install_root / "WebView2Loader.dll"
    missing_allowed = FileNotFoundError(2, "missing", str(allowed_resource))
    sys._aqn_qa_startup_diagnostic(
        "exception", phase="webview_preflight", error=missing_allowed,
    )
    in_root = json.loads(log_path.read_text(encoding="utf-8").splitlines()[-1])
    assert in_root["missing_resource"] == {
        "path": str(allowed_resource), "boundary": "QA_INSTALL",
    }


@pytest.mark.parametrize("argv", [
    ("--profile-r", "C:\\outside\\profile"),
    ("--validation-sess", "C:\\outside\\session"),
    ("--not-supported", "value"),
    ("--aqn-internal-native-ins",),
])
def test_qa_argument_abbreviations_and_unknown_options_fail_before_path_use(
    tmp_path, monkeypatch, qa_hook, argv,
):
    local = _local_app_data(tmp_path)
    monkeypatch.setenv("LOCALAPPDATA", str(local))

    with pytest.raises(qa_hook.QAIsolationError, match="QA_ARGUMENTS_REJECTED"):
        qa_hook.configure_qa_runtime(argv=argv, executable=local / qa_hook.EXE_NAME)

    assert not (local / qa_hook.QA_DATA_DIRECTORY).exists()
    assert "AQ_NEXT_DATA_DIR" not in os.environ


@pytest.mark.parametrize("option", [
    "--profile-root", "--validation-session", "--personal-local-services-root",
])
def test_qa_main_accepts_exact_supported_path_options(tmp_path, monkeypatch, qa_hook, option):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    path = layout.data_root / option.removeprefix("--")
    path.mkdir()

    child_layout = qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=(option, str(path)), executable=local / qa_hook.EXE_NAME,
    )

    assert child_layout.data_root == layout.data_root


WORKER_CALLS = (
    ("--aqn-internal-sina-minute-worker", "sina_minute_worker.py"),
    ("--aqn-internal-eastmoney-catalog-worker", "eastmoney_catalog.py"),
    ("--aqn-internal-official-ashare-directory-worker", "official_ashare_directory.py"),
    ("--aqn-internal-trading-calendar-worker", "trading_calendar.py"),
)


@pytest.mark.parametrize(("command", "module_name"), WORKER_CALLS)
def test_qa_worker_argv_is_exact_two_scoped_file_leaves(
    tmp_path, monkeypatch, qa_hook, command, module_name,
):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    work = layout.data_root / "worker-files"
    work.mkdir()
    request_path = work / "request.json"
    request_path.write_text("{}", encoding="utf-8")
    result_path = work / "result.json"
    argv = (command, str(request_path), str(result_path))
    worker_source = (ROOT / "src" / "aq_next" / "data" / module_name).read_text(encoding="utf-8")
    worker_match = re.search(
        r"def worker_main\(argv: list\[str\]\).*?(?=\n(?:def |__all__|$))",
        worker_source, re.DOTALL,
    )
    assert worker_match is not None and "if len(argv) != 2:" in worker_match.group(0)
    assert len(argv[1:]) == 2
    assert command in (ROOT / "src" / "aq_next" / "desktop.py").read_text(encoding="utf-8")
    assert "str(request_path), str(result_path)" in worker_source

    assert qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=argv, executable=local / qa_hook.EXE_NAME,
    ).data_root == layout.data_root
    result_path.write_text("{}", encoding="utf-8")
    assert qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=argv, executable=local / qa_hook.EXE_NAME,
    ).data_root == layout.data_root


def test_qa_worker_request_and_response_file_leaf_rejections(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    work = layout.data_root / "worker-files"
    work.mkdir()
    command = WORKER_CALLS[0][0]
    request = work / "request.json"
    output = work / "result.json"

    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_FILE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=(command, str(request), str(output)),
            executable=local / qa_hook.EXE_NAME,
        )

    request.mkdir()
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_FILE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=(command, str(request), str(output)),
            executable=local / qa_hook.EXE_NAME,
        )
    request.rmdir()
    request.write_text("{}", encoding="utf-8")

    foreign = local / "AstraQuant-Next" / "profile" / "result.json"
    foreign.parent.mkdir(parents=True)
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_PATH_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=(command, str(request), str(foreign)),
            executable=local / qa_hook.EXE_NAME,
        )

    target = work / "target.json"
    target.write_text("{}", encoding="utf-8")
    link = work / "result-link.json"
    try:
        link.symlink_to(target)
    except (OSError, NotImplementedError) as exc:
        pytest.skip("Windows file symlink creation is unavailable: " + type(exc).__name__)
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_FILE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=(command, str(request), str(link)),
            executable=local / qa_hook.EXE_NAME,
        )

    real_parent = work / "real-parent"
    real_parent.mkdir()
    (real_parent / "request.json").write_text("{}", encoding="utf-8")
    linked_parent = work / "linked-parent"
    try:
        linked_parent.symlink_to(real_parent, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip("Windows directory symlink creation is unavailable: " + type(exc).__name__)
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_FILE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(),
            argv=(command, str(linked_parent / "request.json"), str(output)),
            executable=local / qa_hook.EXE_NAME,
        )


def test_qa_technical_review_report_is_file_and_evidence_root_is_directory(
    tmp_path, monkeypatch, qa_hook,
):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    profile = layout.data_root / "profile"
    profile.mkdir()
    report = layout.data_root / "review" / "report.json"
    report.parent.mkdir()
    report.write_text("{}", encoding="utf-8")
    evidence = layout.data_root / "evidence"
    evidence.mkdir()
    args = (
        "--aqn-internal-record-technical-review", "--profile-root", str(profile),
        "--review-report", str(report), "--evidence-root", str(evidence),
    )

    assert qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=args, executable=local / qa_hook.EXE_NAME,
    ).data_root == layout.data_root

    report.unlink()
    report.mkdir()
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_FILE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=args, executable=local / qa_hook.EXE_NAME,
        )


def test_qa_startup_failure_logs_safe_reason_without_modal_dialog(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    monkeypatch.setattr(sys, "stderr", None)

    with pytest.raises(SystemExit) as caught:
        qa_hook._startup_failure(qa_hook.QAIsolationError("QA_ARGUMENTS_REJECTED"))

    assert caught.value.code == 78
    log = local / qa_hook.QA_DATA_DIRECTORY / "logs" / "qa-startup-errors.log"
    assert log.read_text(encoding="ascii") == "QA_ISOLATION_FATAL=QA_ARGUMENTS_REJECTED\n"
    assert "MessageBoxW" not in inspect.getsource(qa_hook._startup_failure)


@pytest.mark.parametrize("override_kind", ["standard-root", "malformed"])
def test_qa_root_rejects_foreign_and_malformed_overrides(
    tmp_path, monkeypatch, qa_hook, override_kind,
):
    local = _local_app_data(tmp_path)
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    if override_kind == "standard-root":
        override = local / "AstraQuant-Next"
        expected_code = "QA_DATA_OVERRIDE_REJECTED"
    else:
        override = r"..\AstraQuant-Next"
        expected_code = "QA_DATA_OVERRIDE_MALFORMED"
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(override))

    with pytest.raises(qa_hook.QAIsolationError, match=expected_code):
        qa_hook.configure_qa_runtime(argv=(), executable=local / qa_hook.EXE_NAME)

    assert os.environ["AQ_NEXT_DATA_DIR"] == str(override)
    assert not (local / qa_hook.QA_DATA_DIRECTORY).exists()


def test_qa_profile_and_background_helper_paths_stay_scoped(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    profile = layout.data_root / "profiles" / ("profile-" + "a" * 32)

    monkeypatch.setattr(sys, "frozen", True, raising=False)
    monkeypatch.setattr(sys, "executable", str(local / qa_hook.EXE_NAME))
    from aq_next.desktop import _host_launch_command

    command = _host_launch_command(profile)
    assert command == [str(local / qa_hook.EXE_NAME), "--profile-root", str(profile)]
    child_layout = qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=command[1:], executable=command[0],
    )
    assert child_layout.data_root == layout.data_root
    assert child_layout.temp_root == layout.temp_root

    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_PATH_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(),
            argv=("--profile-root", str(local / "AstraQuant-Next" / "profile")),
            executable=command[0],
        )


def test_qa_profile_root_rejects_traversal_and_symlink_escape(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    traversal = layout.data_root / ".." / "AstraQuant-Next" / "profile"
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_PATH_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=("--profile-root", str(traversal)),
            executable=local / qa_hook.EXE_NAME,
        )

    target = local / "AstraQuant-Next" / "profile"
    target.mkdir(parents=True)
    link = layout.data_root / "profile-link"
    try:
        link.symlink_to(target, target_is_directory=True)
    except (OSError, NotImplementedError) as exc:
        pytest.skip("Windows directory symlink creation is unavailable: " + type(exc).__name__)
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_PATH_REPARSE_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=("--profile-root", str(link)),
            executable=local / qa_hook.EXE_NAME,
        )


def test_qa_installer_and_upgrade_helpers_are_confined(tmp_path, monkeypatch, qa_hook):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    package = tmp_path / "setup-stage"
    package.mkdir()
    support_result = layout.temp_root / ".aqn-install-support-test.json"
    args = (
        "--aqn-internal-native-install", "--package-directory", str(package),
        "--install-directory", str(layout.install_root),
        "--expected-build-id", "qa-build-contract",
        "--expected-manifest-sha256", "a" * 64,
        "--expected-executable-sha256", "b" * 64,
        "--expected-license-sha256", "c" * 64,
        "--expected-environment-sha256", "d" * 64,
        "--qa-package", "--support-result-file", str(support_result),
    )
    assert len(args) == 18
    assert qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=args, executable=package / qa_hook.EXE_NAME,
    ).install_root == layout.install_root

    foreign_args = tuple(
        str(package / ".aqn-install-support-test.json")
        if value == str(support_result) else value
        for value in args
    )
    with pytest.raises(qa_hook.QAIsolationError, match="QA_HELPER_PATH_REJECTED"):
        qa_hook.configure_qa_runtime(
            environ=os.environ.copy(), argv=foreign_args,
            executable=package / qa_hook.EXE_NAME,
        )

    stage = layout.install_root.parent / (".QuantVista-QA.upgrade-" + "b" * 32)
    stage.mkdir(parents=True)
    result_path = stage / (".aqn-upgrade-" + "c" * 32 + ".json")
    upgrade_args = ("--aqn-internal-prepare-upgrade", "--result-file", str(result_path))
    assert qa_hook.configure_qa_runtime(
        environ=os.environ.copy(), argv=upgrade_args,
        executable=stage / qa_hook.EXE_NAME,
    ).data_root == layout.data_root


def test_inno_qa_support_result_parent_matches_python_layout_and_helper_contract(
    tmp_path, monkeypatch,
):
    from aq_next.native_installer import _validate_support_result_path
    qa_hook = _load_runtime_hook()
    recipe = (ROOT / "packaging" / "setup" / "quantvista_setup.iss").read_text(encoding="utf-8")
    local = tmp_path / "Local"
    local.mkdir()
    layout = qa_hook.QARootLayout(local)
    support_match = re.search(
        r"SupportResultFile := ExpandConstant\('\{localappdata\}([^']+)'\);", recipe,
    )
    assert support_match is not None
    relative = support_match.group(1).strip("\\/")
    inno_support_parent = local.joinpath(*relative.replace("/", "\\").split("\\"))
    assert inno_support_parent == layout.temp_root
    assert "SupportResultFile := GenerateUniqueName(SupportResultFile, '.aqn-install-support');" in recipe
    assert 'Arguments := Arguments + \' --support-result-file "\' + SupportResultFile + \'"\';' in recipe

    command_start = recipe.index("Arguments := '--aqn-internal-native-install")
    command_end = recipe.index("if not Exec(", command_start)
    command_contract = recipe[command_start:command_end]
    assert re.findall(r"--[A-Za-z0-9-]+", command_contract) == [
        "--aqn-internal-native-install", "--package-directory", "--install-directory",
        "--expected-build-id", "--expected-manifest-sha256",
        "--expected-executable-sha256", "--expected-license-sha256",
        "--expected-environment-sha256", "--qa-package", "--support-result-file",
    ]

    from aq_next import native_installer
    package = tmp_path / "package"
    package.mkdir()
    layout.temp_root.mkdir(parents=True)
    standard_support = package / "standard-support.txt"
    qa_support = layout.temp_root / "qa-support.txt"
    native_installer._validate_support_result_path(standard_support, package, qa_package=False)
    monkeypatch.setenv("LOCALAPPDATA", str(local))
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(layout.data_root))
    monkeypatch.setenv("AQN_QA_DATA_ROOT", str(layout.data_root))
    monkeypatch.setenv("AQN_QA_PACKAGE", "1")
    native_installer._validate_support_result_path(qa_support, package, qa_package=True)
    with pytest.raises(SystemExit) as caught:
        native_installer._validate_support_result_path(standard_support, package, qa_package=True)
    assert caught.value.code == 2
    with pytest.raises(SystemExit) as caught:
        native_installer._validate_support_result_path(qa_support, package, qa_package=False)
    assert caught.value.code == 2
    monkeypatch.setenv("AQ_NEXT_DATA_DIR", str(local / "AstraQuant-Next"))
    with pytest.raises(SystemExit) as caught:
        native_installer._validate_support_result_path(qa_support, package, qa_package=True)
    assert caught.value.code == 2


def test_qa_backup_scan_and_provider_secret_targets_use_only_qa_profile(
    tmp_path, monkeypatch, qa_hook,
):
    local = _local_app_data(tmp_path)
    layout = _configure(qa_hook, monkeypatch, local)
    qa_profile = layout.data_root / "profile"
    qa_profile.mkdir(parents=True)
    standard_profile = local / "AstraQuant-Next" / "profile"
    standard_profile.mkdir(parents=True)

    from aq_next.desktop import _upgrade_profiles
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.mcp_config import McpServerConfigStore
    from aq_next.providers.settings import LLMSettingsStore

    assert _upgrade_profiles([]) == [qa_profile]
    lease = ProfileLease.acquire(qa_profile)
    try:
        llm = LLMSettingsStore(qa_profile, profile_lease=lease)
        mcp = McpServerConfigStore(qa_profile, profile_lease=lease)
        for path in (llm.settings_path, llm.secrets_path, mcp.config_path, mcp.secrets_path):
            assert Path(path).is_relative_to(layout.data_root)
        assert llm.secrets_path.name == "secrets.dpapi"
        assert mcp.secrets_path.name == "mcp-secrets.dpapi"
    finally:
        lease.close()


def test_setup_builder_separates_qa_manifest_from_standard(tmp_path, monkeypatch):
    import build_setup

    package = tmp_path / "dist" / "qa-case" / "payload"
    package.mkdir(parents=True)
    executable = b"MZ" + b"qa-payload"
    license_bytes = b"license"
    hook_bytes = (ROOT / "packaging" / "qa_runtime_hook.py").read_bytes()
    (package / build_setup.EXE).write_bytes(executable)
    (package / build_setup.source.LICENSE_OUTPUT).write_bytes(license_bytes)
    (package / build_setup.QA_RUNTIME_HOOK).write_bytes(hook_bytes)
    manifest = {
        "source_origin": "GIT_COMMIT",
        "source_manifest_sha256": "1" * 64,
        "release_manifest_path": build_setup.source.RELEASE_MANIFEST.as_posix(),
        "release_manifest_sha256": "2" * 64,
        "status": "COMPLETE",
        "package_flavor": "QA",
        "executable": build_setup.EXE,
        "sha256": hashlib.sha256(executable).hexdigest(),
        "git_head": "a" * 40,
        "build_id": "qa-isolation-test",
        "companions": [{
            "path": build_setup.source.LICENSE_OUTPUT,
            "source_path": build_setup.source.LICENSE_PATH.as_posix(),
            "sha256": hashlib.sha256(license_bytes).hexdigest(),
        }],
        "qa_runtime_hook": {
            "path": build_setup.QA_RUNTIME_HOOK,
            "sha256": hashlib.sha256(hook_bytes).hexdigest(),
            "archive_member": build_setup.QA_HOOK_MEMBER,
            "data_root": build_setup.QA_DATA_ROOT,
            "install_root": build_setup.QA_INSTALL_ROOT,
        },
    }
    (package / "build-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    with pytest.raises(build_setup.SetupError, match="SETUP_PACKAGE_FLAVOR_MISMATCH"):
        build_setup._validate_package(tmp_path, package, prepared=False)
    assert build_setup._validate_package(tmp_path, package, prepared=False, qa=True) == manifest
    manifest["release_manifest_sha256"] = None
    (package / "build-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(build_setup.SetupError, match="SETUP_PACKAGE_INVALID"):
        build_setup._validate_package(tmp_path, package, prepared=False, qa=True)


def test_qa_setup_archive_check_only_requires_hook_and_runtime_assets(monkeypatch, tmp_path):
    import build_setup
    import verify_frozen_archive

    calls = []

    def verify(executable, **kwargs):
        calls.append((executable, kwargs))

    monkeypatch.setattr(verify_frozen_archive, "verify", verify)
    executable = tmp_path / "qa.exe"
    build_setup._verify_qa_runtime_hook(executable)

    assert calls == [(
        executable,
        {
            "archive_only": True,
            "require_qa_runtime_hook": True,
        },
    )]

def test_qa_setup_identity_and_release_defaults_are_distinct():
    recipe = (ROOT / "packaging" / "setup" / "quantvista_setup.iss").read_text(encoding="utf-8")
    build_script = (ROOT / "packaging" / "build_windows.ps1").read_text(encoding="utf-8")

    assert "AppId={{8F4C2A61-9D3B-4E57-AC12-7B31D40A55E2}}" in recipe
    assert "AppId={{48B7E461-2D6F-4F98-AC14-53B5B7D02469}}" in recipe
    assert "DefaultDirName={userappdata}\\QuantVista" in recipe
    assert "DefaultDirName={localappdata}\\Programs\\QuantVista-QA" in recipe
    assert "DisableDirPage=yes" in recipe
    assert "{userprograms}\\QuantVista QA\\{#MyAppName}" in recipe
    assert "{localappdata}\\AstraQuant-Next-QA\\setup\\Diagnostics" in recipe
    assert "{localappdata}\\AstraQuant-Next-QA\\temp" in recipe
    assert re.search(
        r"#ifndef MyQaPackage\s+\[Run\]\s+Filename:.*?\r?\n#endif",
        recipe,
        re.DOTALL,
    )
    assert "if ($QA)" in build_script and "--runtime-hook" in build_script
    assert "OutputBaseFilename=QuantVista-Setup-x64" in recipe
    assert "OutputBaseFilename=QuantVista-QA-Setup-x64" in recipe
