"""Static Setup input/routing checks; no ISCC, build, or installer is executed.

The deliberately small preprocessor below evaluates only the directives used by
the Setup input boundary. It checks selected file paths and conditional payloads,
not Inno compilation or native install/uninstall behavior.
"""
from __future__ import annotations

from pathlib import Path, PureWindowsPath
import re

import pytest


ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "packaging/setup/quantvista_setup.iss").read_text(encoding="utf-8")
EXE = "QuantVista-Simulation-x64.exe"
REQUIRED_FILES = (EXE, "TRADINGAGENTS-LICENSE.txt", "build-manifest.json")


class RejectedInput(ValueError):
    pass


def preprocess(defines: dict[str, str], package_files: set[str]) -> str:
    """Evaluate the current input declarations with fake selected-package files.

    ISPP defaults to Pascal string literals, so backslashes are literal. Unknown
    syntax fails here rather than silently giving it guessed compiler behavior.
    """
    values = dict(defines)
    existing = {str(PureWindowsPath(path)) for path in package_files}
    active = [True]
    branch_stack = []
    output = []

    def expression(text: str) -> str:
        tokens = re.findall(r'"[^"]*"|[A-Za-z][A-Za-z0-9_]*|\+', text)
        assert "".join(tokens) == re.sub(r"\s+(?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", "", text), text
        assert len(tokens) % 2 == 1 and all(token == "+" for token in tokens[1::2]), text
        return "".join(token[1:-1] if token.startswith('"') else values[token] for token in tokens[::2])

    for raw in SOURCE.splitlines():
        line = raw.strip()
        if line.startswith(("#ifdef ", "#ifndef ")):
            directive, name = line.split(maxsplit=1)
            condition = name in values
            if directive == "#ifndef":
                condition = not condition
            branch_stack.append((active[-1], condition, False))
            active.append(active[-1] and condition)
        elif line.startswith("#if "):
            match = re.fullmatch(r"#if (!?)FileExists\((.*)\)", line)
            assert match, line
            present = str(PureWindowsPath(expression(match[2]))) in existing if active[-1] else False
            condition = not present if match[1] else present
            branch_stack.append((active[-1], condition, False))
            active.append(active[-1] and condition)
        elif line == "#else":
            assert branch_stack and not branch_stack[-1][2]
            parent, condition, _seen_else = branch_stack[-1]
            branch_stack[-1] = (parent, condition, True)
            active[-1] = parent and not condition
        elif line == "#endif":
            assert len(active) > 1
            active.pop()
            assert branch_stack
            branch_stack.pop()
        elif line.startswith("#define "):
            if active[-1]:
                _, name, *value = line.split(maxsplit=2)
                values[name] = expression(value[0]) if value else ""
        elif line.startswith("#error "):
            if active[-1]:
                raise RejectedInput(line.removeprefix("#error "))
        elif line.startswith("#"):
            raise AssertionError(f"Unsupported static preprocessor directive: {line}")
        elif active[-1]:
            output.append(re.sub(r"\{#([A-Za-z][A-Za-z0-9_]*)\}", lambda m: values[m[1]], raw))
    assert len(active) == 1
    assert not branch_stack
    return "\n".join(output)


def inputs(
    package: str = r"D:\selected packages\current development",
    *,
    environment_sha256: str = "ABSENT",
) -> dict[str, str]:
    return {
        "MyPackageDirectory": package,
        "MyOutputDirectory": r"D:\explicit setup output",
        "MyAppVersion": "0.4.0-dev.20261026",
        "MyPackageBuildId": "verified-build-001",
        "MyPackageSha256": "a" * 64,
        "MyPackageManifestSha256": "b" * 64,
        "MyPackageLicenseSha256": "c" * 64,
        "MyPackageEnvironmentSha256": environment_sha256,
    }


def package_paths(defines: dict[str, str], names=REQUIRED_FILES) -> set[str]:
    return {str(PureWindowsPath(defines["MyPackageDirectory"]) / name) for name in names}


def section(script: str, name: str) -> str:
    return script.split(f"[{name}]", 1)[1].split("\n[", 1)[0]


def test_qa_setup_exposes_verified_build_without_changing_installer_identity():
    defines = inputs()
    standard = section(preprocess(defines, package_paths(defines)), "Setup")
    qa_defines = {
        **defines, "MyQaPackage": "1", "MyQaRuntimeHookSha256": "e" * 64,
    }
    qa_files = package_paths(qa_defines, (*REQUIRED_FILES, "qa-runtime-hook.py"))
    qa = section(preprocess(qa_defines, qa_files), "Setup")

    assert f"AppVersion={defines['MyAppVersion']}" in standard
    assert f"AppVersion={defines['MyAppVersion']}" in qa
    assert "AppId={{8F4C2A61-9D3B-4E57-AC12-7B31D40A55E2}}" in standard
    assert "AppId={{48B7E461-2D6F-4F98-AC14-53B5B7D02469}}" in qa
    assert "VersionInfoProductTextVersion=" not in standard
    assert defines["MyPackageBuildId"] not in standard
    assert f"VersionInfoProductTextVersion=QA {defines['MyPackageBuildId']} / {defines['MyAppVersion']}" in qa
    assert f"UninstallDisplayName=QuantVista QA Simulation [{defines['MyPackageBuildId']}]" in qa


@pytest.mark.parametrize("missing", ["MyPackageDirectory", "MyOutputDirectory", "MyAppVersion",
                                     "MyPackageBuildId", "MyPackageSha256", "MyPackageManifestSha256",
                                     "MyPackageLicenseSha256", "MyPackageEnvironmentSha256"])
def test_setup_requires_each_explicit_input_even_with_a_legacy_build_id(missing):
    defines = inputs()
    files = package_paths(defines)
    del defines[missing]
    defines["MyBuildId"] = "existing-history-is-not-a-selection"
    with pytest.raises(RejectedInput, match=missing):
        preprocess(defines, files)


@pytest.mark.parametrize("missing", REQUIRED_FILES)
def test_setup_rejects_a_missing_required_file_in_the_selected_package(missing):
    defines = inputs()
    files = package_paths(defines, [name for name in REQUIRED_FILES if name != missing])
    with pytest.raises(RejectedInput, match=re.escape(missing)):
        preprocess(defines, files)


@pytest.mark.parametrize("package", [r"D:\selected packages\current development", r"D:\dist\formal-history-20260919"])
@pytest.mark.parametrize("has_environment", [False, True])
def test_selected_development_or_formal_package_controls_payload_and_output(package, has_environment):
    defines = inputs(package, environment_sha256=("d" * 64 if has_environment else "ABSENT"))
    names = (*REQUIRED_FILES, "environment.txt") if has_environment else REQUIRED_FILES
    script = preprocess(defines, package_paths(defines, names))
    file_lines = [line for line in section(script, "Files").splitlines() if line.startswith("Source:")]
    selected_sources = [re.search(r'Source: "([^"]+)"', line)[1] for line in file_lines]
    assert selected_sources == [str(PureWindowsPath(package) / name) for name in names]
    assert f"OutputDir={defines['MyOutputDirectory']}" in section(script, "Setup")
    assert f"AppVersion={defines['MyAppVersion']}" in section(script, "Setup")
    assert ("ExtractTemporaryFile('environment.txt');" in script) is has_environment
    assert "MyBuildId" not in SOURCE
    assert r"..\..\dist" not in SOURCE
    for line in file_lines:
        assert re.search(r"Flags: dontcopy\s*$", line), line
        assert "DestDir:" not in line and "ignoreversion" not in line


def test_both_install_modes_use_the_native_candidate_entry_and_propagate_failure():
    script = preprocess(inputs(), package_paths(inputs()))
    code = section(script, "Code")
    before_extract = code.split("function PrepareToInstall", 1)[1].split("  try", 1)[0]
    # The sole early exit is the completed-package retry guard. Fresh installs
    # may not return early and then fall back to unprotected Inno copying.
    assert before_extract.count("Exit;") == 1
    assert "if PackagePrepared then" in before_extract
    assert "PreparedInstallDirectory <> ExpandConstant('{app}')" in before_extract
    assert "IsUpgrade := FileExists(ExpandConstant('{app}\\" + EXE + "'));" in before_extract
    for name in REQUIRED_FILES:
        assert f"ExtractTemporaryFile('{name}');" in code
    assert f"ExpandConstant('{{tmp}}\\{EXE}')" in code
    assert "--aqn-internal-native-install" in code
    assert "--expected-environment-sha256" in code and "--expected-license-sha256" in code
    assert "install_portable.ps1" not in code
    assert "PowerShellPath" not in code and "ExecutionPolicy" not in code
    assert "Windows PowerShell" not in code
    assert "已提取的包内安装程序" in code
    assert "Exec(InstallerExe, Arguments" in code
    assert "ewWaitUntilTerminated, ResultCode" in code
    failure = code.split("if ResultCode <> 0 then", 1)[1].split("PackagePrepared := True;", 1)[0]
    assert "Result :=" in failure and "Exit;" in failure
    assert "Set-ExecutionPolicy" not in code


def test_setup_failure_support_distinguishes_start_failure_and_exit_with_safe_fallback():
    code = section(preprocess(inputs(), package_paths(inputs())), "Code")
    start_failure = code.split("if not Exec(", 1)[1].split("if ResultCode <> 0 then", 1)[0]
    assert "SETUP_PROCESS_START_FAILED" in start_failure
    assert "IntToStr(ResultCode), 'NOT_STARTED', 'native_receipt=NOT_EXPECTED'" in start_failure
    exit_failure = code.split("if ResultCode <> 0 then", 1)[1].split("PackagePrepared := True;", 1)[0]
    assert "'NONE', IntToStr(ResultCode), ReadNativeSupport(SupportResultFile, ResultCode)" in exit_failure
    assert "SETUP_NATIVE_EXIT_NONZERO" in exit_failure
    assert "{localappdata}\\QuantVista-Setup\\Diagnostics" in code
    assert "CopyFile(TemporaryFile, SupportFile, True)" in code
    assert "SETUP_SUPPORT_WRITE_FAILED" in code
    assert "native_receipt=MISSING" in code and "native_receipt=INVALID" in code
    assert "Size > 3072" in code and "GetArrayLength(Lines) <> 12" in code
    assert "ExecAndLogOutput" not in code and "ExecAndCaptureOutput" not in code
    assert "GetExceptionMessage" not in code


def test_setup_checks_bound_candidate_bytes_before_launch_and_rejects_identity_mismatch():
    defines = inputs()
    code = section(preprocess(defines, package_paths(defines)), "Code")
    prepare = code.split("function PrepareToInstall", 1)[1]
    assert prepare.index("GetSHA256OfFile") < prepare.index("if not Exec(")
    assert "SETUP_PACKAGE_IDENTITY_MISMATCH" in prepare
    for field, value in (("candidate_build_id", defines["MyPackageBuildId"]),
                         ("candidate_sha256", defines["MyPackageSha256"]),
                         ("candidate_manifest_sha256", defines["MyPackageManifestSha256"])):
        assert f"{field}={value}" in code
    assert f"candidate_environment_sha256={defines['MyPackageEnvironmentSha256']}" in code
    assert "native_receipt=IDENTITY_MISMATCH" in code
    assert "if SupportResultFile <> '' then" in prepare
    assert "SupportResultFile := '';" in prepare
    assert "' --support-result-file \"'" in prepare
    assert "ParamStr" not in code and "{param:" not in code


def test_uninstall_removes_only_package_files_and_preserves_normal_setup_integration():
    script = preprocess(inputs(), package_paths(inputs()))
    setup = section(script, "Setup")
    assert "CloseApplications=no" in setup and "RestartApplications=no" in setup
    assert "PrivilegesRequired=lowest" in setup
    deletes = [line for line in section(script, "UninstallDelete").splitlines() if line.startswith("Type:")]
    assert set(deletes) == {
        'Type: files; Name: "{app}\\' + name + '"'
        for name in (*REQUIRED_FILES, "environment.txt", "install-receipt.json")
    }
    assert 'Filename: "{uninstallexe}"' in section(script, "Icons")
    assert "Tasks: desktopicon" in section(script, "Icons")
    assert "nowait postinstall skipifsilent" in section(script, "Run")
