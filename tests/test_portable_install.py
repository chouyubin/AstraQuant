import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "packaging" / "install_portable.ps1"
DESKTOP_SHELL = (
    str(Path(os.environ["SystemRoot"]) / "System32" / "WindowsPowerShell" / "v1.0" / "powershell.exe")
    if os.name == "nt" else shutil.which("powershell")
)
SHELL = shutil.which("pwsh") or DESKTOP_SHELL
SHELLS = tuple(dict.fromkeys(
    found for found in (shutil.which("pwsh"), DESKTOP_SHELL) if found
)) or (None,)


@pytest.fixture(params=SHELLS, autouse=True, ids=lambda value: Path(value).stem if value else "unavailable")
def powershell_runtime(request, monkeypatch):
    monkeypatch.setitem(globals(), "SHELL", request.param)


def _write_package(root: Path, exe_bytes: bytes = b"portable fake executable bytes") -> tuple[Path, str]:
    root.mkdir()
    digest = hashlib.sha256(exe_bytes).hexdigest().upper()
    (root / "QuantVista-Simulation-x64.exe").write_bytes(exe_bytes)
    (root / "build-manifest.json").write_text(
        json.dumps(
            {
                "build_id": "test-build-001",
                "git_head": "868dc87ce4017f53c47fc5861f2d6fa7d585370c",
                "executable": "QuantVista-Simulation-x64.exe",
                "sha256": digest,
                "user_paper_uat": "NOT_READY",
            }
        ),
        encoding="utf-8",
    )
    (root / "environment.txt").write_text("pytest==test\n", encoding="utf-8")
    return root, digest


def _run_powershell(arguments: list[str], *, result_directory: Path,
                    cwd: Path | None = None, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    if SHELL is None:
        pytest.skip("PowerShell is unavailable")
    command = [SHELL, "-NoLogo", "-NoProfile", "-NonInteractive", *arguments]
    result = subprocess.run(
        command,
        capture_output=True,
        check=False,
        cwd=cwd or ROOT,
        env=env,
        timeout=30,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    evidence = Path(tempfile.mkdtemp(prefix="powershell-", dir=result_directory))
    (evidence / "stdout.bin").write_bytes(result.stdout)
    (evidence / "stderr.bin").write_bytes(result.stderr)
    (evidence / "process.json").write_text(json.dumps({
        "command": command, "cwd": str(cwd or ROOT), "returncode": result.returncode,
    }, ensure_ascii=False, indent=2), encoding="utf-8")

    def decode(raw: bytes) -> str:
        for encoding in ("utf-8-sig", "gb18030"):
            try:
                return raw.decode(encoding)
            except UnicodeDecodeError:
                pass
        return raw.decode("utf-8", errors="replace")

    return subprocess.CompletedProcess(command, result.returncode, decode(result.stdout), decode(result.stderr))


def _run_script(script: Path, arguments: list[str], *, result_directory: Path,
                cwd: Path | None = None, env: dict[str, str] | None = None) -> subprocess.CompletedProcess[str]:
    # Approved project-only child policy. Never use Bypass or mutate a registry scope.
    child_env = dict(os.environ if env is None else env)
    if os.name == "nt" and SHELL == DESKTOP_SHELL:
        # An absent process value makes Desktop construct its standard module
        # directories before -File authorization or any script code can run.
        child_env = {key: value for key, value in child_env.items() if key.upper() != "PSMODULEPATH"}
    return _run_powershell(["-ExecutionPolicy", "RemoteSigned", "-File", str(script), *arguments],
                           result_directory=result_directory, cwd=cwd, env=child_env)


def _install(package: Path, destination: Path, *, cwd: Path | None = None,
             support_result: Path | None = None, script: Path = SCRIPT) -> subprocess.CompletedProcess[str]:
    arguments = ["-PackageDirectory", str(package), "-InstallDirectory", str(destination)]
    if support_result is not None:
        arguments += ["-SupportResultFile", str(support_result)]
    return _run_script(script, arguments, result_directory=cwd or package.parent, cwd=cwd)


def _support_fields(path: Path) -> dict[str, str]:
    raw = path.read_bytes()
    assert len(raw) <= 2048
    lines = raw.decode("ascii").splitlines()
    assert len(lines) == 9
    fields = dict(line.split("=", 1) for line in lines)
    assert set(fields) == {"schema", "status", "stage", "error_code", "rollback_state", "package_identity",
                           "package_manifest_sha256", "package_sha256", "helper_exit_code"}
    assert fields["schema"] == "AQN-PORTABLE-INSTALL-SUPPORT/1"
    return fields


def test_approved_desktop_child_keeps_policy_scoped_and_resolves_native_modules(tmp_path: Path) -> None:
    if os.name != "nt" or SHELL != DESKTOP_SHELL:
        pytest.skip("This boundary is specific to the native Windows PowerShell 5.1 child")
    inherited_modules = os.environ.get("PSModulePath")
    script_before = SCRIPT.read_bytes()
    metadata = """
$aqScopes = [ordered]@{}
foreach ($aqPolicy in (Get-ExecutionPolicy -List -ErrorAction Stop)) {
    $aqScopes[[string]$aqPolicy.Scope] = [string]$aqPolicy.ExecutionPolicy
}
$aqEffective = [string](Get-ExecutionPolicy -ErrorAction Stop)
$aqSecurity = (Get-Command Get-ExecutionPolicy -ListImported -ErrorAction Stop).Module
$aqMetadata = [ordered]@{
    version = [string]$PSVersionTable.PSVersion
    edition = [string]$PSVersionTable.PSEdition
    process = [Diagnostics.Process]::GetCurrentProcess().MainModule.FileName
    pshome = $PSHOME
    module_path = $env:PSModulePath
    security_module = $aqSecurity.Path
    security_version = [string]$aqSecurity.Version
    effective_policy = $aqEffective
    scopes = $aqScopes
}
[Console]::WriteLine('AQN_SHELL_STATE=' + ($aqMetadata | ConvertTo-Json -Depth 4 -Compress))
"""
    # Read-only baseline commands use the native manifests explicitly. This is
    # not a conversion of an installation script into an executable command.
    native_imports = """
$ErrorActionPreference = 'Stop'
Import-Module -Name ($PSHOME + '\\Modules\\Microsoft.PowerShell.Security\\Microsoft.PowerShell.Security.psd1') -ErrorAction Stop
Import-Module -Name ($PSHOME + '\\Modules\\Microsoft.PowerShell.Utility\\Microsoft.PowerShell.Utility.psd1') -ErrorAction Stop
"""

    def state(result: subprocess.CompletedProcess[str]) -> dict:
        assert result.returncode == 0, result.stderr
        assert not result.stderr, result.stderr
        lines = [line.removeprefix("AQN_SHELL_STATE=") for line in result.stdout.splitlines()
                 if line.startswith("AQN_SHELL_STATE=")]
        assert len(lines) == 1, result.stdout
        return json.loads(lines[0])

    before = state(_run_powershell(["-Command", native_imports + metadata], result_directory=tmp_path))
    package, _ = _write_package(tmp_path / "package")
    wrapper = tmp_path / "approved-child.ps1"
    script_literal = str(SCRIPT).replace("'", "''")
    wrapper.write_text(
        "param([string]$PackageDirectory, [string]$InstallDirectory)\n"
        f"& '{script_literal}' -PackageDirectory $PackageDirectory -InstallDirectory $InstallDirectory\n"
        "if (-not $?) { exit 1 }\n" + metadata,
        encoding="utf-8-sig",
    )
    child_env = os.environ.copy()
    inherited_marker = str(tmp_path / "inherited-Core-module-path")
    child_env["PSModulePath"] = inherited_marker + ";" + (inherited_modules or "")
    try:
        child = state(_run_script(wrapper, ["-PackageDirectory", str(package), "-InstallDirectory", str(tmp_path / "installed")],
                                  result_directory=tmp_path, env=child_env))
        assert child["edition"] == "Desktop" and child["version"].startswith("5.1.")
        assert Path(child["process"]) == Path(DESKTOP_SHELL)
        assert child["effective_policy"] == "RemoteSigned"
        assert child["scopes"]["Process"] == "RemoteSigned"
        for scope in ("MachinePolicy", "UserPolicy", "CurrentUser", "LocalMachine"):
            assert child["scopes"][scope] == before["scopes"][scope]
        assert len(child["module_path"].split(";")) == 3
        assert inherited_marker not in child["module_path"]
        assert all("windowspowershell" in item.lower() for item in child["module_path"].split(";"))
        native_modules = Path(child["pshome"]) / "Modules"
        assert Path(child["security_module"]).is_relative_to(native_modules)
        assert child["security_version"] == "3.0.0.0"
        assert (tmp_path / "installed" / "build-manifest.json").read_bytes() == (package / "build-manifest.json").read_bytes()
    finally:
        after = state(_run_powershell(["-Command", native_imports + metadata], result_directory=tmp_path))
        assert after == before
        assert os.environ.get("PSModulePath") == inherited_modules
        assert SCRIPT.read_bytes() == script_before


def test_portable_install_copies_verified_artifacts_and_receipt(tmp_path: Path) -> None:
    package, digest = _write_package(tmp_path / "package")
    destination = tmp_path / "fresh-install"
    support = package / "result.aqn-install-support"

    result = _install(package, destination, support_result=support)

    assert result.returncode == 0, result.stderr
    assert "PORTABLE_INSTALL=PASS" in result.stdout
    assert (destination / "QuantVista-Simulation-x64.exe").read_bytes() == (package / "QuantVista-Simulation-x64.exe").read_bytes()
    assert (destination / "build-manifest.json").read_bytes() == (package / "build-manifest.json").read_bytes()
    assert (destination / "environment.txt").read_bytes() == (package / "environment.txt").read_bytes()
    receipt = json.loads((destination / "install-receipt.json").read_text(encoding="utf-8-sig"))
    assert receipt == {
        "build_id": "test-build-001",
        "git_head": "868dc87ce4017f53c47fc5861f2d6fa7d585370c",
        "sha256": digest,
        "install_directory": str(destination),
        "installed_utc": receipt["installed_utc"],
        "user_paper_uat": "NOT_READY",
    }
    details = _support_fields(support)
    assert details["status"] == "SUCCEEDED" and details["stage"] == "COMPLETE"
    assert details["error_code"] == "NONE" and details["rollback_state"] == "NOT_STARTED"
    assert details["package_identity"] == "VERIFIED"
    assert details["package_sha256"] == digest
    assert details["package_manifest_sha256"] == hashlib.sha256((package / "build-manifest.json").read_bytes()).hexdigest().upper()
    assert details["helper_exit_code"] == "UNKNOWN"


def _declare_license(package: Path) -> tuple[Path, dict]:
    license_path = package / "TRADINGAGENTS-LICENSE.txt"
    license_path.write_bytes(b"Controlled test license\nCopyright example\n")
    manifest_path = package / "build-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["source_origin"] = "WORKSPACE"
    manifest["companions"] = [{
        "path": license_path.name,
        "source_path": "vendor/TRADINGAGENTS-LICENSE",
        "sha256": hashlib.sha256(license_path.read_bytes()).hexdigest(),
    }]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return license_path, manifest


def test_portable_install_preserves_declared_license_and_hash(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    license_path, manifest = _declare_license(package)
    destination = tmp_path / "installed"

    result = _install(package, destination)

    assert result.returncode == 0, result.stderr
    assert (destination / license_path.name).read_bytes() == license_path.read_bytes()
    receipt = json.loads((destination / "install-receipt.json").read_text(encoding="utf-8"))
    assert receipt["companions"] == [{
        "path": license_path.name,
        "sha256": manifest["companions"][0]["sha256"].upper(),
    }]


@pytest.mark.parametrize("problem", ["missing_file", "wrong_hash", "path_escape", "wrong_source", "missing_declaration"])
def test_invalid_declared_license_is_refused_before_destination(tmp_path: Path, problem: str) -> None:
    package, _ = _write_package(tmp_path / "package")
    license_path, manifest = _declare_license(package)
    if problem == "missing_file":
        license_path.unlink()
    elif problem == "wrong_hash":
        license_path.write_bytes(b"Changed test license")
    elif problem == "path_escape":
        manifest["companions"][0]["path"] = "../outside.txt"
    elif problem == "wrong_source":
        manifest["companions"][0]["source_path"] = "vendor/other-license"
    elif problem == "missing_declaration":
        del manifest["companions"]
    (package / "build-manifest.json").write_text(json.dumps(manifest), encoding="utf-8")
    destination = tmp_path / "must-not-exist"

    result = _install(package, destination)

    assert result.returncode != 0
    assert "PORTABLE_INSTALL=FAIL" in result.stderr
    assert not destination.exists()
    assert not (tmp_path / "outside.txt").exists()


def test_hash_mismatch_does_not_create_destination(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    manifest_path = package / "build-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["sha256"] = "0" * 64
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    destination = tmp_path / "must-not-exist"

    support = package / "result.aqn-install-support"
    result = _install(package, destination, support_result=support)

    assert result.returncode != 0
    assert "PORTABLE_INSTALL=FAIL" in result.stderr
    assert not destination.exists()
    details = _support_fields(support)
    assert details["status"] == "FAILED" and details["stage"] == "VALIDATE_PACKAGE"
    assert details["error_code"] == "INSTALL_PACKAGE_HASH_MISMATCH"
    assert details["package_identity"] == "UNVERIFIED"
    assert details["package_manifest_sha256"] == details["package_sha256"] == "UNKNOWN"


def test_existing_destination_is_preserved(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    destination = tmp_path / "existing"
    destination.mkdir()
    sentinel = destination / "keep.txt"
    sentinel.write_bytes(b"do not overwrite")

    support = package / "result.aqn-install-support"
    result = _install(package, destination, support_result=support)

    assert result.returncode != 0
    assert sentinel.read_bytes() == b"do not overwrite"
    assert not (destination / "QuantVista-Simulation-x64.exe").exists()
    details = _support_fields(support)
    assert details["stage"] == "VALIDATE_PATHS" and details["error_code"] == "INSTALL_VALIDATE_PATHS_FAILED"
    assert details["package_identity"] == "UNVERIFIED"


def test_support_receipt_does_not_export_synthetic_secret_paths_or_exception(tmp_path: Path) -> None:
    secret = "SYNTHETIC-SECRET-MUST-NOT-LEAVE-EXCEPTION"
    package, digest = _write_package(tmp_path / "private-profile-marker")
    manifest_path = package / "build-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["diagnostic_noise"] = secret
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    (package / "environment.txt").write_text(secret, encoding="utf-8")
    destination = tmp_path / "must-not-be-created"
    support = package / "result.aqn-install-support"
    wrapper = tmp_path / "synthetic-copy-failure.ps1"
    script_literal = str(SCRIPT).replace("'", "''")
    destination_literal = str(destination).replace("'", "''")
    wrapper.write_text(
        "param([string]$PackageDirectory, [string]$InstallDirectory, [string]$SupportResultFile)\n"
        "function New-Item {\n"
        " [CmdletBinding()] param([string]$ItemType, [string]$Path)\n"
        f" if ($Path -eq '{destination_literal}') {{ throw '{secret} https://example.invalid/?token=synthetic C:\\private-profile-marker\\account.json' }}\n"
        " Microsoft.PowerShell.Management\\New-Item @PSBoundParameters\n"
        "}\n"
        f"& '{script_literal}' -PackageDirectory $PackageDirectory -InstallDirectory $InstallDirectory -SupportResultFile $SupportResultFile\n"
        "exit $LASTEXITCODE\n",
        encoding="utf-8-sig",
    )
    result = _install(package, destination, script=wrapper, support_result=support)

    assert result.returncode == 1 and secret in result.stderr
    assert not destination.exists()
    details = _support_fields(support)
    assert details["status"] == "FAILED" and details["stage"] == "FRESH_COPY"
    assert details["error_code"] == "INSTALL_FRESH_COPY_FAILED"
    assert details["package_identity"] == "VERIFIED" and details["package_sha256"] == digest
    assert details["package_manifest_sha256"] == hashlib.sha256(manifest_path.read_bytes()).hexdigest().upper()
    receipt_text = support.read_text(encoding="utf-8")
    for forbidden in (secret, str(tmp_path), "private-profile-marker", "example.invalid", "token=", "account.json", "ScriptStackTrace"):
        assert forbidden not in receipt_text


@pytest.mark.parametrize("failed_install", [False, True])
def test_support_write_failure_preserves_original_exit_and_existing_file(tmp_path: Path, failed_install: bool) -> None:
    package, _ = _write_package(tmp_path / "package")
    destination = tmp_path / "fresh-install"
    if failed_install:
        manifest_path = package / "build-manifest.json"
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        manifest["sha256"] = "0" * 64
        manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    support = package / "result.aqn-install-support"
    support.write_bytes(b"preserve the previous diagnostic")

    result = _install(package, destination, support_result=support)

    assert result.returncode == (1 if failed_install else 0)
    assert "INSTALL_SUPPORT_WRITE_FAILED" in result.stderr
    assert support.read_bytes() == b"preserve the previous diagnostic"
    assert destination.exists() is not failed_install
    assert ("PORTABLE_INSTALL=FAIL" in result.stderr) is failed_install
    assert ("PORTABLE_INSTALL=PASS" in result.stdout) is not failed_install


def test_support_receipt_refuses_outside_package_without_changing_install(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    destination = tmp_path / "fresh-install"
    outside = tmp_path / "outside.aqn-install-support"

    result = _install(package, destination, support_result=outside)

    assert result.returncode == 0 and "PORTABLE_INSTALL=PASS" in result.stdout
    assert "INSTALL_SUPPORT_WRITE_FAILED" in result.stderr
    assert not outside.exists() and (destination / "install-receipt.json").exists()


def test_manifest_path_traversal_is_rejected_before_destination_creation(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    manifest_path = package / "build-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["executable"] = "..\\outside.exe"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    destination = tmp_path / "must-not-exist"

    result = _install(package, destination)

    assert result.returncode != 0
    assert not destination.exists()


def test_manifest_executable_must_be_the_exact_scalar_basename(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    manifest_path = package / "build-manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["executable"] = ["QuantVista-Simulation-x64.exe"]
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    destination = tmp_path / "must-not-exist"

    result = _install(package, destination)

    assert result.returncode != 0
    assert not destination.exists()


def test_source_hardlink_is_rejected_and_external_bytes_are_unchanged(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    source = package / "QuantVista-Simulation-x64.exe"
    external = tmp_path / "external.exe"
    try:
        os.link(source, external)
    except OSError as exc:
        pytest.skip(f"platform cannot create hard links: {exc}")
    before = external.read_bytes()

    result = _install(package, tmp_path / "must-not-exist")

    assert result.returncode != 0
    assert external.read_bytes() == before


def test_source_or_target_reparse_path_is_rejected_when_supported(tmp_path: Path) -> None:
    package, _ = _write_package(tmp_path / "package")
    external_package, _ = _write_package(tmp_path / "external-package")
    linked_package = tmp_path / "linked-package"
    destination_parent = tmp_path / "destination-parent"
    destination_parent.mkdir()
    linked_destination_parent = tmp_path / "linked-destination-parent"
    try:
        os.symlink(external_package, linked_package, target_is_directory=True)
        os.symlink(destination_parent, linked_destination_parent, target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"platform cannot create directory symlinks: {exc}")
    external_before = b"external bytes"
    (external_package / "outside.bin").write_bytes(external_before)

    source_result = _install(linked_package, tmp_path / "unused-install")
    target_result = _install(package, linked_destination_parent / "must-not-exist")

    assert source_result.returncode != 0
    assert target_result.returncode != 0
    assert (external_package / "outside.bin").read_bytes() == external_before
    assert not (destination_parent / "must-not-exist").exists()


@pytest.mark.parametrize("field", ["source", "destination"])
@pytest.mark.parametrize("relative_kind", ["drive", "root"])
def test_non_fully_qualified_paths_are_rejected(tmp_path: Path, field: str, relative_kind: str) -> None:
    if os.name != "nt":
        pytest.skip("Windows drive-relative path semantics")
    package, _ = _write_package(tmp_path / "package")
    destination = tmp_path / "rejected-install"
    selected = package if field == "source" else destination
    relative = (
        selected.drive + selected.name
        if relative_kind == "drive"
        else str(selected)[len(selected.drive):]
    )
    result = _install(
        Path(relative) if field == "source" else package,
        Path(relative) if field == "destination" else destination,
        cwd=tmp_path,
    )
    assert result.returncode != 0
    assert "fully qualified" in result.stderr
    assert not destination.exists()


def test_manifest_snapshot_survives_source_change_after_validation(tmp_path: Path) -> None:
    """Inject a source change at the real destination-creation boundary."""
    if SHELL is None:
        pytest.skip("PowerShell is unavailable")
    package, digest = _write_package(tmp_path / "package")
    destination = tmp_path / "installed"
    manifest_path = package / "build-manifest.json"
    original = manifest_path.read_bytes()
    changed = json.loads(original)
    changed.update(build_id="changed-after-validation", sha256="0" * 64)

    def ps_string(value: object) -> str:
        return "'" + str(value).replace("'", "''") + "'"

    wrapper = tmp_path / "manifest_change.ps1"
    wrapper.write_text(
        "function New-Item {\n"
        " [CmdletBinding()] param([string]$ItemType, [string]$Path)\n"
        " $created = Microsoft.PowerShell.Management\\New-Item @PSBoundParameters\n"
        f" [IO.File]::WriteAllText({ps_string(manifest_path)}, {ps_string(json.dumps(changed))})\n"
        " $created\n"
        "}\n"
        f"& {ps_string(SCRIPT)} -PackageDirectory {ps_string(package)} -InstallDirectory {ps_string(destination)}\n"
        "exit $LASTEXITCODE\n",
        encoding="utf-8-sig",
    )
    result = _run_script(wrapper, [], result_directory=tmp_path)
    assert result.returncode == 0, result.stderr
    assert json.loads(manifest_path.read_bytes())["sha256"] == "0" * 64
    assert (destination / "build-manifest.json").read_bytes() == original
    receipt = json.loads((destination / "install-receipt.json").read_bytes())
    assert receipt["build_id"] == "test-build-001"
    assert receipt["sha256"] == digest
    assert hashlib.sha256((destination / "QuantVista-Simulation-x64.exe").read_bytes()).hexdigest().upper() == digest
