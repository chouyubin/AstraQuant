from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import subprocess
import sys

import pytest


ROOT = Path(__file__).resolve().parents[1]


def test_workspace_build_includes_the_calendar_worker_entrypoint():
    script = (ROOT / "packaging" / "build_windows.ps1").read_text(encoding="utf-8")
    assert "@aqDeclaredArchiveArgs" in script
    assert "'--frozen-source-manifest', $aqSourceSnapshot" in script
    assert "--collect-all py_mini_racer" in script
    assert "verify_frozen_archive.py" in script
    verifier = runpy.run_path(str(ROOT / "packaging" / "verify_frozen_archive.py"))
    assert verifier["REQUIRED_MEMBERS"] == (
        "py_mini_racer/mini_racer.dll",
        "py_mini_racer/icudtl.dat",
    )
    missing = verifier["missing_required_members"]
    assert missing(("py_mini_racer\\mini_racer.dll", "py_mini_racer\\icudtl.dat")) == ()
    assert missing(("py_mini_racer/mini_racer.dll",)) == ("py_mini_racer/icudtl.dat",)
    assert missing(("wrong-folder/mini_racer.dll", "wrong-folder/icudtl.dat")) == (
        "py_mini_racer/mini_racer.dll",
        "py_mini_racer/icudtl.dat",
    )


def copy_packaging_build_tools(packaging: Path) -> None:
    for name in ("build_windows.ps1", "verify_frozen_archive.py"):
        shutil.copyfile(ROOT / "packaging" / name, packaging / name)


FAKE_GIT = "@echo off\r\nexit /b 0\r\n"


def available_shell() -> str:
    """Return a usable PowerShell host, preferring PowerShell 7.

    The success-path assertions used to hard-code ``pwsh.exe``, so on a host
    with only Windows PowerShell 5.1 they were skipped and the manifest format
    was never checked - which is how the BOM variance survived.  Fall back to
    ``powershell.exe`` and skip only when neither host exists.
    """
    for candidate in ("pwsh.exe", "powershell.exe"):
        if shutil.which(candidate) is not None:
            return candidate
    pytest.skip("no PowerShell host available")


def environment_with_fake_git(project: Path, **extra: str) -> dict[str, str]:
    """Build the child environment with a hermetic ``git`` on PATH.

    ``build_windows.ps1`` refuses to run unless ``git`` is on PATH, because the
    source freeze reads Git metadata in both modes. In this test the
    freeze step is served by FAKE_PYTHON, so no real ``git`` is ever invoked -
    the check is a precondition, not a dependency.

    Depending on the ambient PATH made the result depend on the calling
    sandbox, and that mattered: when the child could not resolve ``git``, the
    failure-path test passed *for the wrong reason* (a missing prerequisite
    instead of the pip failure it exists to catch).  Supply a stub ``git.cmd``
    so both tests exercise what they name and neither depends on the host.
    """
    stub_dir = project / "fake-git"
    stub_dir.mkdir(parents=True, exist_ok=True)
    (stub_dir / "git.cmd").write_text(FAKE_GIT, encoding="ascii")
    environment = {**os.environ, **extra}
    environment["PATH"] = str(stub_dir) + os.pathsep + environment.get("PATH", "")
    # PowerShell resolves `git` through PATHEXT.  A calling sandbox here reported
    # PATHEXT='.CPL', which made even an explicit stub unresolvable and made the
    # build script's precondition check fire on a git that was present and
    # runnable.  Require the standard extensions so the child resolves what the
    # test placed on its PATH.
    extensions = [item for item in environment.get("PATHEXT", "").split(";") if item]
    for required in (".COM", ".EXE", ".BAT", ".CMD"):
        if required not in extensions:
            extensions.append(required)
    environment["PATHEXT"] = ";".join(extensions)
    return environment


FAKE_PYTHON = r"""@echo off
setlocal EnableExtensions
if /i "%~x1"==".py" if "%~2"=="--executable" goto archive_verify
if "%~1"=="-m" goto module
set "freeze_dest="
set "freeze_manifest="
set "freeze_mode=git-commit"
set "prepare_output="
set "validate_output="
set "hold_guard=0"
:freeze_args
if "%~1"=="" goto freeze_done
if "%~1"=="--destination" set "freeze_dest=%~2"
if "%~1"=="--manifest" set "freeze_manifest=%~2"
if "%~1"=="--source-mode" set "freeze_mode=%~2"
if "%~1"=="--prepare-output" set "prepare_output=%~2"
if "%~1"=="--validate-output" set "validate_output=%~2"
if "%~1"=="--hold-build-guard" set "hold_guard=1"
shift
goto freeze_args
:freeze_done
if "%hold_guard%"=="1" goto hold_guard
if not "%validate_output%"=="" exit /b 0
if "%prepare_output%"=="" goto freeze_snapshot
mkdir "%prepare_output%"
exit /b 0
:freeze_snapshot
mkdir "%freeze_dest%\aq_next\static"
mkdir "%freeze_dest%\vendor"
> "%freeze_dest%\aq_next\desktop.py" echo print('frozen')
> "%freeze_dest%\vendor\TRADINGAGENTS-LICENSE" echo Apache License test companion
set "freeze_origin=GIT_COMMIT"
if "%freeze_mode%"=="workspace" set "freeze_origin=WORKSPACE"
if "%freeze_mode%"=="workspace" goto workspace_manifest
> "%freeze_manifest%" echo {"git_head":"frozen-head","source_origin":"GIT_COMMIT","release_manifest_path":"packaging/release-sources.json","release_manifest_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","source_guard":{"policy":"COMMON_SECRET_LITERALS_V1","scanned_file_count":1,"findings":0,"sha256":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},"source_manifest_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_files":[],"license_companions":[{"source":"vendor/TRADINGAGENTS-LICENSE","output":"TRADINGAGENTS-LICENSE.txt"}]}
exit /b 0
:workspace_manifest
> "%freeze_manifest%" echo {"git_head":"frozen-head","source_origin":"WORKSPACE","release_manifest_path":"packaging/release-sources.json","release_manifest_sha256":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb","source_guard":{"policy":"COMMON_SECRET_LITERALS_V1","scanned_file_count":1,"findings":0,"sha256":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},"source_manifest_sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_files":[],"license_companions":[{"source":"vendor/TRADINGAGENTS-LICENSE","output":"TRADINGAGENTS-LICENSE.txt"}]}
exit /b 0
:hold_guard
mkdir "%AQ_BUILD_GUARD_WORK%"
mkdir "%AQ_BUILD_GUARD_OUTPUT%"
echo GUARD_READY
more > nul
exit /b 0
:module
if "%~2"=="pip" goto pip
if not "%~2"=="PyInstaller" exit /b 8
set "dist_path="
:installer_args
if "%~1"=="" goto installer_done
if "%~1"=="--distpath" set "dist_path=%~2"
shift
goto installer_args
:installer_done
mkdir "%dist_path%"
type nul > "%dist_path%\QuantVista-Simulation-x64.exe"
exit /b 0
:pip
if "%AQ_FAKE_PIP_SUCCESS%"=="1" echo fake-package==1.0
if "%AQ_FAKE_PIP_SUCCESS%"=="1" exit /b 0
exit /b 9
:archive_verify
echo FROZEN_PY_MINI_RACER_ASSETS=PASS
echo FROZEN_PY_MINI_RACER_PROBE=PASS
exit /b 0
"""


@pytest.mark.parametrize("shell", ["pwsh.exe", "powershell.exe"])
def test_pip_freeze_failure_cannot_report_build_success(shell: str, tmp_path: Path):
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} unavailable")
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    fake_python = project / "fake-python.cmd"
    fake_python.write_text(FAKE_PYTHON, encoding="ascii")

    result = subprocess.run(
        [
            shell,
            "-NoProfile",
            "-File",
            str(packaging / "build_windows.ps1"),
            "-Python",
            str(fake_python),
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        env=environment_with_fake_git(project),
    )

    assert result.returncode != 0
    assert "EXE=" not in result.stdout
    assert "SHA256=" not in result.stdout
    assert not list(project.glob("dist/*/build-manifest.json"))
    # Guard the reason: a missing prerequisite would also give a non-zero exit,
    # so the failure must be the pip capture this test is about.
    assert "Environment capture failed" in result.stderr, result.stderr


@pytest.mark.parametrize("shell", ["pwsh.exe", "powershell.exe"])
def test_success_is_published_only_after_environment_capture(shell: str, tmp_path: Path):
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} unavailable")
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    fake_python = project / "fake-python.cmd"
    fake_python.write_text(FAKE_PYTHON, encoding="ascii")
    environment = environment_with_fake_git(project, AQ_FAKE_PIP_SUCCESS="1")

    result = subprocess.run(
        [shell, "-NoProfile", "-File", str(packaging / "build_windows.ps1"),
         "-Python", str(fake_python)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        env=environment,
    )

    assert result.returncode == 0, result.stderr
    assert "EXE=" in result.stdout and "SHA256=" in result.stdout
    output_dirs = list((project / "dist").iterdir())
    assert len(output_dirs) == 1
    # Plain utf-8, deliberately not utf-8-sig: the previous script used
    # `Set-Content -Encoding utf8`, which emits a BOM under Windows PowerShell
    # 5.1 and none under PowerShell 7.  A reader that tolerated the BOM hid the
    # variance instead of removing it, and a sweep that skipped unparseable
    # manifests dropped them silently.  The build must write one format.
    assert (output_dirs[0] / "environment.txt").read_text(encoding="utf-8").strip() == "fake-package==1.0"
    manifest_bytes = (output_dirs[0] / "build-manifest.json").read_bytes()
    assert not manifest_bytes.startswith(b"\xef\xbb\xbf"), "manifest must be written without a BOM"
    manifest = json.loads(manifest_bytes.decode("utf-8"))
    assert re.fullmatch(r"[0-9a-f]{64}", manifest["sha256"]), manifest["sha256"]
    assert manifest["source_origin"] == "GIT_COMMIT"
    assert manifest["source_manifest_sha256"] == "a" * 64
    assert manifest["source_guard"]["findings"] == 0
    executable = output_dirs[0] / manifest["executable"]
    assert manifest["sha256"] == hashlib.sha256(executable.read_bytes()).hexdigest()
    license_path = output_dirs[0] / "TRADINGAGENTS-LICENSE.txt"
    assert license_path.read_text(encoding="ascii").strip() == "Apache License test companion"
    assert manifest["companions"] == [{
        "path": "TRADINGAGENTS-LICENSE.txt",
        "source_path": "vendor/TRADINGAGENTS-LICENSE",
        "sha256": hashlib.sha256(license_path.read_bytes()).hexdigest(),
    }]


def test_workspace_source_mode_is_explicitly_forwarded(tmp_path: Path):
    shell = available_shell()
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    fake_python = project / "fake-python.cmd"
    fake_python.write_text(FAKE_PYTHON, encoding="ascii")

    result = subprocess.run(
        [shell, "-NoProfile", "-File", str(packaging / "build_windows.ps1"),
         "-Python", str(fake_python), "-SourceMode", "Workspace"],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        env=environment_with_fake_git(project, AQ_FAKE_PIP_SUCCESS="1"),
    )

    assert result.returncode == 0, result.stderr
    manifest_path = next(project.glob("dist/*/build-manifest.json"))
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["source_origin"] == "WORKSPACE"
    assert manifest["release_manifest_sha256"] == "b" * 64
    assert manifest["companions"][0]["path"] == "TRADINGAGENTS-LICENSE.txt"
    assert "SOURCE_ORIGIN=WORKSPACE" in result.stdout
    assert "SOURCE_MANIFEST_SHA256=" + "a" * 64 in result.stdout


@pytest.mark.parametrize("shell", ["pwsh.exe", "powershell.exe"])
def test_collection_uses_only_frozen_packages_and_restores_pythonpath(shell: str, tmp_path: Path):
    if shutil.which(shell) is None:
        pytest.skip(f"{shell} unavailable")
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    fake_python = project / "fake-python.cmd"
    fake_python.write_text(FAKE_PYTHON.replace(
        ':installer_done\nmkdir "%dist_path%"',
        ':installer_done\n> "%AQ_TEST_PROJECT%\\collection-path.txt" echo %PYTHONPATH%\nmkdir "%dist_path%"',
    ).replace(
        ':pip\nif "%AQ_FAKE_PIP_SUCCESS%"=="1" echo fake-package==1.0',
        ':pip\n> "%AQ_TEST_PROJECT%\\restored-path.txt" echo %PYTHONPATH%\n'
        'if "%AQ_FAKE_PIP_SUCCESS%"=="1" echo fake-package==1.0',
    ), encoding="ascii")
    initial_path = str(tmp_path / "calling-process-source")
    result = subprocess.run(
        [shell, "-NoProfile", "-File", str(packaging / "build_windows.ps1"),
         "-Python", str(fake_python), "-SourceMode", "Workspace"],
        capture_output=True, encoding="utf-8", errors="replace",
        env=environment_with_fake_git(project, AQ_FAKE_PIP_SUCCESS="1", AQ_TEST_PROJECT=str(project),
                                      PYTHONPATH=initial_path),
    )
    assert result.returncode == 0, result.stderr
    frozen = next(project.glob("build/*/source"))
    assert (project / "collection-path.txt").read_text().strip().split(os.pathsep) == [str(frozen), str(frozen / "vendor")]
    assert (project / "restored-path.txt").read_text().strip() == initial_path


def test_real_guard_spans_pyinstaller_and_direct_artifact_writes(tmp_path: Path):
    shell = available_shell()
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    shutil.copyfile(ROOT / "packaging/freeze_source.py", packaging / "freeze_source.py")
    guarded_fake = FAKE_PYTHON.replace(
        ':hold_guard\nmkdir "%AQ_BUILD_GUARD_WORK%"\nmkdir "%AQ_BUILD_GUARD_OUTPUT%"\necho GUARD_READY\nmore > nul',
        ':hold_guard\n"%AQ_REAL_PYTHON%" %*',
    ).replace(
        ':installer_done\nmkdir "%dist_path%"',
        ':installer_done\n'
        '> "%AQ_TEST_PROJECT%\\dist-path.txt" echo %dist_path%\n'
        'move "%dist_path%" "%dist_path%-moved" > nul 2>&1\n'
        'if not errorlevel 1 exit /b 41\n'
        '> "%AQ_TEST_PROJECT%\\pyinstaller-guard.txt" echo blocked\n'
        'mkdir "%dist_path%"',
    ).replace(
        ':pip\nif "%AQ_FAKE_PIP_SUCCESS%"=="1" echo fake-package==1.0',
        ':pip\n'
        'set /p "guarded_dist=" < "%AQ_TEST_PROJECT%\\dist-path.txt"\n'
        'move "%guarded_dist%" "%guarded_dist%-moved" > nul 2>&1\n'
        'if not errorlevel 1 exit /b 42\n'
        '> "%AQ_TEST_PROJECT%\\direct-write-guard.txt" echo blocked\n'
        'if "%AQ_FAKE_PIP_SUCCESS%"=="1" echo fake-package==1.0',
    )
    fake_python = project / "fake-python.cmd"
    fake_python.write_text(guarded_fake, encoding="ascii")
    environment = environment_with_fake_git(
        project, AQ_FAKE_PIP_SUCCESS="1", AQ_REAL_PYTHON=sys.executable,
        AQ_TEST_PROJECT=str(project),
    )

    result = subprocess.run(
        [shell, "-NoProfile", "-File", str(packaging / "build_windows.ps1"),
         "-Python", str(fake_python)],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        env=environment,
    )

    assert result.returncode == 0, result.stdout + result.stderr
    assert (project / "pyinstaller-guard.txt").read_text(encoding="ascii").strip() == "blocked"
    assert (project / "direct-write-guard.txt").read_text(encoding="ascii").strip() == "blocked"
    assert not list(project.glob("dist/*-moved"))


def test_dist_reparse_fails_before_build_tree_is_created(tmp_path: Path):
    shell = available_shell()
    project = tmp_path / "project"
    packaging = project / "packaging"
    packaging.mkdir(parents=True)
    copy_packaging_build_tools(packaging)
    shutil.copyfile(ROOT / "packaging/freeze_source.py", packaging / "freeze_source.py")
    outside = tmp_path / "outside-dist"
    outside.mkdir()
    try:
        os.symlink(outside, project / "dist", target_is_directory=True)
    except OSError as exc:
        pytest.skip(f"directory symlink creation unavailable: {exc}")

    result = subprocess.run(
        [shell, "-NoProfile", "-File", str(packaging / "build_windows.ps1"),
         "-Python", sys.executable],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
        env=environment_with_fake_git(project),
    )

    assert result.returncode != 0
    assert "BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID" in result.stdout + result.stderr
    assert not (project / "build").exists()
    assert not list(outside.iterdir())
