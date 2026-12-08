"""Compile the original Setup from an explicitly selected completed package.

Release upgrades are verified with the frozen native install engine in isolated test directories.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager, nullcontext
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import sys

sys.dont_write_bytecode = True
import build_development as development
import freeze_source as source
from verify_used_profile_upgrade import verify_used_profile_upgrade

# Boundary is the project root owning this script; do not assume a legacy machine path.
PROJECT_AREA = Path(__file__).resolve().parents[1]
EXE = development.NAME + ".exe"
OUTPUT = "QuantVista-Setup-x64.exe"
PENDING = "QuantVista-Setup-x64.pending.exe"
RELEASE_RECEIPT = "setup-release.json"
QA_OUTPUT = "QuantVista-QA-Setup-x64.exe"
QA_PENDING = "QuantVista-QA-Setup-x64.pending.exe"
QA_RUNTIME_HOOK = "qa-runtime-hook.py"
QA_HOOK_MEMBER = "qa_runtime_hook"
QA_DATA_ROOT = r"%LOCALAPPDATA%\AstraQuant-Next-QA"
QA_INSTALL_ROOT = r"%LOCALAPPDATA%\Programs\QuantVista-QA"


class SetupError(RuntimeError):
    pass


def _safe_absolute(path: Path) -> Path:
    path = Path(path)
    if (not path.is_absolute() or path != Path(os.path.abspath(path))
            or any(c in str(path) for c in '\r\n"{}')):
        raise SetupError("SETUP_ABSOLUTE_PATH_REQUIRED")
    return path


def _hex(value, length=64) -> bool:
    return type(value) is str and re.fullmatch(r"[0-9a-fA-F]{" + str(length) + r"}", value) is not None


def _regular_file(root: Path, path: Path) -> None:
    source._assert_regular_path(root, PurePosixPath(path.relative_to(root).as_posix()))
    if path.lstat().st_nlink != 1:
        raise SetupError("SETUP_FILE_HARDLINK_INVALID")


def _read(root: Path, path: Path) -> bytes:
    _regular_file(root, path)
    value = source._read_stable_file(root, PurePosixPath(path.relative_to(root).as_posix()))
    _regular_file(root, path)
    return value


def _json(root: Path, path: Path) -> dict:
    if path.stat().st_size > 1024 * 1024:
        raise SetupError("SETUP_PACKAGE_INVALID")
    value = source._strict_json(_read(root, path).decode("utf-8-sig"))
    if type(value) is not dict:
        raise SetupError("SETUP_PACKAGE_INVALID")
    return value


def _validate_package(root: Path, package: Path, *, prepared: bool, qa: bool = False) -> dict:
    """Validate recorded origin and package bytes; never read current source/Git."""
    is_development = package == root / "build" / "portable-development" / "portable"
    manifest_path = package / "build-manifest.json"
    if is_development:
        state = _json(root, package.parent / "development-state.json")
        if state != _json(root, package / "development-build.json"):
            raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
        manifest, environment = development._package_manifest(state, root, package)
        prior_invalidated = False
        if manifest_path.exists():
            existing = _json(root, manifest_path)
            # The original next-build path deliberately invalidates the old
            # prepared manifest before compiling. A new COMPLETE build may
            # reprepare exactly that owned sentinel and its prior environment.
            prior_invalidated = not prepared and existing == {
                "package_preparation": development.PACKAGE_SCHEMA,
                "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE", "status": "BUILDING_OR_FAILED",
                "executable": None, "sha256": None, "git_head": None, "build_id": None,
            }
            if existing != manifest and not prior_invalidated:
                raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
        elif prepared:
            raise SetupError("SETUP_PACKAGE_PREPARATION_REQUIRED")
        environment_path = package / "environment.txt"
        if os.path.lexists(environment_path):
            if _read(root, environment_path) != environment.encode("utf-8") and not prior_invalidated:
                raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
        elif prepared:
            raise SetupError("SETUP_PACKAGE_PREPARATION_REQUIRED")
    else:
        manifest = _json(root, manifest_path)
        if (manifest.get("source_origin") not in ("GIT_COMMIT", "WORKSPACE")
                or not _hex(manifest.get("source_manifest_sha256"))
                or manifest.get("release_manifest_path") != source.RELEASE_MANIFEST.as_posix()
                or not _hex(manifest.get("release_manifest_sha256"))
                or manifest.get("status", "COMPLETE") != "COMPLETE"):
            raise SetupError("SETUP_PACKAGE_INVALID")
    if qa:
        hook = manifest.get("qa_runtime_hook")
        if (
            manifest.get("package_flavor") != "QA"
            or type(hook) is not dict
            or set(hook) != {"path", "sha256", "archive_member", "data_root", "install_root"}
            or hook.get("path") != QA_RUNTIME_HOOK
            or hook.get("archive_member") != QA_HOOK_MEMBER
            or hook.get("data_root") != QA_DATA_ROOT
            or hook.get("install_root") != QA_INSTALL_ROOT
            or not _hex(hook.get("sha256"))
        ):
            raise SetupError("SETUP_QA_ISOLATION_MANIFEST_INVALID")
        hook_path = package / QA_RUNTIME_HOOK
        if hashlib.sha256(_read(root, hook_path)).hexdigest() != hook["sha256"].lower():
            raise SetupError("SETUP_QA_RUNTIME_HOOK_HASH_MISMATCH")
    elif manifest.get("package_flavor", "STANDARD") != "STANDARD" or "qa_runtime_hook" in manifest:
        raise SetupError("SETUP_PACKAGE_FLAVOR_MISMATCH")
    if (manifest.get("executable") != EXE or not _hex(manifest.get("sha256"))
            or type(manifest.get("build_id")) is not str
            or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,127}", manifest["build_id"])
            or not (_hex(manifest.get("git_head"), 40) or _hex(manifest.get("git_head"), 64))):
        raise SetupError("SETUP_PACKAGE_INVALID")
    companions = manifest.get("companions")
    if (type(companions) is not list or len(companions) != 1 or type(companions[0]) is not dict
            or set(companions[0]) != {"path", "source_path", "sha256"}
            or companions[0]["path"] != source.LICENSE_OUTPUT
            or companions[0]["source_path"] != source.LICENSE_PATH.as_posix()
            or not _hex(companions[0]["sha256"])):
        raise SetupError("SETUP_PACKAGE_INVALID")
    if (package / source.LICENSE_OUTPUT).stat().st_size > 1024 * 1024:
        raise SetupError("SETUP_PACKAGE_INVALID")
    for name, expected in ((EXE, manifest["sha256"]), (source.LICENSE_OUTPUT, companions[0]["sha256"])):
        if hashlib.sha256(_read(root, package / name)).hexdigest() != expected.lower():
            raise SetupError("SETUP_PACKAGE_HASH_MISMATCH:" + name)
    environment = package / "environment.txt"
    if os.path.lexists(environment):
        _read(root, environment)  # optional formal companion must also be regular and stable
    return manifest


def _environment_sha256(root: Path, package: Path) -> str:
    """Bind the exact optional sidecar, including an explicit absent state."""
    environment = package / "environment.txt"
    if not os.path.lexists(environment):
        return "ABSENT"
    return hashlib.sha256(_read(root, environment)).hexdigest()


def _verify_qa_runtime_hook(executable: Path) -> None:
    try:
        from verify_frozen_archive import verify

        verify(
            executable, archive_only=True,
            require_qa_runtime_hook=True,
        )
    except Exception as exc:
        raise SetupError("SETUP_QA_RUNTIME_HOOK_NOT_EMBEDDED") from exc


def resolve_compiler(iscc: Path | None) -> Path:
    if iscc is not None:
        candidates = [_safe_absolute(iscc)]
    else:
        found = shutil.which("ISCC.exe")
        candidates = [Path(found)] if found else []
        for variable, suffix in (("ProgramFiles(x86)", ""), ("ProgramFiles", ""), ("LOCALAPPDATA", "Programs")):
            base = os.environ.get(variable)
            if base:
                candidates.extend(Path(base) / suffix / f"Inno Setup {version}" / "ISCC.exe" for version in (6, 7))
    for candidate in candidates:
        if not candidate.exists():
            continue
        info = candidate.lstat()
        if (candidate.name.lower() != "iscc.exe" or not stat.S_ISREG(info.st_mode)
                or source._is_reparse(info) or info.st_nlink != 1):
            raise SetupError("SETUP_ISCC_INVALID")
        return _safe_absolute(candidate)
    raise SetupError("SETUP_ISCC_MISSING: pass --iscc with an existing approved ISCC.exe, or make it available on PATH; no tool was installed")


def check_compiler(compiler: Path, root: Path) -> str:
    try:
        result = subprocess.run([str(compiler), "/?"], cwd=root, capture_output=True,
                                timeout=15, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
    except subprocess.TimeoutExpired as exc:
        raise SetupError("SETUP_ISCC_PROBE_TIMEOUT: existing compiler did not return help within 15 seconds") from exc
    except OSError as exc:
        raise SetupError("SETUP_ISCC_PROBE_FAILED: OS error " + str(getattr(exc, "winerror", None) or exc.errno)
                         + "; use an existing compiler allowed by system policy") from exc
    banner = (result.stdout + result.stderr).decode("utf-8", errors="replace")
    version = re.search(r"(?i)Compiler engine version[: ]+([0-9]+(?:\.[0-9]+){0,3})", banner)
    if not version:
        version = re.search(r"(?i)Inno Setup\s+([0-9]+(?:\.[0-9]+){0,3})", banner)
    # Inno Setup 6 returns 1 for its documented /? help screen. Accept that
    # only with its actual usage/help markers, never for a compilation result.
    help_exit = (result.returncode == 1 and re.search(r"(?im)^Usage:\s+iscc\s", banner)
                 and re.search(r"(?m)^\s+/\?\s+Show this help screen\s*$", banner))
    if (result.returncode != 0 and not help_exit) or "Inno Setup" not in banner or "Compiler" not in banner or not version:
        raise SetupError("SETUP_ISCC_PROBE_FAILED: exit=" + str(result.returncode) + "; expected ISCC help/version output")
    return version.group(1)


@contextmanager
def _hold_input_files(root: Path, paths: list[Path]):
    """Allow compiler reads while denying writes/deletes of its selected inputs."""
    if os.name != "nt":
        raise SetupError("SETUP_WINDOWS_REQUIRED")
    handles = []
    try:
        for path in paths:
            _regular_file(root, path)
            handle = source._create_file(str(path), 0x80000000, 0x00000001, None, 3, 0x00200000, None)
            if handle == source.wintypes.HANDLE(-1).value:
                raise SetupError("SETUP_INPUT_BUSY_OR_CHANGED")
            handles.append(handle)
        yield
    finally:
        for handle in reversed(handles):
            source._close_handle(handle)


def _guard_parent(root: Path, parent: Path, guard) -> None:
    current = root
    for part in parent.relative_to(root).parts:
        current /= part
        if current.exists():
            guard.add_directory(current)


def _latest_standard_baseline(root: Path, candidate_id: str) -> tuple[Path, str] | None:
    dist = root / "dist"
    published = []
    for folder, directories, names in os.walk(dist):
        directory = Path(folder)
        directories[:] = [
            name for name in directories
            if not getattr((directory / name).lstat(), "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
        ]
        if OUTPUT not in names or "setup-build.log" not in names:
            continue
        executable = directory / OUTPUT
        _regular_file(root, executable)
        log = directory / "setup-build.log"
        _regular_file(root, log)
        with log.open("rb") as stream:
            match = re.fullmatch(rb"PACKAGE_BUILD_ID=([A-Za-z0-9][A-Za-z0-9._-]{0,127})",
                                 stream.readline(160).rstrip(b"\r\n"))
        if not match:
            continue
        build_id = match[1].decode("ascii")
        if build_id == candidate_id:
            continue
        if not ((directory / RELEASE_RECEIPT).is_file()
                or (dist / build_id / "build-manifest.json").is_file()):
            # Legacy development Setup logs do not bind a standard package under dist.
            continue
        published.append((executable.stat().st_mtime_ns, build_id, directory))
    if not published:
        return None
    _, build_id, directory = max(published)
    receipt_path = directory / RELEASE_RECEIPT
    if not receipt_path.exists():
        return dist / build_id, build_id
    receipt = _json(root, receipt_path)
    if receipt.get("status") != "COMPLETE" or receipt.get("package_build_id") != build_id:
        raise SetupError("SETUP_UPGRADE_BASELINE_RECEIPT_INVALID")
    relative = receipt.get("package_directory")
    if not isinstance(relative, str):
        raise SetupError("SETUP_UPGRADE_BASELINE_RECEIPT_INVALID")
    relative_path = PurePosixPath(relative)
    if relative_path.is_absolute() or ".." in relative_path.parts or relative_path.parts[:1] != ("dist",):
        raise SetupError("SETUP_UPGRADE_BASELINE_RECEIPT_INVALID")
    baseline = _safe_absolute(root / relative_path)
    manifest = _json(root, baseline / "build-manifest.json")
    if (manifest.get("build_id") != build_id
            or hashlib.sha256(_read(root, baseline / "build-manifest.json")).hexdigest()
            != receipt.get("package_manifest_sha256")):
        raise SetupError("SETUP_UPGRADE_BASELINE_RECEIPT_INVALID")
    return baseline, build_id


def _upgrade_baseline(root: Path, candidate: Path, candidate_id: str,
                      explicit: Path | None) -> tuple[Path, dict] | None:
    selected = (_safe_absolute(explicit), None) if explicit is not None else _latest_standard_baseline(root, candidate_id)
    if selected is None:
        return None
    baseline, published_id = selected
    if (baseline == candidate or baseline == root / "dist" or not baseline.is_relative_to(root / "dist")
            or not baseline.is_dir()):
        raise SetupError("SETUP_UPGRADE_BASELINE_INVALID")
    source._assert_directory_chain(root, baseline)
    manifest = _validate_package(root, baseline, prepared=True)
    if (manifest["build_id"] == candidate_id
            or published_id is not None and manifest["build_id"] != published_id):
        raise SetupError("SETUP_UPGRADE_BASELINE_INVALID")
    return baseline, manifest


def build_setup(root: Path, package_directory: Path, output_directory: Path, app_version: str,
                *, iscc: Path | None = None, check_only: bool = False, qa: bool = False,
                upgrade_from: Path | None = None) -> dict:
    root = source._project_root(root)
    if not root.is_relative_to(PROJECT_AREA):
        raise SetupError("SETUP_PROJECT_AREA_REQUIRED")
    package, output = _safe_absolute(package_directory), _safe_absolute(output_directory)
    if type(app_version) is not str or not re.fullmatch(r"[0-9][A-Za-z0-9.+_-]{0,63}", app_version):
        raise SetupError("SETUP_VERSION_INVALID")
    dev = package == root / "build" / "portable-development" / "portable"
    if (not package.is_dir() or not dev and (not package.is_relative_to(root / "dist") or package == root / "dist")):
        raise SetupError("SETUP_PACKAGE_SELECTION_INVALID")
    if output.is_relative_to(package):
        raise SetupError("SETUP_OUTPUT_OVERLAPS_PACKAGE")
    if qa and output.parent != package.parent:
        raise SetupError("SETUP_QA_OUTPUT_MUST_SHARE_ISOLATED_DIRECTORY")
    if os.path.lexists(output):
        raise SetupError("SETUP_OUTPUT_EXISTS")
    source.validate_new_output_path(root, output, "dist")
    if output.parent != root / "dist" and not output.parent.is_dir():
        raise SetupError("SETUP_OUTPUT_PARENT_MISSING")
    source._assert_directory_chain(root, package)
    with source.OutputDirectoryGuard(root, [package / "build-manifest.json"]) as guard:
        _guard_parent(root, output.parent, guard)
        if dev:
            development.validate_owned_tree(package.parent)
        with development.build_lock(package.parent / "build.lock") if dev else nullcontext():
            manifest = _validate_package(root, package, prepared=False, qa=qa)
            if qa:
                _verify_qa_runtime_hook(package / EXE)
            compiler = resolve_compiler(iscc)
            version = check_compiler(compiler, root)
            result = {"status": "CHECKED", "app_version": app_version, "package_build_id": manifest["build_id"],
                      "source_origin": manifest["source_origin"], "git_head": manifest["git_head"],
                      "compiler": str(compiler), "compiler_version": version,
                      "output_directory": str(output), "setup_executable": None,
                      "source_freshness": "NOT_CHECKED", "user_paper_uat": "NOT_READY",
                      "package_flavor": "QA" if qa else "STANDARD"}
            if check_only:
                return result
            if dev:
                layout = development.prepare_layout(root, guard)
                development.prepare_locked_package(root, layout, guard)
            recipe = root / "packaging" / "setup" / "quantvista_setup.iss"
            inputs = [package / name for name in (EXE, source.LICENSE_OUTPUT, "build-manifest.json")]
            if qa:
                inputs.append(package / QA_RUNTIME_HOOK)
            environment_path = package / "environment.txt"
            environment_present = os.path.lexists(environment_path)
            if environment_present:
                inputs.append(package / "environment.txt")
            if dev:
                inputs += [package / "development-build.json", package.parent / "development-state.json"]
            inputs.append(recipe)
            with _hold_input_files(root, inputs):
                if os.path.lexists(environment_path) != environment_present:
                    raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
                if _validate_package(root, package, prepared=True, qa=qa) != manifest:
                    raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
                manifest_sha256 = hashlib.sha256(_read(root, package / "build-manifest.json")).hexdigest()
                license_sha256 = manifest["companions"][0]["sha256"].lower()
                environment_sha256 = _environment_sha256(root, package)
                if environment_sha256 != "ABSENT" and not _hex(environment_sha256):
                    raise SetupError("SETUP_PACKAGE_INVALID")
                result.update(
                    package_manifest_sha256=manifest_sha256,
                    package_sha256=manifest["sha256"].lower(),
                    package_license_sha256=license_sha256,
                    package_environment_sha256=environment_sha256,
                )
                if not qa and not dev:
                    selected = _upgrade_baseline(root, package, manifest["build_id"], upgrade_from)
                    result["used_profile_upgrade"] = (
                        verify_used_profile_upgrade(root, *selected, package, manifest)
                        if selected is not None else {"status": "BASELINE_NOT_AVAILABLE"}
                    )
                    result["package_directory"] = package.relative_to(root).as_posix()
                guard.verify()
                source.prepare_output_directory(root, output, "dist")
                _guard_parent(root, output, guard)
                command = [str(compiler), f"/DMyPackageDirectory={package}", f"/DMyOutputDirectory={output}",
                           f"/DMyAppVersion={app_version}", f"/DMyPackageBuildId={manifest['build_id']}",
                           f"/DMyPackageSha256={manifest['sha256'].lower()}",
                           f"/DMyPackageManifestSha256={manifest_sha256}",
                           f"/DMyPackageLicenseSha256={license_sha256}",
                           f"/DMyPackageEnvironmentSha256={environment_sha256}"]
                if qa:
                    command.extend((
                        "/DMyQaPackage=1",
                        "/DMyQaRuntimeHookSha256=" + manifest["qa_runtime_hook"]["sha256"].lower(),
                    ))
                command.extend(("/F" + Path(QA_PENDING if qa else PENDING).stem, str(recipe)))
                with (output / "setup-build.log").open("xb") as log:
                    log.write(("PACKAGE_BUILD_ID=" + manifest["build_id"] + "\nSOURCE_FRESHNESS=NOT_CHECKED\n").encode())
                    log.flush()
                    try:
                        completed = subprocess.run(command, cwd=root, stdout=log, stderr=subprocess.STDOUT,
                                                   timeout=1800, creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0))
                    except (OSError, subprocess.TimeoutExpired) as exc:
                        raise SetupError("SETUP_COMPILER_FAILED: see selected output setup-build.log") from exc
                if completed.returncode != 0:
                    raise SetupError("SETUP_COMPILER_FAILED: see selected output setup-build.log")
                if (
                    _validate_package(root, package, prepared=True, qa=qa) != manifest
                    or _environment_sha256(root, package) != environment_sha256
                ):
                    raise SetupError("SETUP_PACKAGE_PROVENANCE_MISMATCH")
                guard.verify()
                pending = output / (QA_PENDING if qa else PENDING)
                if not pending.is_file():
                    raise SetupError("SETUP_OUTPUT_MISSING")
                _regular_file(root, pending)
                with pending.open("rb") as stream:
                    if stream.read(2) != b"MZ":
                        raise SetupError("SETUP_OUTPUT_INVALID")
                # Rename on Windows fails if a different writer has created the final target.
                final_name = QA_OUTPUT if qa else OUTPUT
                result.update(status="COMPLETE", setup_executable=str(output / final_name))
                if not qa and not dev:
                    with (output / RELEASE_RECEIPT).open("x", encoding="utf-8") as receipt:
                        json.dump(result, receipt, ensure_ascii=False, indent=2)
                        receipt.write("\n")
                pending.rename(output / final_name)
                return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--package-directory", type=Path, required=True)
    parser.add_argument("--output-directory", type=Path, required=True, help="New absolute directory under this repository's dist.")
    parser.add_argument("--app-version", required=True)
    parser.add_argument("--qa", action="store_true", help="Compile only a validated isolated QA package.")
    parser.add_argument("--iscc", type=Path, help="Existing approved ISCC.exe; otherwise inspect PATH and known installation locations.")
    parser.add_argument("--check-only", action="store_true", help="Validate package and compiler without preparation or output creation.")
    parser.add_argument("--upgrade-from", type=Path,
                        help="Select an absolute completed standard baseline package under dist.")
    args = parser.parse_args()
    try:
        result = build_setup(Path(__file__).resolve().parents[1], args.package_directory,
                             args.output_directory, args.app_version, iscc=args.iscc,
                             check_only=args.check_only, qa=args.qa, upgrade_from=args.upgrade_from)
    except (ValueError, RuntimeError, OSError) as exc:
        code = str(exc) if isinstance(exc, (ValueError, RuntimeError)) else "SETUP_IO_ERROR:" + type(exc).__name__
        print("SETUP_BUILD=NOT_READY:" + code, file=sys.stderr)
        return 2
    print("SETUP_BUILD=" + result["status"])
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
