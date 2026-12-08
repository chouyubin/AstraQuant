"""Build the current declared workspace in place, into one reusable dev folder.

Release freezes and installers retain their original scripts and contracts.
This helper never copies a source tree, installs a tool or starts the app.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys
import uuid

sys.dont_write_bytecode = True
import freeze_source as source

SCHEMA = "AQN-PORTABLE-DEVELOPMENT/1"
NAME = "QuantVista-Simulation-x64"
COLLECT = ("webview", "akshare", "efinance", "openpyxl", "pypdf", "py_mini_racer", "langchain_core", "langgraph")
PACKAGE_SCHEMA = "AQN-DEVELOPMENT-INSTALL-PACKAGE/1"
REVISION_SCOPE = "WORKSPACE_BASE_REVISION_NOT_CONTENT_IDENTITY"


def capture_build_provenance(root: Path, captured_at: str) -> dict:
    """Capture now, during a new build; never backfill a previous executable."""
    head = source.git(root, "rev-parse", "--verify", "HEAD").decode("ascii").strip()
    if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", head):
        raise ValueError("DEVELOPMENT_BUILD_REVISION_INVALID")
    dirty = bool(source.git(root, "status", "--porcelain", "--untracked-files=normal", "--", "src/", "vendor/"))
    # Names and versions only: do not capture pip URLs, environment variables,
    # credentials or configuration files in a distributable package.
    distributions = []
    for item in metadata.distributions():
        name, version = item.metadata.get("Name"), item.version
        if not isinstance(name, str) or not isinstance(version, str) or not name or not version:
            raise ValueError("DEVELOPMENT_BUILD_ENVIRONMENT_INVALID")
        if (not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*", name)
                or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._+!-]*", version)):
            raise ValueError("DEVELOPMENT_BUILD_ENVIRONMENT_INVALID")
        distributions.append(f"{name}=={version}")
    return {
        "source_revision": {"git_head": head, "workspace_dirty": dirty,
                            "identity_scope": REVISION_SCOPE, "captured_at": captured_at},
        "environment_snapshot": {"captured_at": captured_at, "format": "DISTRIBUTION_NAMES_VERSIONS_ONLY/1",
                                 "text": "Python==" + sys.version.split()[0] + "\n"
                                 + "\n".join(sorted(set(distributions), key=str.casefold)) + "\n"},
    }


def validate_owned_tree(directory: Path) -> None:
    """Refuse aliases before any reusable build output can be overwritten."""
    for parent, directories, files in os.walk(directory, followlinks=False):
        for path in [Path(parent), *(Path(parent) / item for item in directories + files)]:
            info = path.lstat()
            if stat.S_ISLNK(info.st_mode) or source._is_reparse(info):
                raise ValueError("DEVELOPMENT_OUTPUT_LINK_INVALID")
            if stat.S_ISREG(info.st_mode) and info.st_nlink != 1:
                raise ValueError("DEVELOPMENT_OUTPUT_HARDLINK_INVALID")
            if not (stat.S_ISREG(info.st_mode) or stat.S_ISDIR(info.st_mode)):
                raise ValueError("DEVELOPMENT_OUTPUT_TYPE_INVALID")


def prepare_layout(root: Path, guard) -> dict[str, Path]:
    root = source._project_root(root)
    parent = root / "build"
    base = parent / "portable-development"
    source._assert_directory_chain(root, base)
    if not parent.exists():
        parent.mkdir()
    guard.add_directory(parent)
    marker = base / "development-state.json"
    if base.exists():
        validate_owned_tree(base)
        try:
            prior = json.loads(marker.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError("DEVELOPMENT_OUTPUT_NOT_OWNED") from exc
        if (type(prior) is not dict or prior.get("schema") != SCHEMA
                or prior.get("workspace") != str(root)
                or prior.get("source_origin") != "DEVELOPMENT_WORKSPACE_IN_PLACE"):
            raise ValueError("DEVELOPMENT_OUTPUT_NOT_OWNED")
        allowed = {"development-state.json", "development-state.tmp", "build.lock", "work", "portable", "temp", "cache", "build.log"}
        if any(item.name not in allowed for item in base.iterdir()):
            raise ValueError("DEVELOPMENT_OUTPUT_UNKNOWN_ENTRY")
    else:
        base.mkdir()
        marker.write_text(json.dumps({
            "schema": SCHEMA, "workspace": str(root),
            "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE", "status": "PREPARED",
        }), encoding="utf-8")
    guard.add_directory(base)
    layout = {"base": base, "marker": marker}
    for name in ("work", "portable", "temp", "cache"):
        directory = base / name
        directory.mkdir(exist_ok=True)
        guard.add_directory(directory)
        layout[name] = directory
    guard.verify()
    return layout


def workspace_binding(root: Path) -> tuple[dict, list[PurePosixPath], str]:
    policy = source._read_release_manifest(root)
    paths = source._workspace_paths(root, policy["paths"])
    files = source._read_workspace(root, paths)
    source._source_guard(files)
    _, digest = source._source_manifest(files)
    return policy, paths, digest


def workspace_generation(root: Path, *, scan_literals: bool) -> tuple[dict, list[PurePosixPath], tuple]:
    """Development change detection only; this is not content-hash evidence."""
    policy = source._read_release_manifest(root)
    paths = source._workspace_paths(root, policy["paths"])

    def versions():
        result = []
        for relative in paths:
            path = source._assert_regular_path(root, relative)
            info = path.lstat()
            result.append((relative.as_posix(), info.st_dev, info.st_ino, info.st_size,
                           info.st_mtime_ns, getattr(info, "st_ctime_ns", 0)))
        return tuple(result)

    before = versions()
    if scan_literals:
        # Retain the original text/JSON/literal safeguards without generating
        # per-file hashes or another source snapshot for a development rebuild.
        source._source_guard(source._read_workspace(root, paths), include_hashes=False)
        if versions() != before:
            raise RuntimeError("DEVELOPMENT_SOURCE_CHANGED_DURING_SCAN")
    return policy, paths, before


def spec_inputs(root: Path, paths: list[PurePosixPath]) -> tuple[list[tuple[str, str]], list[str]]:
    datas = []
    modules = []
    for path in paths:
        parts = path.parts
        if source._is_static_resource(path):
            datas.append((str(root.joinpath(*parts)), str(PurePosixPath(*parts[1:]).parent)))
        elif path.suffix == ".py" and parts[0] in {"src", "vendor"}:
            module_parts = list(parts[1:])
            module_parts[-1] = path.stem
            if module_parts[-1] == "__init__":
                module_parts.pop()
            if module_parts and all(part.isidentifier() for part in module_parts):
                modules.append(".".join(module_parts))
    return datas, sorted(set(modules))


def write_spec(root: Path, layout: dict[str, Path], paths: list[PurePosixPath]) -> Path:
    datas, modules = spec_inputs(root, paths)
    modules += ["pandas", "openpyxl", "et_xmlfile", "stockstats", "baostock"]
    icon = root / "src" / "aq_next" / "static" / "brand" / "quantvista.ico"
    spec = layout["work"] / (NAME + ".spec")
    spec.write_text(
        "from PyInstaller.utils.hooks import collect_all\n"
        f"datas = {datas!r}\nbinaries = []\nhiddenimports = {modules!r}\n"
        f"for package in {COLLECT!r}:\n"
        "    package_datas, package_binaries, package_hidden = collect_all(package)\n"
        "    datas += package_datas\n    binaries += package_binaries\n    hiddenimports += package_hidden\n"
        f"a = Analysis([{str(root / 'src' / 'aq_next' / 'desktop.py')!r}], "
        f"pathex={[str(root / 'src'), str(root / 'vendor')]!r}, binaries=binaries, datas=datas, "
        "hiddenimports=hiddenimports, hookspath=[], hooksconfig={}, runtime_hooks=[], excludes=[], noarchive=False, optimize=0)\n"
        "pyz = PYZ(a.pure)\n"
        "exe = EXE(pyz, a.scripts, a.binaries, a.datas, [], "
        f"name={NAME!r}, debug=False, bootloader_ignore_signals=False, strip=False, upx=False, "
        f"console=False, disable_windowed_traceback=False, icon={str(icon)!r})\n",
        encoding="utf-8",
    )
    return spec


def build_environment(root: Path, layout: dict[str, Path]) -> dict[str, str]:
    return {**os.environ,
        "TEMP": str(layout["temp"]), "TMP": str(layout["temp"]), "TMPDIR": str(layout["temp"]),
        "PYINSTALLER_CONFIG_DIR": str(layout["cache"] / "pyinstaller"),
        "XDG_CACHE_HOME": str(layout["cache"]),
        "PYTHONDONTWRITEBYTECODE": "1",
        "PYTHONPYCACHEPREFIX": str(layout["cache"] / "pycache"),
        "PYTHONPATH": os.pathsep.join([str(root / "src"), str(root / "vendor")]),
    }


def run_step(command: list[str], root: Path, environment: dict[str, str], log, *, timeout: int = 1800) -> None:
    log.write("\nSTEP " + subprocess.list2cmdline(command) + "\n")
    log.flush()
    result = subprocess.run(command, cwd=root, env=environment, stdout=log, stderr=subprocess.STDOUT, timeout=timeout)
    log.flush()
    if result.returncode:
        raise RuntimeError(f"DEVELOPMENT_BUILD_STEP_FAILED:{result.returncode}:{Path(command[0]).name}")


@contextmanager
def build_lock(path: Path):
    import msvcrt
    with path.open("a+b") as stream:
        if stream.tell() == 0:
            stream.write(b"0")
            stream.flush()
        stream.seek(0)
        try:
            msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError as exc:
            raise RuntimeError("DEVELOPMENT_BUILD_ALREADY_RUNNING") from exc
        try:
            yield
        finally:
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)


def _json_file(path: Path) -> dict:
    if path.stat().st_size > 1024 * 1024:
        raise ValueError("DEVELOPMENT_PACKAGE_RECORD_TOO_LARGE")
    value = source._strict_json(path.read_text(encoding="utf-8"))
    if type(value) is not dict:
        raise ValueError("DEVELOPMENT_PACKAGE_RECORD_INVALID")
    return value


def _owned_preparation(path: Path) -> dict | None:
    if not path.exists():
        return None
    value = _json_file(path)
    if (value.get("package_preparation") != PACKAGE_SCHEMA
            or value.get("source_origin") != "DEVELOPMENT_WORKSPACE_IN_PLACE"):
        raise ValueError("DEVELOPMENT_PACKAGE_OUTPUT_NOT_OWNED")
    return value


def _atomic_output(path: Path, content: bytes, guard) -> None:
    temporary = path.with_name("." + path.name + ".preparing")
    guard.verify()
    if path.exists() and path.read_bytes() == content:
        return
    with temporary.open("xb") as stream:
        # A failed write is left visibly incomplete, never installed.
        stream.write(content)
        stream.flush()
        os.fsync(stream.fileno())
    guard.verify()
    temporary.replace(path)


def invalidate_prepared_package(layout: dict[str, Path], guard) -> None:
    """A reused development target must not retain an installable old manifest."""
    manifest = layout["portable"] / "build-manifest.json"
    if _owned_preparation(manifest) is not None:
        blocked = {"package_preparation": PACKAGE_SCHEMA, "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE",
                   "status": "BUILDING_OR_FAILED", "executable": None, "sha256": None,
                   "git_head": None, "build_id": None}
        _atomic_output(manifest, (json.dumps(blocked, indent=2) + "\n").encode(), guard)


def _package_manifest(state: dict, root: Path, package: Path) -> tuple[dict, str]:
    if (state.get("schema") != SCHEMA or state.get("workspace") != str(root)
            or state.get("source_origin") != "DEVELOPMENT_WORKSPACE_IN_PLACE"
            or state.get("status") != "COMPLETE" or state.get("source_snapshot") is not False
            or state.get("executable") != str(package / (NAME + ".exe"))
            or state.get("frozen_resource_check") != "PASS"):
        raise ValueError("DEVELOPMENT_PACKAGE_BUILD_NOT_COMPLETE_OR_BOUND")
    missing = [key for key in ("build_id", "source_revision", "companions", "environment_snapshot") if key not in state]
    if missing:
        raise ValueError("DEVELOPMENT_PACKAGE_PROVENANCE_MISSING:" + ",".join(missing))
    revision, environment = state["source_revision"], state["environment_snapshot"]
    if (type(state["build_id"]) is not str or not re.fullmatch(r"dev-[0-9TZ]+-[0-9a-f]{12}", state["build_id"])
            or type(revision) is not dict
            or set(revision) != {"git_head", "workspace_dirty", "identity_scope", "captured_at"}
            or revision.get("identity_scope") != REVISION_SCOPE
            or type(revision.get("workspace_dirty")) is not bool
            or type(revision.get("git_head")) is not str
            or not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", revision["git_head"])
            or revision.get("captured_at") != state.get("started_at")
            or type(environment) is not dict or environment.get("captured_at") != state.get("started_at")
            or set(environment) != {"captured_at", "format", "text"}
            or environment.get("format") != "DISTRIBUTION_NAMES_VERSIONS_ONLY/1"
            or type(environment.get("text")) is not str or not environment["text"].strip()):
        raise ValueError("DEVELOPMENT_PACKAGE_PROVENANCE_INVALID")
    entries = environment["text"].splitlines()
    if (not entries or not entries[0].startswith("Python==")
            or any(not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]*==[A-Za-z0-9][A-Za-z0-9._+!-]*", entry)
                   for entry in entries)):
        raise ValueError("DEVELOPMENT_PACKAGE_ENVIRONMENT_INVALID")
    try:
        started = datetime.fromisoformat(state["started_at"])
        finished = datetime.fromisoformat(state["finished_at"])
        if started.tzinfo is None or finished.tzinfo is None or finished < started:
            raise ValueError()
    except (KeyError, TypeError, ValueError) as exc:
        raise ValueError("DEVELOPMENT_PACKAGE_BUILD_TIME_INVALID") from exc
    companions = state["companions"]
    if (type(companions) is not list or len(companions) != 1 or type(companions[0]) is not dict
            or set(companions[0]) != {"path", "source_path", "sha256"}
            or companions[0]["path"] != source.LICENSE_OUTPUT
            or companions[0]["source_path"] != source.LICENSE_PATH.as_posix()
            or type(companions[0]["sha256"]) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", companions[0]["sha256"])
            or type(state.get("executable_sha256")) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", state["executable_sha256"])):
        raise ValueError("DEVELOPMENT_PACKAGE_FILE_BINDING_INVALID")
    if (state.get("build_mode", "DEVELOPMENT") not in ("DEVELOPMENT", "DEVELOPMENT_INCREMENTAL")
            or type(state.get("release_manifest_sha256")) is not str
            or not re.fullmatch(r"[0-9a-f]{64}", state["release_manifest_sha256"])):
        raise ValueError("DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID")
    incremental = state.get("build_mode") == "DEVELOPMENT_INCREMENTAL"
    if incremental:
        if (state.get("source_content_hashing") is not False
                or state.get("source_change_detection") != "FILE_VERSION_METADATA_ONLY"
                or state.get("source_metadata_unchanged_during_build") is not True):
            raise ValueError("DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID")
    else:
        if (type(state.get("source_content_sha256")) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", state["source_content_sha256"])
                or state.get("source_change_detection", "SOURCE_CONTENT_HASH") != "SOURCE_CONTENT_HASH"
                or state.get("source_content_hashing", True) is not True
                or state.get("source_unchanged_during_build") is not True):
            raise ValueError("DEVELOPMENT_PACKAGE_SOURCE_BINDING_INVALID")
    manifest = {
        "package_preparation": PACKAGE_SCHEMA, "status": "COMPLETE", "build_id": state["build_id"],
        "executable": NAME + ".exe", "sha256": state["executable_sha256"],
        "git_head": revision["git_head"], "source_revision": revision,
        "source_origin": state["source_origin"], "build_mode": state.get("build_mode", "DEVELOPMENT"),
        "source_snapshot": False, "source_content_hashing": not incremental,
        "source_change_detection": "FILE_VERSION_METADATA_ONLY" if incremental else "SOURCE_CONTENT_HASH",
        "source_manifest_sha256": None if incremental else state["source_content_sha256"],
        "release_manifest_sha256": state.get("release_manifest_sha256"),
        "companions": companions, "built_started_at": state["started_at"], "built_finished_at": state["finished_at"],
        "environment_capture": {key: environment[key] for key in ("captured_at", "format")},
        "frozen_resource_check": "PASS", "package_signature": None,
        "user_paper_uat": "NOT_READY", "real_provider": "UNVERIFIED", "native_ui": "UNVERIFIED_AT_BUILD",
    }
    return manifest, environment["text"]


def prepare_package(root: Path, package_directory: Path) -> Path:
    """Prepare existing bytes only, using provenance captured by their build."""
    root = source._project_root(root)
    expected = root / "build" / "portable-development" / "portable"
    if not package_directory.is_absolute() or package_directory != expected or not expected.is_dir():
        raise ValueError("DEVELOPMENT_PACKAGE_SELECTION_INVALID")
    with source.OutputDirectoryGuard(root) as guard:
        layout = prepare_layout(root, guard)
        with build_lock(layout["base"] / "build.lock"):
            return prepare_locked_package(root, layout, guard)


def prepare_locked_package(root: Path, layout: dict[str, Path], guard) -> Path:
    """Original preparation body; caller holds the development build lock."""
    expected = layout["portable"]
    state = _json_file(layout["marker"])
    packaged_state = _json_file(expected / "development-build.json")
    if state != packaged_state:
        raise ValueError("DEVELOPMENT_PACKAGE_BUILD_RECORD_MISMATCH")
    manifest, environment = _package_manifest(state, root, expected)
    # No current HEAD, environment inventory, source scan or archive
    # re-verification can substitute for missing build-time provenance.
    for name, digest in ((NAME + ".exe", manifest["sha256"]),
                         (source.LICENSE_OUTPUT, manifest["companions"][0]["sha256"])):
        relative = PurePosixPath((expected / name).relative_to(root).as_posix())
        content = source._read_stable_file(root, relative)
        if hashlib.sha256(content).hexdigest() != digest:
            raise ValueError("DEVELOPMENT_PACKAGE_FILE_CHANGED:" + name)
    manifest_path = expected / "build-manifest.json"
    previous = _owned_preparation(manifest_path)
    environment_path = expected / "environment.txt"
    environment_bytes = environment.encode("utf-8")
    if environment_path.exists() and previous is None and environment_path.read_bytes() != environment_bytes:
        raise ValueError("DEVELOPMENT_PACKAGE_ENVIRONMENT_NOT_OWNED")
    guard.verify()
    _atomic_output(environment_path, environment_bytes, guard)
    # Installers can consume the package only after this last publish.
    _atomic_output(manifest_path, (json.dumps(manifest, ensure_ascii=False, indent=2) + "\n").encode("utf-8"), guard)
    print("DEVELOPMENT_PACKAGE=PREPARED", flush=True)
    print("PACKAGE=" + str(expected), flush=True)
    return manifest_path


def build(root: Path, *, incremental: bool = False) -> Path:
    root = source._project_root(root)
    with source.OutputDirectoryGuard(root) as guard:
        layout = prepare_layout(root, guard)
        with build_lock(layout["base"] / "build.lock"):
            state = {
                "schema": SCHEMA, "workspace": str(root), "source_origin": "DEVELOPMENT_WORKSPACE_IN_PLACE",
                "source_snapshot": False, "status": "BUILDING", "started_at": datetime.now(timezone.utc).isoformat(),
                "user_paper_uat": "NOT_READY", "native_ui": "UNVERIFIED_AT_BUILD", "real_provider": "UNVERIFIED",
            }
            if incremental:
                state.update(build_mode="DEVELOPMENT_INCREMENTAL", source_content_hashing=False,
                             source_change_detection="FILE_VERSION_METADATA_ONLY")

            def publish() -> None:
                guard.verify()
                temporary = layout["base"] / "development-state.tmp"
                temporary.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                temporary.replace(layout["marker"])

            # Invalidate the prior developer package status before starting a
            # new attempt, even if PyInstaller later exits before replacing EXE.
            package_manifest = layout["portable"] / "development-build.json"
            try:
                invalidate_prepared_package(layout, guard)
                publish()
                package_manifest.write_text(json.dumps(state, indent=2) + "\n", encoding="utf-8")
                state["build_id"] = "dev-" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid.uuid4().hex[:12]
                state.update(capture_build_provenance(root, state["started_at"]))
                if incremental:
                    policy, paths, initial_binding = workspace_generation(root, scan_literals=True)
                else:
                    policy, paths, initial_binding = workspace_binding(root)
                spec = write_spec(root, layout, paths)
                environment = build_environment(root, layout)
                executable = layout["portable"] / (NAME + ".exe")
                print("DEVELOPMENT_OUTPUT=" + str(layout["portable"]), flush=True)
                print("BUILD_LOG=" + str(layout["base"] / "build.log"), flush=True)
                with (layout["base"] / "build.log").open("w", encoding="utf-8") as log:
                    run_step([sys.executable, "-B", "-m", "PyInstaller", "--noconfirm", "--distpath", str(layout["portable"]),
                              "--workpath", str(layout["work"]), str(spec)], root, environment, log)
                    if not executable.is_file():
                        raise RuntimeError("DEVELOPMENT_EXECUTABLE_MISSING")
                    verification = [sys.executable, "-B", str(root / "packaging" / "verify_frozen_archive.py"),
                                    "--executable", str(executable)]
                    if incremental:
                        verification += ["--declared-workspace", str(root), "--archive-only"]
                    run_step(verification, root, environment, log, timeout=120)
                if incremental:
                    ending_policy, ending_paths, final_binding = workspace_generation(root, scan_literals=False)
                else:
                    ending_policy, ending_paths, final_binding = workspace_binding(root)
                if (policy["sha256"] != ending_policy["sha256"] or paths != ending_paths or initial_binding != final_binding):
                    raise RuntimeError("DEVELOPMENT_SOURCE_CHANGED_DURING_BUILD")
                guard.verify()
                license_bytes = source._read_stable_file(root, source.LICENSE_PATH)
                (layout["portable"] / source.LICENSE_OUTPUT).write_bytes(license_bytes)
                (layout["portable"] / "README.txt").write_text(
                    "QuantVista portable development build\n\n"
                    "Entry: QuantVista-Simulation-x64.exe\n"
                    "Built directly from the declared current workspace; no source snapshot.\n"
                    "This package has not been installed or launched for native/user acceptance.\n"
                    "No accounts, credentials or data profiles are included.\n"
                    "The original desktop account/profile selection applies when explicitly launched.\n"
                    "USER_PAPER_UAT=NOT_READY; NATIVE_UI=UNVERIFIED_AT_BUILD.\n",
                    encoding="utf-8",
                )
                state.update(status="COMPLETE", finished_at=datetime.now(timezone.utc).isoformat(),
                             executable=str(executable), executable_sha256=hashlib.sha256(executable.read_bytes()).hexdigest(),
                             release_manifest_sha256=policy["sha256"],
                             source_file_count=len(paths),
                             frozen_resource_check="PASS", setup_built=False)
                state["companions"] = [{"path": source.LICENSE_OUTPUT, "source_path": source.LICENSE_PATH.as_posix(),
                                        "sha256": hashlib.sha256(license_bytes).hexdigest()}]
                if incremental:
                    state.update(source_metadata_unchanged_during_build=True,
                                 frozen_resource_check_mode="DECLARED_ARCHIVE_MEMBERS",
                                 frozen_runtime_probe="NOT_RUN")
                else:
                    state.update(source_content_sha256=final_binding, source_unchanged_during_build=True)
                publish()
                package_manifest.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                print("EXE=" + str(executable), flush=True)
                print("DEVELOPMENT_BUILD=COMPLETE", flush=True)
                return executable
            except BaseException as exc:
                state.update(status="FAILED", error=f"{type(exc).__name__}: {exc}")
                publish()
                try:
                    package_manifest.write_text(json.dumps(state, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
                except OSError:
                    # An unavailable package file must not prevent the owner
                    # marker from recording failure or hide the original error.
                    print("PACKAGE_STATUS_UNWRITABLE_USE_DEVELOPMENT_STATE", flush=True)
                raise


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--incremental", action="store_true",
                        help="Reuse development output/cache with metadata change detection, no full-source hashing.")
    parser.add_argument("--prepare-package", type=Path,
                        help="Select the completed development package for installer manifest preparation; do not compile.")
    args = parser.parse_args()
    if args.prepare_package:
        if args.incremental:
            parser.error("--prepare-package cannot compile or select a new build mode")
        try:
            prepare_package(args.root, args.prepare_package)
        except (ValueError, RuntimeError) as error:
            print("DEVELOPMENT_PACKAGE=NOT_READY:" + str(error), file=sys.stderr)
            raise SystemExit(2) from None
    else:
        build(args.root, incremental=args.incremental)
