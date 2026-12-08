"""Freeze an explicit, guarded product-source snapshot for Windows packaging."""
from __future__ import annotations

import argparse
from contextlib import nullcontext
import ctypes
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import stat
import subprocess
import sys


SOURCE_ROOTS = {"src", "vendor"}
SOURCE_MODES = {"git-commit", "workspace"}
LEGACY_CODE_SUFFIXES = {".py", ".html", ".js", ".css"}
RESOURCE_SUFFIXES = {
    ".css", ".gif", ".html", ".ico", ".jpeg", ".jpg", ".js", ".json",
    ".map", ".png", ".svg", ".ttf", ".txt", ".webp", ".woff", ".woff2",
}
TEXT_SECRET_SUFFIXES = {".css", ".html", ".js", ".json", ".map", ".ps1", ".py", ".svg", ".txt"}
PINGAN_LABEL_DICTIONARY = PurePosixPath("src/aq_next/static/integrations/pingan-skill/label_value_ids")
RELEASE_MANIFEST = PurePosixPath("packaging/release-sources.json")
LICENSE_PATH = PurePosixPath("vendor/TRADINGAGENTS-LICENSE")
LICENSE_OUTPUT = "TRADINGAGENTS-LICENSE.txt"
INDEPENDENT_LAUNCHER_PATH = PurePosixPath("scripts/start_independent_paper.ps1")
SECRET_POLICY = "COMMON_SECRET_LITERALS_V1"
PRIVATE_KEY_PATTERN = re.compile(
    r"-----BEGIN (?:RSA |EC |DSA |OPENSSH )?PRIVATE KEY-----"
)
TOKEN_PATTERNS = (
    ("OPENAI_STYLE_TOKEN", re.compile(r"\bsk-[A-Za-z0-9_-]{16,}\b")),
    ("GITHUB_TOKEN", re.compile(r"\b(?:ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,})\b")),
    ("AWS_ACCESS_KEY", re.compile(r"\bAKIA[0-9A-Z]{16}\b")),
    ("GOOGLE_API_KEY", re.compile(r"\bAIza[0-9A-Za-z_-]{30,}\b")),
    ("SLACK_TOKEN", re.compile(r"\bxox[baprs]-[0-9A-Za-z-]{10,}\b")),
    ("HUGGINGFACE_TOKEN", re.compile(r"\bhf_[A-Za-z0-9]{20,}\b")),
)
LITERAL_ASSIGNMENT = re.compile(
    r"(?i)(?:api[_-]?key|access[_-]?token|auth[_-]?token|token|secret|password|"
    r"client[_-]?secret|access[_-]?key)\s*[:=]\s*(['\"])([^'\"\r\n]+)\1"
)
PLACEHOLDER_VALUES = {
    "example", "placeholder", "redacted", "not-configured", "not_configured",
    "unavailable", "disabled",
}
SENSITIVE_JSON_KEYS = {
    "apikey", "accesskey", "accesstoken", "authtoken", "clientsecret",
    "password", "secret", "token",
}


if os.name == "nt":
    from ctypes import wintypes

    class _ByHandleFileInformation(ctypes.Structure):
        _fields_ = [
            ("dwFileAttributes", wintypes.DWORD),
            ("ftCreationTime", wintypes.FILETIME),
            ("ftLastAccessTime", wintypes.FILETIME),
            ("ftLastWriteTime", wintypes.FILETIME),
            ("dwVolumeSerialNumber", wintypes.DWORD),
            ("nFileSizeHigh", wintypes.DWORD),
            ("nFileSizeLow", wintypes.DWORD),
            ("nNumberOfLinks", wintypes.DWORD),
            ("nFileIndexHigh", wintypes.DWORD),
            ("nFileIndexLow", wintypes.DWORD),
        ]

    _kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    _create_file = _kernel32.CreateFileW
    _create_file.argtypes = [
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    ]
    _create_file.restype = wintypes.HANDLE
    _get_file_information = _kernel32.GetFileInformationByHandle
    _get_file_information.argtypes = [wintypes.HANDLE, ctypes.POINTER(_ByHandleFileInformation)]
    _get_file_information.restype = wintypes.BOOL
    _close_handle = _kernel32.CloseHandle
    _close_handle.argtypes = [wintypes.HANDLE]
    _close_handle.restype = wintypes.BOOL


def _open_directory_handle(path: Path) -> tuple[int, tuple[int, int, int]]:
    if os.name != "nt":
        raise ValueError("BUILD_OUTPUT_GUARD_UNSUPPORTED_PLATFORM")
    handle = _create_file(
        str(path),
        0x80000000,  # GENERIC_READ: makes the no-DELETE share contract effective
        0x00000001 | 0x00000002,  # share read/write, deliberately not DELETE
        None,
        3,  # OPEN_EXISTING
        0x02000000 | 0x00200000,  # BACKUP_SEMANTICS | OPEN_REPARSE_POINT
        None,
    )
    if handle == wintypes.HANDLE(-1).value:
        raise OSError(ctypes.get_last_error(), f"cannot guard output directory: {path}")
    info = _ByHandleFileInformation()
    if not _get_file_information(handle, ctypes.byref(info)):
        error = ctypes.get_last_error()
        _close_handle(handle)
        raise OSError(error, f"cannot identify output directory: {path}")
    if info.dwFileAttributes & 0x400 or not info.dwFileAttributes & 0x10:
        _close_handle(handle)
        raise ValueError("BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID")
    identity = (info.dwVolumeSerialNumber, info.nFileIndexHigh, info.nFileIndexLow)
    return handle, identity


class OutputDirectoryGuard:
    """Hold non-DELETE-sharing handles for every protected output ancestor."""

    def __init__(self, root: Path, targets: list[Path] | tuple[Path, ...] = ()):
        self.root = _project_root(root)
        self.targets = [Path(target) for target in targets]
        self._records: dict[str, tuple[Path, int, tuple[int, int, int]]] = {}

    def __enter__(self):
        if os.name != "nt":
            raise ValueError("BUILD_OUTPUT_GUARD_UNSUPPORTED_PLATFORM")
        self.add_directory(self.root)
        for target in self.targets:
            absolute = _absolute(target, self.root)
            try:
                relative = absolute.parent.relative_to(self.root)
            except ValueError as exc:
                raise ValueError("BUILD_OUTPUT_DIRECTORY_ESCAPE") from exc
            current = self.root
            for part in relative.parts:
                current = current / part
                if not os.path.lexists(current):
                    raise ValueError("BUILD_OUTPUT_PARENT_MISSING")
                self.add_directory(current)
        return self

    def add_directory(self, path: Path) -> None:
        path = _absolute(path, self.root)
        try:
            path.relative_to(self.root)
        except ValueError as exc:
            raise ValueError("BUILD_OUTPUT_DIRECTORY_ESCAPE") from exc
        key = os.path.normcase(str(path))
        if key in self._records:
            return
        handle, identity = _open_directory_handle(path)
        self._records[key] = (path, handle, identity)

    def verify(self) -> None:
        for path, _handle, expected in self._records.values():
            check, actual = _open_directory_handle(path)
            _close_handle(check)
            if actual != expected:
                raise ValueError("BUILD_OUTPUT_IDENTITY_CHANGED")

    def __exit__(self, exc_type, exc, traceback):
        for _path, handle, _identity in reversed(tuple(self._records.values())):
            _close_handle(handle)
        self._records.clear()


def _guard_checkpoint(_name: str, guard: OutputDirectoryGuard) -> None:
    guard.verify()


def git(root: Path, *args: str) -> bytes:
    return subprocess.run(
        ["git", "-C", str(root), *args], check=True, stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    ).stdout


def _is_reparse(info: os.stat_result) -> bool:
    attributes = getattr(info, "st_file_attributes", 0)
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _project_root(root: Path) -> Path:
    absolute = Path(os.path.abspath(root))
    info = os.lstat(absolute)
    if stat.S_ISLNK(info.st_mode) or _is_reparse(info) or not stat.S_ISDIR(info.st_mode):
        raise ValueError("BUILD_PROJECT_ROOT_INVALID")
    return absolute.resolve(strict=True)


def _absolute(path: Path, root: Path) -> Path:
    return Path(os.path.abspath(path if path.is_absolute() else root / path))


def _assert_directory_chain(root: Path, directory: Path) -> None:
    try:
        relative = directory.relative_to(root)
    except ValueError as exc:
        raise ValueError("BUILD_OUTPUT_DIRECTORY_ESCAPE") from exc
    current = root
    for part in relative.parts:
        current = current / part
        if not os.path.lexists(current):
            break
        info = os.lstat(current)
        if stat.S_ISLNK(info.st_mode) or _is_reparse(info):
            raise ValueError("BUILD_OUTPUT_ANCESTOR_REPARSE_INVALID")
        if not stat.S_ISDIR(info.st_mode):
            raise ValueError("BUILD_OUTPUT_ANCESTOR_NOT_DIRECTORY")
        try:
            current.resolve(strict=True).relative_to(root)
        except (OSError, ValueError) as exc:
            raise ValueError("BUILD_OUTPUT_DIRECTORY_ESCAPE") from exc


def validate_new_output_path(
    root: Path, target: Path, allowed_output_root: str = "build",
) -> Path:
    root = _project_root(root)
    if allowed_output_root not in {"build", "dist"}:
        raise ValueError("BUILD_OUTPUT_ROOT_INVALID")
    target = _absolute(target, root)
    allowed = root / allowed_output_root
    try:
        relative = target.relative_to(allowed)
    except ValueError as exc:
        raise ValueError("BUILD_OUTPUT_DIRECTORY_ESCAPE") from exc
    if not relative.parts:
        raise ValueError("BUILD_OUTPUT_TARGET_INVALID")
    _assert_directory_chain(root, target.parent)
    if os.path.lexists(target):
        raise FileExistsError(target)
    return target


def prepare_output_directory(root: Path, target: Path, allowed_output_root: str) -> Path:
    root = _project_root(root)
    target = validate_new_output_path(root, target, allowed_output_root)
    allowed = root / allowed_output_root
    if not os.path.lexists(allowed):
        allowed.mkdir(exist_ok=False)
    _assert_directory_chain(root, allowed)
    target.mkdir(parents=False, exist_ok=False)
    _assert_directory_chain(root, target)
    return target


def _relative(raw_path: bytes | str) -> PurePosixPath:
    text = raw_path.decode("utf-8") if isinstance(raw_path, bytes) else raw_path
    relative = PurePosixPath(text)
    if (
        len(relative.parts) < 2
        or (relative.parts[0] not in SOURCE_ROOTS and relative != INDEPENDENT_LAUNCHER_PATH)
        or any(part in {"", ".", ".."} or "\\" in part or ":" in part
               for part in relative.parts)
    ):
        raise ValueError("BUILD_SOURCE_PATH_OR_MODE_INVALID")
    return relative


def _target_parts(relative: PurePosixPath) -> tuple[str, ...]:
    return relative.parts[1:] if relative.parts[0] == "src" else relative.parts


def _is_static_resource(relative: PurePosixPath) -> bool:
    return (
        relative.parts[:3] == ("src", "aq_next", "static")
        or (relative.parts[0] == "vendor" and "static" in relative.parts[1:-1])
    )


def _production_kind(relative: PurePosixPath) -> str | None:
    if relative == LICENSE_PATH:
        return "LICENSE"
    if relative == INDEPENDENT_LAUNCHER_PATH:
        return "SOURCE"
    if _is_static_resource(relative):
        if relative.suffix.lower() not in RESOURCE_SUFFIXES and relative != PINGAN_LABEL_DICTIONARY:
            raise ValueError(f"BUILD_RESOURCE_SUFFIX_INVALID:{relative.as_posix()}")
        return "STATIC_RESOURCE"
    if relative.suffix.lower() in LEGACY_CODE_SUFFIXES:
        return "SOURCE"
    return None


def _validate_collisions(paths: list[PurePosixPath]) -> None:
    source_keys: set[str] = set()
    target_keys: set[str] = set()
    for relative in paths:
        source_key = relative.as_posix().casefold()
        target_key = "/".join(_target_parts(relative)).casefold()
        if source_key in source_keys or target_key in target_keys:
            raise ValueError("BUILD_SOURCE_PATH_CONFLICT")
        source_keys.add(source_key)
        target_keys.add(target_key)


def _assert_regular_path(root: Path, relative: PurePosixPath) -> Path:
    current = root
    for index, part in enumerate(relative.parts):
        current = current / part
        try:
            info = os.lstat(current)
        except FileNotFoundError as exc:
            raise ValueError(f"BUILD_SOURCE_MISSING:{relative.as_posix()}") from exc
        if stat.S_ISLNK(info.st_mode) or _is_reparse(info):
            raise ValueError(f"BUILD_SOURCE_LINK_OR_REPARSE_INVALID:{relative.as_posix()}")
        if index < len(relative.parts) - 1 and not stat.S_ISDIR(info.st_mode):
            raise ValueError(f"BUILD_SOURCE_PATH_OR_MODE_INVALID:{relative.as_posix()}")
    if not stat.S_ISREG(info.st_mode):
        raise ValueError(f"BUILD_SOURCE_PATH_OR_MODE_INVALID:{relative.as_posix()}")
    try:
        current.resolve(strict=True).relative_to(root)
    except (OSError, ValueError) as exc:
        raise ValueError(f"BUILD_SOURCE_DIRECTORY_ESCAPE:{relative.as_posix()}") from exc
    return current


def _read_stable_file(root: Path, relative: PurePosixPath) -> bytes:
    source = _assert_regular_path(root, relative)
    before = os.lstat(source)
    content = source.read_bytes()
    after = os.lstat(source)
    identity_before = (
        before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns,
        getattr(before, "st_ctime_ns", 0),
    )
    identity_after = (
        after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns,
        getattr(after, "st_ctime_ns", 0),
    )
    if identity_before != identity_after or len(content) != after.st_size:
        raise ValueError("BUILD_WORKSPACE_CHANGED_DURING_SCAN")
    return content


def _unique_json_object(pairs):
    value = {}
    for key, child in pairs:
        if key in value:
            # Reject before a later placeholder can hide an earlier value.
            # Do not include either the key or its values in an error.
            raise ValueError("DUPLICATE_JSON_KEY")
        value[key] = child
    return value


def _invalid_json_constant(_value):
    raise ValueError("INVALID_JSON_CONSTANT")


def _strict_json(text: str):
    return json.loads(
        text, object_pairs_hook=_unique_json_object,
        parse_constant=_invalid_json_constant,
    )


def _release_manifest_path(root: Path, path: Path | None) -> PurePosixPath:
    manifest_path = _absolute(path or Path(*RELEASE_MANIFEST.parts), root)
    try:
        relative = PurePosixPath(manifest_path.relative_to(root).as_posix())
    except ValueError as exc:
        raise ValueError("BUILD_RELEASE_MANIFEST_ESCAPE") from exc
    if relative != RELEASE_MANIFEST:
        raise ValueError("BUILD_RELEASE_MANIFEST_PATH_INVALID")
    return relative


def _read_release_manifest(root: Path, path: Path | None = None) -> dict:
    return _parse_release_manifest(_read_stable_file(root, _release_manifest_path(root, path)))


def _parse_release_manifest(raw: bytes) -> dict:
    try:
        body = _strict_json(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError) as exc:
        raise ValueError("BUILD_RELEASE_MANIFEST_INVALID") from exc
    if type(body) is not dict or set(body) != {"schema_version", "paths", "license_companions"}:
        raise ValueError("BUILD_RELEASE_MANIFEST_INVALID")
    if body["schema_version"] != 1 or not isinstance(body["paths"], list):
        raise ValueError("BUILD_RELEASE_MANIFEST_INVALID")
    paths = [_relative(item) if isinstance(item, str) else None for item in body["paths"]]
    if any(item is None for item in paths) or paths != sorted(paths, key=lambda item: item.as_posix()):
        raise ValueError("BUILD_RELEASE_MANIFEST_PATHS_INVALID")
    if len(paths) != len(set(paths)) or any(_production_kind(item) is None for item in paths):
        raise ValueError("BUILD_RELEASE_MANIFEST_PATHS_INVALID")
    expected_companions = [{"source": LICENSE_PATH.as_posix(), "output": LICENSE_OUTPUT}]
    if body["license_companions"] != expected_companions or LICENSE_PATH not in paths:
        raise ValueError("BUILD_RELEASE_MANIFEST_LICENSE_INVALID")
    _validate_collisions(paths)
    return {
        "bytes": raw,
        "path": RELEASE_MANIFEST.as_posix(),
        "sha256": hashlib.sha256(raw).hexdigest(),
        "paths": paths,
        "license_companions": expected_companions,
    }


def _workspace_paths(root: Path, declared: list[PurePosixPath]) -> list[PurePosixPath]:
    if git(root, "ls-files", "-u", "-z", "--", "src/", "vendor/", INDEPENDENT_LAUNCHER_PATH.as_posix()):
        raise ValueError("BUILD_SOURCE_UNMERGED_PATH")
    raw_paths = git(
        root, "ls-files", "-z", "--cached", "--others", "--exclude-standard",
        "--", "src/", "vendor/", INDEPENDENT_LAUNCHER_PATH.as_posix(),
    )
    discovered: list[PurePosixPath] = []
    for raw in raw_paths.split(b"\0"):
        if not raw:
            continue
        relative = _relative(raw)
        try:
            os.lstat(root.joinpath(*relative.parts))
        except FileNotFoundError:
            continue
        if _production_kind(relative) is not None:
            discovered.append(relative)
    discovered.sort(key=lambda item: item.as_posix())
    _validate_collisions(discovered)
    _assert_release_paths(declared, discovered)
    return discovered


def _assert_release_paths(declared: list[PurePosixPath], discovered: list[PurePosixPath]) -> None:
    declared_set = set(declared)
    discovered_set = set(discovered)
    undeclared = sorted(discovered_set - declared_set, key=lambda item: item.as_posix())
    missing = sorted(declared_set - discovered_set, key=lambda item: item.as_posix())
    if undeclared:
        raise ValueError(f"BUILD_SOURCE_UNDECLARED_PATH:{undeclared[0].as_posix()}")
    if missing:
        raise ValueError(f"BUILD_RELEASE_SOURCE_MISSING:{missing[0].as_posix()}")


def _read_workspace(root: Path, paths: list[PurePosixPath]) -> list[tuple[PurePosixPath, bytes]]:
    return [(relative, _read_stable_file(root, relative)) for relative in paths]


def _read_committed_release_manifest(root: Path, head: str, path: Path | None) -> dict:
    name = _release_manifest_path(root, path).as_posix()
    entry = git(root, "ls-tree", "-z", "--full-tree", head, "--", name)
    if not entry:
        raise ValueError("BUILD_RELEASE_MANIFEST_NOT_COMMITTED")
    header, actual = entry.removesuffix(b"\0").split(b"\t", 1)
    mode, kind, blob = header.decode("ascii").split()
    if actual.decode("utf-8") != name or mode not in {"100644", "100755"} or kind != "blob":
        raise ValueError("BUILD_RELEASE_MANIFEST_PATH_INVALID")
    return _parse_release_manifest(git(root, "cat-file", "blob", blob))


def _freeze_commit(root: Path, head: str) -> list[tuple[PurePosixPath, bytes]]:
    entries = git(root, "ls-tree", "-rz", "--full-tree", head, "--", "src/", "vendor/", INDEPENDENT_LAUNCHER_PATH.as_posix())
    files: list[tuple[PurePosixPath, bytes]] = []
    paths: list[PurePosixPath] = []
    for entry in entries.split(b"\0"):
        if not entry:
            continue
        header, raw_path = entry.split(b"\t", 1)
        mode, kind, blob = header.decode("ascii").split()
        relative = _relative(raw_path)
        if _production_kind(relative) is None:
            continue
        if mode not in {"100644", "100755"} or kind != "blob":
            raise ValueError("BUILD_SOURCE_PATH_OR_MODE_INVALID")
        paths.append(relative)
        files.append((relative, git(root, "cat-file", "blob", blob)))
    _validate_collisions(paths)
    return files


def _looks_like_literal_secret(value: str) -> bool:
    value = value.strip()
    if len(value) < 8 or any(character.isspace() for character in value):
        return False
    if value.lower() in PLACEHOLDER_VALUES:
        return False
    if re.fullmatch(r"[A-Z][A-Z0-9_]{5,}", value):
        return False
    try:
        value.encode("ascii")
    except UnicodeEncodeError:
        return False
    return True


def _secret_kind(text: str) -> str | None:
    if PRIVATE_KEY_PATTERN.search(text):
        return "PRIVATE_KEY"
    for kind, pattern in TOKEN_PATTERNS:
        if pattern.search(text):
            return kind
    for match in LITERAL_ASSIGNMENT.finditer(text):
        if _looks_like_literal_secret(match.group(2)):
            return "HARDCODED_SECRET_LITERAL"
    return None


def _normalized_sensitive_key(key: str) -> str:
    return re.sub(r"[^a-z0-9]", "", key.casefold())


def _contains_secret_json_scalar(value) -> bool:
    if isinstance(value, str):
        return _looks_like_literal_secret(value)
    if isinstance(value, dict):
        return any(_contains_secret_json_scalar(child) for child in value.values())
    if isinstance(value, list):
        return any(_contains_secret_json_scalar(child) for child in value)
    return False


def _json_secret_kind(value) -> str | None:
    if isinstance(value, dict):
        for key, child in value.items():
            if (
                isinstance(key, str)
                and _normalized_sensitive_key(key) in SENSITIVE_JSON_KEYS
                and _contains_secret_json_scalar(child)
            ):
                return "JSON_SENSITIVE_KEY"
            finding = _json_secret_kind(child)
            if finding:
                return finding
    elif isinstance(value, list):
        for child in value:
            finding = _json_secret_kind(child)
            if finding:
                return finding
    return None


def _source_guard(files: list[tuple[PurePosixPath, bytes]], *, include_hashes: bool = True) -> dict:
    scanned: list[dict] = []
    for relative, content in files:
        if relative.suffix.lower() not in TEXT_SECRET_SUFFIXES and relative != PINGAN_LABEL_DICTIONARY:
            continue
        try:
            text = content.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ValueError(f"BUILD_SOURCE_TEXT_ENCODING_INVALID:{relative.as_posix()}") from exc
        kind = None
        if relative.suffix.lower() == ".json":
            try:
                parsed = _strict_json(text)
            except ValueError as exc:
                raise ValueError(f"BUILD_SOURCE_JSON_INVALID:{relative.as_posix()}") from exc
            kind = _json_secret_kind(parsed)
        kind = kind or _secret_kind(text)
        if kind:
            raise ValueError(f"BUILD_SOURCE_SECRET_DETECTED:{relative.as_posix()}:{kind}")
        scanned.append({
            "path": relative.as_posix(),
            **({"sha256": hashlib.sha256(content).hexdigest()} if include_hashes else {}),
        })
    if not include_hashes:
        return {"policy": SECRET_POLICY, "scanned_file_count": len(scanned), "findings": 0}
    payload = {"policy": SECRET_POLICY, "scanned_files": scanned, "findings": 0}
    digest = hashlib.sha256(json.dumps(
        payload, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
    ).encode("utf-8")).hexdigest()
    return {
        "policy": SECRET_POLICY,
        "scanned_file_count": len(scanned),
        "findings": 0,
        "sha256": digest,
    }


def _source_manifest(files: list[tuple[PurePosixPath, bytes]]) -> tuple[list[dict], str]:
    entries = [
        {"path": relative.as_posix(), "sha256": hashlib.sha256(content).hexdigest()}
        for relative, content in files
    ]
    canonical = json.dumps(
        entries, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
    ).encode("utf-8")
    return entries, hashlib.sha256(canonical).hexdigest()


def _guarded_parent(
    destination: Path, relative: PurePosixPath, output_guard: OutputDirectoryGuard,
) -> Path:
    current = destination
    for part in _target_parts(relative)[:-1]:
        current = current / part
        if not os.path.lexists(current):
            _guard_checkpoint("before_source_directory", output_guard)
            current.mkdir(exist_ok=False)
        output_guard.add_directory(current)
    return current


def freeze(
    root: Path,
    destination: Path,
    source_mode: str = "git-commit",
    release_manifest: Path | None = None,
    _output_guard: OutputDirectoryGuard | None = None,
) -> dict:
    root = _project_root(root)
    if source_mode not in SOURCE_MODES:
        raise ValueError("BUILD_SOURCE_MODE_INVALID")
    destination = validate_new_output_path(root, destination, "build")
    context = (
        OutputDirectoryGuard(root, [destination])
        if _output_guard is None
        else nullcontext(_output_guard)
    )
    try:
        with context as output_guard:
            head = git(root, "rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
            if source_mode == "git-commit":
                files = _freeze_commit(root, head)
                policy = _read_committed_release_manifest(root, head, release_manifest)
                _assert_release_paths(policy["paths"], [path for path, _ in files])
                source_origin = "GIT_COMMIT"
            else:
                first_policy = _read_release_manifest(root, release_manifest)
                first_paths = _workspace_paths(root, first_policy["paths"])
                first_files = _read_workspace(root, first_paths)
                second_policy = _read_release_manifest(root, release_manifest)
                second_paths = _workspace_paths(root, second_policy["paths"])
                second_files = _read_workspace(root, second_paths)
                ending_head = git(root, "rev-parse", "--verify", "HEAD^{commit}").decode("ascii").strip()
                if (
                    first_policy["bytes"] != second_policy["bytes"]
                    or first_paths != second_paths
                    or first_files != second_files
                    or ending_head != head
                ):
                    raise ValueError("BUILD_WORKSPACE_CHANGED_DURING_SCAN")
                files = second_files
                policy = second_policy
                source_origin = "WORKSPACE"
            if not files or PurePosixPath("src/aq_next/desktop.py") not in {path for path, _ in files}:
                error = "BUILD_ENTRYPOINT_NOT_COMMITTED" if source_mode == "git-commit" else "BUILD_ENTRYPOINT_MISSING"
                raise ValueError(error)
            source_guard = _source_guard(files)
            entries, manifest_sha256 = _source_manifest(files)
            _guard_checkpoint("before_destination", output_guard)
            destination.mkdir(parents=False, exist_ok=False)
            output_guard.add_directory(destination)
            _guard_checkpoint("after_destination", output_guard)
            for relative, content in files:
                target = destination.joinpath(*_target_parts(relative))
                _guarded_parent(destination, relative, output_guard)
                _guard_checkpoint("before_source_file", output_guard)
                with target.open("xb") as stream:
                    stream.write(content)
            return {
                "git_head": head,
                "source_origin": source_origin,
                "release_manifest_path": policy["path"],
                "release_manifest_sha256": policy["sha256"],
                "source_guard": source_guard,
                "source_manifest_sha256": manifest_sha256,
                "source_files": entries,
                "license_companions": policy["license_companions"],
            }
    except PermissionError as exc:
        raise ValueError("BUILD_OUTPUT_GUARD_VIOLATION") from exc


def hold_build_output_guard(root: Path, work: Path, output: Path) -> None:
    root = _project_root(root)
    try:
        with OutputDirectoryGuard(root) as guard:
            for allowed_name in ("build", "dist"):
                allowed = root / allowed_name
                if os.path.lexists(allowed):
                    guard.add_directory(allowed)
            for allowed_name in ("build", "dist"):
                allowed = root / allowed_name
                if not os.path.lexists(allowed):
                    _guard_checkpoint("before_output_root", guard)
                    allowed.mkdir(exist_ok=False)
                    guard.add_directory(allowed)
            work = validate_new_output_path(root, work, "build")
            output = validate_new_output_path(root, output, "dist")
            for target in (work, output):
                _guard_checkpoint("before_build_leaf", guard)
                target.mkdir(exist_ok=False)
                guard.add_directory(target)
            _guard_checkpoint("build_guard_ready", guard)
            sys.stdout.write("GUARD_READY\n")
            sys.stdout.flush()
            sys.stdin.buffer.read()
            _guard_checkpoint("build_guard_close", guard)
    except PermissionError as exc:
        raise ValueError("BUILD_OUTPUT_GUARD_VIOLATION") from exc


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--destination", type=Path)
    parser.add_argument("--manifest", type=Path)
    parser.add_argument("--release-manifest", type=Path)
    parser.add_argument("--source-mode", choices=sorted(SOURCE_MODES), default="git-commit")
    parser.add_argument("--validate-output", type=Path)
    parser.add_argument("--prepare-output", type=Path)
    parser.add_argument("--allowed-output-root", choices=("build", "dist"))
    parser.add_argument("--hold-build-guard", action="store_true")
    parser.add_argument("--guard-work", type=Path)
    parser.add_argument("--guard-output", type=Path)
    args = parser.parse_args()
    if args.hold_build_guard:
        # CLI 优先（宿主 PowerShell 变体可能无法注入子进程环境），env 兼容回退。
        work = args.guard_work or os.environ.get("AQ_BUILD_GUARD_WORK")
        output = args.guard_output or os.environ.get("AQ_BUILD_GUARD_OUTPUT")
        if not work or not output or any((
            args.destination, args.manifest, args.validate_output,
            args.prepare_output, args.allowed_output_root,
        )):
            parser.error("--hold-build-guard requires AQ_BUILD_GUARD_WORK/OUTPUT")
        hold_build_output_guard(args.root, Path(work), Path(output))
        return
    if args.validate_output is not None:
        if (
            args.allowed_output_root is None
            or args.prepare_output is not None
            or args.destination is not None
            or args.manifest is not None
        ):
            parser.error("--validate-output requires --allowed-output-root and no other outputs")
        validate_new_output_path(args.root, args.validate_output, args.allowed_output_root)
        return
    if args.prepare_output is not None:
        if args.allowed_output_root is None or args.destination is not None or args.manifest is not None:
            parser.error("--prepare-output requires --allowed-output-root and no freeze outputs")
        prepare_output_directory(args.root, args.prepare_output, args.allowed_output_root)
        return
    if args.destination is None or args.manifest is None or args.allowed_output_root is not None:
        parser.error("freeze requires --destination and --manifest")
    root = _project_root(args.root)
    validate_new_output_path(root, args.destination, "build")
    manifest_path = validate_new_output_path(root, args.manifest, "build")
    try:
        with OutputDirectoryGuard(root, [args.destination, manifest_path]) as output_guard:
            snapshot = freeze(
                root, args.destination, args.source_mode, args.release_manifest,
                _output_guard=output_guard,
            )
            _guard_checkpoint("before_source_manifest", output_guard)
            with manifest_path.open("x", encoding="utf-8") as stream:
                json.dump(snapshot, stream, indent=2)
                stream.write("\n")
    except PermissionError as exc:
        raise ValueError("BUILD_OUTPUT_GUARD_VIOLATION") from exc


if __name__ == "__main__":
    main()
