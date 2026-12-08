from __future__ import annotations

import hashlib
import io
import json
import os
import re
import stat
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any


MANIFEST_NAME = "plugin.json"
MANIFEST_SCHEMA_VERSION = 1
MAX_MANIFEST_BYTES = 1024 * 1024
MAX_PACKAGE_MEMBERS = 2048
MAX_MEMBER_BYTES = 64 * 1024 * 1024
ALLOWED_CAPABILITIES = frozenset({"data.read", "network.http.get", "mcp.read"})
_FORBIDDEN_SUFFIXES = frozenset(
    {
        ".exe", ".dll", ".pyd", ".com", ".scr", ".bat", ".cmd", ".ps1", ".msi",
        ".so", ".dylib", ".pyc", ".pyo", ".pth",
    }
)
_PLUGIN_ID_RE = re.compile(r"^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$")
_VERSION_RE = re.compile(
    r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:[-+][A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?)?$"
)
_PACKAGE_VERSION_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9.!+_-]{0,63}$")
_LICENSE_RE = re.compile(
    r"^[A-Za-z0-9][A-Za-z0-9.+-]*(?:\s+(?:AND|OR|WITH)\s+[A-Za-z0-9][A-Za-z0-9.+-]*)*$"
)
_ENTRYPOINT_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*):([A-Za-z_][A-Za-z0-9_]*)$")
_DEPENDENCY_NAME_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._-]*[A-Za-z0-9])?$")
_WHEEL_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.-]*-[A-Za-z0-9][A-Za-z0-9_.!+-]*-py3-none-any\.whl$")
_NATIVE_WHEEL_SUFFIXES = frozenset({".exe", ".dll", ".pyd", ".so", ".dylib", ".com", ".scr"})
_FORBIDDEN_WHEEL_SUFFIXES = frozenset({".pth", ".pyc", ".pyo", ".egg", ".whl", ".zip"})
_RESERVED_WINDOWS_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)


class PluginManifestError(ValueError):
    """A package archive or manifest violates the D5 data-plugin contract."""


@dataclass(frozen=True)
class PluginDependency:
    name: str
    version: str
    wheel: str


@dataclass(frozen=True)
class PluginManifest:
    plugin_id: str
    version: str
    license: str
    entrypoint: str
    capabilities: tuple[str, ...]
    dependencies: tuple[PluginDependency, ...]
    files: dict[str, str]
    manifest_sha256: str

    @property
    def identity(self) -> tuple[str, str]:
        return self.plugin_id, self.version


@dataclass(frozen=True)
class ValidatedPluginArchive:
    path: Path
    archive_sha256: str
    manifest_bytes: bytes
    manifest: PluginManifest
    members: tuple[str, ...]
    expanded_bytes: int


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise PluginManifestError(f"duplicate JSON key: {key}")
        result[key] = value
    return result


def _normalized_distribution_name(value: str) -> str:
    return re.sub(r"[-_.]+", "-", value).lower()


def _safe_archive_path(name: str, *, directory: bool = False) -> str:
    if not isinstance(name, str) or not name or "\\" in name or "\x00" in name:
        raise PluginManifestError("archive member path is invalid")
    selected = name[:-1] if directory and name.endswith("/") else name
    if not selected or selected.startswith("/") or re.match(r"^[A-Za-z]:", selected):
        raise PluginManifestError("archive member path must be relative")
    parts = selected.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise PluginManifestError("archive member path escapes its package root")
    for part in parts:
        if part.endswith((".", " ")) or any(ord(char) < 32 for char in part):
            raise PluginManifestError("archive member has a Windows-invalid path component")
        if any(char in '<>:"|?*' for char in part):
            raise PluginManifestError("archive member has a Windows-invalid path component")
        if part.split(".", 1)[0].upper() in _RESERVED_WINDOWS_NAMES:
            raise PluginManifestError("archive member uses a reserved Windows name")
    return "/".join(parts)


def _parse_manifest_bytes(raw: bytes) -> PluginManifest:
    if len(raw) > MAX_MANIFEST_BYTES:
        raise PluginManifestError("plugin manifest exceeds its size limit")
    try:
        payload = json.loads(raw.decode("utf-8"), object_pairs_hook=_json_object)
    except PluginManifestError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise PluginManifestError("plugin manifest must be valid UTF-8 JSON") from exc
    if not isinstance(payload, dict):
        raise PluginManifestError("plugin manifest must be a JSON object")
    expected = {
        "schema_version",
        "plugin_id",
        "version",
        "license",
        "entrypoint",
        "capabilities",
        "dependencies",
        "files",
    }
    if set(payload) != expected:
        raise PluginManifestError("plugin manifest fields do not match schema version 1")
    if type(payload["schema_version"]) is not int or payload["schema_version"] != MANIFEST_SCHEMA_VERSION:
        raise PluginManifestError("unsupported plugin manifest schema version")

    plugin_id = payload["plugin_id"]
    if not isinstance(plugin_id, str) or len(plugin_id) > 128 or not _PLUGIN_ID_RE.fullmatch(plugin_id):
        raise PluginManifestError("plugin_id is invalid")
    if any(part.upper() in _RESERVED_WINDOWS_NAMES for part in re.split(r"[.-]", plugin_id)):
        raise PluginManifestError("plugin_id contains a reserved Windows name")
    version = payload["version"]
    if not isinstance(version, str) or not _VERSION_RE.fullmatch(version):
        raise PluginManifestError("plugin version must be an immutable dotted version")
    license_id = payload["license"]
    if not isinstance(license_id, str) or len(license_id) > 160 or not _LICENSE_RE.fullmatch(license_id):
        raise PluginManifestError("plugin license must be a non-empty SPDX-like expression")
    entrypoint = payload["entrypoint"]
    if not isinstance(entrypoint, str) or not _ENTRYPOINT_RE.fullmatch(entrypoint):
        raise PluginManifestError("plugin entrypoint must be module_path:callable")

    capabilities = payload["capabilities"]
    if (
        not isinstance(capabilities, list)
        or any(not isinstance(item, str) for item in capabilities)
        or len(capabilities) != len(set(capabilities))
        or not set(capabilities) <= ALLOWED_CAPABILITIES
    ):
        raise PluginManifestError("plugin capabilities exceed the read-only allowlist")

    raw_files = payload["files"]
    if not isinstance(raw_files, dict) or not raw_files or len(raw_files) > MAX_PACKAGE_MEMBERS:
        raise PluginManifestError("plugin files must be a bounded non-empty hash map")
    files: dict[str, str] = {}
    folded: set[str] = set()
    for raw_path, digest in raw_files.items():
        path = _safe_archive_path(raw_path)
        if path.casefold() in folded:
            raise PluginManifestError("plugin file paths collide on Windows")
        folded.add(path.casefold())
        if not isinstance(digest, str) or not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise PluginManifestError(f"invalid SHA-256 for package file: {path}")
        if Path(path).suffix.lower() in _FORBIDDEN_SUFFIXES:
            raise PluginManifestError(f"executable payload is not allowed: {path}")
        files[path] = digest

    module_path, callable_name = entrypoint.split(":", 1)
    module_file = module_path.replace(".", "/") + ".py"
    package_init = module_path.replace(".", "/") + "/__init__.py"
    if module_file not in files and package_init not in files:
        raise PluginManifestError("entrypoint module is not declared in the payload")

    raw_dependencies = payload["dependencies"]
    if not isinstance(raw_dependencies, list) or len(raw_dependencies) > 128:
        raise PluginManifestError("dependencies must be a bounded exact-pin list")
    dependencies: list[PluginDependency] = []
    seen_distributions: set[str] = set()
    wheel_paths: set[str] = set()
    for item in raw_dependencies:
        if not isinstance(item, dict) or set(item) != {"name", "version", "wheel"}:
            raise PluginManifestError("each dependency must declare name, version, and wheel")
        name, dependency_version, wheel = item["name"], item["version"], item["wheel"]
        if (
            not isinstance(name, str)
            or not _DEPENDENCY_NAME_RE.fullmatch(name)
            or not isinstance(dependency_version, str)
            or not _PACKAGE_VERSION_RE.fullmatch(dependency_version)
        ):
            raise PluginManifestError("dependency pins must use normalized name and exact version")
        normalized_name = _normalized_distribution_name(name)
        if normalized_name in seen_distributions:
            raise PluginManifestError("dependency distribution is declared more than once")
        seen_distributions.add(normalized_name)
        safe_wheel = _safe_archive_path(wheel)
        if not safe_wheel.startswith("wheels/") or not _WHEEL_NAME_RE.fullmatch(PurePosixPath(safe_wheel).name):
            raise PluginManifestError("dependencies must use bundled py3-none-any wheels")
        wheel_stem = PurePosixPath(safe_wheel).name[: -len("-py3-none-any.whl")]
        wheel_name, wheel_version = wheel_stem.rsplit("-", 1)
        if (
            _normalized_distribution_name(wheel_name) != normalized_name
            or wheel_version != dependency_version
        ):
            raise PluginManifestError("wheel filename does not match the exact dependency pin")
        if safe_wheel not in files or safe_wheel in wheel_paths:
            raise PluginManifestError("dependency wheel is missing or multiply referenced")
        wheel_paths.add(safe_wheel)
        dependencies.append(PluginDependency(name, dependency_version, safe_wheel))

    declared_wheels = {name for name in files if name.lower().endswith(".whl")}
    if declared_wheels != wheel_paths:
        raise PluginManifestError("every bundled wheel must correspond to one exact dependency pin")
    return PluginManifest(
        plugin_id=plugin_id,
        version=version,
        license=license_id,
        entrypoint=entrypoint,
        capabilities=tuple(capabilities),
        dependencies=tuple(dependencies),
        files=files,
        manifest_sha256=hashlib.sha256(raw).hexdigest(),
    )


def _verify_wheel_metadata(wheel_bytes: bytes, dependency: PluginDependency) -> None:
    try:
        with zipfile.ZipFile(io.BytesIO(wheel_bytes)) as wheel:
            infos = wheel.infolist()
            if not infos or len(infos) > MAX_PACKAGE_MEMBERS * 2:
                raise PluginManifestError("dependency wheel has an invalid member count")
            seen: set[str] = set()
            expanded = 0
            metadata_paths: list[str] = []
            wheel_paths: list[str] = []
            for info in infos:
                directory = info.is_dir()
                member = _safe_archive_path(info.filename, directory=directory)
                if member.casefold() in seen:
                    raise PluginManifestError("dependency wheel contains duplicate Windows paths")
                seen.add(member.casefold())
                mode = (info.external_attr >> 16) & 0xFFFF
                kind = stat.S_IFMT(mode)
                if kind not in (0, stat.S_IFREG, stat.S_IFDIR):
                    raise PluginManifestError("dependency wheel links and special files are forbidden")
                if directory:
                    continue
                if info.flag_bits & 0x1:
                    raise PluginManifestError("encrypted dependency wheel members are forbidden")
                if info.file_size < 0 or info.file_size > MAX_MEMBER_BYTES:
                    raise PluginManifestError("dependency wheel member exceeds its size limit")
                expanded += info.file_size
                if expanded > 128 * 1024 * 1024:
                    raise PluginManifestError("dependency wheel exceeds its expanded size limit")
                suffix = PurePosixPath(member).suffix.lower()
                if suffix in _NATIVE_WHEEL_SUFFIXES or suffix in _FORBIDDEN_WHEEL_SUFFIXES:
                    raise PluginManifestError("dependency wheel contains executable or import-hook payload")
                if member.endswith(".dist-info/METADATA"):
                    metadata_paths.append(member)
                elif member.endswith(".dist-info/WHEEL"):
                    wheel_paths.append(member)
            if len(metadata_paths) != 1 or len(wheel_paths) != 1:
                raise PluginManifestError("pure-Python wheel must contain one METADATA and one WHEEL file")
            bad_member = wheel.testzip()
            if bad_member is not None:
                raise PluginManifestError("dependency wheel has a corrupt member")
            metadata = wheel.read(metadata_paths[0]).decode("utf-8")
            wheel_metadata = wheel.read(wheel_paths[0]).decode("utf-8")
    except PluginManifestError:
        raise
    except (OSError, RuntimeError, zipfile.BadZipFile, UnicodeDecodeError, KeyError) as exc:
        raise PluginManifestError("dependency wheel is invalid") from exc
    fields: dict[str, list[str]] = {}
    for line in metadata.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            if key.lower() in {"name", "version"}:
                fields.setdefault(key.lower(), []).append(value.strip())
    if (
        len(fields.get("name", [])) != 1
        or len(fields.get("version", [])) != 1
        or _normalized_distribution_name(fields["name"][0])
        != _normalized_distribution_name(dependency.name)
        or fields["version"][0] != dependency.version
    ):
        raise PluginManifestError("wheel METADATA does not match the exact dependency pin")
    wheel_fields: dict[str, list[str]] = {}
    for line in wheel_metadata.splitlines():
        if ":" in line:
            key, value = line.split(":", 1)
            wheel_fields.setdefault(key.lower(), []).append(value.strip())
    if wheel_fields.get("root-is-purelib") != ["true"] or wheel_fields.get("tag") != ["py3-none-any"]:
        raise PluginManifestError("dependency wheel must declare the py3-none-any pure-Python tag")


def validate_package_archive(
    archive_path: str | os.PathLike[str],
    *,
    max_archive_bytes: int = 64 * 1024 * 1024,
    max_expanded_bytes: int = 256 * 1024 * 1024,
) -> ValidatedPluginArchive:
    path = Path(archive_path)
    if not path.is_absolute() or not path.is_file() or path.is_symlink() or _is_reparse_point(path):
        raise PluginManifestError("plugin archive must be an absolute regular file")
    archive_size = path.stat().st_size
    if archive_size <= 0 or archive_size > max_archive_bytes:
        raise PluginManifestError("plugin archive exceeds its compressed size limit")
    archive_digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            archive_digest.update(chunk)

    try:
        with zipfile.ZipFile(path) as archive:
            infos = archive.infolist()
            if not infos or len(infos) > MAX_PACKAGE_MEMBERS + 128:
                raise PluginManifestError("plugin archive has an invalid member count")
            names: dict[str, zipfile.ZipInfo] = {}
            folded: set[str] = set()
            expanded = 0
            for info in infos:
                is_directory = info.is_dir()
                member = _safe_archive_path(info.filename, directory=is_directory)
                key = member.casefold()
                if key in folded:
                    raise PluginManifestError("archive contains duplicate Windows paths")
                folded.add(key)
                mode = (info.external_attr >> 16) & 0xFFFF
                kind = stat.S_IFMT(mode)
                if kind not in (0, stat.S_IFREG, stat.S_IFDIR):
                    raise PluginManifestError("archive links and special files are forbidden")
                if is_directory:
                    continue
                if info.flag_bits & 0x1:
                    raise PluginManifestError("encrypted archive members are forbidden")
                if info.file_size < 0 or info.file_size > MAX_MEMBER_BYTES:
                    raise PluginManifestError("archive member exceeds its size limit")
                expanded += info.file_size
                if expanded > max_expanded_bytes:
                    raise PluginManifestError("plugin archive exceeds its expanded size limit")
                names[member] = info
            if MANIFEST_NAME not in names:
                raise PluginManifestError("archive must contain one root plugin.json")
            if names[MANIFEST_NAME].file_size > MAX_MANIFEST_BYTES:
                raise PluginManifestError("plugin manifest exceeds its size limit")
            raw_manifest = archive.read(names[MANIFEST_NAME])
            manifest = _parse_manifest_bytes(raw_manifest)
            expected_names = {MANIFEST_NAME, *manifest.files}
            if set(names) != expected_names:
                raise PluginManifestError("archive payload does not match the manifest file list")
            wheel_bytes_by_path: dict[str, bytes] = {}
            for member, expected_hash in manifest.files.items():
                info = names[member]
                digest = hashlib.sha256()
                contents = bytearray()
                observed_size = 0
                with archive.open(info, "r") as source:
                    for chunk in iter(lambda: source.read(1024 * 1024), b""):
                        observed_size += len(chunk)
                        if observed_size > info.file_size or observed_size > MAX_MEMBER_BYTES:
                            raise PluginManifestError(f"payload expanded beyond its declared size: {member}")
                        digest.update(chunk)
                        contents.extend(chunk)
                if observed_size != info.file_size:
                    raise PluginManifestError(f"payload size differs from its archive declaration: {member}")
                if digest.hexdigest() != expected_hash:
                    raise PluginManifestError(f"payload SHA-256 mismatch: {member}")
                if member.lower().endswith(".whl"):
                    wheel_bytes_by_path[member] = bytes(contents)
            for dependency in manifest.dependencies:
                _verify_wheel_metadata(wheel_bytes_by_path[dependency.wheel], dependency)
            return ValidatedPluginArchive(
                path=path,
                archive_sha256=archive_digest.hexdigest(),
                manifest_bytes=raw_manifest,
                manifest=manifest,
                members=tuple(sorted(manifest.files)),
                expanded_bytes=expanded,
            )
    except PluginManifestError:
        raise
    except (OSError, zipfile.BadZipFile, RuntimeError) as exc:
        raise PluginManifestError("plugin archive could not be read safely") from exc


def parse_installed_manifest(path: str | os.PathLike[str]) -> PluginManifest:
    manifest_path = Path(path)
    try:
        if manifest_path.is_symlink() or _is_reparse_point(manifest_path) or manifest_path.stat().st_size > MAX_MANIFEST_BYTES:
            raise PluginManifestError("installed manifest path is unsafe")
        raw = manifest_path.read_bytes()
    except OSError as exc:
        raise PluginManifestError("installed manifest cannot be read") from exc
    return _parse_manifest_bytes(raw)


def verify_installed_package(
    package_dir: str | os.PathLike[str],
    *,
    expected_plugin_id: str | None = None,
    expected_version: str | None = None,
) -> PluginManifest:
    root = Path(package_dir)
    if root.is_symlink() or _is_reparse_point(root) or not root.is_dir():
        raise PluginManifestError("installed package directory is not a regular directory")
    manifest = parse_installed_manifest(root / MANIFEST_NAME)
    if expected_plugin_id is not None and manifest.plugin_id != expected_plugin_id:
        raise PluginManifestError("installed package identity does not match its directory")
    if expected_version is not None and manifest.version != expected_version:
        raise PluginManifestError("installed package version does not match its directory")
    actual: set[str] = set()
    for current_root, directories, filenames in os.walk(root, followlinks=False):
        current = Path(current_root)
        for name in directories:
            path = current / name
            if path.is_symlink() or _is_reparse_point(path):
                raise PluginManifestError("installed package contains a reparse point")
        for name in filenames:
            path = current / name
            if path.is_symlink() or _is_reparse_point(path):
                raise PluginManifestError("installed package contains a reparse point")
            relative = path.relative_to(root).as_posix()
            if relative != MANIFEST_NAME:
                actual.add(relative)
            if path.stat().st_size > MAX_MEMBER_BYTES:
                raise PluginManifestError("installed package member exceeds its size limit")
    if actual != set(manifest.files):
        raise PluginManifestError("installed package file set differs from its manifest")
    for relative, expected in manifest.files.items():
        path = root.joinpath(*relative.split("/"))
        if not _contained_path(root, path):
            raise PluginManifestError("installed file escapes package root")
        if _hash_file(path) != expected:
            raise PluginManifestError(f"installed file SHA-256 mismatch: {relative}")
    return manifest


def extract_validated_archive(
    validated: ValidatedPluginArchive,
    destination: str | os.PathLike[str],
) -> None:
    root = Path(destination)
    if root.exists() or root.is_symlink():
        raise PluginManifestError("package extraction destination must be new")
    root.mkdir(parents=True, exist_ok=False)
    try:
        digest = hashlib.sha256()
        with validated.path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        if digest.hexdigest() != validated.archive_sha256:
            raise PluginManifestError("plugin archive changed after validation")
        with zipfile.ZipFile(validated.path) as archive:
            infos = {info.filename: info for info in archive.infolist() if not info.is_dir()}
            if set(infos) != {MANIFEST_NAME, *validated.manifest.files}:
                raise PluginManifestError("plugin archive changed after validation")
            (root / MANIFEST_NAME).write_bytes(validated.manifest_bytes)
            for relative, expected_hash in validated.manifest.files.items():
                target = root.joinpath(*relative.split("/"))
                _ensure_extraction_parent(root, target.parent)
                if not _contained_path_allow_missing_leaf(root, target):
                    raise PluginManifestError("package extraction path escaped its destination")
                info = infos[relative]
                digest = hashlib.sha256()
                observed_size = 0
                with archive.open(info, "r") as source, target.open("xb") as output:
                    for chunk in iter(lambda: source.read(1024 * 1024), b""):
                        observed_size += len(chunk)
                        if observed_size > info.file_size or observed_size > MAX_MEMBER_BYTES:
                            raise PluginManifestError(f"payload expanded beyond its declared size: {relative}")
                        digest.update(chunk)
                        output.write(chunk)
                if observed_size != info.file_size:
                    raise PluginManifestError(f"payload size differs from its archive declaration: {relative}")
                if digest.hexdigest() != expected_hash:
                    raise PluginManifestError(f"payload changed while extracting: {relative}")
        verify_installed_package(
            root,
            expected_plugin_id=validated.manifest.plugin_id,
            expected_version=validated.manifest.version,
        )
    except BaseException:
        raise


def _hash_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _contained_path(root: Path, path: Path) -> bool:
    try:
        root_resolved = root.resolve(strict=True)
        path_resolved = path.resolve(strict=True)
        return os.path.commonpath((str(root_resolved), str(path_resolved))) == str(root_resolved)
    except (OSError, ValueError):
        return False


def _contained_path_allow_missing_leaf(root: Path, path: Path) -> bool:
    """Check a not-yet-created file below an existing extraction root."""
    try:
        root_resolved = root.resolve(strict=True)
        parent_resolved = path.parent.resolve(strict=True)
        if os.path.commonpath((str(root_resolved), str(parent_resolved))) != str(root_resolved):
            return False
        if path.exists() or path.is_symlink():
            return False
        current = path.parent
        while current != root:
            if current.is_symlink() or _is_reparse_point(current):
                return False
            current = current.parent
        if root.is_symlink() or _is_reparse_point(root):
            return False
        candidate = path.resolve(strict=False)
        return os.path.commonpath((str(root_resolved), str(candidate))) == str(root_resolved)
    except (OSError, ValueError):
        return False


def _ensure_extraction_parent(root: Path, parent: Path) -> None:
    """Create nested extraction directories one component at a time without following links."""
    try:
        root_resolved = root.resolve(strict=True)
        relative = parent.relative_to(root)
        current = root
        if current.is_symlink() or _is_reparse_point(current):
            raise PluginManifestError("package extraction root is unsafe")
        for part in relative.parts:
            current = current / part
            if current.exists() or current.is_symlink():
                if current.is_symlink() or _is_reparse_point(current) or not current.is_dir():
                    raise PluginManifestError("package extraction parent is unsafe")
            else:
                current.mkdir()
                if current.is_symlink() or _is_reparse_point(current):
                    raise PluginManifestError("package extraction parent changed during creation")
            resolved = current.resolve(strict=True)
            if os.path.commonpath((str(root_resolved), str(resolved))) != str(root_resolved):
                raise PluginManifestError("package extraction parent escaped its destination")
    except PluginManifestError:
        raise
    except (OSError, ValueError) as exc:
        raise PluginManifestError("package extraction parent is unsafe") from exc


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.stat(follow_symlinks=False), "st_file_attributes", 0)
    except OSError:
        return True
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))
