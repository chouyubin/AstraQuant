from __future__ import annotations

import errno
import json
import math
import os
import re
import shutil
import stat
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any, Mapping

from aq_next.data.plugin_manifest import (
    PluginManifest,
    PluginManifestError,
    ValidatedPluginArchive,
    extract_validated_archive,
    validate_package_archive,
    verify_installed_package,
)


STATE_SCHEMA_VERSION = 2
LEGACY_STATE_SCHEMA_VERSION = 1
MAX_STATE_BYTES = 64 * 1024
MAX_STATE_VERSIONS = 256
MAX_HISTORY_VERSIONS = 64
MAX_READ_REQUEST_BYTES = 1024 * 1024
MAX_READ_RESPONSE_BYTES = 64 * 1024
PLUGIN_WORKER = Path(__file__).with_name("plugin_worker.py")
_PLUGIN_ID_RE = re.compile(r"^[a-z][a-z0-9]*(?:[.-][a-z0-9]+)*$")
_VERSION_RE = re.compile(
    r"^(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
    r"(?:[-+][A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?)?$"
)
_RESERVED_WINDOWS_NAMES = frozenset(
    {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
)
_AUTO_ISOLATION = object()


class PluginManagerError(RuntimeError):
    """A safe package lifecycle operation could not be completed."""


class PluginNotInstalledError(PluginManagerError):
    """The requested plugin has no trusted lifecycle record."""


def _reject_constant(_value: str) -> None:
    raise ValueError("non-finite JSON values are forbidden")


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.stat(follow_symlinks=False), "st_file_attributes", 0)
    except OSError:
        return True
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _validate_plugin_id(plugin_id: str) -> str:
    if not isinstance(plugin_id, str) or len(plugin_id) > 128 or not _PLUGIN_ID_RE.fullmatch(plugin_id):
        raise PluginManagerError("plugin_id is invalid")
    if any(part.upper() in _RESERVED_WINDOWS_NAMES for part in re.split(r"[.-]", plugin_id)):
        raise PluginManagerError("plugin_id contains a reserved Windows name")
    return plugin_id


def _validate_version(version: str) -> str:
    if not isinstance(version, str) or len(version) > 128 or not _VERSION_RE.fullmatch(version):
        raise PluginManagerError("plugin version is invalid")
    return version


def _contains_sensitive_key(value: Any) -> bool:
    if isinstance(value, Mapping):
        for key, child in value.items():
            normalized = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if any(
                marker in normalized
                for marker in (
                    "account", "ledger", "order", "position", "cash", "credential",
                    "password", "secret", "token", "apikey", "authorization", "cookie",
                )
            ):
                return True
            if _contains_sensitive_key(child):
                return True
    elif isinstance(value, (list, tuple)):
        return any(_contains_sensitive_key(child) for child in value)
    return False


def _validate_json_tree(value: Any, ancestors: set[int] | None = None) -> None:
    if value is None or type(value) in (str, bool, int):
        return
    if type(value) is float:
        if not math.isfinite(value):
            raise PluginManagerError("read request must contain finite JSON values")
        return
    if ancestors is None:
        ancestors = set()
    if isinstance(value, dict):
        identity = id(value)
        if identity in ancestors:
            raise PluginManagerError("read request cannot contain cyclic objects")
        ancestors.add(identity)
        try:
            for key, child in value.items():
                if not isinstance(key, str):
                    raise PluginManagerError("read request object keys must be strings")
                _validate_json_tree(child, ancestors)
        finally:
            ancestors.remove(identity)
        return
    if isinstance(value, list):
        identity = id(value)
        if identity in ancestors:
            raise PluginManagerError("read request cannot contain cyclic objects")
        ancestors.add(identity)
        try:
            for child in value:
                _validate_json_tree(child, ancestors)
        finally:
            ancestors.remove(identity)
        return
    raise PluginManagerError("read request must contain JSON-compatible values")


class _LifecycleLock:
    """Small cross-process lock for metadata and version pointer changes."""

    def __init__(self, path: Path, timeout_seconds: float) -> None:
        self.path = path
        self.timeout_seconds = timeout_seconds
        self.stream: Any = None

    def __enter__(self) -> _LifecycleLock:
        if self.path.is_symlink() or (self.path.exists() and _is_reparse_point(self.path)):
            raise PluginManagerError("lifecycle lock file is unsafe")
        self.stream = self.path.open("a+b")
        if self.path.is_symlink() or _is_reparse_point(self.path):
            self.stream.close()
            self.stream = None
            raise PluginManagerError("lifecycle lock file changed during open")
        if self.path.stat().st_size > 1:
            self.stream.close()
            self.stream = None
            raise PluginManagerError("lifecycle lock file exceeds its size limit")
        self.stream.seek(0, os.SEEK_END)
        if self.stream.tell() == 0:
            self.stream.write(b"\0")
            self.stream.flush()
        deadline = time.monotonic() + self.timeout_seconds
        while True:
            try:
                self.stream.seek(0)
                if os.name == "nt":
                    import msvcrt

                    msvcrt.locking(self.stream.fileno(), msvcrt.LK_NBLCK, 1)
                else:
                    import fcntl

                    fcntl.flock(self.stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                return self
            except (BlockingIOError, OSError) as exc:
                if isinstance(exc, OSError) and exc.errno not in (None, errno.EACCES, errno.EAGAIN, errno.EDEADLK):
                    self.stream.close()
                    self.stream = None
                    raise PluginManagerError("could not acquire lifecycle lock") from exc
                if time.monotonic() >= deadline:
                    self.stream.close()
                    self.stream = None
                    raise PluginManagerError("timed out waiting for lifecycle lock") from exc
                time.sleep(0.025)

    def __exit__(self, *_exc: object) -> None:
        if self.stream is None:
            return
        try:
            self.stream.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(self.stream.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.stream.fileno(), fcntl.LOCK_UN)
        finally:
            self.stream.close()
            self.stream = None


class PluginManager:
    """Own immutable plugin versions and an atomic active-version pointer.

    The default selects the native Windows AppContainer boundary on Windows;
    callers may pass ``isolation=None`` to disable it explicitly. Other
    platforms remain fail-closed. No ordinary subprocess fallback executes
    plugin code, and this process never imports a plugin.
    """

    def __init__(
        self,
        plugin_root: str | os.PathLike[str],
        *,
        isolation: Any = _AUTO_ISOLATION,
        max_archive_bytes: int = 64 * 1024 * 1024,
        max_expanded_bytes: int = 256 * 1024 * 1024,
        operation_timeout_seconds: float = 10.0,
    ) -> None:
        raw_root = Path(plugin_root)
        if not raw_root.is_absolute():
            raise PluginManagerError("plugin_root must be an absolute path")
        if type(max_archive_bytes) is not int or not 1 <= max_archive_bytes <= 512 * 1024 * 1024:
            raise PluginManagerError("max_archive_bytes is outside its allowed range")
        if type(max_expanded_bytes) is not int or not 1 <= max_expanded_bytes <= 1024 * 1024 * 1024:
            raise PluginManagerError("max_expanded_bytes is outside its allowed range")
        if isinstance(operation_timeout_seconds, bool) or not isinstance(operation_timeout_seconds, (int, float)):
            raise PluginManagerError("operation_timeout_seconds is invalid")
        if not 0.1 <= float(operation_timeout_seconds) <= 120.0:
            raise PluginManagerError("operation_timeout_seconds is outside its allowed range")
        try:
            raw_root.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise PluginManagerError("plugin_root cannot be created") from exc
        if raw_root.is_symlink() or _is_reparse_point(raw_root) or not raw_root.is_dir():
            raise PluginManagerError("plugin_root must be a regular directory")
        self.root = raw_root.resolve(strict=True)
        if isolation is _AUTO_ISOLATION and os.name == "nt":
            from aq_next.windows_plugin_isolation import create_windows_plugin_isolation

            self.isolation = create_windows_plugin_isolation(self.root / "isolation-work")
        else:
            self.isolation = None if isolation is _AUTO_ISOLATION else isolation
        self.max_archive_bytes = max_archive_bytes
        self.max_expanded_bytes = max_expanded_bytes
        self.operation_timeout_seconds = float(operation_timeout_seconds)
        self.packages_root = self.root / "packages"
        self.state_root = self.root / "state"
        self.staging_root = self.root / "staging"
        self._ensure_directory(self.packages_root)
        self._ensure_directory(self.state_root)
        self._ensure_directory(self.staging_root)
        self.lock_path = self.root / ".lifecycle.lock"
        with self._lock():
            pass

    def _ensure_directory(self, path: Path) -> None:
        if path.exists() or path.is_symlink():
            if path.is_symlink() or _is_reparse_point(path) or not path.is_dir():
                raise PluginManagerError(f"manager directory is unsafe: {path.name}")
            return
        try:
            path.mkdir()
        except FileExistsError:
            if path.is_symlink() or _is_reparse_point(path) or not path.is_dir():
                raise PluginManagerError(f"manager directory is unsafe: {path.name}")
        except OSError as exc:
            raise PluginManagerError(f"manager directory cannot be created: {path.name}") from exc

    def _lock(self) -> _LifecycleLock:
        for directory in (self.root, self.packages_root, self.state_root, self.staging_root):
            if directory.is_symlink() or _is_reparse_point(directory) or not directory.is_dir():
                raise PluginManagerError("plugin manager directory changed or became unsafe")
        return _LifecycleLock(self.lock_path, self.operation_timeout_seconds)

    def _state_path(self, plugin_id: str) -> Path:
        if self.state_root.is_symlink() or _is_reparse_point(self.state_root):
            raise PluginManagerError("plugin state directory is unsafe")
        return self.state_root / f"{_validate_plugin_id(plugin_id)}.json"

    def _plugin_root(self, plugin_id: str) -> Path:
        return self.packages_root / _validate_plugin_id(plugin_id)

    def _versions_root(self, plugin_id: str) -> Path:
        return self._plugin_root(plugin_id) / "versions"

    def _version_path(self, plugin_id: str, version: str) -> Path:
        return self._versions_root(plugin_id) / _validate_version(version)

    def _new_stage_path(self, prefix: str) -> Path:
        if self.staging_root.is_symlink() or _is_reparse_point(self.staging_root) or not self.staging_root.is_dir():
            raise PluginManagerError("plugin staging directory is unsafe")
        return self.staging_root / f"{prefix}-{uuid.uuid4().hex}"

    def _read_state(self, plugin_id: str) -> dict[str, Any]:
        path = self._state_path(plugin_id)
        if not path.exists():
            raise PluginNotInstalledError(f"plugin is not installed: {plugin_id}")
        if path.is_symlink() or _is_reparse_point(path) or not path.is_file():
            raise PluginManagerError("plugin state file is unsafe")
        try:
            if path.stat().st_size > MAX_STATE_BYTES:
                raise PluginManagerError("plugin state file exceeds its size limit")
            with path.open("rb") as stream:
                raw = stream.read(MAX_STATE_BYTES + 1)
            if len(raw) > MAX_STATE_BYTES:
                raise PluginManagerError("plugin state file exceeds its size limit")
            state = json.loads(
                raw.decode("utf-8"),
                object_pairs_hook=_json_object,
                parse_constant=_reject_constant,
            )
        except PluginManagerError:
            raise
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise PluginManagerError("plugin state file is invalid") from exc
        if not isinstance(state, dict):
            raise PluginManagerError("plugin state schema is invalid")
        schema_version = state.get("schema_version")
        if type(schema_version) is not int:
            raise PluginManagerError("plugin state schema version is unsupported")
        legacy_fields = {"schema_version", "plugin_id", "active_version", "installed_versions", "history"}
        current_fields = legacy_fields | {"enabled"}
        if schema_version == LEGACY_STATE_SCHEMA_VERSION:
            if set(state) != legacy_fields:
                raise PluginManagerError("plugin state schema is invalid")
            # Existing installs had no enablement setting and must retain their
            # previous behavior. Normalize in memory; reads do not rewrite state.
            state = {**state, "schema_version": STATE_SCHEMA_VERSION, "enabled": True}
        elif schema_version == STATE_SCHEMA_VERSION:
            if set(state) != current_fields:
                raise PluginManagerError("plugin state schema is invalid")
            if type(state["enabled"]) is not bool:
                raise PluginManagerError("plugin enabled state is invalid")
        else:
            raise PluginManagerError("plugin state schema version is unsupported")
        if state["plugin_id"] != plugin_id:
            raise PluginManagerError("plugin state identity does not match its path")
        versions = state["installed_versions"]
        history = state["history"]
        if (
            not isinstance(versions, list)
            or not versions
            or len(versions) > MAX_STATE_VERSIONS
            or any(not isinstance(item, str) for item in versions)
        ):
            raise PluginManagerError("plugin installed-version state is invalid")
        for version in versions:
            _validate_version(version)
        if len(versions) != len(set(versions)):
            raise PluginManagerError("plugin installed-version state contains duplicates")
        if not isinstance(state["active_version"], str) or state["active_version"] not in versions:
            raise PluginManagerError("plugin active version is not installed")
        if (
            not isinstance(history, list)
            or len(history) > MAX_HISTORY_VERSIONS
            or any(not isinstance(item, str) or item not in versions for item in history)
        ):
            raise PluginManagerError("plugin activation history is invalid")
        return state

    def _write_state(self, state: Mapping[str, Any]) -> None:
        plugin_id = _validate_plugin_id(state.get("plugin_id"))  # type: ignore[arg-type]
        path = self._state_path(plugin_id)
        if path.is_symlink() or (path.exists() and _is_reparse_point(path)):
            raise PluginManagerError("plugin state path is unsafe")
        encoded = json.dumps(
            dict(state), ensure_ascii=False, allow_nan=False, separators=(",", ":"), sort_keys=True
        ).encode("utf-8")
        if len(encoded) > MAX_STATE_BYTES:
            raise PluginManagerError("plugin state exceeds its size limit")
        fd, temporary_name = tempfile.mkstemp(prefix=f".{plugin_id}-", suffix=".tmp", dir=self.state_root)
        temporary = Path(temporary_name)
        try:
            with os.fdopen(fd, "wb") as stream:
                stream.write(encoded)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(temporary, path)
            # A directory fsync is best effort; it must not turn a committed pointer
            # replacement into a reported failure that causes the version to be removed.
            if os.name != "nt":
                try:
                    dir_fd = os.open(self.state_root, os.O_RDONLY)
                    try:
                        os.fsync(dir_fd)
                    finally:
                        os.close(dir_fd)
                except OSError:
                    pass
        except OSError as exc:
            raise PluginManagerError("plugin state could not be committed") from exc
        finally:
            try:
                if temporary.exists() and not temporary.is_symlink() and not _is_reparse_point(temporary):
                    temporary.unlink()
            except OSError:
                pass

    def _delete_state(self, plugin_id: str) -> None:
        path = self._state_path(plugin_id)
        if path.is_symlink() or _is_reparse_point(path) or not path.is_file():
            raise PluginManagerError("plugin state path changed before uninstall")
        path.unlink()

    def _verify_version(self, plugin_id: str, version: str) -> PluginManifest:
        path = self._version_path(plugin_id, version)
        if path.is_symlink() or _is_reparse_point(path):
            raise PluginManagerError("installed version path is unsafe")
        try:
            return verify_installed_package(path, expected_plugin_id=plugin_id, expected_version=version)
        except PluginManifestError as exc:
            raise PluginManagerError(f"installed plugin version failed integrity verification: {version}") from exc

    @staticmethod
    def _version_record(manifest: PluginManifest) -> dict[str, Any]:
        return {
            "version": manifest.version,
            "license": manifest.license,
            "entrypoint": manifest.entrypoint,
            "capabilities": list(manifest.capabilities),
            "dependencies": [
                {"name": item.name, "version": item.version, "wheel": item.wheel}
                for item in manifest.dependencies
            ],
            "files_count": len(manifest.files),
            "manifest_sha256": manifest.manifest_sha256,
        }

    def _record(self, state: Mapping[str, Any]) -> dict[str, Any]:
        versions = [self._version_record(self._verify_version(state["plugin_id"], version)) for version in state["installed_versions"]]
        active = next(item for item in versions if item["version"] == state["active_version"])
        isolation_available = self.isolation is not None and getattr(self.isolation, "available", True) is not False
        isolation_status = (
            "native-appcontainer-unqualified"
            if isolation_available and getattr(self.isolation, "status", "") == "windows-appcontainer-configured"
            else "injected-boundary-unqualified"
            if isolation_available
            else "unavailable"
        )
        return {
            "plugin_id": state["plugin_id"],
            "active_version": state["active_version"],
            "enabled": state["enabled"],
            "installed_versions": versions,
            "rollback_candidates": [item for item in reversed(state["history"]) if item != state["active_version"]],
            "declared_capabilities": active["capabilities"],
            "runtime_isolation": isolation_status,
        }

    def _prepare_package_parent(self, plugin_id: str) -> Path:
        package_root = self._plugin_root(plugin_id)
        if package_root.exists() or package_root.is_symlink():
            if package_root.is_symlink() or _is_reparse_point(package_root) or not package_root.is_dir():
                raise PluginManagerError("plugin package directory is unsafe")
        else:
            package_root.mkdir()
        versions_root = self._versions_root(plugin_id)
        if versions_root.exists() or versions_root.is_symlink():
            if versions_root.is_symlink() or _is_reparse_point(versions_root) or not versions_root.is_dir():
                raise PluginManagerError("plugin versions directory is unsafe")
        else:
            versions_root.mkdir()
        return versions_root

    def _validated_archive(self, archive_path: str | os.PathLike[str]) -> ValidatedPluginArchive:
        try:
            return validate_package_archive(
                archive_path,
                max_archive_bytes=self.max_archive_bytes,
                max_expanded_bytes=self.max_expanded_bytes,
            )
        except PluginManifestError as exc:
            raise PluginManagerError(str(exc)) from exc

    def _extract_to_version(self, validated: ValidatedPluginArchive) -> Path:
        plugin_id, version = validated.manifest.identity
        package_root = self._plugin_root(plugin_id)
        package_existed = package_root.exists()
        versions_root = self._versions_root(plugin_id)
        versions_existed = versions_root.exists()
        versions_root = self._prepare_package_parent(plugin_id)
        destination = versions_root / _validate_version(version)
        stage = self._new_stage_path("install")
        promoted = False
        complete = False
        try:
            if destination.exists() or destination.is_symlink():
                raise PluginManagerError("plugin version already exists; versions are immutable")
            extract_validated_archive(validated, stage)
            if destination.exists() or destination.is_symlink() or _is_reparse_point(versions_root):
                raise PluginManagerError("plugin version destination changed during installation")
            os.replace(stage, destination)
            promoted = True
            complete = True
            return destination
        except PluginManifestError as exc:
            if promoted:
                self._remove_new_version(destination)
            raise PluginManagerError(str(exc)) from exc
        except OSError as exc:
            if promoted:
                self._remove_new_version(destination)
            raise PluginManagerError("plugin version could not be promoted") from exc
        except BaseException:
            if promoted:
                self._remove_new_version(destination)
            raise
        finally:
            self._cleanup_stage(stage)
            if not complete and not promoted:
                if not versions_existed:
                    try:
                        versions_root.rmdir()
                    except OSError:
                        pass
                if not package_existed:
                    try:
                        package_root.rmdir()
                    except OSError:
                        pass

    def _remove_new_version(self, path: Path) -> None:
        if not path.exists() or path.is_symlink() or _is_reparse_point(path):
            return
        try:
            for current_root, directories, filenames in os.walk(path, followlinks=False):
                current = Path(current_root)
                if current.is_symlink() or _is_reparse_point(current):
                    return
                if any((current / name).is_symlink() or _is_reparse_point(current / name) for name in [*directories, *filenames]):
                    return
            shutil.rmtree(path)
        except OSError:
            # A failed cleanup is safer to report on the next inspect than to delete
            # an unverified path recursively.
            pass

    def _cleanup_stage(self, path: Path) -> None:
        if not path.exists():
            return
        try:
            stage_root = self.staging_root.resolve(strict=True)
            if path.parent.resolve(strict=True) != stage_root or path.is_symlink() or _is_reparse_point(path):
                return
            for current_root, directories, filenames in os.walk(path, followlinks=False):
                current = Path(current_root)
                if current.is_symlink() or _is_reparse_point(current):
                    return
                if any((current / name).is_symlink() or _is_reparse_point(current / name) for name in [*directories, *filenames]):
                    return
            shutil.rmtree(path)
        except OSError:
            pass

    def install(self, archive_path: str | os.PathLike[str]) -> dict[str, Any]:
        validated = self._validated_archive(archive_path)
        plugin_id, version = validated.manifest.identity
        with self._lock():
            if self._state_path(plugin_id).exists():
                raise PluginManagerError("plugin is already installed; use upgrade")
            package_root = self._plugin_root(plugin_id)
            if package_root.exists():
                raise PluginManagerError("orphaned plugin package directory requires reconciliation")
            self._extract_to_version(validated)
            state = {
                "schema_version": STATE_SCHEMA_VERSION,
                "plugin_id": plugin_id,
                "active_version": version,
                "enabled": True,
                "installed_versions": [version],
                "history": [],
            }
            try:
                record = self._record(state)
                self._write_state(state)
            except BaseException:
                self._remove_new_version(self._version_path(plugin_id, version))
                self._remove_empty_package_dirs(plugin_id)
                raise
            return record

    def _remove_empty_package_dirs(self, plugin_id: str) -> None:
        for path in (self._versions_root(plugin_id), self._plugin_root(plugin_id)):
            try:
                if path.is_dir() and not path.is_symlink() and not _is_reparse_point(path):
                    path.rmdir()
            except OSError:
                pass

    def inspect(self, plugin_id: str | None = None) -> dict[str, Any] | list[dict[str, Any]]:
        with self._lock():
            if plugin_id is not None:
                return self._record(self._read_state(_validate_plugin_id(plugin_id)))
            records: list[dict[str, Any]] = []
            for path in sorted(self.state_root.glob("*.json"), key=lambda item: item.name.casefold()):
                if path.is_symlink() or _is_reparse_point(path) or not path.is_file():
                    raise PluginManagerError("plugin state directory contains an unsafe entry")
                plugin_id_from_name = path.name[:-5]
                _validate_plugin_id(plugin_id_from_name)
                records.append(self._record(self._read_state(plugin_id_from_name)))
            return records

    def run_readonly(self, plugin_id: str, request: Mapping[str, Any]) -> dict[str, Any]:
        plugin_id = _validate_plugin_id(plugin_id)
        if not isinstance(request, Mapping) or set(request) - {"parameters", "request_id"}:
            raise PluginManagerError("read request fields must be parameters and optional request_id")
        parameters = request.get("parameters")
        if not isinstance(parameters, Mapping):
            raise PluginManagerError("read request parameters must be an object")
        if "request_id" in request and (not isinstance(request["request_id"], str) or len(request["request_id"]) > 128):
            raise PluginManagerError("request_id is invalid")
        normalized_request: dict[str, Any] = {"operation": "read", "parameters": dict(parameters)}
        if "request_id" in request:
            normalized_request["request_id"] = request["request_id"]
        try:
            _validate_json_tree(normalized_request)
            if _contains_sensitive_key(normalized_request):
                raise PluginManagerError("account, credential, order, and ledger fields are forbidden")
            request_bytes = json.dumps(
                normalized_request, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
        except (TypeError, ValueError, RecursionError) as exc:
            raise PluginManagerError("read request must contain finite JSON values") from exc
        if len(request_bytes) > MAX_READ_REQUEST_BYTES:
            raise PluginManagerError("read request exceeds its size limit")

        with self._lock():
            state = self._read_state(plugin_id)
            if state["enabled"] is not True:
                return {"state": "disabled", "error_code": "PLUGIN_DISABLED"}
            version = state["active_version"]
            manifest = self._verify_version(plugin_id, version)
            if "data.read" not in manifest.capabilities:
                return {"state": "unsupported", "error_code": "DATA_READ_CAPABILITY_MISSING"}
            if any(item != "data.read" for item in manifest.capabilities):
                return {"state": "unsupported", "error_code": "NETWORK_CAPABILITY_UNAVAILABLE"}
            if self.isolation is None or getattr(self.isolation, "available", True) is False:
                return {"state": "unsupported", "error_code": "OS_ISOLATION_UNAVAILABLE"}
            runner = getattr(self.isolation, "run_readonly", None)
            if not callable(runner):
                return {"state": "unsupported", "error_code": "OS_ISOLATION_UNAVAILABLE"}
            envelope = {
                "manifest": {
                    "entrypoint": manifest.entrypoint,
                    "capabilities": list(manifest.capabilities),
                    "files": manifest.files,
                    "wheels": [item.wheel for item in manifest.dependencies],
                },
                "request": normalized_request,
                "max_output_bytes": MAX_READ_RESPONSE_BYTES,
            }
            encoded_envelope = json.dumps(
                envelope, ensure_ascii=False, allow_nan=False, separators=(",", ":")
            ).encode("utf-8")
            if len(encoded_envelope) > MAX_READ_REQUEST_BYTES:
                return {"state": "error", "error_code": "WORKER_REQUEST_LIMIT_EXCEEDED"}
            try:
                response = runner(
                    worker_path=PLUGIN_WORKER,
                    plugin_root=self._version_path(plugin_id, version),
                    envelope=encoded_envelope,
                    timeout_seconds=self.operation_timeout_seconds,
                    max_output_bytes=MAX_READ_RESPONSE_BYTES,
                )
            except TimeoutError:
                return {"state": "error", "error_code": "WORKER_TIMEOUT"}
            except Exception:
                return {"state": "error", "error_code": "ISOLATION_FAILURE"}
            if not isinstance(response, bytes) or len(response) > MAX_READ_RESPONSE_BYTES:
                return {"state": "error", "error_code": "WORKER_RESPONSE_LIMIT_EXCEEDED"}
            try:
                decoded = json.loads(
                    response.decode("utf-8"), object_pairs_hook=_json_object, parse_constant=_reject_constant
                )
            except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
                return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
            if not isinstance(decoded, dict) or decoded.get("state") not in {"ok", "unsupported", "error"}:
                return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
            state_value = decoded["state"]
            if state_value == "ok":
                if set(decoded) != {"state", "result"}:
                    return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
                try:
                    result_bytes = json.dumps(
                        decoded["result"], ensure_ascii=False, allow_nan=False, separators=(",", ":")
                    ).encode("utf-8")
                except (TypeError, ValueError):
                    return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
                if len(result_bytes) > MAX_READ_RESPONSE_BYTES:
                    return {"state": "error", "error_code": "WORKER_RESPONSE_LIMIT_EXCEEDED"}
                return decoded
            allowed_keys = {"state", "error_code", "detail"}
            if set(decoded) - allowed_keys or not isinstance(decoded.get("error_code"), str):
                return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
            if len(decoded["error_code"]) > 64:
                return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
            if "detail" in decoded and (not isinstance(decoded["detail"], str) or len(decoded["detail"]) > 200):
                return {"state": "error", "error_code": "WORKER_RESPONSE_INVALID"}
            return decoded

    def _set_enabled(self, plugin_id: str, enabled: bool) -> dict[str, Any]:
        plugin_id = _validate_plugin_id(plugin_id)
        if type(enabled) is not bool:
            raise PluginManagerError("plugin enabled state is invalid")
        with self._lock():
            state = self._read_state(plugin_id)
            if state["enabled"] is not enabled:
                updated = dict(state)
                updated["enabled"] = enabled
                record = self._record(updated)
                self._write_state(updated)
                return record
            return self._record(state)

    def enable(self, plugin_id: str) -> dict[str, Any]:
        return self._set_enabled(plugin_id, True)

    def disable(self, plugin_id: str) -> dict[str, Any]:
        return self._set_enabled(plugin_id, False)

    def upgrade(self, archive_path: str | os.PathLike[str]) -> dict[str, Any]:
        validated = self._validated_archive(archive_path)
        plugin_id, version = validated.manifest.identity
        with self._lock():
            state = self._read_state(plugin_id)
            if version in state["installed_versions"]:
                raise PluginManagerError("plugin version already exists; use rollback to activate it")
            if len(state["installed_versions"]) >= MAX_STATE_VERSIONS:
                raise PluginManagerError("plugin retained-version limit reached")
            current = state["active_version"]
            self._verify_version(plugin_id, current)
            self._extract_to_version(validated)
            updated = dict(state)
            updated["active_version"] = version
            updated["installed_versions"] = [*state["installed_versions"], version]
            updated["history"] = [*state["history"], current][-MAX_HISTORY_VERSIONS:]
            try:
                record = self._record(updated)
                self._write_state(updated)
            except BaseException:
                self._remove_new_version(self._version_path(plugin_id, version))
                raise
            return record

    def rollback(self, plugin_id: str, version: str | None = None) -> dict[str, Any]:
        plugin_id = _validate_plugin_id(plugin_id)
        with self._lock():
            state = self._read_state(plugin_id)
            if version is not None:
                target = _validate_version(version)
                if target not in state["installed_versions"]:
                    raise PluginManagerError("rollback version is not retained")
                candidates = [target]
            else:
                candidates = [
                    item
                    for item in reversed(state["history"])
                    if item != state["active_version"] and item in state["installed_versions"]
                ]
                candidates.extend(
                    item for item in reversed(state["installed_versions"])
                    if item != state["active_version"] and item not in candidates
                )
                if not candidates:
                    raise PluginManagerError("no prior verified version is retained")
            last_error: Exception | None = None
            selected: str | None = None
            for candidate in candidates:
                try:
                    self._verify_version(plugin_id, candidate)
                    selected = candidate
                    break
                except PluginManagerError as exc:
                    last_error = exc
                    if version is not None:
                        raise
            if selected is None:
                raise PluginManagerError("no retained version passed integrity verification") from last_error
            current = state["active_version"]
            if selected != current:
                updated = dict(state)
                updated["active_version"] = selected
                updated["history"] = [*state["history"], current][-MAX_HISTORY_VERSIONS:]
                record = self._record(updated)
                self._write_state(updated)
                return record
            return self._record(state)

    def _move_to_tombstone(self, path: Path) -> Path:
        if path.is_symlink() or _is_reparse_point(path) or not path.is_dir():
            raise PluginManagerError("uninstall source is unsafe")
        tombstone = self._new_stage_path("uninstall")
        if tombstone.exists() or tombstone.is_symlink():
            raise PluginManagerError("uninstall staging path is not new")
        os.replace(path, tombstone)
        return tombstone

    def _restore_tombstones(self, items: list[tuple[Path, Path]]) -> None:
        failures: list[str] = []
        for source, tombstone in reversed(items):
            try:
                if tombstone.exists() and not source.exists():
                    os.replace(tombstone, source)
                elif tombstone.exists():
                    failures.append(str(tombstone))
            except OSError:
                failures.append(str(tombstone))
        if failures:
            raise PluginManagerError("uninstall failed and owned package recovery needs attention")

    def _remove_tombstone(self, tombstone: Path) -> bool:
        try:
            if not tombstone.exists():
                return True
            stage_root = self.staging_root.resolve(strict=True)
            if tombstone.parent.resolve(strict=True) != stage_root or tombstone.is_symlink() or _is_reparse_point(tombstone):
                return False
            for current_root, directories, filenames in os.walk(tombstone, followlinks=False):
                current = Path(current_root)
                if current.is_symlink() or _is_reparse_point(current):
                    return False
                for name in [*directories, *filenames]:
                    candidate = current / name
                    if candidate.is_symlink() or _is_reparse_point(candidate):
                        return False
            shutil.rmtree(tombstone)
            return True
        except OSError:
            return False

    def uninstall(self, plugin_id: str, version: str | None = None) -> dict[str, Any]:
        plugin_id = _validate_plugin_id(plugin_id)
        if version is not None:
            version = _validate_version(version)
        with self._lock():
            state = self._read_state(plugin_id)
            if version is None:
                removals = list(state["installed_versions"])
            else:
                if version not in state["installed_versions"]:
                    raise PluginManagerError("requested version is not installed")
                if version == state["active_version"]:
                    raise PluginManagerError("rollback to another version before removing the active version")
                removals = [version]
            for item in removals:
                self._verify_version(plugin_id, item)

            moved: list[tuple[Path, Path]] = []
            try:
                for item in removals:
                    source = self._version_path(plugin_id, item)
                    moved.append((source, self._move_to_tombstone(source)))
                if version is None:
                    self._delete_state(plugin_id)
                else:
                    updated = dict(state)
                    updated["installed_versions"] = [item for item in state["installed_versions"] if item != version]
                    updated["history"] = [item for item in state["history"] if item != version]
                    self._write_state(updated)
            except BaseException:
                try:
                    self._restore_tombstones(moved)
                except PluginManagerError:
                    raise
                raise

            cleanup_pending = [str(tombstone) for _, tombstone in moved if not self._remove_tombstone(tombstone)]
            if version is None:
                self._remove_empty_package_dirs(plugin_id)
            return {
                "plugin_id": plugin_id,
                "removed_versions": removals,
                "uninstalled": version is None,
                "cleanup_pending": cleanup_pending,
            }

