from __future__ import annotations

import hashlib
import hmac
import os
import secrets
import stat
import tempfile
import threading
import time
from collections import OrderedDict
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable

from aq_next.data.plugin_manager import PluginManager, PluginManagerError, PluginNotInstalledError
from aq_next.data.plugin_sources import PluginSourceError, PluginSourceStore
from aq_next.persistence.profile_lease import ProfileLease


# The web handler's existing ordinary POST body cap. Package uploads use that
# same bound; the plugin manager's larger archive limits do not widen HTTP.
MAX_PLUGIN_UPLOAD_BYTES = 512_000
MAX_PREVIEW_TOKENS = 8
PREVIEW_TOKEN_TTL_SECONDS = 10 * 60
MAX_PREVIEW_FILE_ROWS = 64
PLUGIN_ACTIONS = frozenset(
    {
        "data_plugin_list",
        "data_plugin_preview",
        "data_plugin_install",
        "data_plugin_upgrade",
        "data_plugin_rollback",
        "data_plugin_enable",
        "data_plugin_disable",
        "data_plugin_uninstall",
        "data_plugin_run_readonly",
        "data_plugin_list_sources",
        "data_plugin_get_source",
    }
)


class PluginWorkbenchError(RuntimeError):
    """A local data-plugin UI request failed closed."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.stat(follow_symlinks=False), "st_file_attributes", 0)
    except OSError:
        return True
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


class DataPluginWorkbench:
    """ProfileLease-bound UI adapter over the existing PluginManager.

    It stores only short-lived approval metadata in memory. Upload bytes are
    staged under the manager's private staging directory and removed after
    each validation or lifecycle operation. Plugin code is never imported in
    this process.
    """

    def __init__(
        self,
        profile_root: str | os.PathLike[str],
        profile_lease: ProfileLease,
        *,
        manager_factory: Callable[[Path], PluginManager] | None = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise PluginWorkbenchError("DATA_PLUGIN_PROFILE_LEASE_REQUIRED")
        try:
            root = Path(profile_root).expanduser().absolute().resolve(strict=True)
            lease_root = profile_lease.profile_root.resolve(strict=True)
            profile_lease.assert_owner()
        except Exception as exc:
            raise PluginWorkbenchError("DATA_PLUGIN_PROFILE_LEASE_INVALID") from exc
        if root != lease_root:
            raise PluginWorkbenchError("DATA_PLUGIN_PROFILE_LEASE_MISMATCH")
        self.profile_root = root
        self.profile_lease = profile_lease
        self.manager_root = root / "data-plugins"
        self._manager_factory = manager_factory or PluginManager
        self._clock = clock
        self._manager_instance: PluginManager | None = None
        self._manager_lock = threading.Lock()
        self._previews: OrderedDict[str, dict[str, Any]] = OrderedDict()
        self._preview_lock = threading.RLock()
        self._source_store = PluginSourceStore(root, profile_lease=profile_lease)

    def _manager(self) -> PluginManager:
        with self._manager_lock:
            if self._manager_instance is None:
                manager = self._manager_factory(self.manager_root)
                try:
                    expected_root = self.manager_root.resolve(strict=True)
                    actual_root = Path(manager.root).resolve(strict=True)
                except Exception as exc:
                    raise PluginWorkbenchError("DATA_PLUGIN_MANAGER_ROOT_INVALID") from exc
                if actual_root != expected_root:
                    raise PluginWorkbenchError("DATA_PLUGIN_MANAGER_PROFILE_MISMATCH")
                self._manager_instance = manager
            return self._manager_instance

    @contextmanager
    def _staged_archive(self, archive_bytes: bytes):
        if type(archive_bytes) is not bytes or not 0 < len(archive_bytes) <= MAX_PLUGIN_UPLOAD_BYTES:
            raise PluginWorkbenchError("DATA_PLUGIN_PACKAGE_SIZE_INVALID")
        manager = self._manager()
        stage_root = Path(manager.staging_root)
        try:
            if (
                stage_root.is_symlink()
                or _is_reparse_point(stage_root)
                or not stage_root.is_dir()
                or stage_root.resolve(strict=True) != Path(manager.root).resolve(strict=True) / "staging"
            ):
                raise PluginWorkbenchError("DATA_PLUGIN_STAGING_ROOT_INVALID")
            descriptor, name = tempfile.mkstemp(
                prefix="workbench-upload-", suffix=".zip", dir=stage_root
            )
            path = Path(name)
            with os.fdopen(descriptor, "wb") as stream:
                stream.write(archive_bytes)
                stream.flush()
                os.fsync(stream.fileno())
            if path.is_symlink() or _is_reparse_point(path) or not path.is_file():
                raise PluginWorkbenchError("DATA_PLUGIN_STAGING_FILE_INVALID")
            yield path
        except PluginWorkbenchError:
            raise
        except (OSError, ValueError) as exc:
            raise PluginWorkbenchError("DATA_PLUGIN_STAGING_FAILED") from exc
        finally:
            try:
                if (
                    "path" in locals()
                    and path.parent.resolve(strict=True) == stage_root.resolve(strict=True)
                    and not path.is_symlink()
                    and not _is_reparse_point(path)
                    and path.is_file()
                ):
                    path.unlink()
            except OSError:
                pass

    @staticmethod
    def _request(payload: object, expected: set[str], code: str) -> dict[str, Any]:
        if type(payload) is not dict or set(payload) != expected:
            raise PluginWorkbenchError(code)
        return payload

    def _prune_previews(self) -> None:
        now = self._clock()
        for token, preview in tuple(self._previews.items()):
            if preview["expires_at"] <= now:
                self._previews.pop(token, None)
        while len(self._previews) > MAX_PREVIEW_TOKENS:
            self._previews.popitem(last=False)

    def _preview_state(self, manager: PluginManager, plugin_id: str, version: str) -> str:
        records = manager.inspect()
        record = next((item for item in records if item["plugin_id"] == plugin_id), None)
        if record is None:
            return "install"
        versions = {item["version"] for item in record["installed_versions"]}
        if version in versions:
            return "already_installed"
        return "upgrade"

    def _preview(self, payload: object) -> dict[str, Any]:
        request = self._request(payload, {"archive_bytes"}, "DATA_PLUGIN_PREVIEW_REQUEST_INVALID")
        archive_bytes = request["archive_bytes"]
        if type(archive_bytes) is not bytes or not 0 < len(archive_bytes) <= MAX_PLUGIN_UPLOAD_BYTES:
            raise PluginWorkbenchError("DATA_PLUGIN_PACKAGE_SIZE_INVALID")
        manager = self._manager()
        with self._staged_archive(archive_bytes) as path:
            try:
                validated = manager._validated_archive(path)
            except PluginManagerError as exc:
                raise PluginWorkbenchError("DATA_PLUGIN_PACKAGE_INVALID: " + str(exc)) from exc
            manifest = validated.manifest
            lifecycle_action = self._preview_state(manager, manifest.plugin_id, manifest.version)
            token = secrets.token_urlsafe(24)
            digest = hashlib.sha256(archive_bytes).hexdigest()
            if not hmac.compare_digest(digest, validated.archive_sha256):
                raise PluginWorkbenchError("DATA_PLUGIN_PACKAGE_CHANGED_DURING_PREVIEW")
            with self._preview_lock:
                self._prune_previews()
                self._previews[token] = {
                    "archive_sha256": digest,
                    "plugin_id": manifest.plugin_id,
                    "version": manifest.version,
                    "manifest_sha256": manifest.manifest_sha256,
                    "lifecycle_action": lifecycle_action,
                    "expires_at": self._clock() + PREVIEW_TOKEN_TTL_SECONDS,
                }
                self._previews.move_to_end(token)
                self._prune_previews()
            files = [
                {"path": name, "sha256": manifest.files[name]}
                for name in validated.members[:MAX_PREVIEW_FILE_ROWS]
            ]
            return {
                "preview_token": token,
                "archive_sha256": digest,
                "archive_bytes": len(archive_bytes),
                "plugin_id": manifest.plugin_id,
                "version": manifest.version,
                "license": manifest.license,
                "entrypoint": manifest.entrypoint,
                "capabilities": list(manifest.capabilities),
                "dependencies": [
                    {"name": item.name, "version": item.version, "wheel": item.wheel}
                    for item in manifest.dependencies
                ],
                "files": files,
                "files_total": len(validated.members),
                "expanded_bytes": validated.expanded_bytes,
                "lifecycle_action": lifecycle_action,
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }

    def _consume_preview(self, token: object, archive_sha256: str, action: str) -> dict[str, Any]:
        if type(token) is not str or not 1 <= len(token) <= 128:
            raise PluginWorkbenchError("DATA_PLUGIN_APPROVAL_REQUIRED")
        with self._preview_lock:
            self._prune_previews()
            preview = self._previews.get(token)
            if preview is None:
                raise PluginWorkbenchError("DATA_PLUGIN_PREVIEW_EXPIRED_OR_UNKNOWN")
            if not hmac.compare_digest(preview["archive_sha256"], archive_sha256):
                raise PluginWorkbenchError("DATA_PLUGIN_APPROVAL_BYTES_CHANGED")
            if preview["lifecycle_action"] != action:
                raise PluginWorkbenchError("DATA_PLUGIN_APPROVAL_ACTION_MISMATCH")
            self._previews.pop(token, None)
            return dict(preview)

    def _install_or_upgrade(self, action: str, payload: object) -> dict[str, Any]:
        request = self._request(
            payload,
            {"archive_bytes", "approval_token"},
            "DATA_PLUGIN_INSTALL_REQUEST_INVALID",
        )
        archive_bytes = request["archive_bytes"]
        if type(archive_bytes) is not bytes or not 0 < len(archive_bytes) <= MAX_PLUGIN_UPLOAD_BYTES:
            raise PluginWorkbenchError("DATA_PLUGIN_PACKAGE_SIZE_INVALID")
        archive_sha256 = hashlib.sha256(archive_bytes).hexdigest()
        manager = self._manager()
        preview = self._consume_preview(
            request["approval_token"], archive_sha256, action.removeprefix("data_plugin_")
        )
        with self._staged_archive(archive_bytes) as path:
            try:
                validated = manager._validated_archive(path)
                manifest = validated.manifest
                if (
                    not hmac.compare_digest(validated.archive_sha256, preview["archive_sha256"])
                    or manifest.plugin_id != preview["plugin_id"]
                    or manifest.version != preview["version"]
                    or manifest.manifest_sha256 != preview["manifest_sha256"]
                ):
                    raise PluginWorkbenchError("DATA_PLUGIN_APPROVAL_BYTES_CHANGED")
                current_action = self._preview_state(manager, manifest.plugin_id, manifest.version)
                if current_action != preview["lifecycle_action"]:
                    raise PluginWorkbenchError("DATA_PLUGIN_PREVIEW_STATE_CHANGED")
                if action == "data_plugin_install":
                    record = manager.install(path)
                elif action == "data_plugin_upgrade":
                    record = manager.upgrade(path)
                else:
                    raise PluginWorkbenchError("DATA_PLUGIN_ACTION_INVALID")
            except PluginWorkbenchError:
                raise
            except PluginManagerError as exc:
                raise PluginWorkbenchError("DATA_PLUGIN_LIFECYCLE_FAILED: " + str(exc)) from exc
        return {
            "operation": preview["lifecycle_action"],
            "plugin": record,
            "source_state": "UNVERIFIED_LOCAL_PLUGIN",
            "paper_data_eligible": False,
            "execution_authority": False,
        }

    @staticmethod
    def _package_digest(record: object) -> str | None:
        if type(record) is not dict:
            return None
        active_version = record.get("active_version")
        versions = record.get("installed_versions")
        if type(versions) is not list:
            return None
        active = next(
            (item for item in versions if type(item) is dict and item.get("version") == active_version),
            None,
        )
        candidates = [record.get("package_digest"), record.get("package_sha256"), record.get("archive_sha256")]
        if type(active) is dict:
            candidates.extend((active.get("package_digest"), active.get("package_sha256"), active.get("archive_sha256")))
        for value in candidates:
            if (
                type(value) is str
                and len(value) == 64
                and all(character in "0123456789abcdef" for character in value)
            ):
                return value
        return None

    def _dispatch(self, action: str, payload: object) -> dict[str, Any]:
        if action == "data_plugin_list_sources":
            if type(payload) is not dict or set(payload) - {"limit", "cursor"}:
                raise PluginWorkbenchError("DATA_PLUGIN_SOURCE_LIST_REQUEST_INVALID")
            return self._source_store.list_sources(
                limit=payload.get("limit", 32),
                cursor=payload.get("cursor"),
            )
        if action == "data_plugin_get_source":
            request = self._request(payload, {"source_id"}, "DATA_PLUGIN_SOURCE_GET_REQUEST_INVALID")
            return {"source": self._source_store.get_source(request["source_id"])}
        if action == "data_plugin_list":
            self._request(payload, set(), "DATA_PLUGIN_LIST_REQUEST_INVALID")
            records = self._manager().inspect()
            return {
                "plugins": [
                    {
                        **record,
                        "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                        "paper_data_eligible": False,
                        "execution_authority": False,
                    }
                    for record in records
                ],
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        if action == "data_plugin_preview":
            return self._preview(payload)
        if action in {"data_plugin_install", "data_plugin_upgrade"}:
            return self._install_or_upgrade(action, payload)
        if action == "data_plugin_rollback":
            request = self._request(
                payload,
                {"plugin_id", "version", "confirm"},
                "DATA_PLUGIN_ROLLBACK_REQUEST_INVALID",
            )
            if request["confirm"] is not True:
                raise PluginWorkbenchError("DATA_PLUGIN_ROLLBACK_CONFIRMATION_REQUIRED")
            manager = self._manager()
            try:
                record = manager.rollback(request["plugin_id"], request["version"])
            except PluginManagerError as exc:
                raise PluginWorkbenchError("DATA_PLUGIN_ROLLBACK_FAILED: " + str(exc)) from exc
            return {
                "plugin": record,
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        if action in {"data_plugin_enable", "data_plugin_disable"}:
            operation = "enable" if action == "data_plugin_enable" else "disable"
            request = self._request(
                payload,
                {"plugin_id", "confirm"},
                f"DATA_PLUGIN_{operation.upper()}_REQUEST_INVALID",
            )
            if request["confirm"] is not True:
                raise PluginWorkbenchError(f"DATA_PLUGIN_{operation.upper()}_CONFIRMATION_REQUIRED")
            manager = self._manager()
            try:
                record = getattr(manager, operation)(request["plugin_id"])
            except PluginManagerError as exc:
                raise PluginWorkbenchError(
                    f"DATA_PLUGIN_{operation.upper()}_FAILED: {exc}"
                ) from exc
            return {
                "operation": "enabled" if operation == "enable" else "disabled",
                "plugin": record,
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        if action == "data_plugin_uninstall":
            request = self._request(
                payload,
                {"plugin_id", "confirm"},
                "DATA_PLUGIN_UNINSTALL_REQUEST_INVALID",
            )
            if request["confirm"] is not True:
                raise PluginWorkbenchError("DATA_PLUGIN_UNINSTALL_CONFIRMATION_REQUIRED")
            manager = self._manager()
            try:
                result = manager.uninstall(request["plugin_id"])
            except PluginManagerError as exc:
                raise PluginWorkbenchError("DATA_PLUGIN_UNINSTALL_FAILED: " + str(exc)) from exc
            return {
                **result,
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        if action == "data_plugin_run_readonly":
            request = self._request(
                payload,
                {"plugin_id", "parameters"},
                "DATA_PLUGIN_READ_REQUEST_INVALID",
            )
            if type(request["parameters"]) is not dict:
                raise PluginWorkbenchError("DATA_PLUGIN_READ_REQUEST_INVALID")
            manager = self._manager()
            try:
                record = manager.inspect(request["plugin_id"])
                result = manager.run_readonly(
                    request["plugin_id"], {"parameters": request["parameters"]}
                )
            except PluginManagerError as exc:
                raise PluginWorkbenchError("DATA_PLUGIN_READ_FAILED: " + str(exc)) from exc
            response = {
                "plugin_id": request["plugin_id"],
                "active_version": record["active_version"],
                "state": result["state"],
                "source_state": "UNVERIFIED_LOCAL_PLUGIN",
                "paper_data_eligible": False,
                "execution_authority": False,
            }
            if result["state"] == "ok":
                response["result"] = result["result"]
                try:
                    source = self._source_store.save(
                        request["plugin_id"],
                        record["active_version"],
                        result["result"],
                        package_digest=self._package_digest(record),
                    )
                except PluginSourceError as exc:
                    response["source_saved"] = False
                    response["source_save_error"] = exc.code
                except Exception:
                    response["source_saved"] = False
                    response["source_save_error"] = "DATA_PLUGIN_SOURCE_STORE_FAILED"
                else:
                    response["source_id"] = source["source_id"]
                    response["source_saved"] = True
            else:
                response["error_code"] = result["error_code"]
                if "detail" in result:
                    response["detail"] = result["detail"]
            return response
        raise PluginWorkbenchError("DATA_PLUGIN_ACTION_INVALID")

    def execute(self, action: str, payload: object) -> dict[str, Any]:
        if action not in PLUGIN_ACTIONS:
            raise PluginWorkbenchError("DATA_PLUGIN_ACTION_INVALID")
        try:
            with self.profile_lease.operation():
                self.profile_lease.assert_owner()
                return self._dispatch(action, payload)
        except PluginWorkbenchError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            safe_code = code if type(code) is str and code.isascii() else "DATA_PLUGIN_PROFILE_OPERATION_FAILED"
            raise PluginWorkbenchError(safe_code) from exc


__all__ = [
    "DataPluginWorkbench",
    "MAX_PLUGIN_UPLOAD_BYTES",
    "PLUGIN_ACTIONS",
    "PluginWorkbenchError",
]
