"""Narrow HTTP adapter for the original V8 backup and restore owners.

The authority receipt, restore grant, and migration proof stay in this trusted
backend module. The HTTP representation contains only bundle/cut references,
bounded directory names, command keys, and owner-issued status summaries.
"""

from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path
import re
import threading
from typing import Any

from aq_next.paper_account import validate_command_key
from aq_next.paper_bootstrap import require_issued_bootstrap_application
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory
from aq_next.persistence.profile_cut_authority import (
    ProfileCutAuthority,
    ProfileCutAuthorityError,
    ProfileCutReceipt,
    ProfileCutRevalidation,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.persistence.profile_restore_stage import (
    ProfileRestoreStageError,
    restore_profile_backup_to_stage,
    verify_restore_pending_marker,
)
from aq_next.persistence.profile_backup import (
    ProfileBackupError,
    capture_profile_backup_v8,
    verify_profile_backup,
)
from aq_next.runtime_paths import user_data_dir


_BUNDLE_REF = re.compile(r"profile-backup-[0-9a-f]{8}-[0-9a-f]{4}-[1-8][0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}\Z")
_HEX256 = re.compile(r"[0-9a-f]{64}\Z")
_PROFILE_NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}\Z")
_CATALOG_PROFILE_NAME = re.compile(r"profile-[0-9a-f]{32}\Z")
_SAFE_CODE = re.compile(r"[A-Z0-9_]{1,96}\Z")


class ProfileBackupHttpError(RuntimeError):
    def __init__(self, status: int, code: str, *, details: dict[str, Any] | None = None):
        super().__init__(code)
        self.status = status
        self.code = code if _SAFE_CODE.fullmatch(code) else "PROFILE_BACKUP_REQUEST_FAILED"
        self.details = details or {}


class ProfileBackupHttpService:
    """Bind HTTP operations to one real Bootstrap and the original owners.

    Cached command replays are historical receipts only. Restore eligibility is
    always established by a fresh bundle inspection against current Authority
    journal state; an idempotency cache entry never authorizes restore.
    """

    def __init__(self, application: object, *, target_launcher=None):
        self.application = require_issued_bootstrap_application(application)
        if type(self.application._profile_lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        self.data_root = Path(user_data_dir()).expanduser().absolute()
        self.backup_root = self.data_root / "profile-backups"
        self.profile_root = self.data_root / "profiles"
        # open() does not provision or repair Authority state. A missing or
        # damaged Authority remains unavailable and capture/restore fail closed.
        self.authority = ProfileCutAuthority.open()
        self._target_launcher = target_launcher
        self._host_owner = None
        self._lock = threading.RLock()
        self._commands: dict[tuple[str, str], tuple[str, dict[str, Any]]] = {}

    def bind_target_launcher(self, target_launcher) -> None:
        """Bind the existing trusted restore launcher without replacing it."""
        if target_launcher is None:
            return
        if not callable(target_launcher):
            raise ValueError("PROFILE_RESTORE_TARGET_LAUNCHER_INVALID")
        with self._lock:
            if self._target_launcher is None:
                self._target_launcher = target_launcher
            elif self._target_launcher is not target_launcher:
                raise ValueError("PROFILE_RESTORE_TARGET_LAUNCHER_BINDING_CONFLICT")

    def bind_host_owner(self, host_owner) -> None:
        """Retain the original host drain authority for an explicit transfer."""
        from aq_next.paper_host_lifecycle import is_issued_host_exit_owner

        if not is_issued_host_exit_owner(host_owner) or not host_owner.matches_bootstrap(
            self.application, self.application._profile_lease,
        ):
            raise ValueError("PROFILE_TRANSFER_HOST_OWNER_INVALID")
        with self._lock:
            if self._host_owner is not None and self._host_owner is not host_owner:
                raise ValueError("PROFILE_TRANSFER_HOST_OWNER_CONFLICT")
            self._host_owner = host_owner

    def transfer_status(self) -> dict[str, Any]:
        from aq_next.persistence.profile_transfer import read_profile_transfer_state

        try:
            state = read_profile_transfer_state(profile_lease=self.application._profile_lease)
            if state.get("phase") == "NONE":
                from aq_next.paper_profile import load_paper_profile
                profile = load_paper_profile(self.application._profile_lease)
                if profile is not None:
                    state = {**state, "profile_id": profile.profile_id, "account_id": profile.account_id}
            return {**state, "backup_directory": str(self.backup_root)}
        except ProfileCutAuthorityError as exc:
            raise ProfileBackupHttpError(409, exc.code) from exc

    def require_completed_transfer_source(self) -> dict[str, Any]:
        """Permit only transfer maintenance on an exactly completed target.

        This is not an execution or general restore-write permission. The
        original Authority validates the incoming completion and its current
        transfer successor; the original Bootstrap remains status-only.
        """
        from aq_next.persistence.profile_transfer import require_completed_profile_transfer_source

        application = require_issued_bootstrap_application(self.application)
        if (application.restore_marker_status() != "COMPLETED"
                or application.paper_application is not None
                or application._paper_runtime_open_state != "NOT_OPENED"
                or application._paper_resources is not None
                or application._partial_resource_close_cursor is not None):
            raise ProfileBackupHttpError(409, "PROFILE_TRANSFER_RESTORED_SOURCE_NOT_STOPPED")
        try:
            return require_completed_profile_transfer_source(
                authority=self.authority, profile_lease=application._profile_lease,
            )
        except ProfileCutAuthorityError as exc:
            raise ProfileBackupHttpError(409, exc.code) from exc

    def transfer_prepare(self, payload: object) -> tuple[int, dict[str, Any]]:
        from aq_next.persistence.profile_transfer import prepare_profile_transfer_source

        body = self._shape(payload, {"command_key", "target_request", "confirmed_target_request_sha256"})
        key = self._command_key(body)
        if self._host_owner is None:
            raise ProfileBackupHttpError(409, "PROFILE_TRANSFER_HOST_OWNER_REQUIRED")
        try:
            if self.application.restore_marker_status() == "COMPLETED":
                self.require_completed_transfer_source()
            else:
                self.authority.initialize()
            state = prepare_profile_transfer_source(
                authority=self.authority, profile_lease=self.application._profile_lease,
                target_request=body["target_request"],
                confirmed_target_request_sha256=body["confirmed_target_request_sha256"],
            )
            if state.get("phase") == "SOURCE_RETIRED":
                return 200, state
            # Preparation is the user's request to stop this source for its
            # final cut. Use the original control and close admission; a
            # resumed drain must not submit a fresh STOP into a latched scope.
            generation, _ = self.application._close_admission.current_capabilities()
            if self.application.paper_application is not None and generation is None:
                self.application.control_paper_application(command_key=key, action="STOP")
            closed = self._host_owner.prepare_profile_transfer(timeout_seconds=20.0)
        except Exception as exc:
            code = getattr(exc, "code", "PROFILE_TRANSFER_SOURCE_PREPARE_FAILED")
            if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                code = "PROFILE_TRANSFER_SOURCE_PREPARE_FAILED"
            raise ProfileBackupHttpError(409, code) from exc
        return (200 if closed.get("status") == "READY" else 202), {**state, "host_drain": closed}

    def transfer_target_request(self, payload: object) -> tuple[int, dict[str, Any]]:
        from aq_next.persistence.profile_transfer import create_profile_transfer_target_request

        body = self._shape(payload, {"command_key", "target_name", "profile_id", "account_id"})
        key = self._command_key(body)
        if type(body["target_name"]) is not str or _CATALOG_PROFILE_NAME.fullmatch(body["target_name"]) is None:
            raise ProfileBackupHttpError(400, "PROFILE_RESTORE_ACCOUNT_CATALOG_TARGET_NAME_INVALID")
        def action():
            self._ensure_roots_disjoint_from_source(include_profiles=True)
            self._safe_mkdir(self.profile_root)
            destination = self._transfer_target_path(body["target_name"])
            try:
                self.authority.initialize()
                request = create_profile_transfer_target_request(
                    authority=self.authority, destination_profile_root=destination,
                    profile_id=body["profile_id"], account_id=body["account_id"],
                )
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            return {"status": "TARGET_REQUEST_CREATED", "target_name": destination.name, **request}
        return 200, self._idempotent("transfer_target_request", key,
                                     {k: v for k, v in body.items() if k != "command_key"}, action)

    def transfer_export(self, payload: object) -> tuple[int, dict[str, Any]]:
        from aq_next.persistence.profile_transfer import (
            read_profile_transfer_package, retire_profile_transfer_source,
        )

        body = self._shape(payload, {"command_key", "transfer_id"}, {"receipt_only"})
        self._command_key(body)
        if "receipt_only" in body and type(body["receipt_only"]) is not bool:
            raise ProfileBackupHttpError(400, "PROFILE_BACKUP_REQUEST_INVALID")
        if self.application.restore_marker_status() == "COMPLETED":
            self.require_completed_transfer_source()
        if body.get("receipt_only") is True:
            try:
                result = read_profile_transfer_package(
                    authority=self.authority, profile_lease=self.application._profile_lease,
                    transfer_id=body["transfer_id"],
                )
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            return 200, {"status": "HISTORICAL_TRANSFER_PACKAGE", **result,
                         "receipt_scope": "HISTORICAL_TRANSFER_RECEIPT",
                         "activation_authorized": False,
                         "backup_directory": str(self.backup_root)}
        state = self.transfer_status()
        if state.get("transfer_id") != body["transfer_id"]:
            raise ProfileBackupHttpError(409, "PROFILE_TRANSFER_STATE_INVALID")
        if state.get("phase") not in {"SOURCE_PREPARED", "SOURCE_RETIRED"}:
            raise ProfileBackupHttpError(409, "PROFILE_TRANSFER_SOURCE_NOT_PREPARED")
        try:
            if state.get("phase") == "SOURCE_RETIRED":
                result = retire_profile_transfer_source(
                    authority=self.authority, source_application=self.application,
                    close_id=None, transfer_id=body["transfer_id"], capture=None,
                )
            else:
                if self._host_owner is None:
                    raise ProfileBackupHttpError(409, "PROFILE_TRANSFER_HOST_OWNER_REQUIRED")
                closed = self._host_owner.prepare_profile_transfer(timeout_seconds=20.0)
                if closed.get("status") != "READY":
                    return 202, {"status": "SOURCE_DRAINING", "state": state,
                                 "close_id": closed.get("close_id"), "reason_code": closed.get("reason_code"),
                                 "host_exit": closed.get("host_exit")}
                self._safe_mkdir(self.backup_root)
                captured = self._capture_v8_with_catalog_binding(self.application)
                if captured.status != "COMPLETE" or captured.cut_receipt is None:
                    return 422, {"status": "SOURCE_CAPTURE_INCOMPLETE", "state": self.transfer_status(),
                                 "reasons": [c for c in captured.issues if type(c) is str and _SAFE_CODE.fullmatch(c)]}
                result = retire_profile_transfer_source(
                    authority=self.authority, source_application=self.application,
                    close_id=closed["close_id"], transfer_id=body["transfer_id"], capture=captured,
                    source_host_exit_owner=self._host_owner,
                )
        except ProfileBackupHttpError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", "PROFILE_TRANSFER_SOURCE_EXPORT_FAILED")
            if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                code = "PROFILE_TRANSFER_SOURCE_EXPORT_FAILED"
            raise ProfileBackupHttpError(409, code) from exc
        return 200, {"status": "SOURCE_RETIRED", **result, "backup_directory": str(self.backup_root)}

    def transfer_import(self, payload: object) -> tuple[int, dict[str, Any]]:
        from aq_next.persistence.profile_transfer import import_profile_transfer_package

        body = self._shape(payload, {"command_key", "bundle_ref", "target_name", "package", "confirmed_source_package_sha256"})
        self._command_key(body)
        if type(body["target_name"]) is not str or _CATALOG_PROFILE_NAME.fullmatch(body["target_name"]) is None:
            raise ProfileBackupHttpError(400, "PROFILE_RESTORE_ACCOUNT_CATALOG_TARGET_NAME_INVALID")
        try:
            imported = import_profile_transfer_package(
                authority=self.authority, bundle_dir=self._bundle(body["bundle_ref"]),
                destination_profile_root=self._transfer_target_path(body["target_name"]), package=body["package"],
                confirmed_source_package_sha256=body["confirmed_source_package_sha256"],
            )
        except ProfileCutAuthorityError as exc:
            raise ProfileBackupHttpError(422, exc.code) from exc
        current = imported["state"]
        status = ("TRANSFER_IMPORT_RECEIPT_REPLAY" if current.get("transfer_id") != imported["transfer_id"]
                  else "ALREADY_RESTORED" if current.get("phase") == "TARGET_READY"
                  else "IMPORTED_PENDING_RESTORE")
        return 200, {"status": status, "transfer_id": imported["transfer_id"],
                     "state": imported["state"], "bundle_ref": body["bundle_ref"],
                     "target_name": body["target_name"], "activation_authorized": False,
                     "replayed": imported.get("replayed", status != "IMPORTED_PENDING_RESTORE")}

    def schedule_state_location(self, *, create_parent: bool = False) -> tuple[Path, str]:
        """Return a safe schedule-state sidecar bound to this exact profile path."""
        lease = self.application._profile_lease
        if type(lease) is not ProfileLease:
            raise ProfileBackupHttpError(409, "PROFILE_LEASE_REQUIRED")
        lease.assert_owner()
        self._ensure_roots_disjoint_from_source()
        try:
            source = Path(self.application.profile_dir).expanduser().absolute().resolve(strict=True)
            leased = Path(lease.profile_root).expanduser().absolute().resolve(strict=True)
        except (OSError, RuntimeError) as exc:
            raise ProfileBackupHttpError(409, "PROFILE_BACKUP_PROFILE_LEASE_MISMATCH") from exc
        if source != leased:
            raise ProfileBackupHttpError(409, "PROFILE_BACKUP_PROFILE_LEASE_MISMATCH")
        binding = hashlib.sha256(os.fsencode(os.path.normcase(str(leased)))).hexdigest()
        directory = self.backup_root / ".schedule-state"
        try:
            if create_parent:
                self._safe_mkdir(directory)
            else:
                assert_owned_directory(directory, allow_missing=True)
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(503, "PROFILE_BACKUP_STORAGE_UNAVAILABLE") from exc
        return directory / f"{binding}.json", binding

    def capture_for_schedule(self, payload: object) -> tuple[int, dict[str, Any]]:
        """Capture through the original authority and V8 service path."""
        body = self._shape(payload, {"command_key"})
        key = self._command_key(body)
        initialized_status, initialized = self.initialize_authority(
            {"command_key": "profile-backup-schedule-authority-v1"}
        )
        if initialized_status != 200 or initialized.get("status") != "INITIALIZED":
            return initialized_status, {
                "status": "INCOMPLETE",
                "bundle_ref": None,
                "reasons": ["PROFILE_BACKUP_AUTHORITY_UNAVAILABLE"],
            }
        try:
            return self.capture({"command_key": key})
        except ProfileBackupHttpError as exc:
            # Qualify only the original identity read, before restore history export.
            from aq_next.paper_profile import PaperProfileError, PaperProfileManifestMissing

            capture_error = exc.__cause__
            if (exc.code != "PROFILE_BACKUP_RESTORE_ATTEMPT_PROFILE_UNVERIFIED"
                    or not isinstance(capture_error, ProfileBackupError)):
                raise
            original = capture_error.__cause__
            if not isinstance(original, PaperProfileError):
                raise
            if isinstance(original, PaperProfileManifestMissing):
                reason = "PAPER_PROFILE_MANIFEST_MISSING"
            elif original.code in {
                "PAPER_PROFILE_PATH_UNTRUSTED", "PAPER_PROFILE_BINDING_MISMATCH",
                "PAPER_PROFILE_SIZE_INVALID", "PAPER_PROFILE_JSON_INVALID",
                "PAPER_PROFILE_SCHEMA_INVALID",
            }:
                reason = original.code
            else:
                raise
            raise ProfileBackupHttpError(422, reason) from exc

    @staticmethod
    def _shape(payload: object, required: set[str], optional: set[str] = frozenset()) -> dict[str, Any]:
        if type(payload) is not dict or not required.issubset(payload) or set(payload) - required - set(optional):
            raise ProfileBackupHttpError(400, "PROFILE_BACKUP_REQUEST_INVALID")
        return payload

    @staticmethod
    def _command_key(payload: dict[str, Any]) -> str:
        try:
            return validate_command_key(payload.get("command_key"))
        except Exception as exc:
            raise ProfileBackupHttpError(400, "PROFILE_BACKUP_COMMAND_KEY_INVALID") from exc

    def _idempotent(self, operation: str, key: str, payload: dict[str, Any], action):
        fingerprint = hashlib.sha256(
            json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
        ).hexdigest()
        with self._lock:
            previous = self._commands.get((operation, key))
            if previous is not None:
                old_fingerprint, result = previous
                if old_fingerprint != fingerprint:
                    raise ProfileBackupHttpError(409, "PROFILE_BACKUP_COMMAND_KEY_CONFLICT")
                return {
                    **result,
                    "receipt_scope": "HISTORICAL_COMMAND_REPLAY",
                    "current_eligibility": "NOT_ESTABLISHED",
                }
            result = action()
            self._commands[(operation, key)] = (fingerprint, dict(result))
            return result

    @staticmethod
    def _safe_mkdir(path: Path) -> Path:
        candidate = path.expanduser().absolute()
        missing: list[Path] = []
        cursor = candidate
        while True:
            try:
                cursor.lstat()
                break
            except FileNotFoundError:
                missing.append(cursor)
                parent = cursor.parent
                if parent == cursor:
                    raise ProfileBackupHttpError(503, "PROFILE_BACKUP_STORAGE_UNAVAILABLE")
                cursor = parent
            except OSError as exc:
                raise ProfileBackupHttpError(503, "PROFILE_BACKUP_STORAGE_UNAVAILABLE") from exc
        try:
            assert_owned_directory(cursor)
            for directory in reversed(missing):
                directory.mkdir(mode=0o700)
                assert_owned_directory(directory)
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(503, "PROFILE_BACKUP_STORAGE_UNAVAILABLE") from exc
        return candidate

    def _ensure_roots_disjoint_from_source(self, *, include_profiles: bool = False) -> None:
        source = Path(self.application.profile_dir).expanduser().absolute()
        backup = self.backup_root
        profiles = self.profile_root
        if source == backup or backup.is_relative_to(source):
            raise ProfileBackupHttpError(422, "PROFILE_BACKUP_DESTINATION_INSIDE_SOURCE")
        if include_profiles and (source == profiles or profiles.is_relative_to(source)):
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INSIDE_SOURCE")

    def _bundle(self, reference: object, *, create_root: bool = False) -> Path:
        if type(reference) is not str or _BUNDLE_REF.fullmatch(reference) is None:
            raise ProfileBackupHttpError(400, "PROFILE_BACKUP_REFERENCE_INVALID")
        self._ensure_roots_disjoint_from_source()
        root = self._safe_mkdir(self.backup_root) if create_root else self.backup_root
        try:
            assert_owned_directory(root)
            candidate = root / reference
            info = candidate.lstat()
            assert_owned_directory(candidate)
            if not candidate.resolve(strict=True).is_relative_to(root.resolve(strict=True)):
                raise PathGuardError("bundle escaped backup root")
        except FileNotFoundError as exc:
            raise ProfileBackupHttpError(404, "PROFILE_BACKUP_BUNDLE_NOT_FOUND") from exc
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(422, "PROFILE_BACKUP_BUNDLE_UNSAFE") from exc
        return candidate

    def list_bundles(self) -> dict[str, Any]:
        self._ensure_roots_disjoint_from_source()
        try:
            self.backup_root.lstat()
        except FileNotFoundError:
            return {"bundles": []}
        try:
            assert_owned_directory(self.backup_root)
            references = []
            for entry in self.backup_root.iterdir():
                if _BUNDLE_REF.fullmatch(entry.name) is None:
                    continue
                try:
                    assert_owned_directory(entry)
                except (OSError, PathGuardError):
                    continue
                references.append(entry.name)
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(503, "PROFILE_BACKUP_STORAGE_UNAVAILABLE") from exc
        return {"bundles": sorted(references)}

    def initialize_authority(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key"})
        key = self._command_key(body)

        def action():
            application = require_issued_bootstrap_application(self.application)
            try:
                with application._close_admission.enter(
                    "BOOTSTRAP", "PROFILE_CUT_AUTHORITY_INITIALIZE"
                ) as scope:
                    scope.recheck()
                    application._require_open()
                    application._assert_profile()
                    identity = self.authority.initialize()
                    scope.recheck()
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(503, exc.code) from exc
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_CUT_AUTHORITY_UNAVAILABLE")
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_CUT_AUTHORITY_UNAVAILABLE"
                status = 409 if code.startswith(("PAPER_CLOSE_", "PAPER_BOOTSTRAP_CLOSE_")) else 503
                raise ProfileBackupHttpError(status, code) from exc
            return {
                "status": "INITIALIZED",
                "authority_ref": identity.authority_id,
                "authority_state": "READY",
            }

        return 200, self._idempotent("authority-initialize", key, {}, action)

    def capture(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key"})
        key = self._command_key(body)

        def action():
            self._ensure_roots_disjoint_from_source()
            self._safe_mkdir(self.backup_root)
            application = require_issued_bootstrap_application(self.application)
            try:
                with application._close_admission.enter("BOOTSTRAP", "PROFILE_BACKUP_CAPTURE") as scope:
                    scope.recheck()
                    application._require_open()
                    application._assert_profile()
                    receipt = self._capture_v8_with_catalog_binding(application)
                    scope.recheck()
            except ProfileBackupError as exc:
                raise ProfileBackupHttpError(422, exc.code) from exc
            except ProfileLeaseError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_BACKUP_CAPTURE_FAILED")
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_BACKUP_CAPTURE_FAILED"
                raise ProfileBackupHttpError(503, code) from exc
            bundle_ref = Path(receipt.bundle_path).name
            if receipt.status != "COMPLETE" or receipt.cut_receipt is None:
                issues = [issue for issue in receipt.issues if type(issue) is str and _SAFE_CODE.fullmatch(issue)]
                return {
                    "status": "INCOMPLETE",
                    "bundle_ref": bundle_ref if _BUNDLE_REF.fullmatch(bundle_ref) else None,
                    "manifest_sha256": receipt.manifest_sha256,
                    "reasons": sorted(set(issues)) or ["PROFILE_BACKUP_CAPTURE_INCOMPLETE"],
                }
            cut = receipt.cut_receipt
            if type(cut) is not ProfileCutReceipt or cut.manifest_sha256 != receipt.manifest_sha256:
                raise ProfileBackupHttpError(503, "PROFILE_CUT_AUTHORITY_RECEIPT_INVALID")
            return {
                "status": "COMPLETE",
                "bundle_ref": bundle_ref,
                "manifest_sha256": receipt.manifest_sha256,
                "cut_ref": cut.cut_id,
                "profile_id": cut.profile_id,
                "account_id": cut.account_id,
            }

        result = self._idempotent("capture", key, {}, action)
        return (200 if result.get("status") == "COMPLETE" else 422), result

    def _capture_v8_with_catalog_binding(self, application: object):
        source = Path(application.profile_dir).expanduser().absolute().resolve(strict=True)
        profiles_root = self.profile_root.resolve(strict=False)
        if source.parent != profiles_root or _CATALOG_PROFILE_NAME.fullmatch(source.name) is None:
            return capture_profile_backup_v8(
                profile_lease=application._profile_lease,
                destination_parent=self.backup_root,
                profile_cut_authority=self.authority,
                timeout_seconds=30.0,
            )

        from aq_next.account_catalog import AccountCatalog
        from aq_next.paper_profile import load_paper_profile

        identity = load_paper_profile(application._profile_lease)
        catalog = AccountCatalog(self.data_root)
        with catalog.locked_active_account(identity.account_id) as (
            catalog_lease, account_record, catalog_profile,
        ):
            if catalog_profile.resolve(strict=True) != source:
                raise ProfileBackupHttpError(
                    409, "PROFILE_BACKUP_ACCOUNT_CATALOG_PROFILE_MISMATCH",
                )
            catalog_lease.assert_owner()
            return capture_profile_backup_v8(
                profile_lease=application._profile_lease,
                destination_parent=self.backup_root,
                profile_cut_authority=self.authority,
                timeout_seconds=30.0,
                account_catalog_record=account_record,
                account_catalog_lease=catalog_lease,
                account_catalog_profile_identity=identity,
            )

    @staticmethod
    def _bundle_catalog_entry(bundle: Path, expected_manifest_sha256: str) -> dict[str, Any] | None:
        from aq_next.persistence import profile_auxiliary_backup
        from aq_next.persistence.profile_backup import _Deadline, _json_file, _parse_json

        if type(expected_manifest_sha256) is not str or _HEX256.fullmatch(expected_manifest_sha256) is None:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_BUNDLE_MISMATCH")
        try:
            manifest_raw, _manifest_stat = _json_file(bundle / "manifest.json", _Deadline(30.0))
            if hashlib.sha256(manifest_raw).hexdigest() != expected_manifest_sha256:
                raise ProfileBackupHttpError(422, "PROFILE_RESTORE_BUNDLE_MISMATCH")
            manifest = _parse_json(manifest_raw)
            if (
                type(manifest) is not dict
                or manifest.get("schema") != "AQN-PROFILE-BACKUP-MANIFEST/8"
                or type(manifest.get("objects")) is not list
            ):
                raise ProfileBackupHttpError(422, "PROFILE_RESTORE_BUNDLE_MISMATCH")
            return profile_auxiliary_backup.account_catalog_entry_from_bundle(
                bundle, manifest["objects"],
            )
        except ProfileBackupHttpError:
            raise
        except profile_auxiliary_backup.ProfileAuxiliaryBackupError as exc:
            raise ProfileBackupHttpError(422, exc.code) from exc
        except ProfileBackupError as exc:
            raise ProfileBackupHttpError(422, exc.code) from exc
        except Exception as exc:
            code = getattr(exc, "code", "PROFILE_RESTORE_CATALOG_METADATA_INVALID")
            if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                code = "PROFILE_RESTORE_CATALOG_METADATA_INVALID"
            raise ProfileBackupHttpError(422, code) from exc

    def _register_completed_catalog_profile(
        self, *, bundle: Path, application: object, source_manifest_sha256: str,
    ) -> str:
        from aq_next.account_catalog import AccountCatalog

        source_record = self._bundle_catalog_entry(bundle, source_manifest_sha256)
        if source_record is None:
            return "SOURCE_METADATA_NOT_INCLUDED"
        if (
            application.restore_marker_status() != "COMPLETED"
            or application.paper_application is not None
        ):
            raise ProfileBackupHttpError(409, "PROFILE_RESTORE_TARGET_NOT_STOPPED")
        AccountCatalog(self.data_root).register_completed_restore(
            target_profile_lease=application._profile_lease,
            profile_cut_authority=self.authority,
            source_record=source_record,
        )
        return "REGISTERED"

    def _inspect_bundle(
        self,
        bundle_ref: str,
    ) -> tuple[int, dict[str, Any], ProfileCutReceipt | None]:
        bundle = self._bundle(bundle_ref)
        reasons: list[str] = []
        cut: ProfileCutReceipt | None = None
        try:
            # The public backup verifier computes the manifest digest but marks
            # the result unauthenticated when no independent digest is supplied.
            # Use that computed digest for a second owner verification so the
            # comparison is internal and bound to the exact bytes being checked.
            preflight = verify_profile_backup(bundle)
            manifest_sha256 = preflight.manifest_sha256
            if type(manifest_sha256) is not str or _HEX256.fullmatch(manifest_sha256) is None:
                raise ProfileBackupError("PROFILE_BACKUP_MANIFEST_HASH_INVALID")
            verification = verify_profile_backup(
                bundle,
                expected_manifest_sha256=manifest_sha256,
            )
        except ProfileBackupError as exc:
            response = {
                "status": "REJECTED",
                "eligible": False,
                "bundle_ref": bundle_ref,
                "reasons": [exc.code],
            }
            return 422, response, None
        if verification.status != "PASS":
            reasons.extend(
                issue for issue in verification.issues
                if type(issue) is str and _SAFE_CODE.fullmatch(issue)
            )
            if not verification.issues:
                reasons.append("PROFILE_BACKUP_NOT_RESTORE_ELIGIBLE")
        if verification.status == "PASS" and verification.cut_evidence is not None:
            authority_checked = False
            try:
                cut = self.authority.find_profile_cut_by_manifest_sha256(
                    verification.manifest_sha256
                )
                if type(cut) is not ProfileCutReceipt:
                    cut = None
                    reasons.append("PROFILE_CUT_RECEIPT_INVALID")
                else:
                    checked = self.authority.revalidate_profile_cut(cut, bundle_dir=bundle)
                    if type(checked) is ProfileCutRevalidation:
                        authority_checked = True
                    else:
                        reasons.append("PROFILE_CUT_REVALIDATION_UNVERIFIED")
            except ProfileCutAuthorityError as exc:
                reasons.append(exc.code)
            except Exception:
                reasons.append("PROFILE_CUT_AUTHORITY_UNAVAILABLE")
        else:
            authority_checked = False
        reasons = sorted(set(reason for reason in reasons if _SAFE_CODE.fullmatch(reason)))
        eligible = (
            not reasons
            and verification.status == "PASS"
            and verification.authenticity == "HASH_MATCH_ONLY"
            and verification.cut_evidence is not None
            and cut is not None
            and authority_checked
        )
        account_catalog_metadata: str | None = None
        if eligible:
            try:
                catalog_entry = self._bundle_catalog_entry(
                    bundle, verification.manifest_sha256,
                )
            except ProfileBackupHttpError as exc:
                eligible = False
                reasons.append(exc.code)
                reasons = sorted(set(reasons))
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_RESTORE_CATALOG_METADATA_UNVERIFIED")
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_RESTORE_CATALOG_METADATA_UNVERIFIED"
                eligible = False
                reasons.append(code)
                reasons = sorted(set(reasons))
            else:
                account_catalog_metadata = (
                    "INCLUDED" if catalog_entry is not None else "NOT_INCLUDED"
                )
        response: dict[str, Any] = {
            "status": "ELIGIBLE" if eligible else "REJECTED",
            "eligible": eligible,
            "bundle_ref": bundle_ref,
            "manifest_sha256": verification.manifest_sha256,
            "authenticity": verification.authenticity,
            "authority_revalidated": authority_checked,
            "reasons": reasons,
        }
        if cut is not None and cut.manifest_sha256 == verification.manifest_sha256:
            response.update({"cut_ref": cut.cut_id, "profile_id": cut.profile_id, "account_id": cut.account_id})
        if eligible and account_catalog_metadata is not None:
            response["account_catalog_metadata"] = account_catalog_metadata
        return (200 if eligible else 422), response, cut

    def inspect(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"bundle_ref"})
        status, response, _cut = self._inspect_bundle(body["bundle_ref"])
        return status, response

    def _target_path(self, target_name: object) -> Path:
        reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
        device_name = target_name.split(".", 1)[0].upper() if type(target_name) is str else ""
        if (
            type(target_name) is not str
            or _PROFILE_NAME.fullmatch(target_name) is None
            or target_name in {".", ".."}
            or target_name.endswith(".")
            or device_name in reserved
        ):
            raise ProfileBackupHttpError(400, "PROFILE_RESTORE_TARGET_INVALID")
        self._ensure_roots_disjoint_from_source(include_profiles=True)
        parent = self._safe_mkdir(self.profile_root)
        destination = parent / target_name
        source = Path(self.application.profile_dir).expanduser().absolute().resolve()
        if destination == source or destination.resolve(strict=False).is_relative_to(source):
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INSIDE_SOURCE")
        try:
            destination.lstat()
        except FileNotFoundError:
            return destination
        except OSError as exc:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_UNSAFE") from exc
        raise ProfileBackupHttpError(409, "PROFILE_RESTORE_DESTINATION_EXISTS")

    def _transfer_target_path(self, target_name: object) -> Path:
        """Resolve a transfer replay path without granting overwrite rights.

        Only the original transfer owner may recognize an existing request or
        import. New requests/imports still reject any existing destination.
        """
        try:
            return self._target_path(target_name)
        except ProfileBackupHttpError as exc:
            if exc.code != "PROFILE_RESTORE_DESTINATION_EXISTS":
                raise
        candidate = self.profile_root / target_name
        try:
            assert_owned_directory(candidate)
            root = self.profile_root.resolve(strict=True)
            target = candidate.resolve(strict=True)
            if target.parent != root or target.name != target_name:
                raise PathGuardError("transfer target escaped profiles root")
        except (OSError, PathGuardError, RuntimeError) as exc:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_UNSAFE") from exc
        return candidate

    def _existing_restore_target(self, target_name: object) -> Path:
        reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
        device_name = target_name.split(".", 1)[0].upper() if type(target_name) is str else ""
        if (
            type(target_name) is not str
            or _PROFILE_NAME.fullmatch(target_name) is None
            or target_name in {".", ".."}
            or target_name.endswith(".")
            or device_name in reserved
        ):
            raise ProfileBackupHttpError(400, "PROFILE_RESTORE_TARGET_INVALID")
        self._ensure_roots_disjoint_from_source(include_profiles=True)
        try:
            assert_owned_directory(self.profile_root)
            root = self.profile_root.resolve(strict=True)
            candidate = self.profile_root / target_name
            assert_owned_directory(candidate)
            target = candidate.resolve(strict=True)
            if not target.is_relative_to(root):
                raise PathGuardError("restore target escaped profiles root")
            source = Path(self.application.profile_dir).expanduser().absolute().resolve(strict=True)
            if target == source or target.is_relative_to(source):
                raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INSIDE_SOURCE")
        except ProfileBackupHttpError:
            raise
        except FileNotFoundError as exc:
            raise ProfileBackupHttpError(404, "PROFILE_RESTORE_TARGET_NOT_FOUND") from exc
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_UNSAFE") from exc
        marker_status = verify_restore_pending_marker(target)
        if marker_status not in {"PENDING", "COMPLETED"}:
            code = "PROFILE_RESTORE_MARKER_INVALID" if marker_status != "ABSENT" else "PROFILE_RESTORE_NOT_PENDING"
            raise ProfileBackupHttpError(409, code)
        return target

    @staticmethod
    def _owner_restore_status(application: object) -> dict[str, Any]:
        """Return a small restore status only from the exact leased Bootstrap owner."""
        application = require_issued_bootstrap_application(application)
        marker_status = application.restore_marker_status()
        if marker_status == "PENDING":
            completion_event_status = "UNVERIFIABLE"
            completion_verified = False
            try:
                from aq_next.persistence.profile_restore_stage import (
                    _read_verified_restore_marker,
                    _unique_json_object,
                )

                raw = _read_verified_restore_marker(Path(application.profile_dir))
                pending = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_json_object)
                grant_id = pending.get("restore_grant_id") if type(pending) is dict else None
                if type(grant_id) is not str:
                    raise ValueError("PROFILE_RESTORE_MARKER_INVALID")
                migration = ProfileCutAuthority.open().load_pending_restore_completion_migration(
                    grant_id,
                    pending_marker_sha256=hashlib.sha256(raw).hexdigest(),
                    target_profile_lease=application._profile_lease,
                )
                if (
                    migration.grant_id != grant_id
                    or migration.profile_id != pending.get("profile_id")
                    or migration.account_id != pending.get("account_id")
                    or migration.owner_successor_checkpoint.source_manifest_sha256
                    != pending.get("source_manifest_sha256")
                ):
                    raise ValueError("PROFILE_RESTORE_COMPLETION_IDENTITY_MISMATCH")
                completion_event_status = "DURABLE"
                completion_verified = True
            except ProfileCutAuthorityError as exc:
                completion_event_status = (
                    "NONE"
                    if exc.code == "PROFILE_CUT_RESTORE_COMPLETION_NOT_FOUND"
                    else "UNVERIFIABLE"
                )
            except Exception:
                completion_event_status = "UNVERIFIABLE"
            return {
                "schema": "AQN-PROFILE-RESTORE-TARGET-STATUS/1",
                "status": "PENDING" if completion_event_status in {"NONE", "DURABLE"} else "UNVERIFIABLE",
                "marker_status": "PENDING",
                "completion_event_status": completion_event_status,
                "completion_verified": completion_verified,
                "runtime_state": "STOPPED",
                "activation_authorized": False,
            }
        if marker_status != "COMPLETED":
            return {
                "schema": "AQN-PROFILE-RESTORE-TARGET-STATUS/1",
                "status": "UNVERIFIABLE",
                "marker_status": marker_status,
                "completion_event_status": "UNVERIFIABLE",
                "completion_verified": False,
                "runtime_state": "UNKNOWN",
                "activation_authorized": False,
            }
        try:
            from aq_next.paper_bootstrap import _restore_completion_projection
            from aq_next.persistence.profile_restore_stage import verify_profile_restore_completion

            completion = verify_profile_restore_completion(
                profile_cut_authority=ProfileCutAuthority.open(),
                target_profile_lease=application._profile_lease,
            )
            if _restore_completion_projection(completion) is None:
                raise ValueError("PROFILE_RESTORE_COMPLETION_UNVERIFIED")
        except Exception:
            return {
                "schema": "AQN-PROFILE-RESTORE-TARGET-STATUS/1",
                "status": "UNVERIFIABLE",
                "marker_status": "COMPLETED",
                "completion_event_status": "UNVERIFIABLE",
                "completion_verified": False,
                "runtime_state": "UNKNOWN",
                "activation_authorized": False,
            }
        return {
            "schema": "AQN-PROFILE-RESTORE-TARGET-STATUS/1",
            "status": "COMPLETED",
            "marker_status": "COMPLETED",
            "completion_event_status": "DURABLE",
            "completion_verified": True,
            "runtime_state": "STOPPED",
            "activation_authorized": False,
        }

    def _restore_target_owner_status(self, target: Path) -> dict[str, Any]:
        """Use the live target owner, or acquire a short lease without preempting one."""
        application = require_issued_bootstrap_application(self.application)
        try:
            current_root = Path(application.profile_dir).expanduser().absolute().resolve(strict=True)
            target_root = target.resolve(strict=True)
        except (OSError, RuntimeError):
            return self._status_dto("UNVERIFIABLE", target_exists=True)
        if current_root == target_root:
            return self._owner_restore_status(application)

        # A registered host is accepted only after its PID and exact profile
        # identity endpoint match. The status endpoint returns a bounded owner
        # DTO and never exposes its URL or credentials to the caller.
        try:
            from aq_next.paper_background_host import (
                RESTORE_STATUS_PATH,
                BackgroundHostRegistry,
                loopback_open,
            )
            record = BackgroundHostRegistry(target).lookup(timeout=0.5)
        except Exception:
            record = None
            RESTORE_STATUS_PATH = "/api/desktop/background-host/restore-status"
            loopback_open = None
        if record is not None and loopback_open is not None:
            try:
                with loopback_open(record.url.rstrip("/") + RESTORE_STATUS_PATH, timeout=0.5) as response:
                    if response.status == 200:
                        raw = response.read(4097)
                        if len(raw) <= 4096:
                            dto = json.loads(raw.decode("utf-8"))
                            if (
                                type(dto) is dict
                                and set(dto) == {
                                    "schema", "status", "marker_status", "completion_event_status",
                                    "completion_verified",
                                    "runtime_state", "activation_authorized",
                                }
                                and dto.get("schema") == "AQN-PROFILE-RESTORE-TARGET-STATUS/1"
                                and dto.get("status") in {"PENDING", "COMPLETED"}
                                and dto.get("marker_status") == dto.get("status")
                                and dto.get("completion_event_status") in {"NONE", "DURABLE"}
                                and type(dto.get("completion_verified")) is bool
                                and dto.get("runtime_state") == "STOPPED"
                                and dto.get("activation_authorized") is False
                            ):
                                return dto
            except Exception:
                pass

        # If there is no reachable registered host, ProfileLease arbitrates a
        # cold read. A live writer keeps its lease and therefore yields an
        # UNVERIFIABLE response rather than being disturbed.
        lease = None
        bootstrap = None
        try:
            lease = ProfileLease.acquire(target)
            from aq_next.paper_bootstrap import create_bootstrap_application
            bootstrap = create_bootstrap_application(target, lease)
            return self._owner_restore_status(bootstrap)
        except Exception:
            return self._status_dto("UNVERIFIABLE", target_exists=True)
        finally:
            if bootstrap is not None:
                try:
                    bootstrap.close()
                except Exception:
                    pass
            if lease is not None:
                try:
                    lease.close()
                except Exception:
                    pass

    @staticmethod
    def _status_dto(
        status: str,
        *,
        target_exists: bool,
        marker_status: str = "UNKNOWN",
        completion_event_status: str | None = None,
        completion_verified: bool | None = None,
    ) -> dict[str, Any]:
        restored = status in {"PENDING", "COMPLETED"}
        return {
            "schema": "AQN-PROFILE-RESTORE-TARGET-STATUS/1",
            "status": status,
            "target_exists": target_exists,
            "marker_status": marker_status,
            "completion_event_status": completion_event_status,
            "completion_verified": completion_verified,
            "runtime_state": "STOPPED" if restored else "UNKNOWN",
            "activation_authorized": False if restored else None,
        }

    def target_status(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"target_name"})
        target_name = body["target_name"]
        # Reuse the bounded-name policy without creating the profiles root.
        reserved = {"CON", "PRN", "AUX", "NUL", *(f"COM{i}" for i in range(1, 10)), *(f"LPT{i}" for i in range(1, 10))}
        device_name = target_name.split(".", 1)[0].upper() if type(target_name) is str else ""
        if (
            type(target_name) is not str
            or _PROFILE_NAME.fullmatch(target_name) is None
            or target_name in {".", ".."}
            or target_name.endswith(".")
            or device_name in reserved
        ):
            raise ProfileBackupHttpError(400, "PROFILE_RESTORE_TARGET_INVALID")
        try:
            self.profile_root.lstat()
        except FileNotFoundError:
            dto = self._status_dto("NOT_FOUND", target_exists=False)
            dto["target_name"] = target_name
            return 200, dto
        except OSError:
            dto = self._status_dto("INVALID", target_exists=False)
            dto["target_name"] = target_name
            return 200, dto
        try:
            assert_owned_directory(self.profile_root)
            root = self.profile_root.resolve(strict=True)
        except (OSError, PathGuardError):
            dto = self._status_dto("INVALID", target_exists=False)
            dto["target_name"] = target_name
            return 200, dto
        candidate = root / target_name
        try:
            candidate.lstat()
        except FileNotFoundError:
            dto = self._status_dto("NOT_FOUND", target_exists=False)
            dto["target_name"] = target_name
            return 200, dto
        except OSError:
            dto = self._status_dto("INVALID", target_exists=False)
            dto["target_name"] = target_name
            return 200, dto
        try:
            assert_owned_directory(candidate)
            target = candidate.resolve(strict=True)
            if target.parent != root:
                dto = self._status_dto("INVALID", target_exists=True)
                dto["target_name"] = target_name
                return 200, dto
        except (OSError, PathGuardError):
            dto = self._status_dto("INVALID", target_exists=True)
            dto["target_name"] = target_name
            return 200, dto

        marker_status = verify_restore_pending_marker(target)
        if marker_status == "ABSENT":
            status = "EXISTS"
            completion_verified = None
            completion_event_status = "NOT_APPLICABLE"
        elif marker_status == "INVALID":
            status = "INVALID"
            completion_verified = None
            completion_event_status = "NOT_APPLICABLE"
        elif marker_status == "PENDING":
            owner_status = self._restore_target_owner_status(target)
            status = owner_status.get("status", "UNVERIFIABLE")
            completion_verified = owner_status.get("completion_verified") is True
            completion_event_status = owner_status.get("completion_event_status") or "UNVERIFIABLE"
        elif marker_status == "COMPLETED":
            owner_status = self._restore_target_owner_status(target)
            status = owner_status.get("status", "UNVERIFIABLE")
            completion_verified = owner_status.get("completion_verified") is True
            completion_event_status = owner_status.get("completion_event_status") or "UNVERIFIABLE"
        else:
            status = "UNVERIFIABLE"
            completion_verified = None
            completion_event_status = "UNVERIFIABLE"
        dto = self._status_dto(
            status,
            target_exists=True,
            marker_status=marker_status,
            completion_event_status=completion_event_status,
            completion_verified=completion_verified,
        )
        dto["target_name"] = target_name
        return 200, dto

    def open_target(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key", "target_name"})
        key = self._command_key(body)

        def action():
            target = self._existing_restore_target(body["target_name"])
            marker_status = verify_restore_pending_marker(target)
            if marker_status == "COMPLETED":
                owner_status = self._restore_target_owner_status(target)
                if owner_status.get("status") != "COMPLETED" or owner_status.get("completion_verified") is not True:
                    raise ProfileBackupHttpError(409, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
            if not callable(self._target_launcher):
                raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_OPEN_UNAVAILABLE")
            application = require_issued_bootstrap_application(self.application)
            try:
                with application._close_admission.enter("BOOTSTRAP", "PROFILE_RESTORE_OPEN_TARGET") as scope:
                    scope.recheck()
                    application._require_open()
                    application._assert_profile()
                    self._target_launcher(target)
                    scope.recheck()
            except ProfileBackupHttpError:
                raise
            except ProfileLeaseError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_RESTORE_TARGET_OPEN_FAILED")
                if code == "PROFILE_RESTORE_TARGET_OPEN_FAILED" and type(exc) is ValueError:
                    message_code = str(exc)
                    if _SAFE_CODE.fullmatch(message_code) is not None:
                        code = message_code
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_RESTORE_TARGET_OPEN_FAILED"
                raise ProfileBackupHttpError(503, code) from exc
            return {
                "status": "TARGET_OPEN_REQUESTED",
                "target_name": target.name,
                "runtime_state": "STOPPED",
                "activation_authorized": False,
            }

        result = self._idempotent(
            "open-target", key, {"target_name": body["target_name"]}, action,
        )
        return 202, result

    def restore(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key", "bundle_ref", "target_name"})
        key = self._command_key(body)
        inspection_status, inspection, cut = self._inspect_bundle(body["bundle_ref"])
        if inspection_status != 200 or inspection.get("eligible") is not True or cut is None:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_SOURCE_INELIGIBLE", details={
                "reasons": inspection.get("reasons", ["PROFILE_BACKUP_NOT_RESTORE_ELIGIBLE"]),
            })
        catalog_metadata = inspection.get("account_catalog_metadata")
        if (
            type(catalog_metadata) is not str
            or catalog_metadata not in ("INCLUDED", "NOT_INCLUDED")
        ):
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_CATALOG_METADATA_UNVERIFIED")

        def action():
            bundle = self._bundle(body["bundle_ref"])
            if (
                catalog_metadata == "INCLUDED"
                and (
                    type(body["target_name"]) is not str
                    or _CATALOG_PROFILE_NAME.fullmatch(body["target_name"]) is None
                )
            ):
                raise ProfileBackupHttpError(
                    400, "PROFILE_RESTORE_ACCOUNT_CATALOG_TARGET_NAME_INVALID",
                )
            destination = self._target_path(body["target_name"])
            application = require_issued_bootstrap_application(self.application)
            try:
                with application._close_admission.enter("BOOTSTRAP", "PROFILE_BACKUP_RESTORE") as scope:
                    scope.recheck()
                    application._require_open()
                    application._assert_profile()
                    published = restore_profile_backup_to_stage(
                        target_profile_id=cut.profile_id,
                        bundle_dir=bundle,
                        destination_profile_root=destination,
                        expected_manifest_sha256=cut.manifest_sha256,
                        profile_cut_authority=self.authority,
                        cut_receipt=cut,
                    )
                    scope.recheck()
            except ProfileRestoreStageError as exc:
                details: dict[str, Any] = {}
                if exc.destination_published:
                    details = {
                        "status": "RESTORED_PENDING_ADOPTION",
                        "target_name": destination.name,
                        "activation_authorized": False,
                    }
                raise ProfileBackupHttpError(422, exc.code, details=details) from exc
            except ProfileLeaseError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(422, exc.code) from exc
            if published != destination:
                raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_PATH_MISMATCH")
            if verify_restore_pending_marker(destination) != "PENDING":
                raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_NOT_PENDING")
            # Imported transfer controls already fence this account in the
            # local Authority. Add its target marker before exposing the new
            # directory; never copy a retired source's active binding.
            from aq_next.persistence.profile_transfer import (
                bind_profile_transfer_target, read_profile_transfer_state,
            )
            with ProfileLease.acquire(destination) as target_lease:
                transfer = read_profile_transfer_state(profile_lease=target_lease)
                if transfer.get("phase") == "TARGET_PENDING":
                    bind_profile_transfer_target(
                        authority=self.authority, target_profile_lease=target_lease,
                        transfer_id=transfer["transfer_id"],
                    )
            return {
                "status": "RESTORED_PENDING_ADOPTION",
                "target_name": destination.name,
                "runtime_state": "STOPPED",
                "activation_authorized": False,
                "source_profile_id": cut.profile_id,
                "source_account_id": cut.account_id,
                "account_catalog_metadata": catalog_metadata,
            }

        result = self._idempotent("restore", key, {k: body[k] for k in body if k != "command_key"}, action)
        return 200, result

    def adopt(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key", "bundle_ref"})
        key = self._command_key(body)
        bundle = self._bundle(body["bundle_ref"])
        application = require_issued_bootstrap_application(self.application)
        profile = Path(application.profile_dir).expanduser().absolute()
        try:
            assert_owned_directory(self.profile_root)
            allowed_root = self.profile_root
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INVALID") from exc
        if not profile.resolve(strict=True).is_relative_to(allowed_root.resolve(strict=True)):
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INVALID")

        def action():
            try:
                if application.restore_marker_status() != "PENDING":
                    raise ProfileBackupHttpError(409, "PROFILE_RESTORE_NOT_PENDING")
                grant = application.load_restore_target_grant(
                    profile_cut_authority=self.authority,
                    bundle_dir=bundle,
                )
                checked = application.revalidate_profile_restore_target(
                    profile_cut_authority=self.authority,
                    bundle_dir=bundle,
                )
                if type(checked) is not ProfileCutRevalidation:
                    raise ProfileBackupHttpError(503, "PROFILE_CUT_REVALIDATION_UNVERIFIED")
                migration = application.record_profile_restore_adoption(
                    profile_cut_authority=self.authority,
                    bundle_dir=bundle,
                )
                if migration.profile_id != grant.profile_id or migration.account_id != grant.account_id:
                    raise ProfileBackupHttpError(503, "PROFILE_CUT_ADOPTION_IDENTITY_MISMATCH")
                if application.restore_marker_status() != "PENDING" or application.paper_application is not None:
                    raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_NOT_STOPPED")
                return {
                    "status": "RESTORED_PENDING_ACTIVATION",
                    "adoption_status": "RECORDED",
                    "marker_status": "PENDING",
                    "runtime_state": "STOPPED",
                    "activation_authorized": False,
                    "profile_id": migration.profile_id,
                    "account_id": migration.account_id,
                }
            except ProfileBackupHttpError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_RESTORE_ADOPTION_FAILED")
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_RESTORE_ADOPTION_FAILED"
                raise ProfileBackupHttpError(422, code) from exc

        result = self._idempotent("adopt", key, {"bundle_ref": body["bundle_ref"]}, action)
        return 200, result

    @staticmethod
    def _completion_response(
        result, *, profile_id: str, account_id: str,
        source_manifest_sha256: str | None = None,
    ) -> dict[str, Any]:
        from aq_next.persistence.profile_restore_stage import ProfileRestoreCompletionResult

        if (
            type(result) is not ProfileRestoreCompletionResult
            or result.schema_id != "AQN-PROFILE-RESTORE-COMPLETION-RESULT/1"
            or result.status != "COMPLETED_STOPPED"
            or result.marker_status != "COMPLETED"
            or result.runtime_state != "STOPPED"
            or result.activation_authorized is not False
            or result.profile_id != profile_id
            or result.account_id != account_id
            or (source_manifest_sha256 is not None
                and result.source_manifest_sha256 != source_manifest_sha256)
            or any(
                type(getattr(result, name, None)) is not str
                or _HEX256.fullmatch(getattr(result, name)) is None
                for name in (
                    "target_profile_binding", "source_manifest_sha256",
                    "owner_successor_sha256", "completion_sha256",
                )
            )
        ):
            raise ProfileBackupHttpError(503, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
        return {
            "status": result.status,
            "marker_status": result.marker_status,
            "runtime_state": result.runtime_state,
            "activation_authorized": False,
            "completion_id": result.completion_id,
            "migration_id": result.migration_id,
            "cut_id": result.cut_id,
            "grant_id": result.grant_id,
            "profile_id": result.profile_id,
            "account_id": result.account_id,
            "source_manifest_sha256": result.source_manifest_sha256,
            "owner_successor_sha256": result.owner_successor_sha256,
            "completion_sha256": result.completion_sha256,
        }

    def complete(self, payload: object) -> tuple[int, dict[str, Any]]:
        body = self._shape(payload, {"command_key", "bundle_ref"})
        key = self._command_key(body)
        bundle = self._bundle(body["bundle_ref"])
        application = require_issued_bootstrap_application(self.application)
        profile = Path(application.profile_dir).expanduser().absolute()
        try:
            assert_owned_directory(self.profile_root)
            allowed_root = self.profile_root.resolve(strict=True)
            resolved_profile = profile.resolve(strict=True)
            if not resolved_profile.is_relative_to(allowed_root):
                raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INVALID")
        except ProfileBackupHttpError:
            raise
        except (OSError, PathGuardError) as exc:
            raise ProfileBackupHttpError(422, "PROFILE_RESTORE_TARGET_INVALID") from exc

        def action():
            try:
                from aq_next.persistence.profile_cut_authority import ProfileMigrationRecord
                from aq_next.persistence.profile_restore_stage import (
                    ProfileRestoreCompletionResult,
                    complete_profile_restore_adoption,
                    resume_interrupted_profile_restore_completion,
                    verify_profile_restore_completion,
                )

                if application.restore_marker_status() == "COMPLETED":
                    with application._close_admission.enter(
                        "BOOTSTRAP", "PROFILE_RESTORE_COMPLETION_VERIFY",
                    ) as scope:
                        scope.recheck()
                        application._require_open()
                        application._assert_profile()
                        completed = verify_profile_restore_completion(
                            profile_cut_authority=self.authority,
                            target_profile_lease=application._profile_lease,
                        )
                        bundle_check = verify_profile_backup(bundle)
                        scope.recheck()
                    response = self._completion_response(
                        completed,
                        profile_id=completed.profile_id,
                        account_id=completed.account_id,
                        source_manifest_sha256=bundle_check.manifest_sha256,
                    )
                    response["account_catalog_status"] = self._register_completed_catalog_profile(
                        bundle=bundle,
                        application=application,
                        source_manifest_sha256=completed.source_manifest_sha256,
                    )
                    with application._lock:
                        application._require_open()
                        application._assert_profile()
                        application._restore_completion_result = completed
                    return response
                if application.restore_marker_status() != "PENDING":
                    raise ProfileBackupHttpError(409, "PROFILE_RESTORE_NOT_PENDING")
                with application._close_admission.enter(
                    "BOOTSTRAP", "PROFILE_RESTORE_COMPLETION",
                ) as scope:
                    scope.recheck()
                    application._require_open()
                    application._assert_profile()
                    resumed = None
                    if application.restore_marker_status() == "PENDING":
                        from aq_next.persistence.profile_restore_stage import (
                            _read_verified_restore_marker,
                            _unique_json_object,
                        )

                        pending_raw = _read_verified_restore_marker(profile)
                        pending = json.loads(
                            pending_raw.decode("utf-8"),
                            object_pairs_hook=_unique_json_object,
                        )
                        if (
                            type(pending) is dict
                            and pending.get("schema_id") == "AQN-PROFILE-RESTORE-PENDING/3"
                        ):
                            bundle_check = verify_profile_backup(bundle)
                            if bundle_check.manifest_sha256 != pending.get("source_manifest_sha256"):
                                raise ProfileBackupHttpError(422, "PROFILE_RESTORE_BUNDLE_MISMATCH")
                            resumed = resume_interrupted_profile_restore_completion(
                                profile_cut_authority=self.authority,
                                target_profile_lease=application._profile_lease,
                                bundle_dir=bundle,
                            )
                    if resumed is not None:
                        if type(resumed) is not ProfileRestoreCompletionResult:
                            raise ProfileBackupHttpError(503, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
                        verified = verify_profile_restore_completion(
                            profile_cut_authority=self.authority,
                            target_profile_lease=application._profile_lease,
                        )
                        if verified != resumed or verified.source_manifest_sha256 != bundle_check.manifest_sha256:
                            raise ProfileBackupHttpError(503, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
                        scope.recheck()
                        if (
                            application.restore_marker_status() != "COMPLETED"
                            or application.paper_application is not None
                        ):
                            raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_NOT_STOPPED")
                        response = self._completion_response(
                            verified,
                            profile_id=verified.profile_id,
                            account_id=verified.account_id,
                            source_manifest_sha256=bundle_check.manifest_sha256,
                        )
                        response["account_catalog_status"] = self._register_completed_catalog_profile(
                            bundle=bundle,
                            application=application,
                            source_manifest_sha256=verified.source_manifest_sha256,
                        )
                        with application._lock:
                            application._require_open()
                            application._assert_profile()
                            application._restore_completion_result = verified
                        return response
                    grant = application.load_restore_target_grant(
                        profile_cut_authority=self.authority,
                        bundle_dir=bundle,
                    )
                    checked = application.revalidate_profile_restore_target(
                        profile_cut_authority=self.authority,
                        bundle_dir=bundle,
                    )
                    if type(checked) is not ProfileCutRevalidation:
                        raise ProfileBackupHttpError(503, "PROFILE_CUT_REVALIDATION_UNVERIFIED")
                    migration = application.record_profile_restore_adoption(
                        profile_cut_authority=self.authority,
                        bundle_dir=bundle,
                    )
                    if (
                        type(migration) is not ProfileMigrationRecord
                        or migration.profile_id != grant.profile_id
                        or migration.account_id != grant.account_id
                    ):
                        raise ProfileBackupHttpError(503, "PROFILE_CUT_ADOPTION_IDENTITY_MISMATCH")
                    completed = complete_profile_restore_adoption(
                        profile_cut_authority=self.authority,
                        target_profile_lease=application._profile_lease,
                        bundle_dir=bundle,
                        migration_record=migration,
                    )
                    if type(completed) is not ProfileRestoreCompletionResult:
                        raise ProfileBackupHttpError(503, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
                    verified = verify_profile_restore_completion(
                        profile_cut_authority=self.authority,
                        target_profile_lease=application._profile_lease,
                    )
                    scope.recheck()
                if verified != completed:
                    raise ProfileBackupHttpError(503, "PROFILE_RESTORE_COMPLETION_UNVERIFIED")
                if (
                    application.restore_marker_status() != "COMPLETED"
                    or application.paper_application is not None
                ):
                    raise ProfileBackupHttpError(503, "PROFILE_RESTORE_TARGET_NOT_STOPPED")
                response = self._completion_response(
                    verified,
                    profile_id=grant.profile_id,
                    account_id=grant.account_id,
                    source_manifest_sha256=grant.source_manifest_sha256,
                )
                response["account_catalog_status"] = self._register_completed_catalog_profile(
                    bundle=bundle,
                    application=application,
                    source_manifest_sha256=verified.source_manifest_sha256,
                )
                with application._lock:
                    application._restore_completion_result = verified
                return response
            except ProfileBackupHttpError:
                raise
            except ProfileLeaseError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(422, exc.code) from exc
            except ProfileRestoreStageError as exc:
                raise ProfileBackupHttpError(422, exc.code) from exc
            except ImportError as exc:
                raise ProfileBackupHttpError(
                    503, "PROFILE_RESTORE_COMPLETION_UNAVAILABLE",
                ) from exc
            except Exception as exc:
                code = getattr(exc, "code", "PROFILE_RESTORE_COMPLETION_FAILED")
                if type(code) is not str or _SAFE_CODE.fullmatch(code) is None:
                    code = "PROFILE_RESTORE_COMPLETION_FAILED"
                raise ProfileBackupHttpError(422, code) from exc

        result = self._idempotent(
            "complete", key, {"bundle_ref": body["bundle_ref"]}, action,
        )
        from aq_next.persistence.profile_transfer import (
            finish_profile_transfer_target, read_profile_transfer_state,
        )
        transfer = read_profile_transfer_state(profile_lease=self.application._profile_lease)
        if transfer.get("phase") == "TARGET_PENDING":
            try:
                transfer = finish_profile_transfer_target(
                    authority=self.authority, target_profile_lease=self.application._profile_lease,
                    transfer_id=transfer["transfer_id"], migration_id=result.get("migration_id"),
                )
            except ProfileCutAuthorityError as exc:
                raise ProfileBackupHttpError(409, exc.code) from exc
            result = {**result, "transfer": transfer}
        return 200, result


def restore_status_for_bootstrap(application: object) -> dict[str, Any]:
    """Expose the bounded restore status for one live background-host owner."""
    return ProfileBackupHttpService._owner_restore_status(application)


__all__ = [
    "ProfileBackupHttpError", "ProfileBackupHttpService", "restore_status_for_bootstrap",
]
