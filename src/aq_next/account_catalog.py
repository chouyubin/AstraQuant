"""Persistent index for independent Paper accounts.

The catalog owns account names and profile locations only.  Financial identity
and initial ledger state are created by ``paper_account.initialize_account``.
"""

from __future__ import annotations

from contextlib import contextmanager
import hashlib
import json
import os
from pathlib import Path
import re
import stat
import tempfile
import threading
import time
import unicodedata
import uuid
from typing import Callable, Iterator

from aq_next.paper_account import (
    PaperAccountError,
    initialize_account,
    validate_command_key,
    validate_initial_cash,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


_CATALOG_SCHEMA = "AQN-PAPER-ACCOUNT-CATALOG/1"
_METADATA_NAME = "accounts.json"
_BACKGROUND_HOSTS_DIRECTORY = ".aqn-background-hosts"
_PROFILE_NAME = re.compile(r"^profile-[0-9a-f]{32}$")
_ACCOUNT_ID = re.compile(r"^paper-account-[0-9a-f]{32}$")
_SHA256 = re.compile(r"^[0-9a-f]{64}$")
_MAX_METADATA_BYTES = 16 * 1024 * 1024
_MAX_ACCOUNT_NAME_LENGTH = 100
_CATALOG_LEASE_WAIT_SECONDS = 10.0
_CATALOG_LEASE_RETRY_INITIAL_SECONDS = 0.005
_CATALOG_LEASE_RETRY_MAX_SECONDS = 0.05
_PROFILE_STORE_SENTINELS = ("paper.sqlite3", "paper-risk.sqlite3", "paper-scheduler.sqlite3")

_THREAD_LOCKS_GUARD = threading.Lock()
_THREAD_LOCKS: dict[str, threading.RLock] = {}


class AccountCatalogError(RuntimeError):
    """A stable, caller-visible AccountCatalog failure."""

    def __init__(self, code: str, *, cause_code: str | None = None) -> None:
        self.code = code
        self.cause_code = cause_code
        super().__init__(code if cause_code is None else f"{code}: {cause_code}")


def _thread_lock(root: Path) -> threading.RLock:
    key = os.path.normcase(str(root))
    with _THREAD_LOCKS_GUARD:
        lock = _THREAD_LOCKS.get(key)
        if lock is None:
            lock = threading.RLock()
            _THREAD_LOCKS[key] = lock
        return lock


def _lexists(path: Path) -> bool:
    return os.path.lexists(os.fspath(path))


def _is_reparse_path(path: Path, info: os.stat_result | None = None) -> bool:
    try:
        metadata = info if info is not None else path.lstat()
    except FileNotFoundError:
        return False
    if stat.S_ISLNK(metadata.st_mode):
        return True
    is_junction = getattr(path, "is_junction", None)
    if callable(is_junction):
        try:
            return bool(is_junction())
        except OSError:
            return True
    return False


def _reject_reparse_ancestors(path: Path) -> None:
    current = Path(path.anchor)
    for part in path.parts[1:]:
        current = current / part
        if _lexists(current) and _is_reparse_path(current):
            raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED")


def _require_directory(path: Path) -> None:
    try:
        info = path.lstat()
    except OSError as exc:
        raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED") from exc
    if _is_reparse_path(path, info) or not stat.S_ISDIR(info.st_mode):
        raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED")


def _normalize_name(value: object) -> str:
    if type(value) is not str:
        raise AccountCatalogError("ACCOUNT_CATALOG_NAME_INVALID")
    name = unicodedata.normalize("NFC", value.strip())
    if (
        not name
        or len(name) > _MAX_ACCOUNT_NAME_LENGTH
        or any(unicodedata.category(char) in {"Cc", "Cs"} for char in name)
    ):
        raise AccountCatalogError("ACCOUNT_CATALOG_NAME_INVALID")
    return name


def _request_digest(name: str, initial_cash: str) -> str:
    body = json.dumps(
        {"initial_cash": initial_cash, "name": name},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(body).hexdigest()


def _lifecycle_request_digest(action: str, account_id: str) -> str:
    body = json.dumps(
        {"account_id": account_id, "action": action},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")
    return hashlib.sha256(body).hexdigest()


def _is_canonical_name(value: object) -> bool:
    if type(value) is not str:
        return False
    try:
        return _normalize_name(value) == value
    except AccountCatalogError:
        return False


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _fresh_catalog() -> dict[str, object]:
    return {"schema": _CATALOG_SCHEMA, "accounts": [], "operations": {}}


class AccountCatalog:
    """Create, list, archive, and resolve isolated account profiles.

    ``root`` is the dedicated application directory.  Catalog metadata lives
    in ``root/accounts.json`` and account profiles are service-named children
    of ``root/profiles``.
    """

    def __init__(self, root: Path):
        try:
            requested_root = Path(root).expanduser().absolute()
            _reject_reparse_ancestors(requested_root)
            requested_root.mkdir(parents=True, exist_ok=True)
            _reject_reparse_ancestors(requested_root)
            _require_directory(requested_root)
            self.root = requested_root.resolve(strict=True)
            _require_directory(self.root)
            self._assert_independent_application_root()
            self.profiles_root = self.root / "profiles"
            if not _lexists(self.profiles_root):
                self.profiles_root.mkdir()
            _require_directory(self.profiles_root)
        except AccountCatalogError:
            raise
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED") from exc

    @property
    def _metadata_path(self) -> Path:
        return self.root / _METADATA_NAME

    @contextmanager
    def _locked(self) -> Iterator[ProfileLease]:
        self._assert_layout()
        with _thread_lock(self.root):
            deadline = time.monotonic() + _CATALOG_LEASE_WAIT_SECONDS
            retry_delay = _CATALOG_LEASE_RETRY_INITIAL_SECONDS
            while True:
                try:
                    lease = ProfileLease.acquire(self.root)
                    break
                except ProfileLeaseError as exc:
                    remaining = deadline - time.monotonic()
                    if exc.code != "PROFILE_IN_USE" or remaining <= 0:
                        raise AccountCatalogError(
                            "ACCOUNT_CATALOG_LEASE_UNAVAILABLE",
                            cause_code=exc.code,
                        ) from exc
                    time.sleep(min(retry_delay, remaining))
                    retry_delay = min(
                        retry_delay * 2, _CATALOG_LEASE_RETRY_MAX_SECONDS,
                    )
            try:
                with lease.operation():
                    self._assert_layout()
                    yield lease
            except ProfileLeaseError as exc:
                raise AccountCatalogError(
                    "ACCOUNT_CATALOG_LEASE_FAILED", cause_code=exc.code
                ) from exc
            finally:
                try:
                    lease.close()
                except ProfileLeaseError as exc:
                    raise AccountCatalogError(
                        "ACCOUNT_CATALOG_LEASE_CLOSE_FAILED", cause_code=exc.code
                    ) from exc

    def _assert_layout(self) -> None:
        _reject_reparse_ancestors(self.root)
        _require_directory(self.root)
        self._assert_independent_application_root()
        _require_directory(self.profiles_root)
        if self.profiles_root.parent != self.root:
            raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED")

    def _assert_independent_application_root(self) -> None:
        if any(_lexists(self.root / name) for name in _PROFILE_STORE_SENTINELS):
            raise AccountCatalogError("ACCOUNT_CATALOG_ROOT_NOT_INDEPENDENT")

    def _safe_profile_path(self, profile_name: str, *, allow_missing: bool = False) -> Path:
        if type(profile_name) is not str or _PROFILE_NAME.fullmatch(profile_name) is None:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
        path = self.profiles_root / profile_name
        if path.parent != self.profiles_root:
            raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED")
        if not _lexists(path):
            if allow_missing:
                return path
            raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_MISSING")
        _require_directory(path)
        if path.resolve(strict=True).parent != self.profiles_root.resolve(strict=True):
            raise AccountCatalogError("ACCOUNT_CATALOG_PATH_UNTRUSTED")
        return path.resolve(strict=True)

    def _metadata_stat(self) -> os.stat_result | None:
        path = self._metadata_path
        try:
            info = path.lstat()
        except FileNotFoundError:
            return None
        except OSError as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_UNREADABLE") from exc
        if (
            _is_reparse_path(path, info)
            or not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
        ):
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_UNTRUSTED")
        return info

    def _read_catalog(self) -> dict[str, object]:
        self._assert_layout()
        metadata_info = self._metadata_stat()
        if metadata_info is None:
            try:
                entries = list(self.profiles_root.iterdir())
            except OSError as exc:
                raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_READ_FAILED") from exc
            for entry in entries:
                if _PROFILE_NAME.fullmatch(entry.name):
                    if self._is_restore_profile(entry):
                        continue
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_MISSING")
                if entry.name == _BACKGROUND_HOSTS_DIRECTORY:
                    _require_directory(entry)
                # Legacy/restored paths belong to their original owner. Never
                # traverse or adopt them while initializing the new catalog.
            if any(self.root.glob(f".{_METADATA_NAME}.*.tmp")):
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_UNCERTAIN")
            catalog = _fresh_catalog()
            self._validate_catalog(catalog)
            return catalog
        if metadata_info.st_size > _MAX_METADATA_BYTES:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
        try:
            raw = self._metadata_path.read_bytes()
            catalog = json.loads(raw.decode("utf-8"), object_pairs_hook=_reject_duplicate_keys)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError, TypeError) as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID") from exc
        self._validate_catalog(catalog)
        self._validate_profile_layout(catalog)
        return catalog

    def _validate_catalog(self, catalog: object) -> None:
        if type(catalog) is not dict or set(catalog) != {"schema", "accounts", "operations"}:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
        if (
            catalog.get("schema") != _CATALOG_SCHEMA
            or type(catalog.get("accounts")) is not list
            or type(catalog.get("operations")) is not dict
        ):
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")

        accounts = catalog["accounts"]
        operations = catalog["operations"]
        assert isinstance(accounts, list) and isinstance(operations, dict)
        account_ids: set[str] = set()
        profile_names: set[str] = set()
        accounts_by_id: dict[str, dict[str, object]] = {}
        for account in accounts:
            if type(account) is not dict or set(account) != {
                "account_id", "name", "initial_cash", "profile_name", "status"
            }:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            account_id = account.get("account_id")
            name = account.get("name")
            cash = account.get("initial_cash")
            profile_name = account.get("profile_name")
            if (
                type(account_id) is not str
                or _ACCOUNT_ID.fullmatch(account_id) is None
                or not _is_canonical_name(name)
                or type(cash) is not str
                or type(profile_name) is not str
                or _PROFILE_NAME.fullmatch(profile_name) is None
                or account.get("status") not in ("ACTIVE", "ARCHIVED")
            ):
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            try:
                validate_initial_cash(cash)
            except PaperAccountError as exc:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID") from exc
            if account_id in account_ids or profile_name in profile_names:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            account_ids.add(account_id)
            profile_names.add(profile_name)
            accounts_by_id[account_id] = account

        if len(operations) > 1_000_000:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
        pending_count = 0
        operation_profile_names: set[str] = set()
        referenced_accounts: set[str] = set()
        for command_digest, operation in operations.items():
            if type(command_digest) is not str or _SHA256.fullmatch(command_digest) is None:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            if type(operation) is not dict:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            state = operation.get("state")
            request_digest = operation.get("request_digest")
            profile_name = operation.get("profile_name")
            if (
                type(request_digest) is not str
                or _SHA256.fullmatch(request_digest) is None
                or type(profile_name) is not str
                or _PROFILE_NAME.fullmatch(profile_name) is None
            ):
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            if state == "PENDING":
                if profile_name in operation_profile_names:
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                operation_profile_names.add(profile_name)
                pending_count += 1
                if set(operation) != {
                    "state", "request_digest", "profile_name", "name", "initial_cash"
                }:
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                name = operation.get("name")
                cash = operation.get("initial_cash")
                if (
                    not _is_canonical_name(name)
                    or type(cash) is not str
                    or _request_digest(name, cash) != request_digest
                ):
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                try:
                    validate_initial_cash(cash)
                except PaperAccountError as exc:
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID") from exc
            elif state in ("COMMITTED", "ARCHIVE_COMMITTED", "UNARCHIVE_COMMITTED"):
                if set(operation) != {
                    "state", "request_digest", "profile_name", "account_id"
                }:
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                account_id = operation.get("account_id")
                account = accounts_by_id.get(account_id) if type(account_id) is str else None
                if account is None or account.get("profile_name") != profile_name:
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                if state == "COMMITTED":
                    if (
                        account_id in referenced_accounts
                        or profile_name in operation_profile_names
                    ):
                        raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                    operation_profile_names.add(profile_name)
                    referenced_accounts.add(account_id)
            else:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
        if pending_count > 1 or referenced_accounts != account_ids:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")

    def _validate_profile_layout(self, catalog: dict[str, object]) -> None:
        accounts = catalog["accounts"]
        operations = catalog["operations"]
        assert isinstance(accounts, list) and isinstance(operations, dict)
        expected = {account["profile_name"] for account in accounts}
        pending = {
            operation["profile_name"]
            for operation in operations.values()
            if operation["state"] == "PENDING"
        }
        expected.update(pending)
        present: set[str] = set()
        try:
            entries = list(self.profiles_root.iterdir())
        except OSError as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_READ_FAILED") from exc
        for entry in entries:
            if entry.name == _BACKGROUND_HOSTS_DIRECTORY:
                _require_directory(entry)
                continue
            if entry.name not in expected:
                if _PROFILE_NAME.fullmatch(entry.name):
                    if self._is_restore_profile(entry):
                        continue
                    raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_UNREGISTERED")
                # Foreign profiles must not disable independent managed accounts.
                # Only inspect the name; leave their contents and identity alone.
                continue
            _require_directory(entry)
            present.add(entry.name)
        required = {account["profile_name"] for account in accounts}
        if not required.issubset(present):
            raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_MISSING")

    @staticmethod
    def _is_restore_profile(path: Path) -> bool:
        """Keep an exact V8 restore target out of catalog discovery until adopted."""
        try:
            _require_directory(path)
            from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

            return verify_restore_pending_marker(path) in {"PENDING", "COMPLETED"}
        except Exception:
            return False

    def _write_catalog(self, catalog: dict[str, object]) -> None:
        self._validate_catalog(catalog)
        self._validate_profile_layout(catalog)
        self._assert_layout()
        try:
            encoded = json.dumps(
                catalog,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ).encode("utf-8")
            if len(encoded) > _MAX_METADATA_BYTES:
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_LIMIT")
            self._metadata_stat()
            descriptor, temp_name = tempfile.mkstemp(
                prefix=f".{_METADATA_NAME}.", suffix=".tmp", dir=self.root
            )
            temp_path = Path(temp_name)
            temp_identity: tuple[int, int] | None = None
            try:
                temp_stat = os.fstat(descriptor)
                temp_identity = (temp_stat.st_dev, temp_stat.st_ino)
                with os.fdopen(descriptor, "wb") as stream:
                    descriptor = -1
                    stream.write(encoded)
                    stream.flush()
                    os.fsync(stream.fileno())
                published_temp_stat = temp_path.lstat()
                if (
                    _is_reparse_path(temp_path, published_temp_stat)
                    or not stat.S_ISREG(published_temp_stat.st_mode)
                    or published_temp_stat.st_nlink != 1
                    or temp_identity != (published_temp_stat.st_dev, published_temp_stat.st_ino)
                ):
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_UNTRUSTED")
                self._assert_layout()
                self._metadata_stat()
                os.replace(temp_path, self._metadata_path)
                if os.name != "nt":
                    directory_fd = os.open(self.root, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
                    try:
                        os.fsync(directory_fd)
                    finally:
                        os.close(directory_fd)
            finally:
                if descriptor >= 0:
                    os.close(descriptor)
                try:
                    info = temp_path.lstat()
                    if (
                        temp_identity is not None
                        and (info.st_dev, info.st_ino) == temp_identity
                        and stat.S_ISREG(info.st_mode)
                        and not _is_reparse_path(temp_path, info)
                    ):
                        temp_path.unlink()
                except FileNotFoundError:
                    pass
        except AccountCatalogError:
            raise
        except OSError as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_WRITE_FAILED") from exc

    def _ensure_profile_directory(self, profile_name: str) -> Path:
        path = self._safe_profile_path(profile_name, allow_missing=True)
        if not _lexists(path):
            try:
                path.mkdir()
            except FileExistsError:
                pass
            except OSError as exc:
                raise AccountCatalogError("ACCOUNT_CATALOG_PROFILE_CREATE_FAILED") from exc
        return self._safe_profile_path(profile_name)

    def _initialize_pending(
        self,
        catalog: dict[str, object],
        command_digest: str,
        command_key: str,
        name: str,
        initial_cash: str,
        catalog_lease: ProfileLease,
    ) -> dict[str, object]:
        operations = catalog["operations"]
        accounts = catalog["accounts"]
        assert isinstance(operations, dict) and isinstance(accounts, list)
        pending = operations[command_digest]
        profile_name = pending["profile_name"]
        profile = self._ensure_profile_directory(profile_name)
        try:
            profile_lease = ProfileLease.acquire(profile)
        except ProfileLeaseError as exc:
            raise AccountCatalogError(
                "ACCOUNT_CATALOG_PROFILE_LEASE_UNAVAILABLE", cause_code=str(exc)
            ) from exc
        try:
            with profile_lease.operation():
                def precommit_guard() -> None:
                    catalog_lease.assert_owner()
                    profile_lease.assert_owner()
                    self._assert_layout()
                    self._safe_profile_path(profile_name)

                receipt = initialize_account(
                    profile,
                    profile_lease,
                    command_key=command_key,
                    initial_cash=initial_cash,
                    precommit_guard=precommit_guard,
                )
        except PaperAccountError as exc:
            raise AccountCatalogError(
                "ACCOUNT_CATALOG_INITIALIZATION_FAILED", cause_code=str(exc)
            ) from exc
        except ProfileLeaseError as exc:
            raise AccountCatalogError(
                "ACCOUNT_CATALOG_PROFILE_LEASE_FAILED", cause_code=str(exc)
            ) from exc
        finally:
            try:
                profile_lease.close()
            except ProfileLeaseError as exc:
                raise AccountCatalogError(
                    "ACCOUNT_CATALOG_PROFILE_LEASE_CLOSE_FAILED", cause_code=str(exc)
                ) from exc

        account_id = receipt.get("account_id") if type(receipt) is dict else None
        if (
            type(account_id) is not str
            or _ACCOUNT_ID.fullmatch(account_id) is None
            or receipt.get("initial_cash") != initial_cash
        ):
            raise AccountCatalogError("ACCOUNT_CATALOG_INITIALIZATION_RECEIPT_INVALID")
        account = {
            "account_id": account_id,
            "name": name,
            "initial_cash": initial_cash,
            "profile_name": profile_name,
            "status": "ACTIVE",
        }
        if any(existing.get("account_id") == account_id for existing in accounts):
            raise AccountCatalogError("ACCOUNT_CATALOG_INITIALIZATION_RECEIPT_INVALID")
        accounts.append(account)
        operations[command_digest] = {
            "state": "COMMITTED",
            "request_digest": pending["request_digest"],
            "profile_name": profile_name,
            "account_id": account_id,
        }
        self._write_catalog(catalog)
        return dict(account)

    def list_accounts(self) -> list[dict]:
        with self._locked():
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            assert isinstance(accounts, list)
            return [dict(account) for account in accounts]

    def create_account(
        self,
        *,
        name: str,
        initial_cash: object,
        command_key: str,
    ) -> dict:
        normalized_name = _normalize_name(name)
        try:
            normalized_cash = validate_initial_cash(initial_cash)
            normalized_key = validate_command_key(command_key)
            key_digest = hashlib.sha256(normalized_key.encode("utf-8")).hexdigest()
        except PaperAccountError as exc:
            raise AccountCatalogError(str(exc)) from exc
        request_digest = _request_digest(normalized_name, normalized_cash)

        with self._locked() as catalog_lease:
            catalog = self._read_catalog()
            operations = catalog["operations"]
            accounts = catalog["accounts"]
            assert isinstance(operations, dict) and isinstance(accounts, list)
            existing = operations.get(key_digest)
            if existing is not None:
                if existing["request_digest"] != request_digest:
                    raise AccountCatalogError("ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT")
                if existing["state"] == "COMMITTED":
                    for account in accounts:
                        if account["account_id"] == existing["account_id"]:
                            return dict(account)
                    raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
                return self._initialize_pending(
                    catalog,
                    key_digest,
                    normalized_key,
                    normalized_name,
                    normalized_cash,
                    catalog_lease,
                )

            if any(operation["state"] == "PENDING" for operation in operations.values()):
                raise AccountCatalogError("ACCOUNT_CATALOG_CREATION_PENDING")
            profile_name = f"profile-{uuid.uuid4().hex}"
            operations[key_digest] = {
                "state": "PENDING",
                "request_digest": request_digest,
                "profile_name": profile_name,
                "name": normalized_name,
                "initial_cash": normalized_cash,
            }
            self._write_catalog(catalog)
            return self._initialize_pending(
                catalog,
                key_digest,
                normalized_key,
                normalized_name,
                normalized_cash,
                catalog_lease,
            )

    def profile_path(self, account_id: str) -> Path:
        if type(account_id) is not str or _ACCOUNT_ID.fullmatch(account_id) is None:
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_ID_INVALID")
        with self._locked():
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            assert isinstance(accounts, list)
            for account in accounts:
                if account["account_id"] == account_id:
                    return self._safe_profile_path(account["profile_name"])
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND")

    @contextmanager
    def locked_active_account(
        self, account_id: str,
    ) -> Iterator[tuple[ProfileLease, dict[str, object], Path]]:
        """Hold the catalog owner while a profile-bound snapshot reads its row."""
        if type(account_id) is not str or _ACCOUNT_ID.fullmatch(account_id) is None:
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_ID_INVALID")
        with self._locked() as lease:
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            assert isinstance(accounts, list)
            for account in accounts:
                if account["account_id"] != account_id:
                    continue
                if account["status"] != "ACTIVE":
                    raise AccountCatalogError("ACCOUNT_ARCHIVED")
                profile = self._safe_profile_path(account["profile_name"])
                yield lease, dict(account), profile
                return
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND")

    def register_completed_restore(
        self,
        *,
        target_profile_lease: ProfileLease,
        profile_cut_authority: object,
        source_record: object,
    ) -> dict[str, object]:
        """Register a restored account only after the original V8 owner proves completion."""
        if type(target_profile_lease) is not ProfileLease:
            raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_LEASE_REQUIRED")
        try:
            from aq_next.paper_account import inspect_account_identity, validate_initial_cash
            from aq_next.paper_profile import load_paper_profile
            from aq_next.persistence.profile_restore_stage import (
                verify_profile_restore_completion,
                verify_restore_pending_marker,
            )

            target_profile_lease.assert_owner()
            profile = Path(target_profile_lease.profile_root).expanduser().absolute().resolve(strict=True)
            if profile.parent != self.profiles_root.resolve(strict=True):
                raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_PROFILE_INVALID")
            if verify_restore_pending_marker(profile) != "COMPLETED":
                raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_NOT_COMPLETED")
            completion = verify_profile_restore_completion(
                profile_cut_authority=profile_cut_authority,
                target_profile_lease=target_profile_lease,
            )
            paper_profile = load_paper_profile(target_profile_lease)
            identity = inspect_account_identity(profile)
            if (
                type(source_record) is not dict
                or set(source_record) != {
                    "schema", "profile_id", "account_id", "name",
                    "initial_cash", "profile_name", "status",
                }
                or source_record.get("schema") != "AQN-PROFILE-AUXILIARY-ACCOUNT-CATALOG/1"
                or type(source_record.get("profile_id")) is not str
                or type(source_record.get("account_id")) is not str
                or not _ACCOUNT_ID.fullmatch(source_record["account_id"])
                or not _is_canonical_name(source_record.get("name"))
                or type(source_record.get("initial_cash")) is not str
                or type(source_record.get("profile_name")) is not str
                or _PROFILE_NAME.fullmatch(source_record["profile_name"]) is None
                or source_record.get("status") not in {"ACTIVE", "ARCHIVED"}
                or type(completion.account_id) is not str
                or completion.account_id != source_record["account_id"]
                or completion.profile_id != source_record["profile_id"]
                or paper_profile.account_id != source_record["account_id"]
                or paper_profile.profile_id != source_record["profile_id"]
                or type(identity) is not dict
                or identity.get("status") != "COMPLETE"
                or identity.get("account_id") != source_record["account_id"]
                or identity.get("initial_cash") != source_record["initial_cash"]
                or validate_initial_cash(source_record["initial_cash"]) != source_record["initial_cash"]
                or _PROFILE_NAME.fullmatch(profile.name) is None
            ):
                raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_IDENTITY_INVALID")
        except AccountCatalogError:
            raise
        except Exception as exc:
            raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_OWNER_UNVERIFIED") from exc

        account = {
            "account_id": source_record["account_id"],
            "name": source_record["name"],
            "initial_cash": source_record["initial_cash"],
            "profile_name": profile.name,
            "status": source_record["status"],
        }
        request_body = {
            "account": account,
            "source_manifest_sha256": completion.source_manifest_sha256,
        }
        request_digest = hashlib.sha256(
            json.dumps(request_body, ensure_ascii=False, sort_keys=True,
                       separators=(",", ":")).encode("utf-8")
        ).hexdigest()
        command_digest = hashlib.sha256(
            (completion.source_manifest_sha256 + ":" + account["account_id"] + ":" + profile.name)
            .encode("utf-8")
        ).hexdigest()
        with self._locked():
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            operations = catalog["operations"]
            assert isinstance(accounts, list) and isinstance(operations, dict)
            existing_account = next(
                (row for row in accounts if row["account_id"] == account["account_id"]),
                None,
            )
            if existing_account is not None:
                if existing_account == account:
                    return dict(existing_account)
                raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_ACCOUNT_CONFLICT")
            if any(row["profile_name"] == profile.name for row in accounts):
                raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_PROFILE_CONFLICT")
            if any(operation["state"] == "PENDING" for operation in operations.values()):
                raise AccountCatalogError("ACCOUNT_CATALOG_CREATION_PENDING")
            previous = operations.get(command_digest)
            if previous is not None:
                if (
                    previous.get("state") != "COMMITTED"
                    or previous.get("request_digest") != request_digest
                    or previous.get("profile_name") != profile.name
                    or previous.get("account_id") != account["account_id"]
                ):
                    raise AccountCatalogError("ACCOUNT_CATALOG_RESTORE_OPERATION_CONFLICT")
                raise AccountCatalogError("ACCOUNT_CATALOG_METADATA_INVALID")
            accounts.append(account)
            operations[command_digest] = {
                "state": "COMMITTED",
                "request_digest": request_digest,
                "profile_name": profile.name,
                "account_id": account["account_id"],
            }
            self._write_catalog(catalog)
            return dict(account)

    @contextmanager
    def locked_active_profile(self, account_id: str) -> Iterator[tuple[Path, Path]]:
        """Hold the original catalog lease while an account launch is admitted."""
        if type(account_id) is not str or _ACCOUNT_ID.fullmatch(account_id) is None:
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_ID_INVALID")
        with self._locked():
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            assert isinstance(accounts, list)
            for account in accounts:
                if account["account_id"] != account_id:
                    continue
                if account["status"] != "ACTIVE":
                    raise AccountCatalogError("ACCOUNT_ARCHIVED")
                profile = self._safe_profile_path(account["profile_name"])
                yield self.root, profile
                return
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND")

    def archive_account(
        self,
        *,
        account_id: str,
        command_key: str,
        precommit_guard: Callable[[Path, ProfileLease, ProfileLease], None],
    ) -> dict[str, object]:
        return self._set_account_archived(
            account_id=account_id,
            command_key=command_key,
            action="ARCHIVE",
            precommit_guard=precommit_guard,
        )

    def unarchive_account(
        self,
        *,
        account_id: str,
        command_key: str,
        precommit_guard: Callable[[Path, ProfileLease, ProfileLease], None],
    ) -> dict[str, object]:
        return self._set_account_archived(
            account_id=account_id,
            command_key=command_key,
            action="UNARCHIVE",
            precommit_guard=precommit_guard,
        )

    def _set_account_archived(
        self,
        *,
        account_id: str,
        command_key: str,
        action: str,
        precommit_guard: Callable[[Path, ProfileLease, ProfileLease], None],
    ) -> dict[str, object]:
        if type(account_id) is not str or _ACCOUNT_ID.fullmatch(account_id) is None:
            raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_ID_INVALID")
        if not callable(precommit_guard):
            raise AccountCatalogError("ACCOUNT_LIFECYCLE_GUARD_REQUIRED")
        try:
            normalized_key = validate_command_key(command_key)
        except PaperAccountError as exc:
            raise AccountCatalogError(str(exc)) from exc
        command_digest = hashlib.sha256(normalized_key.encode("utf-8")).hexdigest()
        request_digest = _lifecycle_request_digest(action, account_id)
        operation_state = (
            "ARCHIVE_COMMITTED" if action == "ARCHIVE" else "UNARCHIVE_COMMITTED"
        )
        desired_status = "ARCHIVED" if action == "ARCHIVE" else "ACTIVE"

        with self._locked() as catalog_lease:
            catalog = self._read_catalog()
            accounts = catalog["accounts"]
            operations = catalog["operations"]
            assert isinstance(accounts, list) and isinstance(operations, dict)
            account = next(
                (row for row in accounts if row["account_id"] == account_id), None,
            )
            if account is None:
                raise AccountCatalogError("ACCOUNT_CATALOG_ACCOUNT_NOT_FOUND")
            existing = operations.get(command_digest)
            if existing is not None and (
                existing["request_digest"] != request_digest
                or existing["state"] != operation_state
                or existing.get("account_id") != account_id
            ):
                raise AccountCatalogError("ACCOUNT_CATALOG_IDEMPOTENCY_CONFLICT")

            profile_name = account["profile_name"]
            profile = self._safe_profile_path(profile_name)
            try:
                profile_lease = ProfileLease.acquire(profile)
            except ProfileLeaseError as exc:
                if exc.code == "PROFILE_IN_USE":
                    raise AccountCatalogError("ACCOUNT_PROFILE_IN_USE") from exc
                raise AccountCatalogError(
                    "ACCOUNT_PROFILE_LEASE_UNAVAILABLE", cause_code=exc.code,
                ) from exc
            try:
                try:
                    with profile_lease.operation():
                        catalog_lease.assert_owner()
                        profile_lease.assert_owner()
                        precommit_guard(profile, catalog_lease, profile_lease)
                        catalog_lease.assert_owner()
                        profile_lease.assert_owner()
                        if existing is None:
                            account["status"] = desired_status
                            operations[command_digest] = {
                                "state": operation_state,
                                "request_digest": request_digest,
                                "profile_name": profile_name,
                                "account_id": account_id,
                            }
                            self._write_catalog(catalog)
                        # This response describes the original committed
                        # operation separately from the account's current
                        # status. It is never stored in the account/catalog.
                        return {
                            **account,
                            "lifecycle_receipt": {
                                "schema": "AQN-ACCOUNT-LIFECYCLE-RECEIPT/1",
                                "account_id": account_id,
                                "action": action,
                                "command_sha256": command_digest,
                                "state": "COMMITTED",
                            },
                        }
                except ProfileLeaseError as exc:
                    raise AccountCatalogError(
                        "ACCOUNT_PROFILE_LEASE_FAILED", cause_code=exc.code,
                    ) from exc
            finally:
                try:
                    profile_lease.close()
                except ProfileLeaseError as exc:
                    raise AccountCatalogError(
                        "ACCOUNT_PROFILE_LEASE_CLOSE_FAILED", cause_code=exc.code,
                    ) from exc


__all__ = ["AccountCatalog", "AccountCatalogError"]
