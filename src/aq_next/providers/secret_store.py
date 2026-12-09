"""Current Windows user DPAPI storage; no plaintext fallback or implicit import."""
from __future__ import annotations

from contextlib import contextmanager
import ctypes
from ctypes import wintypes
import os
from pathlib import Path
import tempfile
from threading import Condition, RLock, get_ident
from time import monotonic
from weakref import WeakKeyDictionary

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_operation,
)


class SecretStorageError(ValueError):
    pass


_CREDENTIAL_LOCKS: dict[str, RLock] = {}
_CREDENTIAL_LOCKS_GUARD = RLock()
_CREDENTIAL_DISPATCH_GATES: dict[str, "_CredentialDispatchGate"] = {}
_CREDENTIAL_REVISIONS: WeakKeyDictionary[ProfileLease, int] = WeakKeyDictionary()
_CREDENTIAL_REVISIONS_GUARD = RLock()


class _CredentialDispatchGate:
    """Same-profile shared dispatch fence and exclusive credential mutation gate."""

    def __init__(self) -> None:
        self._condition = Condition(RLock())
        self._reader_count = 0
        self._readers_by_thread: dict[int, int] = {}
        self._writer_thread: int | None = None
        self._writer_depth = 0
        self._waiting_writers = 0

    def acquire_reader(self, deadline_monotonic: float) -> bool:
        thread_id = get_ident()
        if deadline_monotonic <= monotonic():
            return False
        with self._condition:
            nested_reader = self._readers_by_thread.get(thread_id, 0) > 0
            while (
                self._writer_thread not in {None, thread_id}
                or (self._waiting_writers > 0 and not nested_reader)
            ):
                remaining = deadline_monotonic - monotonic()
                if remaining <= 0:
                    return False
                self._condition.wait(timeout=remaining)
            self._reader_count += 1
            self._readers_by_thread[thread_id] = self._readers_by_thread.get(thread_id, 0) + 1
            return True

    def release_reader(self) -> None:
        thread_id = get_ident()
        with self._condition:
            count = self._readers_by_thread.get(thread_id, 0)
            if count < 1 or self._reader_count < 1:
                raise RuntimeError("credential dispatch reader fence is unbalanced")
            if count == 1:
                self._readers_by_thread.pop(thread_id, None)
            else:
                self._readers_by_thread[thread_id] = count - 1
            self._reader_count -= 1
            self._condition.notify_all()

    def acquire_writer(self) -> None:
        thread_id = get_ident()
        with self._condition:
            if self._writer_thread == thread_id:
                self._writer_depth += 1
                return
            if self._readers_by_thread.get(thread_id, 0):
                raise SecretStorageError("CREDENTIAL_DISPATCH_FENCE_UPGRADE")
            self._waiting_writers += 1
            try:
                while self._writer_thread is not None or self._reader_count:
                    self._condition.wait()
                self._writer_thread = thread_id
                self._writer_depth = 1
            finally:
                self._waiting_writers -= 1
                self._condition.notify_all()

    def release_writer(self) -> None:
        thread_id = get_ident()
        with self._condition:
            if self._writer_thread != thread_id or self._writer_depth < 1:
                raise RuntimeError("credential mutation fence is unbalanced")
            self._writer_depth -= 1
            if self._writer_depth == 0:
                self._writer_thread = None
                self._condition.notify_all()


def _credential_binding_lock(root: str | Path) -> RLock:
    """Return the original process-local model-settings mutation fence."""
    key = os.path.normcase(str(Path(root).expanduser().absolute().resolve(strict=False)))
    with _CREDENTIAL_LOCKS_GUARD:
        return _CREDENTIAL_LOCKS.setdefault(key, RLock())


def _credential_dispatch_gate(profile_lease: ProfileLease) -> _CredentialDispatchGate:
    if type(profile_lease) is not ProfileLease:
        raise SecretStorageError("PROFILE_LEASE_REQUIRED")
    profile_lease.assert_owner()
    key = os.path.normcase(
        str(Path(profile_lease.profile_root).expanduser().absolute().resolve(strict=False))
    )
    with _CREDENTIAL_LOCKS_GUARD:
        return _CREDENTIAL_DISPATCH_GATES.setdefault(key, _CredentialDispatchGate())


@contextmanager
def _credential_mutation_fence(profile_lease: ProfileLease):
    gate = _credential_dispatch_gate(profile_lease)
    gate.acquire_writer()
    try:
        yield
    finally:
        gate.release_writer()


def _credential_revision(profile_lease: ProfileLease) -> int:
    if type(profile_lease) is not ProfileLease:
        raise SecretStorageError("PROFILE_LEASE_REQUIRED")
    with _CREDENTIAL_REVISIONS_GUARD:
        return _CREDENTIAL_REVISIONS.get(profile_lease, 0)


def _advance_credential_revision(profile_lease: ProfileLease) -> int:
    if type(profile_lease) is not ProfileLease:
        raise SecretStorageError("PROFILE_LEASE_REQUIRED")
    with _CREDENTIAL_REVISIONS_GUARD:
        value = _CREDENTIAL_REVISIONS.get(profile_lease, 0) + 1
        _CREDENTIAL_REVISIONS[profile_lease] = value
        return value


class _Blob(ctypes.Structure):
    _fields_ = [("size", wintypes.DWORD), ("data", ctypes.POINTER(ctypes.c_ubyte))]


def _crypt(raw: bytes, *, decrypt: bool) -> bytes:
    if os.name != "nt":
        raise SecretStorageError("WINDOWS_SECRET_STORAGE_REQUIRED")
    crypt32 = ctypes.WinDLL("crypt32", use_last_error=True)
    kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
    buffer = (ctypes.c_ubyte * len(raw)).from_buffer_copy(raw)
    source = _Blob(len(raw), ctypes.cast(buffer, ctypes.POINTER(ctypes.c_ubyte)))
    target = _Blob()
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p
    if decrypt:
        fn = crypt32.CryptUnprotectData
        fn.argtypes = [ctypes.POINTER(_Blob), ctypes.c_void_p, ctypes.c_void_p,
                       ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(_Blob)]
        args = (ctypes.byref(source), None, None, None, None, 1, ctypes.byref(target))
    else:
        fn = crypt32.CryptProtectData
        fn.argtypes = [ctypes.POINTER(_Blob), wintypes.LPCWSTR, ctypes.c_void_p,
                       ctypes.c_void_p, ctypes.c_void_p, wintypes.DWORD, ctypes.POINTER(_Blob)]
        args = (ctypes.byref(source), "AstraQuant Next model credential", None,
                None, None, 1, ctypes.byref(target))
    fn.restype = wintypes.BOOL
    if not fn(*args):
        raise SecretStorageError("SECRET_DECRYPTION_FAILED" if decrypt else "SECRET_PROTECTION_FAILED")
    try:
        return ctypes.string_at(target.data, target.size)
    finally:
        kernel32.LocalFree(target.data)


def atomic_write(
    path: Path,
    raw: bytes,
    *,
    profile_lease: ProfileLease,
) -> None:
    target = bind_profile_store_target(profile_lease, Path(path))
    credential_artifact = target.name.casefold() in {"settings.json", "secrets.dpapi"}

    def write_bound_target() -> None:
        with profile_lease.commit_operation():
            replacement_attempted = False
            try:
                if os.name == "nt":
                    with profile_lease.store_path_scope(
                        target, allow_leaf_replacement=True
                    ):
                        try:
                            _atomic_write(target, raw, profile_lease=profile_lease)
                        finally:
                            replacement_attempted = (
                                profile_lease._store_path_replacement_attempted(target)
                            )
                else:
                    profile_lease.assert_store_path(target)
                    # Conservatively invalidate credentials once the non-Windows
                    # replace call is entered, including exceptions after rename.
                    replacement_attempted = credential_artifact
                    _atomic_write(target, raw, profile_lease=profile_lease)
            finally:
                if credential_artifact and replacement_attempted:
                    _advance_credential_revision(profile_lease)

    if (
        credential_artifact
        and os.name == "nt"
        and target.name.casefold() == "settings.json"
    ):
        # LLMSettingsStore.save already holds this same target scope before
        # taking the credential mutation gate. Preserve that lock order for a
        # direct settings.json write as well, so concurrent readers cannot
        # retain a leaf handle across the rename.
        with profile_lease._store_path_serialization_scope(target):
            with _credential_mutation_fence(profile_lease):
                with _credential_binding_lock(target.parent):
                    write_bound_target()
        return
    if credential_artifact:
        with _credential_mutation_fence(profile_lease):
            with _credential_binding_lock(target.parent):
                write_bound_target()
        return
    write_bound_target()


def _atomic_write(
    path: Path, raw: bytes, *, profile_lease: ProfileLease
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".aqn-write-", dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as stream:
            stream.write(raw)
            stream.flush()
            os.fsync(stream.fileno())
        if os.name == "nt":
            profile_lease.replace_store_leaf(path, temp)
        else:
            os.replace(temp, path)
    finally:
        if os.path.exists(temp):
            os.unlink(temp)


def write_private_weixin_rendezvous(path, base_url, token, *, profile_lease):
    """Publish a transient loopback credential for the same-user connector.

    The protected connector directory is prepared before publication. This is
    not a DPAPI credential store, and no DPAPI failure falls back to this file.
    """
    import json
    import re

    target = bind_profile_store_target(profile_lease, Path(path))
    if target != profile_lease.profile_root / "personal-weixin" / "connection.json":
        raise SecretStorageError("WEIXIN_RENDEZVOUS_PATH_INVALID")
    if base_url is None and token is None:
        payload = {}
    elif (isinstance(base_url, str) and re.fullmatch(r"http://127\.0\.0\.1:[1-9]\d{0,4}", base_url)
          and int(base_url.rsplit(":", 1)[1]) <= 65535
          and isinstance(token, str) and re.fullmatch(r"[A-Za-z0-9_-]{43}", token)):
        if os.name != "nt" and target.parent.stat().st_mode & 0o077:
            raise SecretStorageError("WEIXIN_RENDEZVOUS_PERMISSIONS_INVALID")
        payload = {"baseUrl": base_url, "token": token}
    else:
        raise SecretStorageError("WEIXIN_RENDEZVOUS_REQUEST_INVALID")
    atomic_write(target, json.dumps(payload, ensure_ascii=True).encode(), profile_lease=profile_lease)


class ProtectedSecretStore:
    def __init__(
        self,
        root: Path,
        file_name: str = "secrets.dpapi",
        *,
        profile_lease: ProfileLease,
    ):
        # ``file_name`` lets an independent store (for example the MCP server
        # secret store) reuse this DPAPI envelope without copying the crypto
        # code.  The default preserves the original single-store behaviour, so
        # every existing caller keeps the exact same on-disk path.
        if type(profile_lease) is not ProfileLease:
            raise SecretStorageError("PROFILE_LEASE_REQUIRED")
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease, Path(root) / file_name,
        )
        self.path = self._profile_store_target
        self.legacy = profile_lease.assert_store_path(Path(root) / "secrets.json")

    @profile_store_operation
    def read(self) -> str:
        if not self.path.exists():
            if self.legacy.exists():
                raise SecretStorageError("LEGACY_SECRET_REENTRY_REQUIRED")
            return ""
        raw = self.path.read_bytes()
        if not raw.startswith(b"AQN-DPAPI-1\n") or len(raw) > 65536:
            raise SecretStorageError("SECRET_STORAGE_CORRUPT")
        try:
            return _crypt(raw[12:], decrypt=True).decode("utf-8")
        except UnicodeDecodeError as exc:
            raise SecretStorageError("SECRET_STORAGE_CORRUPT") from exc

    def save(self, value: str) -> None:
        if not isinstance(value, str) or len(value.encode("utf-8")) > 16384:
            raise SecretStorageError("SECRET_SIZE_INVALID")
        # The credential envelope's atomic writer owns its exclusive mutation
        # fence and revision advance. Other DPAPI stores keep independent writes.
        atomic_write(
            self.path,
            b"AQN-DPAPI-1\n" + _crypt(value.encode("utf-8"), decrypt=False),
            profile_lease=self._profile_lease,
        )
