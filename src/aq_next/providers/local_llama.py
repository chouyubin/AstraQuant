"""Trusted launcher and process capability for a pinned local llama.cpp model.

The capability is deliberately process-bound and memory-only.  A project URL,
an arbitrary local service, or a caller-created evidence marker is not enough
to enter the verified-local path in :mod:`aq_next.providers.budgeted`.
Malicious code already executing inside this trusted Python process is outside
this capability boundary; public construction and accidental private-token
reuse are still rejected by an exact launcher issuance registry.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import math
import os
from pathlib import Path
import re
import secrets
import socket
import stat
import struct
import subprocess
import time
from types import MappingProxyType
from typing import Any, Mapping
from urllib.parse import urlparse

from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory, assert_regular_owned_file
from aq_next.providers.openai_compatible import LLMProviderConfig


LOCAL_CONTEXT_TOKEN_CAPACITY = "LOCAL_CONTEXT_TOKEN_CAPACITY"
MAX_LOCAL_OUTPUT_TOKENS = 512
MAX_LOCAL_TIMEOUT_SECONDS = 180.0
DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES = 8 * 1024**3
MAX_LOCAL_PROCESS_MEMORY_LIMIT_BYTES = 16 * 1024**3
MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES = 3 * 1024**3
_MAX_MANIFEST_BYTES = 1_000_000
_CAPABILITY_SEAL = object()
_LAUNCH_AUTHORITY = object()
_JOB_AUTHORITY = object()
_REAL_POPEN_CLASS = subprocess.Popen
_ISSUED_CAPABILITIES: dict[int, tuple[object, object]] = {}
_PENDING_LAUNCHES: dict[int, tuple[object, ...]] = {}
_FAILED_CLEANUP_OWNERS: dict[str, object] = {}
_WINDOWS_CREATE_SUSPENDED = 0x00000004


@dataclass(frozen=True)
class TrustedLocalModelSpec:
    spec_id: str
    model_filename: str
    model_sha256: str
    model_size_bytes: int
    model_revision: str
    runtime_revision: str
    runtime_manifest_sha256: str
    executable_sha256: str
    model_alias: str
    context_capacity_tokens: int
    cpu_threads: int


TRUSTED_QWEN3_4B_Q4_K_M = TrustedLocalModelSpec(
    spec_id="qwen3-4b-q4-k-m@bc640142c66e1fdd12af0bd68f40445458f3869b+llama-b10970",
    model_filename="Qwen3-4B-Q4_K_M.gguf",
    model_sha256="7485fe6f11af29433bc51cab58009521f205840f5b4ae3a32fa7f92e8534fdf5",
    model_size_bytes=2_497_280_256,
    model_revision="bc640142c66e1fdd12af0bd68f40445458f3869b",
    runtime_revision="b10970",
    runtime_manifest_sha256="da987fff7f7007304b827e6e33395fcb43691567f8b2e8f69eee510dd76afce9",
    executable_sha256="0c8338ae5694f31db394ad3ea9578ba3de4a3ab35095d3ca6f16d74a02bdae35",
    model_alias="aqn-qwen3-4b-pinned-candidate",
    context_capacity_tokens=4096,
    cpu_threads=4,
)
_TRUSTED_SPECS = MappingProxyType({TRUSTED_QWEN3_4B_Q4_K_M.spec_id: TRUSTED_QWEN3_4B_Q4_K_M})


class LocalLlamaError(RuntimeError):
    def __init__(self, code: str, message: str):
        super().__init__(f"{code}: {message}")
        self.code = code


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: Any) -> str:
    raw = json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return _sha256_bytes(raw)


def _require_digest(value: str, field: str) -> str:
    normalized = value.strip().lower() if isinstance(value, str) else ""
    if len(normalized) != 64 or any(character not in "0123456789abcdef" for character in normalized):
        raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", f"{field} must be a SHA-256 digest")
    return normalized


def _is_reparse(value: os.stat_result) -> bool:
    flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0)
    return bool(flag and getattr(value, "st_file_attributes", 0) & flag)


def _fingerprint(value: os.stat_result) -> tuple[int, int, int, int, int, int]:
    return (
        value.st_dev,
        value.st_ino,
        value.st_size,
        value.st_mtime_ns,
        value.st_nlink,
        getattr(value, "st_file_attributes", 0),
    )


def _canonical_path_without_reparse_ancestors(path: Path) -> str:
    """Reject every existing linked ancestor and return a normalized real path."""
    absolute = Path(os.path.abspath(path))
    current = absolute.parent
    while True:
        try:
            value = current.lstat()
        except OSError as exc:
            raise LocalLlamaError("ARTIFACT_PATH_UNSAFE", "artifact ancestor cannot be inspected") from exc
        if stat.S_ISLNK(value.st_mode) or _is_reparse(value):
            raise LocalLlamaError("ARTIFACT_PATH_UNSAFE", "artifact path traverses a link or reparse-point ancestor")
        if current.parent == current:
            break
        current = current.parent
    return os.path.normcase(os.path.realpath(absolute))


def _checked_file(path: Path, *, max_bytes: int | None = None) -> tuple[bytes, str, int]:
    """Read one ordinary single-link file while checking replacement races."""
    try:
        before = assert_regular_owned_file(path)
    except PathGuardError as exc:
        raise LocalLlamaError("ARTIFACT_PATH_UNSAFE", f"unsafe artifact path: {path.name}") from exc
    assert before is not None
    if max_bytes is not None and before.st_size > max_bytes:
        raise LocalLlamaError("MANIFEST_INVALID", f"manifest is too large: {path.name}")
    digest = hashlib.sha256()
    chunks: list[bytes] | None = [] if max_bytes is not None else None
    try:
        with path.open("rb") as stream:
            opened = os.fstat(stream.fileno())
            if not stat.S_ISREG(opened.st_mode) or _is_reparse(opened) or opened.st_nlink != 1:
                raise LocalLlamaError("ARTIFACT_PATH_UNSAFE", f"unsafe opened artifact: {path.name}")
            if _fingerprint(opened) != _fingerprint(before):
                raise LocalLlamaError("ARTIFACT_CHANGED", f"artifact changed while opening: {path.name}")
            for block in iter(lambda: stream.read(8 * 1024 * 1024), b""):
                digest.update(block)
                if chunks is not None:
                    chunks.append(block)
            after = os.fstat(stream.fileno())
    except LocalLlamaError:
        raise
    except OSError as exc:
        raise LocalLlamaError("ARTIFACT_READ_FAILED", f"artifact cannot be read: {path.name}") from exc
    try:
        final_path = path.lstat()
    except OSError as exc:
        raise LocalLlamaError("ARTIFACT_CHANGED", f"artifact disappeared after reading: {path.name}") from exc
    if _fingerprint(after) != _fingerprint(before) or _fingerprint(final_path) != _fingerprint(before):
        raise LocalLlamaError("ARTIFACT_CHANGED", f"artifact changed while hashing: {path.name}")
    return (b"".join(chunks) if chunks is not None else b"", digest.hexdigest(), before.st_size)


def _json_object(raw: bytes, name: str) -> dict[str, Any]:
    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, value in pairs:
            if key in result:
                raise LocalLlamaError("MANIFEST_INVALID", f"duplicate key in {name}")
            result[key] = value
        return result

    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=reject_duplicates)
    except LocalLlamaError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise LocalLlamaError("MANIFEST_INVALID", f"{name} is not valid UTF-8 JSON") from exc
    if not isinstance(value, dict):
        raise LocalLlamaError("MANIFEST_INVALID", f"{name} must contain one JSON object")
    return value


@dataclass(frozen=True)
class LocalLlamaLaunchConfig:
    runtime_dir: Path
    runtime_manifest_path: Path
    runtime_manifest_sha256: str
    source_manifest_path: Path
    model_path: Path
    model_sha256: str
    model_size_bytes: int
    model_revision: str
    runtime_revision: str
    model_alias: str
    trusted_spec_id: str = TRUSTED_QWEN3_4B_Q4_K_M.spec_id
    context_capacity_tokens: int = 4096
    cpu_threads: int = 4
    startup_timeout_seconds: float = 60.0
    process_memory_limit_bytes: int = DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES

    def __post_init__(self) -> None:
        for field in ("runtime_dir", "runtime_manifest_path", "source_manifest_path", "model_path"):
            object.__setattr__(self, field, Path(getattr(self, field)).absolute())
        object.__setattr__(self, "runtime_manifest_sha256", _require_digest(self.runtime_manifest_sha256, "runtime_manifest_sha256"))
        object.__setattr__(self, "model_sha256", _require_digest(self.model_sha256, "model_sha256"))
        if not isinstance(self.model_size_bytes, int) or isinstance(self.model_size_bytes, bool) or self.model_size_bytes < 1:
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "model_size_bytes must be a positive integer")
        if self.model_path.suffix.casefold() != ".gguf":
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "model_path must name a GGUF file")
        for field in ("model_revision", "runtime_revision", "model_alias"):
            value = getattr(self, field)
            if not isinstance(value, str) or not value.strip():
                raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", f"{field} is required")
            object.__setattr__(self, field, value.strip())
        if not isinstance(self.trusted_spec_id, str) or not self.trusted_spec_id.strip():
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "trusted_spec_id is required")
        object.__setattr__(self, "trusted_spec_id", self.trusted_spec_id.strip())
        if not isinstance(self.context_capacity_tokens, int) or isinstance(self.context_capacity_tokens, bool) or self.context_capacity_tokens < 1:
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "context_capacity_tokens must be positive")
        if not isinstance(self.cpu_threads, int) or isinstance(self.cpu_threads, bool) or not 1 <= self.cpu_threads <= 64:
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "cpu_threads must be within [1, 64]")
        if (
            type(self.process_memory_limit_bytes) is not int
            or not MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES
            <= self.process_memory_limit_bytes
            <= MAX_LOCAL_PROCESS_MEMORY_LIMIT_BYTES
        ):
            raise LocalLlamaError(
                "ARTIFACT_CONFIG_INVALID",
                "process_memory_limit_bytes is outside the supported local-process bounds",
            )
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", self.model_alias):
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "model_alias contains unsupported characters")
        try:
            startup_timeout = float(self.startup_timeout_seconds)
        except (TypeError, ValueError, OverflowError):
            startup_timeout = math.nan
        if (
            isinstance(self.startup_timeout_seconds, bool)
            or not isinstance(self.startup_timeout_seconds, (int, float))
            or not math.isfinite(startup_timeout)
            or not 0 < startup_timeout <= MAX_LOCAL_TIMEOUT_SECONDS
        ):
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "startup_timeout_seconds must be within (0, 60]")

    @classmethod
    def pinned_candidate(
        cls,
        asset_dir: str | Path,
        *,
        startup_timeout_seconds: float = 60.0,
        process_memory_limit_bytes: int = DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES,
    ) -> "LocalLlamaLaunchConfig":
        root = Path(asset_dir).absolute()
        spec = TRUSTED_QWEN3_4B_Q4_K_M
        return cls(
            runtime_dir=root / "runtime",
            runtime_manifest_path=root / "runtime-files.json",
            runtime_manifest_sha256=spec.runtime_manifest_sha256,
            source_manifest_path=root / "source-manifest.json",
            model_path=root / spec.model_filename,
            model_sha256=spec.model_sha256,
            model_size_bytes=spec.model_size_bytes,
            model_revision=spec.model_revision,
            runtime_revision=spec.runtime_revision,
            model_alias=spec.model_alias,
            trusted_spec_id=spec.spec_id,
            context_capacity_tokens=spec.context_capacity_tokens,
            cpu_threads=spec.cpu_threads,
            startup_timeout_seconds=startup_timeout_seconds,
            process_memory_limit_bytes=process_memory_limit_bytes,
        )


def _require_trusted_spec(config: LocalLlamaLaunchConfig) -> TrustedLocalModelSpec:
    spec = _TRUSTED_SPECS.get(config.trusted_spec_id)
    if spec is None:
        raise LocalLlamaError("TRUSTED_LOCAL_SPEC_REQUIRED", "local model is not in the project trusted allowlist")
    supplied = (
        config.model_path.name,
        config.model_sha256,
        config.model_size_bytes,
        config.model_revision,
        config.runtime_revision,
        config.runtime_manifest_sha256,
        config.model_alias,
        config.context_capacity_tokens,
        config.cpu_threads,
    )
    expected = (
        spec.model_filename,
        spec.model_sha256,
        spec.model_size_bytes,
        spec.model_revision,
        spec.runtime_revision,
        spec.runtime_manifest_sha256,
        spec.model_alias,
        spec.context_capacity_tokens,
        spec.cpu_threads,
    )
    if supplied != expected:
        raise LocalLlamaError("TRUSTED_LOCAL_SPEC_REQUIRED", "caller-supplied local model pins do not match the trusted allowlist")
    return spec


@dataclass(frozen=True)
class _VerifiedArtifacts:
    runtime_manifest_sha256: str
    model_sha256: str
    executable_sha256: str
    runtime_file_names: tuple[str, ...]
    canonical_paths: tuple[str, ...] = ()


def _runtime_directory_names(runtime_dir: Path) -> tuple[str, ...]:
    try:
        entries = tuple(runtime_dir.iterdir())
    except OSError as exc:
        raise LocalLlamaError("ARTIFACT_READ_FAILED", "runtime directory cannot be enumerated") from exc
    names = tuple(sorted(entry.name for entry in entries))
    if len({name.casefold() for name in names}) != len(names):
        raise LocalLlamaError("RUNTIME_DIRECTORY_CONTENT_MISMATCH", "runtime directory contains case-colliding names")
    return names


def _verify_artifacts(config: LocalLlamaLaunchConfig) -> _VerifiedArtifacts:
    canonical_paths = tuple(
        _canonical_path_without_reparse_ancestors(path)
        for path in (config.runtime_dir, config.runtime_manifest_path, config.source_manifest_path, config.model_path)
    )
    try:
        assert_owned_directory(config.runtime_dir)
        for artifact_path in (config.runtime_manifest_path, config.source_manifest_path, config.model_path):
            assert_owned_directory(artifact_path.parent)
    except PathGuardError as exc:
        raise LocalLlamaError("ARTIFACT_PATH_UNSAFE", "artifact directory is missing, linked, or unsafe") from exc
    if config.runtime_manifest_path.name != "runtime-files.json":
        raise LocalLlamaError("MANIFEST_INVALID", "runtime manifest must be named runtime-files.json")
    manifest_raw, manifest_digest, _ = _checked_file(config.runtime_manifest_path, max_bytes=_MAX_MANIFEST_BYTES)
    if manifest_digest != config.runtime_manifest_sha256:
        raise LocalLlamaError("RUNTIME_MANIFEST_HASH_MISMATCH", "runtime manifest does not match its pinned SHA-256")
    runtime_files = _json_object(manifest_raw, "runtime-files.json")
    if not runtime_files or len(runtime_files) > 1024:
        raise LocalLlamaError("MANIFEST_INVALID", "runtime manifest file count is outside the accepted bounds")
    manifest_names = tuple(sorted(runtime_files))
    if _runtime_directory_names(config.runtime_dir) != manifest_names:
        raise LocalLlamaError(
            "RUNTIME_DIRECTORY_CONTENT_MISMATCH",
            "runtime directory must contain exactly the ordinary files named by runtime-files.json",
        )
    executable_digest: str | None = None
    for name, expected in runtime_files.items():
        if not isinstance(name, str) or not name or Path(name).name != name or name in {".", ".."}:
            raise LocalLlamaError("MANIFEST_INVALID", "runtime manifest contains an unsafe file name")
        expected_digest = _require_digest(expected, f"runtime file {name}")
        runtime_file = config.runtime_dir / name
        _raw, actual_digest, _size = _checked_file(runtime_file)
        if actual_digest != expected_digest:
            raise LocalLlamaError("RUNTIME_FILE_HASH_MISMATCH", f"runtime file hash mismatch: {name}")
        if name.casefold() == "llama-server.exe":
            if name != "llama-server.exe":
                raise LocalLlamaError("MANIFEST_INVALID", "llama-server.exe must use its canonical file name")
            executable_digest = actual_digest
    if executable_digest is None:
        raise LocalLlamaError("MANIFEST_INVALID", "runtime manifest does not pin llama-server.exe")
    if _runtime_directory_names(config.runtime_dir) != manifest_names:
        raise LocalLlamaError("RUNTIME_DIRECTORY_CONTENT_MISMATCH", "runtime directory changed during verification")

    source_raw, _source_digest, _ = _checked_file(config.source_manifest_path, max_bytes=_MAX_MANIFEST_BYTES)
    source = _json_object(source_raw, "source-manifest.json")
    if source.get("model_revision") != config.model_revision or source.get("runtime_tag") != config.runtime_revision:
        raise LocalLlamaError("SOURCE_REVISION_MISMATCH", "model or runtime revision does not match the pinned configuration")
    assets = source.get("assets")
    if not isinstance(assets, list):
        raise LocalLlamaError("MANIFEST_INVALID", "source manifest assets must be a list")
    matches = [item for item in assets if isinstance(item, Mapping) and item.get("name") == config.model_path.name]
    if len(matches) != 1:
        raise LocalLlamaError("MANIFEST_INVALID", "source manifest must contain exactly one pinned model asset")
    model_entry = matches[0]
    if model_entry.get("size") != config.model_size_bytes or model_entry.get("sha256") != config.model_sha256:
        raise LocalLlamaError("MODEL_PIN_MISMATCH", "source manifest model size or SHA-256 does not match configuration")
    _raw, model_digest, model_size = _checked_file(config.model_path)
    if model_size != config.model_size_bytes:
        raise LocalLlamaError("MODEL_SIZE_MISMATCH", "GGUF size does not match the pinned size")
    if model_digest != config.model_sha256:
        raise LocalLlamaError("MODEL_HASH_MISMATCH", "GGUF SHA-256 does not match the pinned digest")
    return _VerifiedArtifacts(manifest_digest, model_digest, executable_digest, manifest_names, canonical_paths)


class _ArtifactLocks:
    """Windows sharing locks kept for the lifetime of the launched process."""

    def __init__(self, handles: tuple[int, ...]):
        self._handles = handles

    def close(self) -> None:
        if os.name != "nt":
            return
        import ctypes
        from ctypes import wintypes

        close_handle = ctypes.windll.kernel32.CloseHandle
        close_handle.argtypes = (wintypes.HANDLE,)
        close_handle.restype = wintypes.BOOL
        while self._handles:
            handle = self._handles[-1]
            if not close_handle(handle):
                raise LocalLlamaError("ARTIFACT_LOCK_RELEASE_FAILED", "artifact lock handle could not be released")
            self._handles = self._handles[:-1]


def _lock_verified_files(config: LocalLlamaLaunchConfig, artifacts: _VerifiedArtifacts) -> _ArtifactLocks:
    """Prevent write/delete sharing for verified files on the supported Windows host.

    This protects listed file contents and names after acquisition.  It cannot
    prevent a principal with directory write access from creating a new name.
    Directory equality is therefore also checked before and after startup and
    at each dispatch, but this remains a documented OS-isolation limit.
    """
    if os.name != "nt":
        return _ArtifactLocks(())
    import ctypes
    from ctypes import wintypes

    create_file = ctypes.windll.kernel32.CreateFileW
    create_file.argtypes = (
        wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
        wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE,
    )
    create_file.restype = wintypes.HANDLE
    invalid_handle = wintypes.HANDLE(-1).value
    paths = (
        config.runtime_manifest_path,
        config.source_manifest_path,
        config.model_path,
        *(config.runtime_dir / name for name in artifacts.runtime_file_names),
    )
    handles: list[int] = []
    try:
        for path in dict.fromkeys(paths):
            handle = create_file(
                str(path),
                0x80000000,  # GENERIC_READ
                0x00000001,  # FILE_SHARE_READ only: no write/delete sharing
                None,
                3,  # OPEN_EXISTING
                0x00200000,  # FILE_FLAG_OPEN_REPARSE_POINT
                None,
            )
            if handle == invalid_handle:
                raise ctypes.WinError()
            handles.append(handle)
    except OSError as exc:
        _ArtifactLocks(tuple(handles)).close()
        raise LocalLlamaError("ARTIFACT_LOCK_FAILED", "verified artifacts could not be locked against replacement") from exc
    return _ArtifactLocks(tuple(handles))


def _pick_loopback_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as candidate:
        candidate.bind(("127.0.0.1", 0))
        candidate.listen(1)
        return int(candidate.getsockname()[1])


def _safe_environment(runtime_dir: Path, api_key: str, process_nonce: str) -> dict[str, str]:
    environment = {
        name: os.environ[name]
        for name in ("SystemRoot", "WINDIR", "TEMP", "TMP")
        if name in os.environ
    }
    system_root = environment.get("SystemRoot") or environment.get("WINDIR")
    search_paths = [str(runtime_dir)]
    if system_root:
        search_paths.append(str(Path(system_root) / "System32"))
    environment["PATH"] = os.pathsep.join(search_paths)
    environment["LLAMA_API_KEY"] = api_key
    environment["AQ_NEXT_PROCESS_NONCE"] = process_nonce
    return environment


def _windows_process_id(process: Any) -> int:
    import ctypes
    from ctypes import wintypes

    handle = getattr(process, "_handle", None)
    if not isinstance(handle, int) or isinstance(handle, bool) or handle <= 0:
        raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "launcher process handle is unavailable")
    try:
        get_process_id = ctypes.WinDLL("kernel32", use_last_error=True).GetProcessId
        get_process_id.argtypes = (wintypes.HANDLE,)
        get_process_id.restype = wintypes.DWORD
        pid = get_process_id(handle)
    except (AttributeError, OSError) as exc:
        raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "launcher process handle cannot be queried") from exc
    if not pid or pid != process.pid:
        raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "launcher process handle has a different PID")
    return pid


def _windows_loopback_listener_owners(port: int) -> tuple[tuple[str, int], ...]:
    """Read the Windows IPv4 TCP listener table for this loopback endpoint."""
    import ctypes
    from ctypes import wintypes

    owner_pid_listener = 3  # TCP_TABLE_OWNER_PID_LISTENER
    insufficient_buffer = 122  # ERROR_INSUFFICIENT_BUFFER
    header = struct.Struct("=I")
    row = struct.Struct("=6I")  # MIB_TCPROW_OWNER_PID (six DWORDs)
    loopback = socket.inet_aton("127.0.0.1")
    wildcard = bytes(4)
    try:
        get_table = ctypes.WinDLL("iphlpapi", use_last_error=True).GetExtendedTcpTable
        get_table.argtypes = (
            ctypes.c_void_p, ctypes.POINTER(wintypes.DWORD), wintypes.BOOL,
            wintypes.ULONG, ctypes.c_int, wintypes.ULONG,
        )
        get_table.restype = wintypes.DWORD
        size = wintypes.DWORD(4096)
        for _attempt in range(3):
            if not header.size <= size.value <= 4 * 1024 * 1024:
                break
            buffer = ctypes.create_string_buffer(size.value)
            status = get_table(
                buffer, ctypes.byref(size), False, socket.AF_INET, owner_pid_listener, 0,
            )
            if status == insufficient_buffer:
                continue
            if status != 0:
                break
            count, = header.unpack_from(buffer)
            rows_end = header.size + count * row.size
            if rows_end > min(len(buffer), size.value):
                break
            owners = []
            for _state, address, local_port, _remote_address, _remote_port, pid in row.iter_unpack(
                buffer[header.size:rows_end],
            ):
                if socket.ntohs(local_port & 0xffff) != port:
                    continue
                address_bytes = header.pack(address)
                if address_bytes in (loopback, wildcard):
                    owners.append((socket.inet_ntoa(address_bytes), pid))
            return tuple(owners)
    except (AttributeError, OSError, struct.error) as exc:
        raise LocalLlamaError("LOCAL_LISTENER_QUERY_FAILED", "Windows listener ownership is unavailable") from exc
    raise LocalLlamaError("LOCAL_LISTENER_QUERY_FAILED", "Windows listener ownership is unavailable")


def _bound_listener_is_ready(process: Any, port: int) -> bool:
    if os.name != "nt":
        return True
    pid = _windows_process_id(process)
    owners = _windows_loopback_listener_owners(port)
    if process.poll() is not None:
        raise LocalLlamaError("LOCAL_PROCESS_NOT_RUNNING", "launcher process exited during listener verification")
    if not owners:
        return False
    if owners != (("127.0.0.1", pid),):
        raise LocalLlamaError("LOCAL_LISTENER_OWNER_MISMATCH", "listener does not belong exclusively to the loopback child")
    return True


def _wait_until_ready(process: Any, base_url: str, api_key: str, timeout_seconds: float) -> None:
    deadline = time.monotonic() + timeout_seconds
    health_url = base_url.rstrip("/").removesuffix("/v1") + "/health"
    parsed = urlparse(health_url)
    if parsed.scheme != "http" or parsed.hostname != "127.0.0.1" or parsed.port is None:
        raise LocalLlamaError("LOCAL_ENDPOINT_INVALID", "health endpoint must use fixed IPv4 loopback HTTP")
    target = parsed.path or "/health"
    request_bytes = (
        f"GET {target} HTTP/1.1\r\nHost: 127.0.0.1:{parsed.port}\r\n"
        f"Authorization: Bearer {api_key}\r\nConnection: close\r\n\r\n"
    ).encode("ascii")
    while True:
        if process.poll() is not None:
            raise LocalLlamaError("LOCAL_PROCESS_EXITED", "llama-server exited before becoming ready")
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise LocalLlamaError("LOCAL_STARTUP_TIMEOUT", "llama-server did not become ready within the deadline")
        if not _bound_listener_is_ready(process, parsed.port):
            time.sleep(min(0.1, max(0.0, deadline - time.monotonic())))
            continue
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise LocalLlamaError("LOCAL_STARTUP_TIMEOUT", "llama-server did not become ready within the deadline")
        try:
            with socket.create_connection(("127.0.0.1", parsed.port), timeout=min(1.0, remaining)) as probe:
                if not _bound_listener_is_ready(process, parsed.port):
                    continue
                probe.settimeout(max(0.001, deadline - time.monotonic()))
                probe.sendall(request_bytes)
                response_head = bytearray()
                while b"\r\n\r\n" not in response_head:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise socket.timeout("health deadline exceeded")
                    probe.settimeout(remaining)
                    block = probe.recv(1024)
                    if not block:
                        break
                    response_head.extend(block)
                    if len(response_head) > 16_384:
                        break
                complete_head = b"\r\n\r\n" in response_head
                status_line = bytes(response_head).split(b"\r\n", 1)[0]
                if (
                    complete_head
                    and time.monotonic() <= deadline
                    and process.poll() is None
                    and status_line in {b"HTTP/1.0 200 OK", b"HTTP/1.1 200 OK"}
                ):
                    return
        except (OSError, TimeoutError, socket.timeout):
            pass
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise LocalLlamaError("LOCAL_STARTUP_TIMEOUT", "llama-server did not become ready within the deadline")
        time.sleep(min(0.1, remaining))


def _stop_process(process: Any) -> None:
    """Return only after process exit is confirmed; otherwise raise."""
    try:
        if process.poll() is not None:
            return
    except BaseException as exc:
        raise LocalLlamaError("LOCAL_PROCESS_STOP_FAILED", "local process state could not be inspected") from exc
    failures: list[BaseException] = []
    try:
        process.terminate()
    except BaseException as exc:
        failures.append(exc)
    try:
        process.wait(timeout=5)
    except BaseException as exc:
        failures.append(exc)
    try:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)
    except BaseException as exc:
        failures.append(exc)
    try:
        exited = process.poll() is not None
    except BaseException as exc:
        failures.append(exc)
        exited = False
    if not exited:
        error = LocalLlamaError("LOCAL_PROCESS_STOP_FAILED", "local process exit could not be confirmed; ownership and locks were retained")
        if failures:
            error.__cause__ = failures[-1]
        raise error


class _UnknownProcessJob:
    """Non-Windows marker; it grants no process-containment evidence."""

    configured = False
    assigned = False
    closed = False
    platform_status = "UNKNOWN"
    memory_limit_bytes: int | None = None

    def configure(self, memory_limit_bytes: int) -> None:
        self.memory_limit_bytes = memory_limit_bytes

    def assign(self, process: Any) -> None:
        del process

    def close(self) -> None:
        self.closed = True


class _WindowsProcessJob:
    """One Windows Job Object owned for exactly one launcher lifecycle."""

    platform_status = "WINDOWS_JOB_OBJECT"

    def __init__(self, handle: int, *, authority: object | None = None):
        if authority is not _JOB_AUTHORITY:
            raise LocalLlamaError("LOCAL_JOB_HANDLE_INVALID", "Windows Job Object handle was not factory-issued")
        if not isinstance(handle, int) or isinstance(handle, bool) or handle <= 0:
            raise LocalLlamaError("LOCAL_JOB_HANDLE_INVALID", "Windows Job Object handle is invalid")
        self._handle = handle
        self.configured = False
        self.assigned = False
        self.closed = False
        self.memory_limit_bytes: int | None = None

    @classmethod
    def create(cls) -> "_WindowsProcessJob":
        import ctypes
        from ctypes import wintypes

        create_job = ctypes.WinDLL("kernel32", use_last_error=True).CreateJobObjectW
        create_job.argtypes = (ctypes.c_void_p, wintypes.LPCWSTR)
        create_job.restype = wintypes.HANDLE
        handle = create_job(None, None)
        if not handle:
            error = ctypes.get_last_error()
            raise LocalLlamaError(
                "LOCAL_JOB_CREATE_FAILED", f"CreateJobObjectW failed with Windows error {error}"
            )
        return cls(int(handle), authority=_JOB_AUTHORITY)

    def _require_open(self) -> int:
        if self.closed:
            raise LocalLlamaError("LOCAL_JOB_HANDLE_INVALID", "Windows Job Object is closed")
        if not isinstance(self._handle, int) or isinstance(self._handle, bool) or self._handle <= 0:
            raise LocalLlamaError("LOCAL_JOB_HANDLE_INVALID", "Windows Job Object handle is invalid")
        return self._handle

    def configure(self, memory_limit_bytes: int) -> None:
        import ctypes
        from ctypes import wintypes

        class BasicLimitInformation(ctypes.Structure):
            _fields_ = (
                ("PerProcessUserTimeLimit", ctypes.c_longlong),
                ("PerJobUserTimeLimit", ctypes.c_longlong),
                ("LimitFlags", wintypes.DWORD),
                ("MinimumWorkingSetSize", ctypes.c_size_t),
                ("MaximumWorkingSetSize", ctypes.c_size_t),
                ("ActiveProcessLimit", wintypes.DWORD),
                ("Affinity", ctypes.c_size_t),
                ("PriorityClass", wintypes.DWORD),
                ("SchedulingClass", wintypes.DWORD),
            )

        class IoCounters(ctypes.Structure):
            _fields_ = (
                ("ReadOperationCount", ctypes.c_ulonglong),
                ("WriteOperationCount", ctypes.c_ulonglong),
                ("OtherOperationCount", ctypes.c_ulonglong),
                ("ReadTransferCount", ctypes.c_ulonglong),
                ("WriteTransferCount", ctypes.c_ulonglong),
                ("OtherTransferCount", ctypes.c_ulonglong),
            )

        class ExtendedLimitInformation(ctypes.Structure):
            _fields_ = (
                ("BasicLimitInformation", BasicLimitInformation),
                ("IoInfo", IoCounters),
                ("ProcessMemoryLimit", ctypes.c_size_t),
                ("JobMemoryLimit", ctypes.c_size_t),
                ("PeakProcessMemoryUsed", ctypes.c_size_t),
                ("PeakJobMemoryUsed", ctypes.c_size_t),
            )

        if (
            type(memory_limit_bytes) is not int
            or not MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES
            <= memory_limit_bytes
            <= MAX_LOCAL_PROCESS_MEMORY_LIMIT_BYTES
        ):
            raise LocalLlamaError("LOCAL_JOB_CONFIG_FAILED", "process memory limit is invalid")
        information = ExtendedLimitInformation()
        information.BasicLimitInformation.LimitFlags = (
            0x00000008 | 0x00000100 | 0x00002000
        )  # ACTIVE_PROCESS|PROCESS_MEMORY|KILL_ON_JOB_CLOSE
        information.BasicLimitInformation.ActiveProcessLimit = 1
        information.ProcessMemoryLimit = memory_limit_bytes
        set_information = ctypes.WinDLL(
            "kernel32", use_last_error=True
        ).SetInformationJobObject
        set_information.argtypes = (
            wintypes.HANDLE,
            ctypes.c_int,
            ctypes.c_void_p,
            wintypes.DWORD,
        )
        set_information.restype = wintypes.BOOL
        if not set_information(
            self._require_open(), 9, ctypes.byref(information), ctypes.sizeof(information)
        ):
            error = ctypes.get_last_error()
            raise LocalLlamaError(
                "LOCAL_JOB_CONFIG_FAILED",
                f"SetInformationJobObject failed with Windows error {error}",
            )
        self.configured = True
        self.memory_limit_bytes = memory_limit_bytes

    def assign(self, process: Any) -> None:
        import ctypes
        from ctypes import wintypes

        if not self.configured:
            raise LocalLlamaError("LOCAL_JOB_CONFIG_FAILED", "Windows Job Object is not configured")
        process_handle = getattr(process, "_handle", None)
        if not isinstance(process_handle, int) or isinstance(process_handle, bool) or process_handle <= 0:
            raise LocalLlamaError("LOCAL_JOB_ASSIGN_FAILED", "Popen process handle is invalid")
        assign = ctypes.WinDLL("kernel32", use_last_error=True).AssignProcessToJobObject
        assign.argtypes = (wintypes.HANDLE, wintypes.HANDLE)
        assign.restype = wintypes.BOOL
        if not assign(self._require_open(), process_handle):
            error = ctypes.get_last_error()
            raise LocalLlamaError(
                "LOCAL_JOB_ASSIGN_FAILED",
                f"AssignProcessToJobObject failed with Windows error {error}",
            )
        self.assigned = True

    def close(self) -> None:
        if self.closed:
            return
        import ctypes
        from ctypes import wintypes

        close_handle = ctypes.WinDLL("kernel32", use_last_error=True).CloseHandle
        close_handle.argtypes = (wintypes.HANDLE,)
        close_handle.restype = wintypes.BOOL
        if not close_handle(self._require_open()):
            error = ctypes.get_last_error()
            raise LocalLlamaError(
                "LOCAL_JOB_CLOSE_FAILED", f"CloseHandle failed with Windows error {error}"
            )
        self._handle = -1
        self.closed = True


def _new_process_job() -> _UnknownProcessJob | _WindowsProcessJob:
    if os.name != "nt":
        return _UnknownProcessJob()
    return _WindowsProcessJob.create()


def _resume_process(process: Any) -> None:
    """Resume a Windows process only after its configured Job Object owns it."""
    if os.name != "nt":
        return
    import ctypes
    from ctypes import wintypes

    process_handle = getattr(process, "_handle", None)
    if (
        not isinstance(process_handle, int)
        or isinstance(process_handle, bool)
        or process_handle <= 0
    ):
        raise LocalLlamaError("LOCAL_JOB_RESUME_FAILED", "Popen process handle is invalid")
    ntdll = ctypes.WinDLL("ntdll", use_last_error=True)
    resume = ntdll.NtResumeProcess
    resume.argtypes = (wintypes.HANDLE,)
    resume.restype = ctypes.c_long
    status = resume(process_handle)
    if status < 0:
        to_windows_error = ntdll.RtlNtStatusToDosError
        to_windows_error.argtypes = (ctypes.c_long,)
        to_windows_error.restype = wintypes.ULONG
        error = int(to_windows_error(status))
        raise LocalLlamaError(
            "LOCAL_JOB_RESUME_FAILED",
            f"NtResumeProcess failed with Windows error {error}",
        )


def _close_process_job_and_locks(
    process: Any | None,
    job: _UnknownProcessJob | _WindowsProcessJob | Any,
    locks: _ArtifactLocks,
) -> None:
    process_failure: BaseException | None = None
    if process is not None:
        try:
            _stop_process(process)
        except BaseException as exc:
            process_failure = exc
    job_failure: BaseException | None = None
    try:
        job.close()
    except BaseException as exc:
        job_failure = exc
    if process_failure is not None and job_failure is None and process is not None:
        try:
            _stop_process(process)
        except BaseException as exc:
            process_failure = exc
        else:
            process_failure = None
    if process_failure is not None:
        raise process_failure
    if job_failure is not None:
        raise job_failure
    locks.close()


@dataclass(frozen=True)
class _CapabilityRecord:
    process: Any
    config: LocalLlamaLaunchConfig
    artifacts: _VerifiedArtifacts
    locks: _ArtifactLocks
    process_nonce: str
    api_key: str
    base_url: str
    argv: tuple[str, ...]
    argv_digest: str
    binding_id: str
    provider_id: str
    job: Any


class LocalLlamaCleanupOwner:
    """Retained owner for a failed launch whose process or locks need cleanup."""

    def __init__(self, process: Any | None, locks: _ArtifactLocks, job: Any | None = None):
        self.owner_id = secrets.token_hex(16)
        self._process = process
        self._locks = locks
        self._job = job if job is not None else _UnknownProcessJob()
        _FAILED_CLEANUP_OWNERS[self.owner_id] = self

    def close(self) -> None:
        _close_process_job_and_locks(self._process, self._job, self._locks)
        _FAILED_CLEANUP_OWNERS.pop(self.owner_id, None)


def pending_cleanup_owner_ids() -> tuple[str, ...]:
    return tuple(sorted(_FAILED_CLEANUP_OWNERS))


def retry_failed_cleanup(owner_id: str) -> None:
    owner = _FAILED_CLEANUP_OWNERS.get(owner_id)
    if not isinstance(owner, LocalLlamaCleanupOwner):
        raise LocalLlamaError("CLEANUP_OWNER_NOT_FOUND", "retained cleanup owner was not found")
    owner.close()


def _is_real_popen(process: Any) -> bool:
    return isinstance(process, _REAL_POPEN_CLASS)


class LocalLlamaProcessCapability:
    """Memory-only proof tying one verified artifact set to one Popen handle."""

    __slots__ = (
        "_api_key", "_argv", "_argv_digest", "_artifacts", "_base_url", "_binding_id", "_config",
        "_locks", "_process", "_process_nonce", "_provider_id",
        "_job",
    )

    def __init__(self, *args, **kwargs):
        del args, kwargs
        raise LocalLlamaError("LOCAL_CAPABILITY_FORGED", "capability can only be issued by LocalLlamaLauncher")

    @classmethod
    def _issue(
        cls, *, authority: object, config: LocalLlamaLaunchConfig, artifacts: _VerifiedArtifacts,
        process: Any, process_nonce: str, api_key: str, base_url: str,
        argv: tuple[str, ...], locks: _ArtifactLocks, job: Any,
        launch_ticket: object | None = None,
    ) -> "LocalLlamaProcessCapability":
        pending = _PENDING_LAUNCHES.pop(id(process), None)
        expected = (launch_ticket, process, config, artifacts, process_nonce, api_key, base_url, argv, locks, job)
        if (
            cls is not LocalLlamaProcessCapability
            or authority is not _LAUNCH_AUTHORITY
            or not _is_real_popen(process)
            or pending is None
            or pending != expected
        ):
            raise LocalLlamaError("LOCAL_CAPABILITY_FORGED", "capability issuance requires the trusted launcher and a real Popen handle")
        self = object.__new__(cls)
        self._config = config
        self._artifacts = artifacts
        self._process = process
        self._process_nonce = process_nonce
        self._api_key = api_key
        self._base_url = base_url
        self._argv = argv
        self._locks = locks
        self._job = job
        self._argv_digest = _sha256_json(list(argv))
        self._binding_id = _sha256_json({
            "model_sha256": artifacts.model_sha256,
            "runtime_manifest_sha256": artifacts.runtime_manifest_sha256,
            "canonical_paths": artifacts.canonical_paths,
            "argv_digest": self._argv_digest,
            "process_nonce": process_nonce,
        })
        self._provider_id = f"LLAMA_CPP_VERIFIED_LOCAL:{self._binding_id}"
        record = _CapabilityRecord(
            process, config, artifacts, locks, process_nonce, api_key, base_url, argv,
            self._argv_digest, self._binding_id, self._provider_id, job,
        )
        _ISSUED_CAPABILITIES[id(self)] = (self, record)
        return self

    def _issuance_record(self) -> _CapabilityRecord:
        issued = _ISSUED_CAPABILITIES.get(id(self))
        if issued is None or issued[0] is not self or not isinstance(issued[1], _CapabilityRecord):
            raise LocalLlamaError("LOCAL_PROCESS_CAPABILITY_REQUIRED", "capability has no trusted launcher issuance record")
        record = issued[1]
        if (
            self._process is not record.process
            or self._config is not record.config
            or self._artifacts != record.artifacts
            or self._locks is not record.locks
            or self._job is not record.job
            or self._process_nonce != record.process_nonce
            or self._api_key != record.api_key
            or self._base_url != record.base_url
            or self._argv != record.argv
            or self._argv_digest != record.argv_digest
            or self._binding_id != record.binding_id
            or self._provider_id != record.provider_id
            or not _is_real_popen(self._process)
        ):
            raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "capability differs from its immutable issuance record")
        return record

    @property
    def process(self) -> Any:
        return self._process

    @property
    def provider_id(self) -> str:
        return self._provider_id

    @property
    def binding_id(self) -> str:
        return self._binding_id

    @property
    def base_url(self) -> str:
        return self._base_url

    @property
    def model_alias(self) -> str:
        return self._config.model_alias

    @property
    def context_capacity_tokens(self) -> int:
        return self._config.context_capacity_tokens

    @property
    def isolation_status(self) -> Mapping[str, object]:
        record = self._issuance_record()
        return MappingProxyType(
            {
                "process_lifecycle": record.job.platform_status if os.name == "nt" else "UNKNOWN",
                "single_process_limit": record.job.configured if os.name == "nt" else "UNKNOWN",
                "process_memory_limit_bytes": (
                    record.job.memory_limit_bytes if os.name == "nt" else "UNKNOWN"
                ),
                "filesystem_sandbox": "UNKNOWN",
                "network_sandbox": "UNKNOWN",
            }
        )

    def provider_config(self, *, timeout_seconds: float = 60.0) -> LLMProviderConfig:
        try:
            parsed_timeout = float(timeout_seconds)
        except (TypeError, ValueError, OverflowError):
            parsed_timeout = math.nan
        if (
            isinstance(timeout_seconds, bool)
            or not isinstance(timeout_seconds, (int, float))
            or not math.isfinite(parsed_timeout)
            or not 0 < parsed_timeout <= MAX_LOCAL_TIMEOUT_SECONDS
        ):
            raise LocalLlamaError("LOCAL_TIMEOUT_INVALID", "local model timeout must be within (0, 180]")
        return LLMProviderConfig(
            provider_type="openai-compatible",
            base_url=self._base_url,
            quick_model=self.model_alias,
            deep_model=self.model_alias,
            timeout=timeout_seconds,
            max_retries=0,
        )

    def graph_connection(self) -> tuple[str, str, str]:
        """Issue short-lived connection material to the in-process Graph only.

        The API key is never part of a persisted configuration, prompt, or
        evidence record.  Revalidate the launcher issuance before releasing it.
        """
        self._issuance_record()
        if self._process.poll() is not None:
            raise LocalLlamaError("LOCAL_PROCESS_NOT_RUNNING", "verified local process is no longer running")
        return self._base_url, self.model_alias, self._api_key

    def create_budgeted_client(
        self,
        *,
        store: Any,
        grant_id: str,
        max_output_tokens: int = MAX_LOCAL_OUTPUT_TOKENS,
        timeout_seconds: float = 60.0,
        max_response_bytes: int = 2_000_000,
        enforce_budget: bool = True,
        usage_policy_source_config: Any | None = None,
    ) -> Any:
        from aq_next.providers.budgeted import (
            BudgetKind,
            BudgetedModelClient,
            EvidenceOrigin,
            ModelLocation,
            ModelServiceEvidence,
        )

        request_worst_cost = self.context_capacity_tokens
        if usage_policy_source_config is not None:
            grant = store.grant(grant_id)
            if grant.kind is BudgetKind.MODEL and grant.currency == "USER_MODEL_CALL_UNITS":
                request_worst_cost = grant.max_request_cost
        return BudgetedModelClient(
            store=store,
            grant_id=grant_id,
            provider_config=self.provider_config(timeout_seconds=timeout_seconds),
            api_key=self._api_key,
            evidence=ModelServiceEvidence(EvidenceOrigin.VERIFIED_LOCAL_PROCESS, ModelLocation.LOCAL, self.provider_id),
            request_worst_cost=request_worst_cost,
            max_output_tokens=max_output_tokens,
            timeout_seconds=timeout_seconds,
            local_process_capability=self,
            max_response_bytes=max_response_bytes,
            enforce_budget=enforce_budget,
            usage_policy_source_config=usage_policy_source_config,
        )

    def assert_dispatch_binding(self, expected_binding_id: str) -> None:
        record = self._issuance_record()
        if expected_binding_id != record.binding_id:
            raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "local process capability binding changed")
        if self._process.poll() is not None:
            raise LocalLlamaError("LOCAL_PROCESS_NOT_RUNNING", "verified local process is no longer running")
        if _sha256_json(list(self._argv)) != self._argv_digest:
            raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "local process argv binding changed")
        current = _verify_artifacts(self._config)
        if current != self._artifacts:
            raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "verified local artifacts no longer match the process binding")
        if self._process.poll() is not None:
            raise LocalLlamaError("LOCAL_PROCESS_NOT_RUNNING", "verified local process exited during binding verification")
        port = urlparse(record.base_url).port
        if port is None or not _bound_listener_is_ready(record.process, port):
            raise LocalLlamaError("LOCAL_LISTENER_NOT_BOUND", "verified child is no longer listening on its loopback port")

    def close(self) -> None:
        self._issuance_record()
        _close_process_job_and_locks(self._process, self._job, self._locks)
        _ISSUED_CAPABILITIES.pop(id(self), None)

    def __enter__(self) -> "LocalLlamaProcessCapability":
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:  # noqa: ANN001
        try:
            self.close()
        except BaseException as cleanup_error:
            if exc is not None:
                exc.add_note(f"local model cleanup failed and ownership was retained: {cleanup_error}")
                return False
            raise

    def __reduce__(self):
        raise TypeError("local process capabilities cannot be serialized")


def validate_local_process_capability(
    capability: object,
    *,
    base_url: str,
    model: str,
    api_key: str,
    provider_id: str,
) -> tuple[str, int]:
    if type(capability) is not LocalLlamaProcessCapability:
        raise LocalLlamaError("LOCAL_PROCESS_CAPABILITY_REQUIRED", "verified-local evidence requires a launcher-issued capability")
    capability._issuance_record()
    expected_url = capability.base_url.strip().rstrip("/") + "/"
    supplied_url = base_url.strip().rstrip("/") + "/"
    if supplied_url != expected_url or model != capability.model_alias or api_key != capability._api_key:
        raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "endpoint, model, or in-memory key is not bound to the capability")
    if provider_id != capability.provider_id:
        raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "provider evidence is not bound to the capability")
    capability.assert_dispatch_binding(capability.binding_id)
    return capability.binding_id, capability.context_capacity_tokens


class LocalLlamaLauncher:
    """Verify pinned files, start a fixed loopback server, then issue a capability."""

    def launch(self, config: LocalLlamaLaunchConfig) -> LocalLlamaProcessCapability:
        if not isinstance(config, LocalLlamaLaunchConfig):
            raise LocalLlamaError("ARTIFACT_CONFIG_INVALID", "launch requires LocalLlamaLaunchConfig")
        spec = _require_trusted_spec(config)
        artifacts = _verify_artifacts(config)
        if artifacts.executable_sha256 != spec.executable_sha256:
            raise LocalLlamaError("EXECUTABLE_HASH_MISMATCH", "llama-server.exe is not the project-pinned executable")
        locks = _lock_verified_files(config, artifacts)
        process: Any | None = None
        job: Any | None = None
        try:
            job = _new_process_job()
            job.configure(config.process_memory_limit_bytes)
            if _verify_artifacts(config) != artifacts:
                raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "artifacts changed while acquiring process locks")
            port = _pick_loopback_port()
            api_key = secrets.token_urlsafe(32)
            process_nonce = secrets.token_hex(32)
            executable = config.runtime_dir / "llama-server.exe"
            argv = (
                str(executable), "-m", str(config.model_path), "--host", "127.0.0.1", "--port", str(port),
                "-t", str(config.cpu_threads), "-tb", str(config.cpu_threads), "-c", str(config.context_capacity_tokens),
                "-np", "1", "-n", str(MAX_LOCAL_OUTPUT_TOKENS), "-ngl", "0", "--offline", "--no-agent",
                "--no-webui", "--no-ui-mcp-proxy", "--no-context-shift", "--no-warmup", "--timeout", "60",
                "--jinja", "--chat-template-kwargs", json.dumps({"enable_thinking": False}, separators=(",", ":")),
                "--alias", config.model_alias,
            )
            environment = _safe_environment(config.runtime_dir, api_key, process_nonce)
            creation_flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
            if os.name == "nt":
                creation_flags |= _WINDOWS_CREATE_SUSPENDED
            try:
                process = subprocess.Popen(
                    argv,
                    cwd=config.runtime_dir,
                    env=environment,
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.STDOUT,
                    creationflags=creation_flags,
                    close_fds=True,
                    shell=False,
                )
            except OSError as exc:
                raise LocalLlamaError("LOCAL_PROCESS_START_FAILED", "verified llama-server could not be started") from exc
            job.assign(process)
            _resume_process(process)
            base_url = f"http://127.0.0.1:{port}/v1"
            _wait_until_ready(process, base_url, api_key, config.startup_timeout_seconds)
            if _verify_artifacts(config) != artifacts:
                raise LocalLlamaError("LOCAL_PROCESS_BINDING_INVALID", "artifacts changed while llama-server started")
            if process.poll() is not None:
                raise LocalLlamaError("LOCAL_PROCESS_EXITED", "llama-server exited after readiness verification")
            if not _bound_listener_is_ready(process, port):
                raise LocalLlamaError("LOCAL_LISTENER_NOT_BOUND", "verified child stopped listening after readiness verification")
            launch_ticket = object()
            pending = (
                launch_ticket, process, config, artifacts, process_nonce, api_key,
                base_url, argv, locks, job,
            )
            _PENDING_LAUNCHES[id(process)] = pending
            try:
                return LocalLlamaProcessCapability._issue(
                    authority=_LAUNCH_AUTHORITY,
                    config=config,
                    artifacts=artifacts,
                    process=process,
                    process_nonce=process_nonce,
                    api_key=api_key,
                    base_url=base_url,
                    argv=argv,
                    locks=locks,
                    job=job,
                    launch_ticket=launch_ticket,
                )
            finally:
                _PENDING_LAUNCHES.pop(id(process), None)
        except BaseException as original:
            if job is None:
                try:
                    locks.close()
                except BaseException as cleanup_error:
                    owner = LocalLlamaCleanupOwner(process, locks)
                    original.add_note(
                        f"artifact lock cleanup failed; owner {owner.owner_id} retained remaining locks: {cleanup_error}"
                    )
                raise
            try:
                _close_process_job_and_locks(process, job, locks)
            except BaseException as cleanup_error:
                owner = LocalLlamaCleanupOwner(process, locks, job)
                original.add_note(
                    f"local process/job cleanup failed; owner {owner.owner_id} retained cleanup ownership: {cleanup_error}"
                )
            raise


__all__ = [
    "LOCAL_CONTEXT_TOKEN_CAPACITY",
    "MAX_LOCAL_OUTPUT_TOKENS",
    "MAX_LOCAL_TIMEOUT_SECONDS",
    "DEFAULT_LOCAL_PROCESS_MEMORY_LIMIT_BYTES",
    "MAX_LOCAL_PROCESS_MEMORY_LIMIT_BYTES",
    "MIN_LOCAL_PROCESS_MEMORY_LIMIT_BYTES",
    "LocalLlamaError",
    "LocalLlamaLaunchConfig",
    "LocalLlamaLauncher",
    "LocalLlamaProcessCapability",
    "LocalLlamaCleanupOwner",
    "TRUSTED_QWEN3_4B_Q4_K_M",
    "TrustedLocalModelSpec",
    "pending_cleanup_owner_ids",
    "retry_failed_cleanup",
]
