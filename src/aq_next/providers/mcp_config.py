"""Non-secret configuration and DPAPI secret storage for MCP servers.

An MCP server is *declared* here and only here.  The declaration is deliberately
narrow:

* Only ``stdio`` and ``http`` transports exist.
* Only ``READ_ONLY`` servers are representable.  A server that claims write
  authority is refused at configuration time (``MCP_WRITE_SERVER_REFUSED``),
  never silently downgraded.
* ``allowed_tools`` is an *explicit* allow-list.  The host cannot enumerate the
  tools a third-party server will advertise ahead of time, so a fixed
  host-side allow-list constant is logically impossible; the user's saved
  selection is the authority and an empty list enables nothing.
* Secret environment values never touch the plaintext view.  They live in a
  DPAPI envelope written through :class:`ProtectedSecretStore`.

The store keeps the same per-root ``RLock`` discipline as
:class:`aq_next.providers.settings.LLMSettingsStore` so concurrent writers in
one process serialise on the same object.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import json
from pathlib import Path
import re
from threading import RLock
from typing import Mapping

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_commit,
    profile_store_operation,
)
from aq_next.persistence.path_guard import PathGuardError, assert_owned_directory
from aq_next.providers.configured_model import ConfiguredModelError, validate_user_endpoint
from aq_next.providers.openai_compatible import LLMProviderConfig
from aq_next.providers.secret_store import ProtectedSecretStore, atomic_write


SCHEMA = "AQN-MCP-SERVERS/1"
SECRET_SCHEMA = "AQN-MCP-SECRETS/1"
SECRET_FILE_NAME = "mcp-secrets.dpapi"

VALID_TRANSPORTS: tuple[str, ...] = ("stdio", "http")
VALID_NETWORKS: tuple[str, ...] = ("NONE", "PRIVATE", "REMOTE")
VALID_HTTP_AUTH_MODES: tuple[str, ...] = ("NONE", "BEARER", "CUSTOM_HEADER")
READ_ONLY = "READ_ONLY"
_HTTP_HEADER_TOKEN = re.compile(r"^[!#$%&'*+\-.^_`|~0-9A-Za-z]+$")
_HTTP_RESERVED_HEADERS = frozenset({
    "host", "connection", "content-length", "transfer-encoding", "upgrade",
    "keep-alive", "proxy-connection", "proxy-authorization", "proxy-authenticate",
    "te", "trailer", "expect", "content-type", "accept", "accept-encoding",
    "mcp-session-id", "mcp-protocol-version",
})

_LOCKS: dict[str, RLock] = {}
_LOCKS_GUARD = RLock()


class McpConfigError(RuntimeError):
    """A stable, machine-readable MCP configuration failure."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


@dataclass(frozen=True)
class McpServerConfig:
    """Immutable, non-secret declaration of one MCP server."""

    server_id: str
    display_name: str
    transport: str  # "stdio" | "http"
    enabled: bool
    command: str = ""
    args: tuple[str, ...] = ()
    cwd: str = ""
    scope_root: str = ""  # stdio only
    env_keys: tuple[str, ...] = ()
    base_url: str = ""  # http only
    network: str = "NONE"  # NONE | PRIVATE | REMOTE
    http_auth_mode: str = "NONE"  # NONE | BEARER | CUSTOM_HEADER
    http_auth_header: str = ""  # CUSTOM_HEADER only; bearer uses Authorization
    http_credential_ref: str = ""  # non-secret reference into the DPAPI envelope
    classification: str = READ_ONLY  # only READ_ONLY is representable
    allowed_tools: tuple[str, ...] = ()
    timeout_seconds: int = 10
    max_output_bytes: int = 65536
    tool_result_max_bytes: int = 8192
    max_calls_per_run: int = 6


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_limits(config: McpServerConfig) -> None:
    if not _is_int(config.timeout_seconds) or not 1 <= config.timeout_seconds <= 30:
        raise McpConfigError("MCP_LIMIT_INVALID", "timeout_seconds must be within [1, 30]")
    if not _is_int(config.max_output_bytes) or not 1024 <= config.max_output_bytes <= 1024 * 1024:
        raise McpConfigError("MCP_LIMIT_INVALID", "max_output_bytes must be within [1024, 1048576]")
    if not _is_int(config.tool_result_max_bytes) or not 1 <= config.tool_result_max_bytes <= 64 * 1024:
        raise McpConfigError("MCP_LIMIT_INVALID", "tool_result_max_bytes must be within [1, 65536]")
    if not _is_int(config.max_calls_per_run) or not 1 <= config.max_calls_per_run <= 16:
        raise McpConfigError("MCP_LIMIT_INVALID", "max_calls_per_run must be within [1, 16]")


def _validate_http(config: McpServerConfig) -> None:
    if config.network == "NONE":
        raise McpConfigError(
            "MCP_ENDPOINT_NOT_ALLOWED", "http transport requires a network scope of PRIVATE or REMOTE"
        )
    # Reuse the model-endpoint security semantics rather than inventing a
    # second, divergent URL policy: REMOTE must be HTTPS, PRIVATE must be HTTP
    # on a loopback/private host.
    deployment = "USER_CONFIGURED_LOCAL" if config.network == "PRIVATE" else "USER_CONFIGURED_REMOTE"
    try:
        probe = LLMProviderConfig(
            provider_type="openai-compatible",
            base_url=config.base_url,
            quick_model="mcp",
            deep_model="mcp",
            deployment=deployment,
        )
        validate_user_endpoint(probe)
    except (ConfiguredModelError, ValueError) as exc:
        raise McpConfigError("MCP_ENDPOINT_NOT_ALLOWED", str(exc)) from exc


def _validate_http_auth(config: McpServerConfig) -> None:
    mode = config.http_auth_mode
    header = config.http_auth_header
    reference = config.http_credential_ref
    if type(mode) is not str or type(header) is not str or type(reference) is not str:
        raise McpConfigError("MCP_HTTP_AUTH_CONFIG_INVALID", "authentication metadata must be text")
    expected_reference = f"mcp-http-auth-{config.server_id}"
    if mode not in VALID_HTTP_AUTH_MODES:
        raise McpConfigError("MCP_HTTP_AUTH_MODE_INVALID", "unsupported HTTP authentication mode")
    if reference and reference != expected_reference:
        raise McpConfigError("MCP_HTTP_CREDENTIAL_REF_INVALID", "credential reference must be profile-local")
    if mode == "NONE":
        if header:
            raise McpConfigError("MCP_HTTP_AUTH_HEADER_INVALID", "no-auth mode does not use an auth header")
        return
    if reference not in {"", expected_reference}:
        raise McpConfigError("MCP_HTTP_CREDENTIAL_REF_INVALID", "credential reference must be profile-local")
    if mode == "BEARER":
        if header != "Authorization":
            raise McpConfigError("MCP_HTTP_AUTH_HEADER_INVALID", "Bearer authentication uses Authorization")
        return
    if (
        not isinstance(header, str)
        or len(header) > 128
        or not _HTTP_HEADER_TOKEN.fullmatch(header)
        or header.casefold() in _HTTP_RESERVED_HEADERS
    ):
        raise McpConfigError("MCP_HTTP_AUTH_HEADER_INVALID", "header name is invalid or reserved")


def _validate_stdio(config: McpServerConfig) -> None:
    if not config.command:
        raise McpConfigError("MCP_COMMAND_REQUIRED", "stdio transport requires a command")
    if not Path(config.command).is_absolute():
        raise McpConfigError("MCP_COMMAND_NOT_ABSOLUTE", "stdio command must be an absolute path")
    if not config.scope_root:
        raise McpConfigError("MCP_SCOPE_REQUIRED", "stdio transport requires a scope_root")
    scope = Path(config.scope_root)
    if not scope.is_absolute():
        raise McpConfigError("MCP_SCOPE_INVALID", "scope_root must be absolute")
    try:
        assert_owned_directory(scope)
    except PathGuardError as exc:
        raise McpConfigError("MCP_SCOPE_INVALID", str(exc)) from exc
    if not config.cwd:
        raise McpConfigError("MCP_CWD_REQUIRED", "stdio transport requires a cwd")
    cwd = Path(config.cwd)
    if not cwd.is_absolute():
        raise McpConfigError("MCP_CWD_NOT_ABSOLUTE", "cwd must be absolute")
    try:
        assert_owned_directory(cwd)
    except PathGuardError as exc:
        raise McpConfigError("MCP_CWD_INVALID", str(exc)) from exc
    try:
        cwd.resolve().relative_to(scope.resolve())
    except ValueError as exc:
        raise McpConfigError("MCP_CWD_OUTSIDE_SCOPE", "cwd must live inside scope_root") from exc


def validate_server_config(config: McpServerConfig) -> McpServerConfig:
    """Fail-closed validation returning the config unchanged on success."""
    if not isinstance(config, McpServerConfig):
        raise McpConfigError("MCP_CONFIG_INVALID", "expected McpServerConfig")
    if not config.server_id or not isinstance(config.server_id, str):
        raise McpConfigError("MCP_SERVER_ID_INVALID", "server_id is required")
    if config.transport not in VALID_TRANSPORTS:
        raise McpConfigError("MCP_TRANSPORT_INVALID", f"unsupported transport {config.transport!r}")
    if config.classification != READ_ONLY:
        raise McpConfigError(
            "MCP_WRITE_SERVER_REFUSED", "only READ_ONLY MCP servers may be configured"
        )
    if config.network not in VALID_NETWORKS:
        raise McpConfigError("MCP_NETWORK_INVALID", f"unsupported network {config.network!r}")
    if any("\0" in str(arg) for arg in config.args):
        raise McpConfigError("MCP_ARGUMENT_INVALID", "arguments must not contain NUL")
    if any("\0" in str(key) for key in config.env_keys):
        raise McpConfigError("MCP_ENV_KEY_INVALID", "environment keys must not contain NUL")
    _validate_limits(config)
    if config.transport == "http":
        _validate_http(config)
        _validate_http_auth(config)
    else:
        if (
            config.http_auth_mode != "NONE"
            or config.http_auth_header
            or config.http_credential_ref
        ):
            raise McpConfigError("MCP_HTTP_AUTH_TRANSPORT_INVALID", "HTTP authentication settings require HTTP transport")
        _validate_stdio(config)
    return config


def _config_from_dict(item: Mapping[str, object]) -> McpServerConfig:
    return McpServerConfig(
        server_id=str(item["server_id"]),
        display_name=str(item.get("display_name", "")),
        transport=str(item["transport"]),
        enabled=bool(item.get("enabled", False)),
        command=str(item.get("command", "")),
        args=tuple(str(arg) for arg in item.get("args", [])),  # type: ignore[arg-type]
        cwd=str(item.get("cwd", "")),
        scope_root=str(item.get("scope_root", "")),
        env_keys=tuple(str(key) for key in item.get("env_keys", [])),  # type: ignore[arg-type]
        base_url=str(item.get("base_url", "")),
        network=str(item.get("network", "NONE")),
        http_auth_mode=str(item.get("http_auth_mode", "NONE")),
        http_auth_header=str(item.get("http_auth_header", "")),
        http_credential_ref=str(item.get("http_credential_ref", "")),
        classification=str(item.get("classification", READ_ONLY)),
        allowed_tools=tuple(str(tool) for tool in item.get("allowed_tools", [])),  # type: ignore[arg-type]
        timeout_seconds=int(item.get("timeout_seconds", 10)),  # type: ignore[arg-type]
        max_output_bytes=int(item.get("max_output_bytes", 65536)),  # type: ignore[arg-type]
        tool_result_max_bytes=int(item.get("tool_result_max_bytes", 8192)),  # type: ignore[arg-type]
        max_calls_per_run=int(item.get("max_calls_per_run", 6)),  # type: ignore[arg-type]
    )


class McpServerConfigStore:
    """Per-root MCP server registry: non-secret view plus DPAPI secrets."""

    def __init__(self, root: str | Path, *, profile_lease: ProfileLease):
        if type(profile_lease) is not ProfileLease:
            raise McpConfigError("PROFILE_LEASE_REQUIRED", "a live profile lease is required")
        self._profile_lease = profile_lease
        self.root = Path(root)
        self._profile_store_target = bind_profile_store_target(
            profile_lease, self.root / "mcp-servers.json",
        )
        self.config_path = self._profile_store_target
        self.secret_store = ProtectedSecretStore(
            self.root, file_name=SECRET_FILE_NAME, profile_lease=profile_lease,
        )
        self.secrets_path = self.secret_store.path
        with _LOCKS_GUARD:
            self._lock = _LOCKS.setdefault(str(self.root.resolve()).casefold(), RLock())

    # -- non-secret view -------------------------------------------------
    def _load(self) -> dict[str, McpServerConfig]:
        if not self.config_path.exists():
            return {}
        try:
            raw = json.loads(self.config_path.read_text(encoding="utf-8"))
        except (ValueError, OSError) as exc:
            raise McpConfigError("MCP_STORE_INVALID", "mcp-servers.json is not valid JSON") from exc
        if not isinstance(raw, dict) or raw.get("schema") != SCHEMA or not isinstance(raw.get("servers"), list):
            raise McpConfigError("MCP_STORE_INVALID", "mcp-servers.json schema mismatch")
        servers: dict[str, McpServerConfig] = {}
        for item in raw["servers"]:
            if not isinstance(item, dict) or "server_id" not in item or "transport" not in item:
                raise McpConfigError("MCP_STORE_INVALID", "server entry is incomplete")
            config = _config_from_dict(item)
            servers[config.server_id] = config
        return servers

    @profile_store_commit
    def save(self, config: McpServerConfig) -> McpServerConfig:
        validate_server_config(config)
        with self._lock:
            servers = self._load()
            servers[config.server_id] = config
            payload = {
                "schema": SCHEMA,
                "servers": [asdict(servers[key]) for key in sorted(servers)],
            }
            atomic_write(
                self.config_path,
                json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
                profile_lease=self._profile_lease,
            )
            return config

    @profile_store_operation
    def list(self) -> tuple[McpServerConfig, ...]:
        with self._lock:
            servers = self._load()
            return tuple(servers[key] for key in sorted(servers))

    @profile_store_operation
    def get(self, server_id: str) -> McpServerConfig | None:
        with self._lock:
            return self._load().get(server_id)

    @profile_store_commit
    def remove(self, server_id: str) -> None:
        with self._lock:
            servers = self._load()
            servers.pop(server_id, None)
            payload = {
                "schema": SCHEMA,
                "servers": [asdict(servers[key]) for key in sorted(servers)],
            }
            atomic_write(
                self.config_path,
                json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
                profile_lease=self._profile_lease,
            )
            blob = self._read_secrets()
            if server_id in blob:
                blob.pop(server_id, None)
                self._write_secrets(blob)

    # -- DPAPI secrets ---------------------------------------------------
    def _read_secrets(self) -> dict[str, dict[str, str]]:
        if not self.secret_store.path.exists():
            return {}
        raw = self.secret_store.read()
        if not raw:
            return {}
        try:
            envelope = json.loads(raw)
            if envelope.get("schema") != SECRET_SCHEMA or not isinstance(envelope.get("servers"), dict):
                raise ValueError()
            servers = envelope["servers"]
            return {
                str(server_id): {str(key): str(value) for key, value in values.items()}
                for server_id, values in servers.items()
                if isinstance(values, dict)
            }
        except (ValueError, TypeError, KeyError) as exc:
            raise McpConfigError("MCP_SECRET_STORAGE_INVALID", "secret envelope is invalid") from exc

    def _write_secrets(self, blob: dict[str, dict[str, str]]) -> None:
        self.secret_store.save(
            json.dumps({"schema": SECRET_SCHEMA, "servers": blob}, ensure_ascii=False)
        )

    @profile_store_operation
    def secrets_for(self, server_id: str) -> dict[str, str]:
        with self._lock:
            return dict(self._read_secrets().get(server_id, {}))

    @profile_store_commit
    def set_secrets(self, server_id: str, mapping: Mapping[str, str]) -> None:
        if not server_id:
            raise McpConfigError("MCP_SERVER_ID_INVALID", "server_id is required")
        cleaned = {str(key): str(value) for key, value in dict(mapping).items()}
        with self._lock:
            blob = self._read_secrets()
            blob[server_id] = cleaned
            self._write_secrets(blob)


__all__ = [
    "McpConfigError",
    "McpServerConfig",
    "McpServerConfigStore",
    "SCHEMA",
    "SECRET_SCHEMA",
    "SECRET_FILE_NAME",
    "VALID_NETWORKS",
    "VALID_TRANSPORTS",
    "READ_ONLY",
    "validate_server_config",
]
