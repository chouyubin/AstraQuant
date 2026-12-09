"""User-triggered MCP configuration, discovery, invocation, and research sources.

The adapter is intentionally a thin Workbench boundary over the existing MCP
config store and ToolRegistry.  Nothing is discovered or invoked by
construction, listing, or Settings refresh.  Stdio still goes through the
existing AppContainer client; this module never starts a fallback process.
"""

from __future__ import annotations

import base64
import binascii
from contextlib import closing
from dataclasses import asdict, replace
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import sqlite3
import time
from typing import Any, Mapping
import uuid

from aq_next.persistence.profile_lease import (
    ProfileLease,
    bind_profile_store_target,
    profile_store_sqlite_commit,
    profile_store_sqlite_operation,
)
from aq_next.providers.mcp_client import McpClientError, _contains_mcp_secret, _redact_mcp_value
from aq_next.providers.mcp_config import (
    McpConfigError,
    McpServerConfig,
    McpServerConfigStore,
    validate_server_config,
)
from aq_next.providers.mcp_registry import ToolRegistry, forbidden_token
from aq_next.sandbox_action_policy import external_evidence


MCP_ACTIONS = frozenset({
    "mcp_list", "mcp_save", "mcp_disable", "mcp_discover",
    "mcp_save_allowed_tools", "mcp_stdio_approval_preview", "mcp_stdio_approve",
    "mcp_run", "mcp_save_source", "mcp_list_sources", "mcp_get_source",
})
MAX_ARGUMENT_BYTES = 16 * 1024
MAX_DISCOVERED_TOOLS = 64
MAX_SCHEMA_BYTES = 8 * 1024
MAX_DISCOVERY_BYTES = 64 * 1024
MAX_SOURCE_PAGE_SIZE = 256
MAX_SOURCE_LIST = MAX_SOURCE_PAGE_SIZE
MAX_SERVERS = 64
MAX_PENDING_SOURCE_TOKENS = 32
MAX_PENDING_APPROVALS = 32
DISCOVERY_TTL_SECONDS = 300
APPROVAL_TTL_SECONDS = 300
_SERVER_ID = re.compile(r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,47}$")
_ENV_KEY = re.compile(r"^[A-Z_][A-Z0-9_]{0,63}$")
_SENSITIVE_ARG_TOKENS = (
    "account", "ledger", "order", "position", "cash", "balance", "trade",
    "credential", "password", "secret", "token", "apikey", "authorization",
    "broker", "portfolio",
)


def _canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _json_bytes(value: Any) -> bytes:
    return _canonical(value).encode("utf-8")


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _authority_fingerprint(config: McpServerConfig) -> str:
    public = asdict(config)
    for key in ("display_name", "enabled", "allowed_tools"):
        public.pop(key, None)
    return hashlib.sha256(_json_bytes(public)).hexdigest()


def _reason_code(exc: BaseException) -> str:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{1,95}", code):
        return code
    if isinstance(exc, ValueError):
        message = str(exc)
        if re.fullmatch(r"[A-Z][A-Z0-9_]{1,95}", message):
            return message
    return "MCP_CONNECTION_FAILED"


def _public_config(config: McpServerConfig) -> dict[str, Any]:
    value = asdict(config)
    for key in ("args", "env_keys", "allowed_tools"):
        value[key] = list(value[key])
    # This DTO contains environment variable names only. Secret values are
    # available solely inside the existing DPAPI-backed client factory.
    return value


def _strict_string(value: Any, code: str, maximum: int, *, allow_empty: bool = True) -> str:
    if type(value) is not str or len(value) > maximum or (not allow_empty and not value.strip()):
        raise ValueError(code)
    if "\x00" in value:
        raise ValueError(code)
    return value


def _sensitive_key(key: str) -> bool:
    normalized = "".join(char for char in key.casefold() if char.isalnum())
    return any(token in normalized for token in _SENSITIVE_ARG_TOKENS)


def _validate_arguments(arguments: Any) -> dict[str, Any]:
    if type(arguments) is not dict:
        raise ValueError("MCP_ARGUMENTS_INVALID")
    stack: list[Any] = [arguments]
    while stack:
        current = stack.pop()
        if isinstance(current, dict):
            for key, value in current.items():
                if type(key) is not str or _sensitive_key(key):
                    raise ValueError("MCP_SENSITIVE_ARGUMENT_REFUSED")
                stack.append(value)
        elif isinstance(current, list):
            stack.extend(current)
    try:
        encoded = _json_bytes(arguments)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError("MCP_ARGUMENTS_INVALID") from exc
    if len(encoded) > MAX_ARGUMENT_BYTES:
        raise ValueError("MCP_ARGUMENTS_TOO_LARGE")
    return json.loads(encoded.decode("utf-8"))


class McpSourceStore:
    """Small, append-only profile store for explicitly saved MCP outputs."""

    def __init__(self, profile: Path, *, profile_lease: ProfileLease) -> None:
        if type(profile_lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        profile = Path(profile).expanduser().absolute().resolve(strict=True)
        self._profile_lease = profile_lease
        self._profile_store_target = bind_profile_store_target(
            profile_lease,
            profile / "mcp-research-sources.sqlite3",
            profile_root=profile,
        )
        self.path = self._profile_store_target

    def _connect(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        db = sqlite3.connect(self.path)
        try:
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    def _connect_readonly(self) -> sqlite3.Connection:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            raise FileNotFoundError(self.path)
        db = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            db.execute("PRAGMA query_only=ON")
            self._profile_lease.assert_store_path(self.path)
        except BaseException:
            db.close()
            raise
        return db

    @profile_store_sqlite_commit
    def _ensure(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._profile_lease.assert_store_path(self.path)
        with closing(self._connect()) as db:
            db.execute("PRAGMA journal_mode=WAL")
            db.execute(
                "CREATE TABLE IF NOT EXISTS mcp_sources ("
                "source_id TEXT PRIMARY KEY, payload TEXT NOT NULL, payload_hash TEXT NOT NULL, "
                "created_at TEXT NOT NULL)"
            )
            db.commit()

    @profile_store_sqlite_commit
    def put(self, source: Mapping[str, Any]) -> dict[str, Any]:
        self._ensure()
        payload = _canonical(dict(source))
        payload_hash = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        with closing(self._connect()) as db:
            db.execute("BEGIN IMMEDIATE")
            db.execute(
                "INSERT INTO mcp_sources(source_id,payload,payload_hash,created_at) VALUES(?,?,?,?)",
                (source["source_id"], payload, payload_hash, source["created_at"]),
            )
            db.commit()
        return dict(source)

    def _cursor_scope(self) -> str:
        root = Path(self._profile_lease.profile_root).resolve(strict=True)
        scope = os.path.normcase(os.path.normpath(str(root)))
        return hashlib.sha256(scope.encode("utf-8")).hexdigest()

    def _encode_cursor(self, *, created_at: str, source_id: str) -> str:
        payload = {
            "created_at": created_at,
            "profile_scope": self._cursor_scope(),
            "source_id": source_id,
            "version": 1,
        }
        return base64.urlsafe_b64encode(_json_bytes(payload)).decode("ascii").rstrip("=")

    def _decode_cursor(self, cursor: str) -> tuple[str, str]:
        invalid = ValueError("MCP_SOURCE_CURSOR_INVALID")
        if type(cursor) is not str or not 1 <= len(cursor) <= 2048:
            raise invalid
        if re.fullmatch(r"[A-Za-z0-9_-]+", cursor) is None:
            raise invalid
        try:
            padded = cursor + "=" * (-len(cursor) % 4)
            raw = base64.b64decode(padded, altchars=b"-_", validate=True)

            def reject_duplicate_keys(pairs):
                result = {}
                for key, value in pairs:
                    if key in result:
                        raise ValueError("duplicate key")
                    result[key] = value
                return result

            payload = json.loads(raw.decode("utf-8"), object_pairs_hook=reject_duplicate_keys)
        except (UnicodeDecodeError, json.JSONDecodeError, binascii.Error, ValueError) as exc:
            raise invalid from exc
        if type(payload) is not dict or set(payload) != {
            "created_at", "profile_scope", "source_id", "version",
        }:
            raise invalid
        if (
            type(payload["version"]) is not int
            or payload["version"] != 1
            or type(payload["created_at"]) is not str
            or not 1 <= len(payload["created_at"]) <= 128
            or "\x00" in payload["created_at"]
            or type(payload["source_id"]) is not str
            or re.fullmatch(r"mcp-src-[0-9a-f]{32}", payload["source_id"]) is None
            or type(payload["profile_scope"]) is not str
            or re.fullmatch(r"[0-9a-f]{64}", payload["profile_scope"]) is None
            or payload["profile_scope"] != self._cursor_scope()
            or base64.urlsafe_b64encode(_json_bytes(payload)).decode("ascii").rstrip("=") != cursor
        ):
            raise invalid
        return payload["created_at"], payload["source_id"]

    @profile_store_sqlite_operation
    def list(self, *, limit: int = MAX_SOURCE_LIST) -> tuple[dict[str, Any], ...]:
        return self._list_page(limit=limit, cursor=None)[0]

    @profile_store_sqlite_operation
    def list_page(
        self, *, limit: int = MAX_SOURCE_PAGE_SIZE, cursor: str | None = None,
    ) -> tuple[tuple[dict[str, Any], ...], str | None]:
        return self._list_page(limit=limit, cursor=cursor)

    def _list_page(
        self, *, limit: int, cursor: str | None,
    ) -> tuple[tuple[dict[str, Any], ...], str | None]:
        if type(limit) is not int or not 1 <= limit <= MAX_SOURCE_PAGE_SIZE:
            raise ValueError("MCP_SOURCE_LIMIT_INVALID")
        boundary = None if cursor is None else self._decode_cursor(cursor)
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return (), None
        with closing(self._connect_readonly()) as db:
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mcp_sources'"
            ).fetchone() is None:
                return (), None
            if boundary is None:
                rows = db.execute(
                    "SELECT source_id,created_at,payload,payload_hash FROM mcp_sources "
                    "ORDER BY created_at DESC, source_id DESC LIMIT ?",
                    (limit + 1,),
                ).fetchall()
            else:
                created_at, source_id = boundary
                rows = db.execute(
                    "SELECT source_id,created_at,payload,payload_hash FROM mcp_sources "
                    "WHERE created_at < ? OR (created_at = ? AND source_id < ?) "
                    "ORDER BY created_at DESC, source_id DESC LIMIT ?",
                    (created_at, created_at, source_id, limit + 1),
                ).fetchall()
        has_more = len(rows) > limit
        selected = rows[:limit]
        summaries = []
        for row_source_id, row_created_at, payload, expected in selected:
            if hashlib.sha256(payload.encode("utf-8")).hexdigest() != expected:
                raise ValueError("MCP_SOURCE_INTEGRITY_FAILED")
            item = json.loads(payload)
            if item.get("source_id") != row_source_id or item.get("created_at") != row_created_at:
                raise ValueError("MCP_SOURCE_INTEGRITY_FAILED")
            summaries.append({
                key: item[key] for key in (
                    "source_id", "server_id", "tool_name", "result_digest",
                    "result_bytes", "created_at", "unverified", "paper_data_eligible",
                )
            })
        next_cursor = None
        if has_more:
            last = selected[-1]
            next_cursor = self._encode_cursor(created_at=last[1], source_id=last[0])
        return tuple(summaries), next_cursor

    @profile_store_sqlite_operation
    def get(self, source_id: str) -> dict[str, Any] | None:
        self._profile_lease.assert_store_path(self.path)
        if not self.path.is_file():
            return None
        with closing(self._connect_readonly()) as db:
            if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='mcp_sources'"
            ).fetchone() is None:
                return None
            row = db.execute(
                "SELECT payload,payload_hash FROM mcp_sources WHERE source_id=?", (source_id,)
            ).fetchone()
        if row is None:
            return None
        payload, expected = row
        if hashlib.sha256(payload.encode("utf-8")).hexdigest() != expected:
            raise ValueError("MCP_SOURCE_INTEGRITY_FAILED")
        return json.loads(payload)


class McpDataWorkbench:
    """Explicit user-action adapter for one exact ProfileLease."""

    def __init__(
        self,
        profile: Path,
        profile_lease: ProfileLease,
        *,
        registry_factory=None,
    ) -> None:
        if type(profile_lease) is not ProfileLease:
            raise ValueError("PROFILE_LEASE_REQUIRED")
        profile_lease.assert_owner()
        self.profile = Path(profile).expanduser().absolute().resolve(strict=True)
        if self.profile != profile_lease.profile_root.resolve():
            raise ValueError("PROFILE_LEASE_PROFILE_MISMATCH")
        self._profile_lease = profile_lease
        self._store = McpServerConfigStore(self.profile, profile_lease=profile_lease)
        self._source_store = McpSourceStore(self.profile, profile_lease=profile_lease)
        self._registry_factory = registry_factory
        self._registry_instance = None
        self._discoveries: dict[str, tuple[str, float, tuple[Any, ...]]] = {}
        self._approval_previews: dict[str, tuple[str, str, float]] = {}
        self._stdio_approvals: dict[str, tuple[str, str]] = {}
        self._source_tokens: dict[str, tuple[dict[str, Any], float]] = {}
        self._calls_by_server: dict[str, int] = {}

    def _registry(self) -> ToolRegistry:
        if self._registry_instance is None:
            if self._registry_factory is None:
                self._registry_instance = ToolRegistry(store=self._store)
            else:
                self._registry_instance = self._registry_factory(self._store)
        return self._registry_instance

    @staticmethod
    def _expect(
        payload: Any, keys: set[str], *, optional_keys: set[str] | frozenset[str] = frozenset(),
    ) -> dict[str, Any]:
        if (
            type(payload) is not dict
            or not keys <= set(payload)
            or not set(payload) <= keys | set(optional_keys)
        ):
            raise ValueError("MCP_REQUEST_INVALID")
        return payload

    def execute(self, action: str, payload: Mapping[str, Any]) -> dict[str, Any]:
        if action not in MCP_ACTIONS:
            raise ValueError("MCP_ACTION_INVALID")
        if action == "mcp_list":
            self._expect(payload, set())
            servers = self._store.list()
            if len(servers) > MAX_SERVERS:
                raise ValueError("MCP_SERVER_LIMIT_EXCEEDED")
            response = {"servers": [_public_config(item) for item in servers]}
            if len(_json_bytes(response)) > 256 * 1024:
                raise ValueError("MCP_CONFIG_LIST_TOO_LARGE")
            return response
        if action == "mcp_save":
            return self._save(payload)
        if action == "mcp_disable":
            return self._disable(payload)
        if action == "mcp_discover":
            return self._discover(payload)
        if action == "mcp_save_allowed_tools":
            return self._save_allowed_tools(payload)
        if action == "mcp_stdio_approval_preview":
            return self._stdio_approval_preview(payload)
        if action == "mcp_stdio_approve":
            return self._stdio_approve(payload)
        if action == "mcp_run":
            return self._run(payload)
        if action == "mcp_save_source":
            return self._save_source(payload)
        if action == "mcp_list_sources":
            return self._list_sources(payload)
        return self._get_source(payload)

    def _save(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        if type(payload) is dict and set(payload) == {"config", "secret_values"}:
            request = {**payload, "clear_secret": False}
        else:
            request = self._expect(payload, {"config", "secret_values", "clear_secret"})
        raw = request["config"]
        secrets_value = request["secret_values"]
        clear_secret = request["clear_secret"]
        if type(raw) is not dict or type(secrets_value) is not dict or type(clear_secret) is not bool:
            raise ValueError("MCP_CONFIG_INVALID")
        allowed_fields = {
            "server_id", "display_name", "transport", "enabled", "command", "args",
            "cwd", "scope_root", "env_keys", "base_url", "network", "timeout_seconds",
            "max_output_bytes", "tool_result_max_bytes", "max_calls_per_run", "classification",
            "http_auth_mode", "http_auth_header",
            # The form submits an empty placeholder; persisted authority is
            # assigned only by mcp_save_allowed_tools after discovery.
            "allowed_tools",
        }
        if set(raw) - allowed_fields:
            raise ValueError("MCP_CONFIG_INVALID")
        requested_allowed = raw.get("allowed_tools", [])
        if type(requested_allowed) is not list or requested_allowed:
            raise ValueError("MCP_TOOL_ALLOWLIST_REQUIRES_DISCOVERY")
        server_id = _strict_string(raw.get("server_id"), "MCP_SERVER_ID_INVALID", 48, allow_empty=False)
        if not _SERVER_ID.fullmatch(server_id):
            raise ValueError("MCP_SERVER_ID_INVALID")
        previous = self._store.get(server_id)
        display_name = _strict_string(raw.get("display_name", server_id), "MCP_DISPLAY_NAME_INVALID", 96, allow_empty=False)
        transport = raw.get("transport")
        if transport not in {"http", "stdio"}:
            raise ValueError("MCP_TRANSPORT_INVALID")
        if raw.get("classification", "READ_ONLY") != "READ_ONLY":
            raise ValueError("MCP_WRITE_SERVER_REFUSED")
        enabled = raw.get("enabled", True)
        if type(enabled) is not bool:
            raise ValueError("MCP_CONFIG_INVALID")
        args = raw.get("args", [])
        env_keys = raw.get("env_keys", [])
        if type(args) is not list or len(args) > 32:
            raise ValueError("MCP_ARGUMENT_INVALID")
        args = tuple(_strict_string(item, "MCP_ARGUMENT_INVALID", 512) for item in args)
        if type(env_keys) is not list or len(env_keys) > 16:
            raise ValueError("MCP_ENV_KEY_INVALID")
        env_keys = tuple(_strict_string(item, "MCP_ENV_KEY_INVALID", 64, allow_empty=False) for item in env_keys)
        if len(set(env_keys)) != len(env_keys) or any(not _ENV_KEY.fullmatch(key) for key in env_keys):
            raise ValueError("MCP_ENV_KEY_INVALID")
        if transport == "http" and env_keys:
            raise ValueError("MCP_HTTP_CREDENTIALS_UNSUPPORTED")
        http_auth_mode = raw.get("http_auth_mode", "NONE") if transport == "http" else "NONE"
        if type(http_auth_mode) is not str:
            raise ValueError("MCP_HTTP_AUTH_MODE_INVALID")
        requested_http_header = raw.get("http_auth_header", "") if transport == "http" else ""
        http_auth_header = _strict_string(
            requested_http_header, "MCP_HTTP_AUTH_HEADER_INVALID", 128,
        )
        if transport == "http":
            if http_auth_mode == "BEARER":
                if http_auth_header not in {"", "Authorization"}:
                    raise ValueError("MCP_HTTP_AUTH_HEADER_INVALID")
                http_auth_header = "Authorization"
            elif http_auth_mode == "CUSTOM_HEADER":
                http_auth_header = _strict_string(
                    http_auth_header, "MCP_HTTP_AUTH_HEADER_INVALID", 128, allow_empty=False,
                )
            elif http_auth_mode == "NONE":
                if http_auth_header:
                    raise ValueError("MCP_HTTP_AUTH_HEADER_INVALID")
                http_auth_header = ""
            else:
                raise ValueError("MCP_HTTP_AUTH_MODE_INVALID")
            if clear_secret:
                http_credential_ref = ""
            elif http_auth_mode != "NONE":
                expected_ref = f"mcp-http-auth-{server_id}"
                has_saved_ref = bool(
                    previous is not None
                    and previous.transport == "http"
                    and previous.http_credential_ref == expected_ref
                )
                has_new_secret = expected_ref in secrets_value and bool(secrets_value[expected_ref])
                http_credential_ref = expected_ref if has_saved_ref or has_new_secret else ""
            else:
                http_credential_ref = (
                    previous.http_credential_ref
                    if previous is not None and previous.transport == "http" and not clear_secret
                    else ""
                )
        else:
            if clear_secret:
                raise ValueError("MCP_SECRET_CLEAR_HTTP_ONLY")
            http_auth_header = ""
            http_credential_ref = ""

        if any(type(value) is not str or len(value) > 8192 or "\x00" in value for value in secrets_value.values()):
            raise ValueError("MCP_SECRET_VALUE_INVALID")
        if transport == "http":
            credential_ref = f"mcp-http-auth-{server_id}"
            if set(secrets_value) - {credential_ref}:
                raise ValueError("MCP_SECRET_KEY_INVALID")
            secret_values = {key: value for key, value in secrets_value.items() if value}
            if secret_values:
                value = secret_values[credential_ref]
                if (
                    http_auth_mode == "NONE" or clear_secret
                    or any(ord(char) < 0x20 or ord(char) > 0x7E for char in value)
                ):
                    raise ValueError("MCP_HTTP_CREDENTIAL_INVALID")
                if http_auth_mode == "BEARER" and re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", value) is None:
                    raise ValueError("MCP_HTTP_CREDENTIAL_INVALID")
            if clear_secret and secret_values:
                raise ValueError("MCP_SECRET_CLEAR_ROTATE_CONFLICT")
            if http_auth_mode != "NONE" and not http_credential_ref:
                if not clear_secret:
                    raise ValueError("MCP_HTTP_CREDENTIAL_REQUIRED")
        else:
            if set(secrets_value) - set(env_keys):
                raise ValueError("MCP_SECRET_KEY_INVALID")
            secret_values = {key: value for key, value in secrets_value.items() if value}
            if secret_values and set(secret_values) != set(env_keys):
                raise ValueError("MCP_SECRET_VALUES_REQUIRED")

        config = McpServerConfig(
            server_id=server_id,
            display_name=display_name,
            transport=transport,
            enabled=enabled,
            command=_strict_string(raw.get("command", ""), "MCP_CONFIG_INVALID", 1024),
            args=args,
            cwd=_strict_string(raw.get("cwd", ""), "MCP_CONFIG_INVALID", 1024),
            scope_root=_strict_string(raw.get("scope_root", ""), "MCP_CONFIG_INVALID", 1024),
            env_keys=env_keys,
            base_url=_strict_string(raw.get("base_url", ""), "MCP_CONFIG_INVALID", 2048),
            network=_strict_string(raw.get("network", "NONE"), "MCP_NETWORK_INVALID", 16),
            http_auth_mode=http_auth_mode,
            http_auth_header=http_auth_header,
            http_credential_ref=http_credential_ref,
            classification="READ_ONLY",
            allowed_tools=(),
            timeout_seconds=raw.get("timeout_seconds", 10),
            max_output_bytes=raw.get("max_output_bytes", 65536),
            tool_result_max_bytes=raw.get("tool_result_max_bytes", 8192),
            max_calls_per_run=raw.get("max_calls_per_run", 6),
        )
        try:
            validate_server_config(config)
        except McpConfigError as exc:
            raise ValueError(exc.code) from None
        if previous is None and len(self._store.list()) >= MAX_SERVERS:
            raise ValueError("MCP_SERVER_LIMIT_REACHED")
        env_keys_changed = (
            transport == "stdio"
            and (previous is None or previous.transport != "stdio" or previous.env_keys != config.env_keys)
            and bool(config.env_keys or (previous is not None and previous.env_keys))
        )
        if env_keys_changed and config.env_keys and not secret_values:
            raise ValueError("MCP_SECRET_VALUES_REQUIRED")
        if previous is not None and _authority_fingerprint(previous) == _authority_fingerprint(config):
            config = replace(config, allowed_tools=previous.allowed_tools)
        else:
            config = replace(config, allowed_tools=())
            self._invalidate_server(server_id)
        transport_changed = previous is not None and previous.transport != config.transport
        secrets_changed = bool(secret_values) or clear_secret or transport_changed or env_keys_changed
        old_secrets = self._store.secrets_for(server_id) if secrets_changed and previous is not None else {}
        if clear_secret:
            new_secrets = {}
        elif transport == "http":
            if secret_values:
                new_secrets = secret_values
            elif transport_changed:
                new_secrets = {}
            else:
                new_secrets = old_secrets
        else:
            if secret_values:
                new_secrets = secret_values
            elif transport_changed or env_keys_changed:
                new_secrets = {}
            else:
                new_secrets = old_secrets
        try:
            if secrets_changed:
                self._store.set_secrets(server_id, new_secrets)
            self._store.save(config)
        except Exception as exc:
            if secrets_changed:
                try:
                    self._store.set_secrets(server_id, old_secrets)
                except Exception:
                    raise ValueError("MCP_CONFIG_SECRET_COMMIT_FAILED") from None
            if isinstance(exc, McpConfigError):
                raise ValueError(exc.code) from None
            raise
        if secret_values:
            self._invalidate_server(server_id)
        return {"state": "saved", "server": _public_config(config)}

    def _invalidate_server(self, server_id: str) -> None:
        self._discoveries.pop(server_id, None)
        self._stdio_approvals.pop(server_id, None)
        for token, (fingerprint, _digest, _expires) in tuple(self._approval_previews.items()):
            if fingerprint.startswith(server_id + ":"):
                self._approval_previews.pop(token, None)

    def _get_server_id(self, payload: Mapping[str, Any], keys: set[str]) -> tuple[dict[str, Any], str]:
        request = self._expect(payload, keys)
        server_id = request.get("server_id")
        if type(server_id) is not str or not _SERVER_ID.fullmatch(server_id):
            raise ValueError("MCP_SERVER_ID_INVALID")
        if self._store.get(server_id) is None:
            raise ValueError("MCP_SERVER_NOT_FOUND")
        return request, server_id

    def _disable(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request, server_id = self._get_server_id(payload, {"server_id"})
        config = self._store.get(server_id)
        assert config is not None
        disabled = replace(config, enabled=False)
        self._store.save(disabled)
        return {"state": "disabled", "server": _public_config(disabled)}

    def _stdio_executable(self, config: McpServerConfig) -> tuple[str, int, str]:
        if config.transport != "stdio":
            raise ValueError("MCP_STDIO_ONLY")
        try:
            path = Path(config.command).resolve(strict=True)
            stat = path.stat()
            if not path.is_file() or stat.st_size > 1024 * 1024 * 1024:
                raise OSError()
            hasher = hashlib.sha256()
            with path.open("rb") as source:
                for chunk in iter(lambda: source.read(1024 * 1024), b""):
                    hasher.update(chunk)
            return hasher.hexdigest(), stat.st_size, str(path)
        except OSError as exc:
            raise ValueError("MCP_EXECUTABLE_UNAVAILABLE") from exc

    def _stdio_approval_preview(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        _request, server_id = self._get_server_id(payload, {"server_id"})
        config = self._store.get(server_id)
        assert config is not None
        now = time.monotonic()
        for old_token, value in tuple(self._approval_previews.items()):
            if value[2] < now:
                self._approval_previews.pop(old_token, None)
        if len(self._approval_previews) >= MAX_PENDING_APPROVALS:
            raise ValueError("MCP_APPROVAL_LIMIT_REACHED")
        digest_value, size, resolved_path = self._stdio_executable(config)
        token = secrets.token_urlsafe(32)
        fingerprint = _authority_fingerprint(config)
        self._approval_previews[token] = (server_id + ":" + fingerprint, digest_value, time.monotonic() + APPROVAL_TTL_SECONDS)
        return {
            "state": "approval_required",
            "approval_token": token,
            "server_id": server_id,
            "command": config.command,
            "resolved_executable_path": resolved_path,
            "args": list(config.args),
            "cwd": config.cwd,
            "scope_root": config.scope_root,
            "executable_sha256": digest_value,
            "executable_bytes": size,
            "environment_keys": list(config.env_keys),
            "expires_in_seconds": APPROVAL_TTL_SECONDS,
            "execution_authority": False,
        }

    def _stdio_approve(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request, server_id = self._get_server_id(payload, {"server_id", "approval_token", "confirm"})
        if (
            request["confirm"] is not True
            or type(request["approval_token"]) is not str
            or not 1 <= len(request["approval_token"]) <= 128
        ):
            raise ValueError("MCP_STDIO_APPROVAL_REQUIRED")
        config = self._store.get(server_id)
        assert config is not None
        expected = self._approval_previews.pop(request["approval_token"], None)
        if expected is None or expected[2] < time.monotonic():
            raise ValueError("MCP_STDIO_APPROVAL_EXPIRED")
        if expected[0] != server_id + ":" + _authority_fingerprint(config):
            raise ValueError("MCP_STDIO_APPROVAL_CONFIG_CHANGED")
        current_digest, _size, _resolved_path = self._stdio_executable(config)
        if current_digest != expected[1]:
            raise ValueError("MCP_STDIO_EXECUTABLE_CHANGED")
        self._stdio_approvals[server_id] = (_authority_fingerprint(config), current_digest)
        return {"state": "approved_for_this_session", "server_id": server_id, "execution_authority": False}

    def _require_stdio_approval(self, config: McpServerConfig) -> None:
        if config.transport != "stdio":
            return
        approved = self._stdio_approvals.get(config.server_id)
        fingerprint = _authority_fingerprint(config)
        if approved is None or approved[0] != fingerprint:
            raise ValueError("MCP_STDIO_APPROVAL_REQUIRED")
        current_digest, _size, _resolved_path = self._stdio_executable(config)
        if approved[1] != current_digest:
            self._stdio_approvals.pop(config.server_id, None)
            raise ValueError("MCP_STDIO_EXECUTABLE_CHANGED")

    def _discover(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        _request, server_id = self._get_server_id(payload, {"server_id"})
        config = self._store.get(server_id)
        assert config is not None
        try:
            self._require_stdio_approval(config)
            descriptors = self._registry().discover_server(server_id)
            if len(descriptors) > MAX_DISCOVERED_TOOLS:
                raise ValueError("MCP_DISCOVERY_TOOL_LIMIT")
            secret_values = self._redacted_secrets(server_id)
            total = 0
            clean = []
            for descriptor in descriptors:
                name = _strict_string(descriptor.name, "MCP_DESCRIPTOR_INVALID", 128, allow_empty=False)
                description = _strict_string(descriptor.description, "MCP_DESCRIPTOR_INVALID", 2048)
                schema = dict(descriptor.input_schema) if isinstance(descriptor.input_schema, Mapping) else {}
                descriptor_value = {
                    "name": name, "tool_id": descriptor.tool_id,
                    "description": description, "input_schema": schema,
                }
                if _contains_mcp_secret(descriptor_value, secret_values):
                    raise ValueError("MCP_DISCOVERY_SECRET_EXPOSED")
                schema_bytes = _json_bytes(schema)
                total += len(name.encode("utf-8")) + len(description.encode("utf-8")) + len(schema_bytes)
                if len(schema_bytes) > MAX_SCHEMA_BYTES or total > MAX_DISCOVERY_BYTES:
                    raise ValueError("MCP_DISCOVERY_TOO_LARGE")
                clean.append({
                    "name": name,
                    "tool_id": descriptor.tool_id,
                    "description": description,
                    "input_schema": schema,
                    "allowed_by_name_policy": forbidden_token(name) is None,
                    "evidence": external_evidence("MCP"),
                })
            fingerprint = _authority_fingerprint(config)
            self._discoveries[server_id] = (fingerprint, time.monotonic(), tuple(clean))
            return {
                "state": "discovered_unverified",
                "server_id": server_id,
                "tools": clean,
                "paper_data_eligible": False,
                "execution_authority": False,
            }
        except Exception as exc:
            return {
                "state": "unavailable",
                "reason_code": _reason_code(exc),
                "server_id": server_id,
                "paper_data_eligible": False,
            }

    def _current_discovery(self, config: McpServerConfig) -> tuple[dict[str, Any], ...]:
        cached = self._discoveries.get(config.server_id)
        if cached is None:
            raise ValueError("MCP_DISCOVERY_REQUIRED")
        fingerprint, created, descriptors = cached
        if fingerprint != _authority_fingerprint(config) or time.monotonic() - created > DISCOVERY_TTL_SECONDS:
            self._discoveries.pop(config.server_id, None)
            raise ValueError("MCP_DISCOVERY_EXPIRED")
        return descriptors

    def _save_allowed_tools(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request, server_id = self._get_server_id(payload, {"server_id", "tools"})
        names = request["tools"]
        if type(names) is not list or len(names) > MAX_DISCOVERED_TOOLS:
            raise ValueError("MCP_TOOL_ALLOWLIST_INVALID")
        if any(type(name) is not str for name in names) or len(set(names)) != len(names):
            raise ValueError("MCP_TOOL_ALLOWLIST_INVALID")
        config = self._store.get(server_id)
        assert config is not None
        discovered = self._current_discovery(config)
        descriptor_names = {item["name"] for item in discovered}
        if any(name not in descriptor_names or forbidden_token(name) is not None for name in names):
            raise ValueError("MCP_TOOL_NOT_ALLOWABLE")
        saved = replace(config, allowed_tools=tuple(names))
        self._store.save(saved)
        return {"state": "allowlist_saved", "server": _public_config(saved)}

    def _redacted_secrets(self, server_id: str) -> tuple[str, ...]:
        values = self._store.secrets_for(server_id).values()
        return tuple(value for value in values if value)

    def _run(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request, server_id = self._get_server_id(payload, {"server_id", "tool_name", "arguments"})
        tool_name = _strict_string(request["tool_name"], "MCP_TOOL_ID_INVALID", 128, allow_empty=False)
        arguments = _validate_arguments(request["arguments"])
        config = self._store.get(server_id)
        assert config is not None
        try:
            if not config.enabled:
                raise ValueError("MCP_SERVER_DISABLED")
            if tool_name not in config.allowed_tools:
                raise ValueError("MCP_TOOL_NOT_ALLOWED")
            descriptors = self._current_discovery(config)
            if not any(item["name"] == tool_name for item in descriptors):
                raise ValueError("MCP_DISCOVERY_REQUIRED")
            self._require_stdio_approval(config)
            used = self._calls_by_server.get(server_id, 0)
            if used >= config.max_calls_per_run:
                raise ValueError("MCP_CALL_LIMIT_REACHED")
            secret_values = self._redacted_secrets(server_id)
            if _contains_mcp_secret(arguments, secret_values):
                raise ValueError("MCP_SECRET_ARGUMENT_REFUSED")
            result, _meta = self._registry().invoke(
                f"{server_id}:{tool_name}",
                arguments,
                max_result_bytes=config.tool_result_max_bytes,
            )
            self._calls_by_server[server_id] = used + 1
            text = _redact_mcp_value(result.content_text, secret_values)
            encoded = text.encode("utf-8")
            redaction_truncated = len(encoded) > config.tool_result_max_bytes
            if redaction_truncated:
                text = encoded[:config.tool_result_max_bytes].decode("utf-8", errors="ignore")
            output = {
                "server_id": server_id,
                "tool_name": tool_name,
                "arguments": arguments,
                "result": text,
                "is_error": bool(result.is_error),
                "truncated": bool(result.truncated or redaction_truncated),
                "result_bytes": len(text.encode("utf-8")),
                "result_digest": hashlib.sha256(text.encode("utf-8")).hexdigest(),
                "meta": {
                    "status": "ERROR" if result.is_error else "OK",
                    "error": "MCP_TOOL_ERROR" if result.is_error else None,
                },
                "unverified": True,
                "evidence": external_evidence("MCP"),
                "paper_data_eligible": False,
                "execution_authority": False,
            }
            save_token = None
            now = time.monotonic()
            for old_token, value in tuple(self._source_tokens.items()):
                if value[1] < now:
                    self._source_tokens.pop(old_token, None)
            if not result.is_error:
                if len(self._source_tokens) < MAX_PENDING_SOURCE_TOKENS:
                    save_token = secrets.token_urlsafe(32)
                    self._source_tokens[save_token] = (output, now + 300)
            return {"state": "success_unverified" if not result.is_error else "tool_error", **output, "source_save_token": save_token}
        except Exception as exc:
            return {
                "state": "unavailable",
                "reason_code": _reason_code(exc),
                "server_id": server_id,
                "tool_name": tool_name,
                "paper_data_eligible": False,
            }

    def _save_source(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request = self._expect(payload, {"source_save_token"})
        token = request["source_save_token"]
        if type(token) is not str or not 1 <= len(token) <= 128:
            raise ValueError("MCP_SOURCE_TOKEN_INVALID")
        pending = self._source_tokens.pop(token, None)
        if pending is None or pending[1] < time.monotonic():
            raise ValueError("MCP_SOURCE_TOKEN_EXPIRED")
        output = pending[0]
        arguments = _validate_arguments(output["arguments"])
        result = _strict_string(output["result"], "MCP_SOURCE_INVALID", 64 * 1024)
        if len(result.encode("utf-8")) > 64 * 1024:
            raise ValueError("MCP_SOURCE_TOO_LARGE")
        source = {
            "schema": "AQN-MCP-RESEARCH-SOURCE/1",
            "source_id": "mcp-src-" + uuid.uuid4().hex,
            "server_id": output["server_id"],
            "tool_name": output["tool_name"],
            "arguments": arguments,
            "result": result,
            "result_digest": hashlib.sha256(result.encode("utf-8")).hexdigest(),
            "result_bytes": len(result.encode("utf-8")),
            "truncated": bool(output["truncated"]),
            "created_at": _utc_now(),
            "unverified": True,
            "paper_data_eligible": False,
            "execution_authority": False,
        }
        saved = self._source_store.put(source)
        return {"state": "saved_unverified", "source_id": saved["source_id"], "paper_data_eligible": False}

    def _list_sources(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request = self._expect(payload, {"limit"}, optional_keys={"cursor"})
        limit = request["limit"]
        if type(limit) is not int:
            raise ValueError("MCP_SOURCE_LIMIT_INVALID")
        cursor = request.get("cursor")
        if cursor is not None and type(cursor) is not str:
            raise ValueError("MCP_SOURCE_CURSOR_INVALID")
        sources, next_cursor = self._source_store.list_page(limit=limit, cursor=cursor)
        return {
            "sources": [{**source, "evidence": external_evidence("MCP")} for source in sources],
            "paper_data_eligible": False,
            "next_cursor": next_cursor,
        }

    def _get_source(self, payload: Mapping[str, Any]) -> dict[str, Any]:
        request = self._expect(payload, {"source_id"})
        source_id = request["source_id"]
        if type(source_id) is not str or not source_id.startswith("mcp-src-") or len(source_id) != 40:
            raise ValueError("MCP_SOURCE_ID_INVALID")
        source = self._source_store.get(source_id)
        if source is None:
            raise ValueError("MCP_SOURCE_NOT_FOUND")
        return {"source": {**source, "evidence": external_evidence("MCP")}, "paper_data_eligible": False}


__all__ = ["MCP_ACTIONS", "McpDataWorkbench", "McpSourceStore"]
