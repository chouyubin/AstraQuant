"""Read-only tool registry with layered, fail-closed invocation guards.

Why an explicit allow-list instead of a host constant
-----------------------------------------------------
A third-party MCP server advertises whatever tool names it likes; the host
cannot enumerate them ahead of time.  A fixed host-side allow-list constant
would therefore never match anything and would give a false sense of safety.
The authority is the *saved per-server* ``allowed_tools`` selection (empty means
"enable nothing").  This module layers two further, structural defences on top:

* ``FORBIDDEN_TOOL_NAME_TOKENS`` — a write-semantic name denylist, matched on
  word boundaries (so ``get_buy_volume`` is never mistaken for a write).
* The stdio transport runs the server in a zero-capability AppContainer with no
  handles to the ledger, coordinator, or HTTP ports and no network.  Even a
  server that lies about its tool names can at worst return junk bytes.

Every invocation re-runs all guards; nothing is cached across calls.
"""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import re
from typing import Any, Callable, Mapping

from aq_next.providers.mcp_client import (
    HttpMcpClient,
    McpClientError,
    McpToolResult,
    StdioMcpClient,
)
from aq_next.providers.mcp_config import McpServerConfig, McpServerConfigStore


# Write-semantic tool-name tokens.  Matched on word boundaries so that a
# read-only name such as ``get_buy_volume`` or ``list_order_status`` is not
# mistaken for a mutating one.
FORBIDDEN_TOOL_NAME_TOKENS: frozenset[str] = frozenset({
    "place_order",
    "submit",
    "write",
    "delete",
    "update",
    "set_",
    "modify",
    "cancel",
    "replace",
    "transfer",
    "withdraw",
    "deposit",
    "execute",
})

_SPLIT = re.compile(r"[^a-z0-9]+")


@dataclass(frozen=True)
class ToolDescriptor:
    tool_id: str  # f"{server_id}:{tool_name}"
    server_id: str
    name: str
    description: str
    input_schema: Mapping[str, Any]


def forbidden_token(name: str) -> str | None:
    """Return the denylist token that ``name`` matches, or ``None``.

    Matching is on underscore/alnum word boundaries: a multi-word token such as
    ``place_order`` must appear as a contiguous run of words, and a single-word
    token must appear as a whole word.  Substrings do not match.
    """
    tokens = [part for part in _SPLIT.split(name.casefold()) if part]
    for token in FORBIDDEN_TOOL_NAME_TOKENS:
        parts = [part for part in token.split("_") if part]
        if not parts:
            continue
        width = len(parts)
        for index in range(len(tokens) - width + 1):
            if tokens[index:index + width] == parts:
                return token
    return None


def _canonical_arguments(arguments: Mapping[str, Any]) -> str:
    return json.dumps(dict(arguments), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def _validate_arguments(schema: Mapping[str, Any], arguments: Mapping[str, Any]) -> None:
    if not isinstance(arguments, Mapping):
        raise McpClientError("MCP_ARGUMENTS_INVALID", "arguments must be a mapping")
    if not isinstance(schema, Mapping):
        return
    required = schema.get("required")
    if isinstance(required, list):
        missing = [key for key in required if key not in arguments]
        if missing:
            raise McpClientError("MCP_ARGUMENTS_INVALID", f"missing required keys: {missing}")
    properties = schema.get("properties")
    if schema.get("additionalProperties") is False and isinstance(properties, Mapping):
        unknown = [key for key in arguments if key not in properties]
        if unknown:
            raise McpClientError("MCP_ARGUMENTS_INVALID", f"unknown keys: {unknown}")


def _stdio_environment(config: McpServerConfig, secrets: Mapping[str, str]) -> dict[str, str]:
    """Minimal environment for an isolated stdio server.

    Only the values the server explicitly declared via ``env_keys`` are
    injected, plus the handful of Windows variables a process needs to start.
    No secret is ever logged or echoed back.
    """
    env: dict[str, str] = {}
    for key in ("SystemRoot", "SystemDrive", "WINDIR", "USERPROFILE", "LOCALAPPDATA"):
        value = os.environ.get(key)
        if value:
            env[key] = value
    system_root = env.get("SystemRoot")
    if system_root:
        env.setdefault("ComSpec", str(Path(system_root) / "System32" / "cmd.exe"))
        env.setdefault("Path", str(Path(system_root) / "System32"))
    for key in config.env_keys:
        env[key] = str(secrets.get(key, ""))
    if not env:
        env["Path"] = os.environ.get("Path", "")
    return env


def _default_client_factory(store: McpServerConfigStore) -> Callable[[McpServerConfig], Any]:
    def factory(config: McpServerConfig) -> Any:
        if config.transport == "http":
            secret = None
            if config.http_auth_mode != "NONE":
                secrets = store.secrets_for(config.server_id)
                secret = secrets.get(config.http_credential_ref) if config.http_credential_ref else None
            return HttpMcpClient(config, auth_secret=secret)
        secrets = store.secrets_for(config.server_id)
        return StdioMcpClient(
            config,
            scope_root=Path(config.scope_root),
            env=_stdio_environment(config, secrets),
        )

    return factory


class ToolRegistry:
    """Enumerates and invokes read-only MCP tools with layered guards."""

    def __init__(
        self,
        *,
        store: McpServerConfigStore,
        client_factory: Callable[[McpServerConfig], Any] | None = None,
    ) -> None:
        self._store = store
        self._client_factory = client_factory or _default_client_factory(store)

    # -- enumeration -----------------------------------------------------
    def _read_only_servers(self, *, enabled_only: bool) -> tuple[McpServerConfig, ...]:
        servers = []
        for config in self._store.list():
            if enabled_only and not config.enabled:
                continue
            if config.classification != "READ_ONLY":
                continue
            servers.append(config)
        return tuple(servers)

    def discover_server(self, server_id: str) -> tuple[ToolDescriptor, ...]:
        """Discover one configured READ_ONLY server without invoking a tool.

        Disabled servers may be inspected so the user can review their tools
        before enabling one.  Callers must still make discovery an explicit
        action; stdio clients launch their isolated process here.
        """
        if not isinstance(server_id, str) or not server_id:
            raise McpClientError("MCP_SERVER_ID_INVALID", "server_id is required")
        config = self._store.get(server_id)
        if config is None:
            raise McpClientError("MCP_SERVER_NOT_FOUND", server_id)
        if config.classification != "READ_ONLY":
            raise McpClientError("MCP_WRITE_SERVER_REFUSED", config.server_id)
        client = self._client_factory(config)
        return tuple(
            ToolDescriptor(
                tool_id=f"{config.server_id}:{tool.name}",
                server_id=config.server_id,
                name=tool.name,
                description=tool.description,
                input_schema=tool.input_schema,
            )
            for tool in client.list_tools()
        )

    def descriptors(self, *, enabled_only: bool = True) -> tuple[ToolDescriptor, ...]:
        collected: list[ToolDescriptor] = []
        for config in self._read_only_servers(enabled_only=enabled_only):
            client = self._client_factory(config)
            for tool in client.list_tools():
                collected.append(
                    ToolDescriptor(
                        tool_id=f"{config.server_id}:{tool.name}",
                        server_id=config.server_id,
                        name=tool.name,
                        description=tool.description,
                        input_schema=tool.input_schema,
                    )
                )
        return tuple(collected)

    # -- invocation ------------------------------------------------------
    def _resolve(self, tool_id: str) -> tuple[McpServerConfig, str]:
        if not isinstance(tool_id, str) or ":" not in tool_id:
            raise McpClientError("MCP_TOOL_ID_INVALID", "tool_id must be 'server:tool'")
        server_id, name = tool_id.split(":", 1)
        config = self._store.get(server_id)
        if config is None:
            raise McpClientError("MCP_SERVER_NOT_FOUND", server_id)
        return config, name

    def invoke(
        self,
        tool_id: str,
        arguments: Mapping[str, Any],
        *,
        max_result_bytes: int,
    ) -> tuple[McpToolResult, dict[str, Any]]:
        config, name = self._resolve(tool_id)

        # Guard 1 — the server must be enabled and read-only.
        if not config.enabled:
            raise McpClientError("MCP_SERVER_DISABLED", config.server_id)
        if config.classification != "READ_ONLY":
            raise McpClientError("MCP_WRITE_SERVER_REFUSED", config.server_id)

        # Guard 2 — explicit allow-list; empty enables nothing.
        if name not in config.allowed_tools:
            raise McpClientError("MCP_TOOL_NOT_ALLOWED", name)

        # Guard 3 — write-semantic denylist (word-boundary matched).
        token = forbidden_token(name)
        if token is not None:
            raise McpClientError("MCP_TOOL_FORBIDDEN", f"{name} matches {token}")

        # Guard 4 — arguments must satisfy the advertised input schema.
        client = self._client_factory(config)
        schema: Mapping[str, Any] = {}
        for tool in client.list_tools():
            if tool.name == name:
                schema = tool.input_schema
                break
        _validate_arguments(schema, arguments)

        result = client.call_tool(name, dict(arguments))

        text = result.content_text
        data = text.encode("utf-8")
        truncated = result.truncated
        if len(data) > max_result_bytes:
            text = data[:max_result_bytes].decode("utf-8", errors="ignore")
            truncated = True
        result_bytes = len(text.encode("utf-8"))

        meta = {
            "server_id": config.server_id,
            "tool_name": name,
            "arguments_digest": _sha256(_canonical_arguments(arguments)),
            "result_digest": _sha256(text),
            "result_bytes": result_bytes,
            "truncated": truncated,
            "status": "ERROR" if result.is_error else "OK",
            "error": "MCP_TOOL_ERROR" if result.is_error else None,
        }
        return (
            McpToolResult(
                content_text=text,
                is_error=result.is_error,
                raw_bytes=result.raw_bytes,
                truncated=truncated,
            ),
            meta,
        )


__all__ = [
    "FORBIDDEN_TOOL_NAME_TOKENS",
    "ToolDescriptor",
    "ToolRegistry",
    "forbidden_token",
]
