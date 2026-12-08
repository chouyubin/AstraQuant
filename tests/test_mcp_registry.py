"""Tool registry: layered, fail-closed invocation guards."""

from __future__ import annotations

import hashlib

import pytest

from aq_next.providers.mcp_client import (
    McpClientError,
    McpToolDescriptor,
    McpToolResult,
)
from aq_next.providers.mcp_config import McpServerConfig
from aq_next.providers.mcp_registry import (
    FORBIDDEN_TOOL_NAME_TOKENS,
    ToolRegistry,
    forbidden_token,
)


_SCHEMA = {
    "type": "object",
    "properties": {"symbol": {"type": "string"}},
    "required": ["symbol"],
    "additionalProperties": False,
}


class _FakeClient:
    def __init__(self, tools):
        self._tools = tools
        self.calls: list[tuple[str, dict]] = []

    def list_tools(self):
        return tuple(self._tools)

    def call_tool(self, name, arguments):
        self.calls.append((name, dict(arguments)))
        return McpToolResult(content_text="ok", is_error=False, raw_bytes=2, truncated=False)


class _FakeStore:
    def __init__(self, configs):
        self._configs = {config.server_id: config for config in configs}

    def list(self):
        return tuple(self._configs[key] for key in sorted(self._configs))

    def get(self, server_id):
        return self._configs.get(server_id)


def _config(**overrides) -> McpServerConfig:
    base = dict(
        server_id="s1",
        display_name="s1",
        transport="http",
        enabled=True,
        base_url="https://quotes.example/v1",
        network="REMOTE",
        allowed_tools=("read_quote",),
    )
    base.update(overrides)
    return McpServerConfig(**base)


def _registry(config, tools=None):
    tools = tools if tools is not None else [
        McpToolDescriptor(name="read_quote", description="read", input_schema=_SCHEMA)
    ]
    client = _FakeClient(tools)
    return ToolRegistry(store=_FakeStore([config]), client_factory=lambda _config: client), client


def test_disabled_server_is_refused() -> None:
    registry, _ = _registry(_config(enabled=False))
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:read_quote", {"symbol": "600000"}, max_result_bytes=1024)
    assert error.value.code == "MCP_SERVER_DISABLED"


def test_empty_allow_list_enables_nothing() -> None:
    registry, _ = _registry(_config(allowed_tools=()))
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:read_quote", {"symbol": "600000"}, max_result_bytes=1024)
    assert error.value.code == "MCP_TOOL_NOT_ALLOWED"


def test_tool_not_in_allow_list_is_refused() -> None:
    registry, _ = _registry(_config(allowed_tools=("other_tool",)))
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:read_quote", {"symbol": "600000"}, max_result_bytes=1024)
    assert error.value.code == "MCP_TOOL_NOT_ALLOWED"


def test_forbidden_token_is_refused() -> None:
    tools = [McpToolDescriptor(name="place_order", description="", input_schema={})]
    registry, _ = _registry(_config(allowed_tools=("place_order",)), tools)
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:place_order", {}, max_result_bytes=1024)
    assert error.value.code == "MCP_TOOL_FORBIDDEN"


def test_read_only_names_are_not_mistaken_for_writes() -> None:
    assert forbidden_token("get_buy_volume") is None
    assert forbidden_token("list_order_status") is None
    assert forbidden_token("read_quote") is None
    assert forbidden_token("place_order") == "place_order"
    assert forbidden_token("write_file") == "write"
    assert forbidden_token("set_timeout") == "set_"

    tools = [McpToolDescriptor(name="get_buy_volume", description="", input_schema={})]
    registry, client = _registry(_config(allowed_tools=("get_buy_volume",)), tools)
    result, _meta = registry.invoke("s1:get_buy_volume", {}, max_result_bytes=1024)
    assert result.content_text == "ok"
    assert client.calls == [("get_buy_volume", {})]


def test_unknown_argument_key_is_refused() -> None:
    registry, _ = _registry(_config())
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:read_quote", {"symbol": "600000", "extra": 1}, max_result_bytes=1024)
    assert error.value.code == "MCP_ARGUMENTS_INVALID"


def test_missing_required_argument_is_refused() -> None:
    registry, _ = _registry(_config())
    with pytest.raises(McpClientError) as error:
        registry.invoke("s1:read_quote", {}, max_result_bytes=1024)
    assert error.value.code == "MCP_ARGUMENTS_INVALID"


def test_unknown_server_is_refused() -> None:
    registry, _ = _registry(_config())
    with pytest.raises(McpClientError) as error:
        registry.invoke("ghost:read_quote", {"symbol": "600000"}, max_result_bytes=1024)
    assert error.value.code == "MCP_SERVER_NOT_FOUND"


def test_meta_carries_digests_only() -> None:
    registry, _ = _registry(_config())
    arguments = {"symbol": "600000"}
    _result, meta = registry.invoke("s1:read_quote", arguments, max_result_bytes=1024)
    expected = hashlib.sha256(
        b'{"symbol":"600000"}'
    ).hexdigest()
    assert meta["arguments_digest"] == expected
    assert meta["result_digest"] == hashlib.sha256(b"ok").hexdigest()
    assert meta["status"] == "OK"
    assert meta["error"] is None
    # No raw argument or result text may leak into the metadata.
    assert "600000" not in str(meta.values())
    assert "ok" not in meta.values()


def test_result_is_capped_by_max_result_bytes() -> None:
    tools = [McpToolDescriptor(name="read_quote", description="", input_schema={})]

    class _BigClient(_FakeClient):
        def call_tool(self, name, arguments):
            return McpToolResult(content_text="Y" * 100, is_error=False, raw_bytes=100, truncated=False)

    client = _BigClient(tools)
    registry = ToolRegistry(store=_FakeStore([_config()]), client_factory=lambda _c: client)
    result, meta = registry.invoke("s1:read_quote", {}, max_result_bytes=10)
    assert result.truncated is True
    assert meta["truncated"] is True
    assert meta["result_bytes"] == 10


def test_descriptors_skip_disabled_and_write_servers() -> None:
    tools = [McpToolDescriptor(name="read_quote", description="read", input_schema=_SCHEMA)]
    client = _FakeClient(tools)
    store = _FakeStore([
        _config(server_id="enabled"),
        _config(server_id="disabled", enabled=False),
        _config(server_id="write", classification="WRITE"),
    ])
    registry = ToolRegistry(store=store, client_factory=lambda _c: client)
    ids = [descriptor.tool_id for descriptor in registry.descriptors()]
    assert ids == ["enabled:read_quote"]


def test_forbidden_token_constant_is_a_frozenset() -> None:
    assert isinstance(FORBIDDEN_TOOL_NAME_TOKENS, frozenset)
    assert "write" in FORBIDDEN_TOOL_NAME_TOKENS
