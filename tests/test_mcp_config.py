"""Configuration and secret-store acceptance for MCP servers."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pytest

from aq_next.providers.mcp_config import (
    McpConfigError,
    McpServerConfig,
    McpServerConfigStore,
    validate_server_config,
)


def _stdio_config(scope: Path, **overrides) -> McpServerConfig:
    work = scope / "work"
    work.mkdir(parents=True, exist_ok=True)
    base = dict(
        server_id="local-quotes",
        display_name="Local quote server",
        transport="stdio",
        enabled=True,
        command=str(scope / "server" / "quotes.exe"),
        args=("--stdio",),
        cwd=str(work),
        scope_root=str(scope),
        env_keys=("MCP_QUOTE_TOKEN",),
    )
    base.update(overrides)
    return McpServerConfig(**base)


def _http_config(**overrides) -> McpServerConfig:
    base = dict(
        server_id="remote-quotes",
        display_name="Remote quote server",
        transport="http",
        enabled=True,
        base_url="https://quotes.example/v1",
        network="REMOTE",
    )
    base.update(overrides)
    return McpServerConfig(**base)


@pytest.fixture
def lease(tmp_path: Path, isolated_profile_lease_factory):
    """One live lease over the per-test root every store below is bound to."""
    return isolated_profile_lease_factory(tmp_path)


def test_stdio_config_round_trip(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    scope = tmp_path / "scope"
    config = _stdio_config(scope)
    assert store.save(config) == config
    loaded = store.list()
    assert loaded == (config,)
    assert store.get("local-quotes") == config


def test_http_config_accepts_remote_https_and_local_loopback(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    store.save(_http_config())
    store.save(
        _http_config(
            server_id="local-http",
            base_url="http://127.0.0.1:9/v1",
            network="PRIVATE",
        )
    )
    assert {c.server_id for c in store.list()} == {"remote-quotes", "local-http"}


def test_public_plain_http_endpoint_is_refused() -> None:
    with pytest.raises(McpConfigError) as remote_error:
        validate_server_config(_http_config(base_url="http://quotes.example/v1", network="REMOTE"))
    assert remote_error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"

    with pytest.raises(McpConfigError) as local_error:
        validate_server_config(_http_config(base_url="http://quotes.example/v1", network="PRIVATE"))
    assert local_error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"


def test_http_transport_without_network_is_refused() -> None:
    with pytest.raises(McpConfigError) as error:
        validate_server_config(_http_config(network="NONE"))
    assert error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"


def test_http_bearer_and_custom_header_metadata_are_validated_without_secret_values() -> None:
    bearer = _http_config(
        http_auth_mode="BEARER",
        http_auth_header="Authorization",
        http_credential_ref="mcp-http-auth-remote-quotes",
    )
    assert validate_server_config(bearer) == bearer

    custom = _http_config(
        http_auth_mode="CUSTOM_HEADER",
        http_auth_header="X-API-Key",
        http_credential_ref="mcp-http-auth-remote-quotes",
    )
    assert validate_server_config(custom) == custom

    for header in (
        "Host", "Connection", "Content-Length", "Transfer-Encoding", "Bad Header",
        "Mcp-Session-Id", "MCP-Protocol-Version", "mcp-session-id",
        "X-Bad\r\nHeader", "X" * 129,
    ):
        with pytest.raises(McpConfigError) as error:
            validate_server_config(_http_config(
                http_auth_mode="CUSTOM_HEADER",
                http_auth_header=header,
                http_credential_ref="mcp-http-auth-remote-quotes",
            ))
        assert error.value.code == "MCP_HTTP_AUTH_HEADER_INVALID"


def test_http_auth_query_is_not_a_credential_channel() -> None:
    with pytest.raises(McpConfigError) as error:
        validate_server_config(_http_config(base_url="https://quotes.example/v1?token=fixture"))
    assert error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"


def test_write_classification_is_refused() -> None:
    with pytest.raises(McpConfigError) as error:
        validate_server_config(_http_config(classification="WRITE"))
    assert error.value.code == "MCP_WRITE_SERVER_REFUSED"


def test_invalid_transport_and_network_are_refused() -> None:
    with pytest.raises(McpConfigError) as transport_error:
        validate_server_config(_http_config(transport="grpc"))
    assert transport_error.value.code == "MCP_TRANSPORT_INVALID"

    with pytest.raises(McpConfigError) as network_error:
        validate_server_config(_http_config(network="PUBLIC"))
    assert network_error.value.code == "MCP_NETWORK_INVALID"


@pytest.mark.parametrize(
    "overrides",
    [
        {"timeout_seconds": 0},
        {"timeout_seconds": 31},
        {"max_output_bytes": 512},
        {"max_output_bytes": 2 * 1024 * 1024},
        {"tool_result_max_bytes": 0},
        {"tool_result_max_bytes": 128 * 1024},
        {"max_calls_per_run": 0},
        {"max_calls_per_run": 17},
    ],
)
def test_numeric_limits_are_enforced(overrides) -> None:
    with pytest.raises(McpConfigError) as error:
        validate_server_config(_http_config(**overrides))
    assert error.value.code == "MCP_LIMIT_INVALID"


def test_stdio_relative_command_is_refused() -> None:
    config = McpServerConfig(
        server_id="relative",
        display_name="relative",
        transport="stdio",
        enabled=True,
        command="server.exe",
    )
    with pytest.raises(McpConfigError) as error:
        validate_server_config(config)
    assert error.value.code == "MCP_COMMAND_NOT_ABSOLUTE"


def test_stdio_cwd_must_live_inside_scope(tmp_path: Path) -> None:
    scope = tmp_path / "scope"
    scope.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    config = _stdio_config(scope, cwd=str(outside))
    with pytest.raises(McpConfigError) as error:
        validate_server_config(config)
    assert error.value.code == "MCP_CWD_OUTSIDE_SCOPE"


def test_arguments_and_env_keys_reject_nul() -> None:
    with pytest.raises(McpConfigError) as arg_error:
        validate_server_config(_http_config(args=("a\0b",)))
    assert arg_error.value.code == "MCP_ARGUMENT_INVALID"

    with pytest.raises(McpConfigError) as env_error:
        validate_server_config(_http_config(env_keys=("A\0B",)))
    assert env_error.value.code == "MCP_ENV_KEY_INVALID"


def test_remove_deletes_config_and_secrets(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    store.save(_http_config())
    store.remove("remote-quotes")
    assert store.list() == ()


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_secrets_use_dpapi_and_never_land_in_plaintext(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    store.save(_http_config())
    store.set_secrets("remote-quotes", {"MCP_QUOTE_TOKEN": "isolated-mcp-secret-947"})

    # The secret must not appear in the DPAPI blob or in the non-secret view.
    assert b"isolated-mcp-secret-947" not in store.secrets_path.read_bytes()
    assert b"isolated-mcp-secret-947" not in store.config_path.read_bytes()

    reopened = McpServerConfigStore(tmp_path, profile_lease=lease)
    assert reopened.secrets_for("remote-quotes") == {"MCP_QUOTE_TOKEN": "isolated-mcp-secret-947"}
    assert reopened.secrets_for("unknown-server") == {}


@pytest.mark.skipif(os.name != "nt", reason="Windows user DPAPI")
def test_secret_updates_merge_per_server(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    store.set_secrets("s1", {"A": "1"})
    store.set_secrets("s2", {"B": "2"})
    store.set_secrets("s1", {"A": "3", "C": "4"})
    assert store.secrets_for("s1") == {"A": "3", "C": "4"}
    assert store.secrets_for("s2") == {"B": "2"}


def test_corrupt_store_schema_is_refused(tmp_path: Path, lease) -> None:
    store = McpServerConfigStore(tmp_path, profile_lease=lease)
    store.config_path.write_text(json.dumps({"schema": "WRONG", "servers": []}), encoding="utf-8")
    with pytest.raises(McpConfigError) as error:
        store.list()
    assert error.value.code == "MCP_STORE_INVALID"
