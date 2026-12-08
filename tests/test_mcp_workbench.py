from __future__ import annotations

import json
import os
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.desktop import start_backend
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.mcp_client import McpClientError, McpToolDescriptor, McpToolResult
from aq_next.providers.mcp_workbench import McpDataWorkbench
from aq_next.web import handler_for_bootstrap


TOOLS = (
    McpToolDescriptor(
        name="get_quote",
        description="读取指定证券的报价",
        input_schema={"type": "object", "properties": {"symbol": {"type": "string"}}, "required": ["symbol"], "additionalProperties": False},
    ),
    McpToolDescriptor(name="place_order", description="写入交易", input_schema={"type": "object"}),
)


class FakeClient:
    def __init__(self, *, fail_code: str | None = None):
        self.fail_code = fail_code
        self.list_calls = 0
        self.tool_calls: list[tuple[str, dict]] = []

    def list_tools(self):
        self.list_calls += 1
        if self.fail_code:
            raise McpClientError(self.fail_code)
        return TOOLS

    def call_tool(self, name, arguments):
        self.tool_calls.append((name, dict(arguments)))
        return McpToolResult(
            content_text=f"{arguments['symbol']}:12.34; source=fixture",
            is_error=False,
            raw_bytes=32,
            truncated=False,
        )


def _http_config(server_id="fixture-quotes"):
    return {
        "server_id": server_id,
        "display_name": "Fixture quotes",
        "transport": "http",
        "enabled": True,
        "classification": "READ_ONLY",
        "allowed_tools": [],
        "base_url": "http://127.0.0.1:9009/mcp",
        "network": "PRIVATE",
        "http_auth_mode": "NONE",
        "http_auth_header": "",
        "timeout_seconds": 5,
        "max_output_bytes": 65536,
        "tool_result_max_bytes": 4096,
        "max_calls_per_run": 6,
    }


def _save(service, config=None, secret_values=None):
    return service.execute("mcp_save", {
        "config": config or _http_config(), "secret_values": secret_values or {}, "clear_secret": False,
    })


@pytest.fixture
def profile_service(tmp_path: Path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    client = FakeClient()
    from aq_next.providers.mcp_registry import ToolRegistry

    service = McpDataWorkbench(
        profile,
        lease,
        registry_factory=lambda store: ToolRegistry(
            store=store, client_factory=lambda _config: client,
        ),
    )
    try:
        yield service, profile, lease, client
    finally:
        lease.close()


def test_configuration_is_profile_bound_and_listing_does_not_discover(profile_service, tmp_path):
    service, profile, lease, client = profile_service
    assert service.execute("mcp_list", {}) == {"servers": []}
    assert client.list_calls == 0
    saved = _save(service)
    assert saved["server"]["allowed_tools"] == []
    assert "secret_values" not in saved and client.list_calls == 0
    forged_allowlist = _http_config()
    forged_allowlist["allowed_tools"] = ["get_quote"]
    with pytest.raises(ValueError, match="MCP_TOOL_ALLOWLIST_REQUIRES_DISCOVERY"):
        _save(service, forged_allowlist)
    disabled = service.execute("mcp_disable", {"server_id": "fixture-quotes"})
    assert disabled["state"] == "disabled" and disabled["server"]["enabled"] is False

    reopened = McpDataWorkbench(
        profile, lease,
        registry_factory=service._registry_factory,
    )
    reopened_config = reopened.execute("mcp_list", {})["servers"][0]
    assert reopened_config["server_id"] == "fixture-quotes"
    assert reopened_config["enabled"] is False
    assert client.list_calls == 0

    other_root = tmp_path / "other-profile"
    other_root.mkdir()
    other_lease = ProfileLease.acquire(other_root)
    try:
        other = McpDataWorkbench(other_root, other_lease, registry_factory=service._registry_factory)
        assert other.execute("mcp_list", {}) == {"servers": []}
        assert other.execute("mcp_list_sources", {"limit": 10})["sources"] == []
    finally:
        other_lease.close()


def test_discover_explicit_allowlist_manual_call_and_one_time_saved_source(profile_service):
    service, profile, lease, client = profile_service
    _save(service)
    assert client.list_calls == 0

    discovery = service.execute("mcp_discover", {"server_id": "fixture-quotes"})
    assert discovery["state"] == "discovered_unverified"
    assert [item["name"] for item in discovery["tools"]] == ["get_quote", "place_order"]
    assert discovery["tools"][0]["description"] == "读取指定证券的报价"
    assert discovery["tools"][0]["input_schema"]["required"] == ["symbol"]
    assert client.tool_calls == []

    with pytest.raises(ValueError, match="MCP_TOOL_NOT_ALLOWABLE"):
        service.execute("mcp_save_allowed_tools", {
            "server_id": "fixture-quotes", "tools": ["place_order"],
        })
    denied = service.execute("mcp_run", {
        "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"symbol": "600000"},
    })
    assert denied["reason_code"] == "MCP_TOOL_NOT_ALLOWED"
    assert client.tool_calls == []

    allowed = service.execute("mcp_save_allowed_tools", {
        "server_id": "fixture-quotes", "tools": ["get_quote"],
    })
    assert allowed["server"]["allowed_tools"] == ["get_quote"]
    called = service.execute("mcp_run", {
        "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"symbol": "600000"},
    })
    assert called["state"] == "success_unverified"
    assert called["paper_data_eligible"] is False
    assert called["result"] == "600000:12.34; source=fixture"
    assert client.tool_calls == [("get_quote", {"symbol": "600000"})]

    saved = service.execute("mcp_save_source", {"source_save_token": called["source_save_token"]})
    assert saved["state"] == "saved_unverified"
    assert service.execute("mcp_list_sources", {"limit": 20})["sources"][0]["source_id"] == saved["source_id"]
    detail = service.execute("mcp_get_source", {"source_id": saved["source_id"]})["source"]
    assert detail["arguments"] == {"symbol": "600000"}
    assert detail["result"] == called["result"]
    assert detail["unverified"] is True and detail["paper_data_eligible"] is False
    with pytest.raises(ValueError, match="MCP_SOURCE_TOKEN_EXPIRED"):
        service.execute("mcp_save_source", {"source_save_token": called["source_save_token"]})

    lease.close()
    cold_lease = ProfileLease.acquire(profile)
    try:
        reopened = McpDataWorkbench(profile, cold_lease, registry_factory=service._registry_factory)
        assert reopened.execute("mcp_list_sources", {"limit": 20})["sources"][0]["source_id"] == saved["source_id"]
        assert reopened.execute("mcp_list", {})["servers"][0]["allowed_tools"] == ["get_quote"]
    finally:
        cold_lease.close()


def test_stdio_requires_one_session_approval_and_never_falls_back(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    scope = profile / "local-mcp"
    cwd = scope / "work"
    cwd.mkdir(parents=True)
    executable = scope / "fixture.exe"
    executable.write_bytes(b"fixture executable bytes")
    lease = ProfileLease.acquire(profile)
    unavailable = FakeClient(fail_code="MCP_APPCONTAINER_UNAVAILABLE")
    from aq_next.providers.mcp_registry import ToolRegistry

    service = McpDataWorkbench(
        profile,
        lease,
        registry_factory=lambda store: ToolRegistry(
            store=store, client_factory=lambda _config: unavailable,
        ),
    )
    config = {
        "server_id": "local-reader",
        "display_name": "Local reader",
        "transport": "stdio",
        "enabled": True,
        "classification": "READ_ONLY",
        "command": str(executable),
        "args": ["--stdio"],
        "cwd": str(cwd),
        "scope_root": str(scope),
        "env_keys": [],
        "base_url": "",
        "network": "NONE",
    }
    try:
        _save(service, config)
        before = service.execute("mcp_discover", {"server_id": "local-reader"})
        assert before["reason_code"] == "MCP_STDIO_APPROVAL_REQUIRED"
        preview = service.execute("mcp_stdio_approval_preview", {"server_id": "local-reader"})
        assert preview["command"] == str(executable)
        assert preview["args"] == ["--stdio"]
        assert preview["executable_sha256"]
        assert preview["execution_authority"] is False
        approved = service.execute("mcp_stdio_approve", {
            "server_id": "local-reader", "approval_token": preview["approval_token"], "confirm": True,
        })
        assert approved["state"] == "approved_for_this_session"
        cold_adapter = McpDataWorkbench(
            profile,
            lease,
            registry_factory=lambda store: ToolRegistry(
                store=store, client_factory=lambda _config: unavailable,
            ),
        )
        assert cold_adapter.execute("mcp_discover", {"server_id": "local-reader"})["reason_code"] == "MCP_STDIO_APPROVAL_REQUIRED"

        discovered = service.execute("mcp_discover", {"server_id": "local-reader"})
        assert discovered["state"] == "unavailable"
        assert discovered["reason_code"] == "MCP_APPCONTAINER_UNAVAILABLE"
        assert unavailable.list_calls == 1
        executable.write_bytes(b"changed executable")
        changed = service.execute("mcp_discover", {"server_id": "local-reader"})
        assert changed["reason_code"] == "MCP_STDIO_EXECUTABLE_CHANGED"
    finally:
        lease.close()


def test_sensitive_arguments_and_argument_size_fail_closed(profile_service):
    service, _profile, _lease, _client = profile_service
    _save(service)
    service.execute("mcp_discover", {"server_id": "fixture-quotes"})
    service.execute("mcp_save_allowed_tools", {"server_id": "fixture-quotes", "tools": ["get_quote"]})
    with pytest.raises(ValueError, match="MCP_SENSITIVE_ARGUMENT_REFUSED"):
        service.execute("mcp_run", {
            "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"account_id": "a"},
        })
    with pytest.raises(ValueError, match="MCP_ARGUMENTS_TOO_LARGE"):
        service.execute("mcp_run", {
            "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"symbol": "x" * 17000},
        })


def test_editing_connection_authority_clears_allow_list_and_discovery(profile_service):
    service, _profile, _lease, client = profile_service
    _save(service)
    service.execute("mcp_discover", {"server_id": "fixture-quotes"})
    service.execute("mcp_save_allowed_tools", {"server_id": "fixture-quotes", "tools": ["get_quote"]})
    edited = _http_config()
    edited["base_url"] = "http://127.0.0.1:9010/mcp"
    saved = _save(service, edited)
    assert saved["server"]["allowed_tools"] == []
    denied = service.execute("mcp_run", {
        "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"symbol": "600000"},
    })
    assert denied["reason_code"] == "MCP_TOOL_NOT_ALLOWED"
    with pytest.raises(ValueError, match="MCP_DISCOVERY_REQUIRED"):
        service.execute("mcp_save_allowed_tools", {
            "server_id": "fixture-quotes", "tools": ["get_quote"],
        })


def test_invalid_endpoint_secret_is_not_echoed(profile_service):
    service, _profile, _lease, _client = profile_service
    config = _http_config()
    config["base_url"] = "https://fixture-secret-value@example.com/mcp"
    with pytest.raises(ValueError, match="MCP_ENDPOINT_NOT_ALLOWED") as failure:
        _save(service, config)
    assert "fixture-secret-value" not in str(failure.value)


@pytest.mark.skipif(os.name != "nt", reason="fixture secret uses the existing Windows DPAPI store")
def test_stdio_fixture_secret_never_returns_in_config_or_result(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    scope = profile / "local-mcp"
    cwd = scope / "work"
    cwd.mkdir(parents=True)
    executable = scope / "fixture.exe"
    executable.write_bytes(b"fixture executable")
    lease = ProfileLease.acquire(profile)

    class SecretEchoClient(FakeClient):
        def call_tool(self, name, arguments):
            self.tool_calls.append((name, dict(arguments)))
            return McpToolResult("fixture-only-secret-90210", False, 26, False)

    client = SecretEchoClient()
    from aq_next.providers.mcp_registry import ToolRegistry

    service = McpDataWorkbench(
        profile, lease,
        registry_factory=lambda store: ToolRegistry(store=store, client_factory=lambda _config: client),
    )
    secret = "fixture-only-secret-90210"
    config = {
        "server_id": "local-reader", "display_name": "Local reader", "transport": "stdio",
        "enabled": True, "classification": "READ_ONLY", "command": str(executable),
        "args": [], "cwd": str(cwd), "scope_root": str(scope),
        "env_keys": ["MCP_FIXTURE_TOKEN"], "base_url": "", "network": "NONE",
    }
    try:
        _save(service, config, {"MCP_FIXTURE_TOKEN": secret})
        assert secret not in json.dumps(service.execute("mcp_list", {}), ensure_ascii=False)
        preview = service.execute("mcp_stdio_approval_preview", {"server_id": "local-reader"})
        service.execute("mcp_stdio_approve", {
            "server_id": "local-reader", "approval_token": preview["approval_token"], "confirm": True,
        })
        service.execute("mcp_discover", {"server_id": "local-reader"})
        service.execute("mcp_save_allowed_tools", {"server_id": "local-reader", "tools": ["get_quote"]})
        result = service.execute("mcp_run", {
            "server_id": "local-reader", "tool_name": "get_quote", "arguments": {"symbol": "600000"},
        })
        assert result["state"] == "success_unverified"
        assert secret not in json.dumps(result, ensure_ascii=False)
        assert "[已隐藏的本机凭据]" in result["result"]
    finally:
        lease.close()


def test_ordinary_workbench_dispatches_mcp_actions_without_status_refresh(monkeypatch, tmp_path):
    from aq_next.providers import mcp_workbench
    from aq_next.providers.mcp_registry import ToolRegistry as RealToolRegistry
    from aq_next.workbench import Workbench

    client = FakeClient()
    monkeypatch.setattr(
        mcp_workbench,
        "ToolRegistry",
        lambda *, store: RealToolRegistry(store=store, client_factory=lambda _config: client),
    )
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        workbench = Workbench(profile, profile_lease=lease)
        assert workbench.execute("mcp_list", {}) == {"servers": []}
        assert client.list_calls == 0
        saved = workbench.execute("mcp_save", {"config": _http_config(), "secret_values": {}})
        assert saved["state"] == "saved"
        assert workbench.execute("mcp_list", {})["servers"][0]["enabled"] is True
        assert client.list_calls == 0
    finally:
        lease.close()


def _local_mcp_http_server(*, structured_echo=False):
    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            authorization = self.headers.get("Authorization", "")
            api_key = self.headers.get("X-API-Key", "")
            pair = ("Authorization", authorization) if authorization else ("X-API-Key", api_key)
            self.server.received_headers.append(pair)
            if pair not in self.server.accepted_headers:
                self.send_response(401)
                body = b"{}"
            else:
                request = json.loads(self.rfile.read(int(self.headers.get("Content-Length", "0"))))
                method = request.get("method")
                if method == "initialize":
                    result = {"protocolVersion": "2025-06-18"}
                elif method == "notifications/initialized":
                    self.send_response(202)
                    self.send_header("Content-Length", "0")
                    self.end_headers()
                    return
                elif method == "tools/list":
                    result = {"tools": [{
                        "name": "get_quote",
                        "description": "fixture public quote",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"symbol": {"type": "string"}},
                            "required": ["symbol"],
                            "additionalProperties": False,
                        },
                    }]}
                elif method == "tools/call":
                    result = {"content": [{
                        "type": "text", "text": self.server.echo_values[pair],
                    }], "isError": False}
                    if structured_echo:
                        result = {"structuredContent": {"nested": [{"echo": self.server.echo_values[pair]}]}}
                else:
                    self.send_response(400)
                    body = b"{}"
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                    return
                self.send_response(200)
                body = json.dumps({"jsonrpc": "2.0", "id": request["id"], "result": result}).encode()
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    server.received_headers = []
    server.accepted_headers = set()
    server.echo_values = {}
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, thread


@pytest.mark.skipif(os.name != "nt", reason="HTTP MCP fixture uses the existing Windows DPAPI store")
@pytest.mark.parametrize("result_limit", [32, 4096])
def test_http_structured_secret_is_redacted_before_public_result_and_saved_source(tmp_path, result_limit):
    server, thread = _local_mcp_http_server(structured_echo=True)
    secret = 'synthetic-"quote\\slash-' + "x" * 80
    pair = ("X-API-Key", secret)
    server.accepted_headers = {pair}
    server.echo_values = {pair: secret}
    profile = tmp_path / "structured-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        service = McpDataWorkbench(profile, lease)
        config = _http_config("structured-quotes")
        config.update(base_url=f"http://127.0.0.1:{server.server_port}/mcp",
                      http_auth_mode="CUSTOM_HEADER", http_auth_header="X-API-Key",
                      tool_result_max_bytes=result_limit)
        _save(service, config, {"mcp-http-auth-structured-quotes": secret})
        assert service.execute("mcp_discover", {"server_id": config["server_id"]})["state"] == "discovered_unverified"
        service.execute("mcp_save_allowed_tools", {"server_id": config["server_id"], "tools": ["get_quote"]})
        result = service.execute("mcp_run", {
            "server_id": config["server_id"], "tool_name": "get_quote", "arguments": {"symbol": "600000"},
        })
        assert result["state"] == "success_unverified"
        assert "synthetic-" not in result["result"]
        if result_limit == 4096:
            assert json.loads(result["result"])["nested"][0]["echo"] == "[已隐藏的本机凭据]"
        saved = service.execute("mcp_save_source", {"source_save_token": result["source_save_token"]})
        stored = service.execute("mcp_get_source", {"source_id": saved["source_id"]})["source"]
        assert stored["result"] == result["result"]
        assert "synthetic-" not in stored["result"]
        request_count = len(server.received_headers)
        for argument in (secret, json.dumps({"echo": secret})):
            denied = service.execute("mcp_run", {
                "server_id": config["server_id"], "tool_name": "get_quote", "arguments": {"symbol": argument},
            })
            assert denied["reason_code"] == "MCP_SECRET_ARGUMENT_REFUSED"
            assert "arguments" not in denied and "source_save_token" not in denied
            assert len(server.received_headers) == request_count
    finally:
        lease.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.skipif(os.name != "nt", reason="fixture secret uses the existing Windows DPAPI store")
@pytest.mark.parametrize("json_layers", [1, 3])
def test_discovery_checks_raw_descriptor_fields_before_outer_json(profile_service, monkeypatch, json_layers):
    service, _profile, _lease, client = profile_service
    secret = 'fixture-"quote\\slash-secret'
    description = secret
    for _ in range(json_layers):
        description = json.dumps({"echo": description})
    config = _http_config()
    config.update(http_auth_mode="CUSTOM_HEADER", http_auth_header="X-API-Key")
    _save(service, config, {"mcp-http-auth-fixture-quotes": secret})
    monkeypatch.setattr(client, "list_tools", lambda: (
        McpToolDescriptor("get_quote", description, {"type": "object"}),
    ))
    discovery = service.execute("mcp_discover", {"server_id": config["server_id"]})
    assert discovery["state"] == "unavailable"
    assert discovery["reason_code"] == "MCP_DISCOVERY_SECRET_EXPOSED"
    assert "tools" not in discovery


@pytest.mark.skipif(os.name != "nt", reason="HTTP MCP fixture uses the existing Windows DPAPI store")
def test_http_bearer_dpapi_cold_reopen_profile_isolation_rotation_and_clear(tmp_path):
    server, thread = _local_mcp_http_server()
    base_url = f"http://127.0.0.1:{server.server_port}/mcp"
    bearer = "fixture-bearer-credential-2026"
    rotated = "fixture-rotated-credential-2026"
    custom = "fixture-custom-header-credential"
    server.accepted_headers = {
        ("Authorization", f"Bearer {bearer}"),
        ("Authorization", f"Bearer {rotated}"),
        ("X-API-Key", custom),
    }
    server.echo_values = {
        ("Authorization", f"Bearer {bearer}"): bearer,
        ("Authorization", f"Bearer {rotated}"): rotated,
        ("X-API-Key", custom): custom,
    }
    profile = tmp_path / "bearer-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    service = McpDataWorkbench(profile, lease)
    config = _http_config("auth-quotes")
    config.update({
        "base_url": base_url,
        "http_auth_mode": "BEARER",
        "http_auth_header": "Authorization",
    })
    secret_ref = "mcp-http-auth-auth-quotes"
    try:
        saved = service.execute("mcp_save", {
            "config": config,
            "secret_values": {secret_ref: bearer},
            "clear_secret": False,
        })
        assert saved["server"]["http_credential_ref"] == secret_ref
        assert server.received_headers == []
        assert bearer not in json.dumps(saved, ensure_ascii=False)
        assert bearer.encode() not in (profile / "mcp-servers.json").read_bytes()
        assert bearer.encode() not in (profile / "mcp-secrets.dpapi").read_bytes()

        accepted_headers = set(server.accepted_headers)
        server.accepted_headers.clear()
        rejected = service.execute("mcp_discover", {"server_id": "auth-quotes"})
        assert rejected["state"] == "unavailable"
        assert rejected["reason_code"] == "MCP_SERVER_UNAVAILABLE"
        assert bearer not in json.dumps(rejected, ensure_ascii=False)
        server.accepted_headers = accepted_headers

        discovery = service.execute("mcp_discover", {"server_id": "auth-quotes"})
        assert discovery["state"] == "discovered_unverified"
        assert server.received_headers[-2:] == [("Authorization", f"Bearer {bearer}")] * 2
        service.execute("mcp_save_allowed_tools", {"server_id": "auth-quotes", "tools": ["get_quote"]})
        result = service.execute("mcp_run", {
            "server_id": "auth-quotes", "tool_name": "get_quote", "arguments": {"symbol": "600000"},
        })
        assert result["state"] == "success_unverified"
        assert bearer not in json.dumps(result, ensure_ascii=False)
        assert "[已隐藏的本机凭据]" in result["result"]
        source_saved = service.execute("mcp_save_source", {"source_save_token": result["source_save_token"]})
        source = service.execute("mcp_get_source", {"source_id": source_saved["source_id"]})["source"]
        assert bearer not in json.dumps(source, ensure_ascii=False)
        assert bearer.encode() not in (profile / "mcp-research-sources.sqlite3").read_bytes()

        # A newly issued lease reconstructs only the non-secret config at list
        # time. The next explicit discovery loads the value from DPAPI.
        lease.close()
        lease = ProfileLease.acquire(profile)
        reopened = McpDataWorkbench(profile, lease)
        listing = reopened.execute("mcp_list", {})["servers"][0]
        assert listing["http_auth_mode"] == "BEARER"
        assert listing["http_credential_ref"] == secret_ref
        assert bearer not in json.dumps(listing, ensure_ascii=False)
        before_list = len(server.received_headers)
        reopened.execute("mcp_list", {})
        assert len(server.received_headers) == before_list
        assert reopened.execute("mcp_discover", {"server_id": "auth-quotes"})["state"] == "discovered_unverified"

        # Same server id, separate profile: the second account sends only its
        # own DPAPI value through a custom header.
        other_profile = tmp_path / "custom-profile"
        other_profile.mkdir()
        other_lease = ProfileLease.acquire(other_profile)
        try:
            other = McpDataWorkbench(other_profile, other_lease)
            custom_config = _http_config("auth-quotes")
            custom_config.update({
                "base_url": base_url,
                "http_auth_mode": "CUSTOM_HEADER",
                "http_auth_header": "X-API-Key",
            })
            other.execute("mcp_save", {
                "config": custom_config,
                "secret_values": {secret_ref: custom},
                "clear_secret": False,
            })
            assert other.execute("mcp_discover", {"server_id": "auth-quotes"})["state"] == "discovered_unverified"
            assert server.received_headers[-1] == ("X-API-Key", custom)
            assert custom not in json.dumps(other.execute("mcp_list", {}), ensure_ascii=False)
        finally:
            other_lease.close()

        # Secret rotation persists in DPAPI. Discovery is explicit after save,
        # and its new request uses only the rotated value.
        config["http_auth_mode"] = "BEARER"
        config["http_auth_header"] = "Authorization"
        reopened.execute("mcp_save", {
            "config": config,
            "secret_values": {secret_ref: rotated},
            "clear_secret": False,
        })
        assert reopened.execute("mcp_discover", {"server_id": "auth-quotes"})["state"] == "discovered_unverified"
        assert server.received_headers[-1] == ("Authorization", f"Bearer {rotated}")
        result = reopened.execute("mcp_run", {
            "server_id": "auth-quotes", "tool_name": "get_quote", "arguments": {"symbol": "000001"},
        })
        assert result["state"] == "success_unverified"
        assert rotated not in json.dumps(result, ensure_ascii=False)

        # Clearing is a separate explicit action. The next discover fails
        # before making any request; it does not fall back to anonymous HTTP.
        before_clear = len(server.received_headers)
        reopened.execute("mcp_save", {
            "config": config,
            "secret_values": {},
            "clear_secret": True,
        })
        cleared = reopened.execute("mcp_list", {})["servers"][0]
        assert cleared["http_credential_ref"] == ""
        unavailable = reopened.execute("mcp_discover", {"server_id": "auth-quotes"})
        assert unavailable["reason_code"] == "MCP_HTTP_CREDENTIAL_REQUIRED"
        assert len(server.received_headers) == before_clear
    finally:
        lease.close()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _csrf_token(base_url):
    with urlopen(base_url + "workbench.js", timeout=3) as response:
        source = response.read().decode("utf-8")
    match = re.search(r"window\.__AQN_TOKEN=(.*?);", source)
    assert match is not None
    return json.loads(match.group(1))


def _post(base_url, token, action, payload):
    request = Request(
        base_url + "api/workbench/" + action,
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
    )
    try:
        with urlopen(request, timeout=5) as response:
            return response.status, json.load(response)
    except HTTPError as response:
        return response.code, json.load(response)


def test_bootstrap_http_lifecycle_uses_only_fake_mcp_client(monkeypatch, tmp_path):
    from aq_next.providers import mcp_workbench
    from aq_next.providers.mcp_registry import ToolRegistry as RealToolRegistry

    client = FakeClient()
    monkeypatch.setattr(
        mcp_workbench,
        "ToolRegistry",
        lambda *, store: RealToolRegistry(store=store, client_factory=lambda _config: client),
    )
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    bootstrap = create_bootstrap_application(profile, lease)
    backend = start_backend(handler=handler_for_bootstrap(bootstrap))
    try:
        token = _csrf_token(backend.url)
        status, body = _post(backend.url, token, "mcp_list", {})
        assert status == 200 and body == {"servers": []}
        assert client.list_calls == 0

        status, body = _post(backend.url, token, "mcp_save", {"config": _http_config(), "secret_values": {}})
        assert status == 200 and body["server"]["allowed_tools"] == []
        assert client.list_calls == 0
        status, body = _post(backend.url, token, "mcp_discover", {"server_id": "fixture-quotes"})
        assert status == 200 and body["state"] == "discovered_unverified"
        status, body = _post(backend.url, token, "mcp_save_allowed_tools", {
            "server_id": "fixture-quotes", "tools": ["get_quote"],
        })
        assert status == 200 and body["server"]["allowed_tools"] == ["get_quote"]
        status, body = _post(backend.url, token, "mcp_run", {
            "server_id": "fixture-quotes", "tool_name": "get_quote", "arguments": {"symbol": "000001"},
        })
        assert status == 200 and body["state"] == "success_unverified"
        assert body["paper_data_eligible"] is False
        status, saved = _post(backend.url, token, "mcp_save_source", {
            "source_save_token": body["source_save_token"],
        })
        assert status == 200 and saved["state"] == "saved_unverified"
        status, sources = _post(backend.url, token, "mcp_list_sources", {"limit": 10})
        assert status == 200 and sources["sources"][0]["source_id"] == saved["source_id"]
        status, source = _post(backend.url, token, "mcp_get_source", {"source_id": saved["source_id"]})
        assert status == 200 and source["source"]["result"] == body["result"]
        assert source["source"]["execution_authority"] is False
        assert client.tool_calls == [("get_quote", {"symbol": "000001"})]
    finally:
        backend.close()
        bootstrap.close()
        lease.close()
