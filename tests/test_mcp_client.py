"""MCP client: protocol parsing (injectable runner) and AppContainer integration.

The protocol layer is exercised everywhere by injecting a ``runner`` that
returns canned bytes, so it needs no Windows AppContainer.  The AppContainer
integration test compiles a real in-box C# stub server and drives it through
``run_appcontainer`` exactly as the trusted host would.
"""

from __future__ import annotations

import json
import io
import os
from pathlib import Path
import shutil
import subprocess
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from http.client import HTTPResponse
from threading import Event, Thread

import pytest

from aq_next.providers.mcp_client import (
    HttpMcpClient,
    McpClientError,
    RunOutcome,
    StdioMcpClient,
)
from aq_next.providers.mcp_config import McpServerConfig


# --------------------------------------------------------------------------
# protocol layer (no AppContainer)
# --------------------------------------------------------------------------
def _stdio_config(**overrides) -> McpServerConfig:
    base = dict(
        server_id="stub",
        display_name="stub",
        transport="stdio",
        enabled=True,
        command=r"C:\stub\server.exe",
        cwd=r"C:\stub\work",
        scope_root=r"C:\stub",
        timeout_seconds=5,
        max_output_bytes=65536,
        tool_result_max_bytes=8192,
    )
    base.update(overrides)
    return McpServerConfig(**base)


def _frame(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


def _runner_returning(lines, *, exit_code: int = 0, timed_out: bool = False):
    stdout = ("\n".join(lines) + "\n").encode("utf-8") if lines else b""

    def run(_payload: bytes) -> RunOutcome:
        return RunOutcome(stdout=stdout, stderr=b"", exit_code=exit_code, timed_out=timed_out)

    return run


def _initialize_response() -> str:
    return _frame({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-06-18"}})


def _tools_list_response() -> str:
    return _frame({
        "jsonrpc": "2.0",
        "id": 2,
        "result": {
            "tools": [
                {
                    "name": "read_quote",
                    "description": "read only quote",
                    "inputSchema": {
                        "type": "object",
                        "properties": {"symbol": {"type": "string"}},
                        "required": ["symbol"],
                        "additionalProperties": False,
                    },
                }
            ]
        },
    })


def _tools_call_response(text: str = "quote-ok", *, is_error: bool = False) -> str:
    return _frame({
        "jsonrpc": "2.0",
        "id": 2,
        "result": {"content": [{"type": "text", "text": text}], "isError": is_error},
    })


def test_stdin_carries_three_newline_delimited_frames() -> None:
    captured: list[bytes] = []

    def run(payload: bytes) -> RunOutcome:
        captured.append(payload)
        return RunOutcome(
            stdout=(_initialize_response() + "\n" + _tools_list_response() + "\n").encode(),
            stderr=b"",
            exit_code=0,
            timed_out=False,
        )

    client = StdioMcpClient(_stdio_config(), scope_root=Path(r"C:\stub"), env={}, runner=run)
    client.list_tools()

    lines = captured[0].decode("utf-8").splitlines()
    assert len(lines) == 3
    first = json.loads(lines[0])
    assert first["method"] == "initialize"
    assert first["params"]["protocolVersion"] == "2025-06-18"
    assert first["params"]["clientInfo"] == {"name": "astraquant-next", "version": "1"}
    notification = json.loads(lines[1])
    assert notification["method"] == "notifications/initialized"
    assert "id" not in notification
    assert json.loads(lines[2])["method"] == "tools/list"


def test_list_tools_round_trip() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([_initialize_response(), _tools_list_response()]),
    )
    tools = client.list_tools()
    assert [tool.name for tool in tools] == ["read_quote"]
    assert tools[0].description == "read only quote"
    assert tools[0].input_schema["required"] == ["symbol"]


def test_call_tool_round_trip() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([_initialize_response(), _tools_call_response("hello")]),
    )
    result = client.call_tool("read_quote", {"symbol": "600000"})
    assert result.content_text == "hello"
    assert result.is_error is False
    assert result.truncated is False
    assert result.raw_bytes == len("hello")


def test_jsonrpc_error_object_raises_tool_error() -> None:
    error_line = _frame({"jsonrpc": "2.0", "id": 2, "error": {"code": -32000, "message": "boom"}})
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([_initialize_response(), error_line]),
    )
    with pytest.raises(McpClientError) as error:
        client.call_tool("read_quote", {})
    assert error.value.code == "MCP_TOOL_ERROR"


def test_non_json_noise_lines_are_skipped() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([
            "mcp-stub: server starting up",
            "not json at all {{{",
            _initialize_response(),
            _tools_list_response(),
        ]),
    )
    assert [tool.name for tool in client.list_tools()] == ["read_quote"]


def test_result_is_truncated_by_utf8_bytes() -> None:
    client = StdioMcpClient(
        _stdio_config(tool_result_max_bytes=16),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([_initialize_response(), _tools_call_response("X" * 100)]),
    )
    result = client.call_tool("read_quote", {})
    assert result.truncated is True
    assert result.raw_bytes == 100
    assert len(result.content_text.encode("utf-8")) == 16


def test_timeout_raises_server_unavailable() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([], timed_out=True),
    )
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_SERVER_UNAVAILABLE"


def test_nonzero_exit_without_response_raises_server_unavailable() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([], exit_code=1),
    )
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_SERVER_UNAVAILABLE"


def test_clean_exit_without_response_raises_protocol_invalid() -> None:
    client = StdioMcpClient(
        _stdio_config(),
        scope_root=Path(r"C:\stub"),
        env={},
        runner=_runner_returning([_initialize_response()]),
    )
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_PROTOCOL_INVALID"


def test_wrong_transport_is_rejected() -> None:
    with pytest.raises(McpClientError) as stdio_error:
        StdioMcpClient(_stdio_config(transport="http"), scope_root=Path(r"C:\stub"), env={})
    assert stdio_error.value.code == "MCP_TRANSPORT_INVALID"

    with pytest.raises(McpClientError) as http_error:
        HttpMcpClient(_stdio_config())
    assert http_error.value.code == "MCP_TRANSPORT_INVALID"


# --------------------------------------------------------------------------
# http transport (injected opener)
# --------------------------------------------------------------------------
class _FakeResponse:
    def __init__(self, body: bytes, *, status=200, headers=None) -> None:
        self._body = body
        self._sent = False
        self.status = status
        self.headers = {"Content-Type": "application/json", **(headers or {})}
        self.was_closed = False

    def read1(self, _size: int) -> bytes:
        if self._sent:
            return b""
        self._sent = True
        return self._body

    def close(self) -> None:
        self.was_closed = True


def _http_config(**overrides) -> McpServerConfig:
    base = dict(
        server_id="http-stub",
        display_name="http-stub",
        transport="http",
        enabled=True,
        base_url="http://127.0.0.1:9/v1",
        network="PRIVATE",
        timeout_seconds=5,
        max_output_bytes=65536,
        tool_result_max_bytes=8192,
    )
    base.update(overrides)
    return McpServerConfig(**base)


def test_http_list_and_call_round_trip() -> None:
    seen_headers = []

    def opener(request, *, timeout):
        seen_headers.append({key.casefold() for key, _value in request.header_items()})
        message = json.loads(request.data.decode("utf-8"))
        if message["method"] == "notifications/initialized":
            return _FakeResponse(b"", status=202)
        if message["id"] == 1:
            body = _initialize_response()
        elif message["method"] == "tools/list":
            body = _tools_list_response()
        else:
            body = _tools_call_response("http-ok")
        return _FakeResponse(body.encode("utf-8"))

    client = HttpMcpClient(_http_config(), opener=opener)
    assert [tool.name for tool in client.list_tools()] == ["read_quote"]
    assert client.call_tool("read_quote", {"symbol": "600000"}).content_text == "http-ok"
    assert all("authorization" not in headers and "x-api-key" not in headers for headers in seen_headers)


def test_http_custom_auth_header_is_added_to_each_request() -> None:
    seen = []

    def opener(request, *, timeout):
        seen.append(request.get_header("X-api-key"))
        message = json.loads(request.data.decode("utf-8"))
        if message["method"] == "notifications/initialized":
            return _FakeResponse(b"", status=202)
        if message["id"] == 1:
            body = _initialize_response()
        else:
            body = _tools_list_response()
        return _FakeResponse(body.encode("utf-8"))

    config = _http_config(
        http_auth_mode="CUSTOM_HEADER",
        http_auth_header="X-API-Key",
        http_credential_ref="mcp-http-auth-http-stub",
    )
    client = HttpMcpClient(config, auth_secret="fixture-custom-key", opener=opener)
    assert [tool.name for tool in client.list_tools()] == ["read_quote"]
    assert seen == ["fixture-custom-key"] * 3


@pytest.mark.parametrize(
    ("mode", "header", "secret", "expected"),
    [
        ("BEARER", "Authorization", None, "MCP_HTTP_CREDENTIAL_REQUIRED"),
        ("BEARER", "Authorization", "fixture\r\nX-Injected: yes", "MCP_HTTP_CREDENTIAL_INVALID"),
        ("CUSTOM_HEADER", "X-API-Key", "fixture\nkey", "MCP_HTTP_CREDENTIAL_INVALID"),
    ],
)
def test_http_auth_credentials_fail_closed_without_exposing_values(mode, header, secret, expected) -> None:
    config = _http_config(
        http_auth_mode=mode,
        http_auth_header=header,
        http_credential_ref="mcp-http-auth-http-stub",
    )
    with pytest.raises(McpClientError) as error:
        HttpMcpClient(config, auth_secret=secret)
    assert error.value.code == expected
    assert "fixture" not in str(error.value)


def test_http_redirect_is_refused() -> None:
    from urllib.error import HTTPError

    def opener(request, *, timeout):
        raise HTTPError(request.full_url, 302, "Found", {}, None)

    client = HttpMcpClient(_http_config(), opener=opener)
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"


def test_real_http_redirect_is_refused_before_auth_header_can_be_replayed() -> None:
    paths = []
    auth_headers = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            paths.append(self.path)
            auth_headers.append(self.headers.get("Authorization"))
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "/target")
                self.send_header("Content-Length", "0")
                self.end_headers()
                return
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, _format, *_args):
            return

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    secret = "fixture-redirect-bearer"
    config = _http_config(
        base_url=f"http://127.0.0.1:{server.server_port}/redirect",
        http_auth_mode="BEARER",
        http_auth_header="Authorization",
        http_credential_ref="mcp-http-auth-http-stub",
    )
    try:
        client = HttpMcpClient(config, auth_secret=secret)
        with pytest.raises(McpClientError) as error:
            client.list_tools()
        assert error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"
        assert secret not in str(error.value)
        assert paths == ["/redirect"]
        assert auth_headers == [f"Bearer {secret}"]
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def test_http_final_url_mismatch_from_injected_opener_is_refused_and_closed() -> None:
    class MismatchedUrlResponse(_FakeResponse):
        status = 200

        def __init__(self):
            super().__init__(_frame({"jsonrpc": "2.0", "id": 1, "result": {}}).encode("utf-8"))
            self.was_closed = False

        def geturl(self):
            return "http://127.0.0.1:10/unapproved"

        def close(self):
            self.was_closed = True

    response = MismatchedUrlResponse()
    config = _http_config(
        http_auth_mode="BEARER",
        http_auth_header="Authorization",
        http_credential_ref="mcp-http-auth-http-stub",
    )
    client = HttpMcpClient(config, auth_secret="fixture-final-url-secret", opener=lambda request, *, timeout: response)
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_ENDPOINT_NOT_ALLOWED"
    assert response.was_closed


def test_http_response_too_large_is_refused() -> None:
    def opener(request, *, timeout):
        message = json.loads(request.data.decode("utf-8"))
        body = _frame({"jsonrpc": "2.0", "id": message["id"], "result": {"blob": "X" * 4000}})
        return _FakeResponse(body.encode("utf-8"))

    client = HttpMcpClient(_http_config(max_output_bytes=1024), opener=opener)
    with pytest.raises(McpClientError) as error:
        client.list_tools()
    assert error.value.code == "MCP_RESPONSE_TOO_LARGE"


def test_http_session_initialization_and_sse_response_without_waiting_for_eof() -> None:
    requests = []
    release_stream = Event()

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def do_POST(self):  # noqa: N802
            message = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            requests.append((message, {key.casefold(): value for key, value in self.headers.items()}))
            if message["method"] == "initialize":
                body = _initialize_response().encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("MCP-Session-Id", "fixture-session")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)
            elif message["method"] == "notifications/initialized":
                self.send_response(202)
                self.send_header("Content-Length", "0")
                self.end_headers()
            else:
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream")
                self.end_headers()
                self.wfile.write(b': heartbeat\r\n\r\ndata: {"jsonrpc":"2.0","method":"notifications/progress"}\r\n\r\n')
                self.wfile.write(("event: message\r\ndata: " + _tools_call_response("真实协议") + "\r\n\r\n").encode())
                self.wfile.flush()
                release_stream.wait(5)
                self.close_connection = True

        def log_message(self, *_args):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    server.daemon_threads = True
    thread = Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        client = HttpMcpClient(_http_config(base_url=f"http://127.0.0.1:{server.server_port}/mcp", timeout_seconds=2))
        result = client.call_tool("read_quote", {"symbol": "600000"})
        assert result.content_text == "真实协议"
        assert [message["method"] for message, _ in requests] == [
            "initialize", "notifications/initialized", "tools/call",
        ]
        for _, headers in requests:
            assert "application/json" in headers["accept"]
            assert "text/event-stream" in headers["accept"]
        for _, headers in requests[1:]:
            assert headers["mcp-session-id"] == "fixture-session"
            assert headers["mcp-protocol-version"] == "2025-06-18"
    finally:
        release_stream.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


@pytest.mark.parametrize(
    ("body", "headers", "code"),
    [
        ({"jsonrpc": "2.0", "id": 1, "result": {}}, {}, "MCP_PROTOCOL_VERSION_UNSUPPORTED"),
        ({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2099-01-01"}}, {}, "MCP_PROTOCOL_VERSION_UNSUPPORTED"),
        ({"jsonrpc": "2.0", "id": 1, "result": {"protocolVersion": "2025-06-18"}}, {"MCP-Session-Id": "bad\r\nsession"}, "MCP_PROTOCOL_INVALID"),
        ({"jsonrpc": "2.0", "id": True, "result": {}}, {}, "MCP_PROTOCOL_INVALID"),
        ({"id": 1, "result": {}}, {}, "MCP_PROTOCOL_INVALID"),
    ],
)
def test_http_invalid_initialization_stops_before_tool_request(body, headers, code) -> None:
    response = _FakeResponse(json.dumps(body).encode(), headers=headers)
    calls = []

    def opener(request, *, timeout):
        calls.append(request)
        return response

    with pytest.raises(McpClientError) as error:
        HttpMcpClient(_http_config(), opener=opener).list_tools()
    assert error.value.code == code
    assert len(calls) == 1
    assert response.was_closed


def _http_operation_opener(tool_response):
    def opener(request, *, timeout):
        message = json.loads(request.data)
        if message["method"] == "initialize":
            return _FakeResponse(_initialize_response().encode())
        if message["method"] == "notifications/initialized":
            return _FakeResponse(b"", status=202)
        return tool_response
    return opener


@pytest.mark.parametrize(
    ("body", "code"),
    [
        (b"data: invalid\n\n", "MCP_PROTOCOL_INVALID"),
        (b"data: \xff\n\n", "MCP_PROTOCOL_INVALID"),
        (b'data: {"jsonrpc":"2.0","id":99,"result":{}}\n\n', "MCP_PROTOCOL_INVALID"),
        (b'data: {"jsonrpc":"2.0","id":2,"error":{"code":-32000}}\n\n', "MCP_TOOL_ERROR"),
        (b": " + b"x" * 2000 + b"\n\n", "MCP_RESPONSE_TOO_LARGE"),
    ],
)
def test_http_sse_errors_and_total_size_bound(body, code) -> None:
    response = _FakeResponse(body, headers={"Content-Type": "text/event-stream"})
    client = HttpMcpClient(_http_config(max_output_bytes=1024), opener=_http_operation_opener(response))
    with pytest.raises(McpClientError) as error:
        client.call_tool("read_quote", {})
    assert error.value.code == code
    assert response.was_closed


@pytest.mark.parametrize("content_type", ["application/json", "text/event-stream"])
def test_http_absolute_deadline_bounds_trickled_body(monkeypatch, content_type) -> None:
    now = [0.0]
    monkeypatch.setattr("aq_next.providers.mcp_client.time.monotonic", lambda: now[0])

    class SlowResponse(_FakeResponse):
        reads = 0

        def read1(self, _size):
            self.reads += 1
            now[0] += 0.6
            return b": keepalive\n\n" if content_type == "text/event-stream" else b" "

    response = SlowResponse(b"", headers={"Content-Type": content_type})
    client = HttpMcpClient(_http_config(timeout_seconds=1), opener=_http_operation_opener(response))
    with pytest.raises(McpClientError) as error:
        client.call_tool("read_quote", {})
    assert error.value.code == "MCP_SERVER_UNAVAILABLE"
    assert response.reads == 2
    assert response.was_closed


def test_http_structured_content_only_is_preserved_and_bounded() -> None:
    structured = {"symbol": "浦发银行", "close": 10}
    body = {"jsonrpc": "2.0", "id": 2, "result": {"structuredContent": structured}}
    response = _FakeResponse(json.dumps(body).encode())
    client = HttpMcpClient(_http_config(tool_result_max_bytes=24), opener=_http_operation_opener(response))
    result = client.call_tool("read_quote", {})
    expected = json.dumps(structured, ensure_ascii=False, separators=(",", ":")).encode()
    assert result.raw_bytes == len(expected)
    assert result.content_text == expected[:24].decode(errors="ignore")
    assert result.truncated


def test_http_rejects_content_length_body_truncated_after_valid_json() -> None:
    body = json.dumps({"jsonrpc": "2.0", "id": 2, "result": {"content": []}}).encode()
    wire = (b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: "
            + str(len(body) + 100).encode() + b"\r\n\r\n" + body)

    class MemorySocket:
        def makefile(self, *_args):
            return io.BytesIO(wire)

    response = HTTPResponse(MemorySocket())
    response.url = _http_config().base_url
    response.begin()
    with pytest.raises(McpClientError, match="MCP_PROTOCOL_INVALID: incomplete HTTP response"):
        HttpMcpClient(_http_config(), opener=_http_operation_opener(response)).call_tool("read_quote", {})
    assert response.isclosed()


@pytest.mark.parametrize("headers", [
    {"Content-Length": "-1"},
    {"Content-Length": "8,8"},
    {"Transfer-Encoding": "gzip"},
    {"Content-Length": "8", "Transfer-Encoding": "chunked"},
])
def test_http_rejects_ambiguous_or_invalid_framing(headers) -> None:
    response = _FakeResponse(b"{}", headers=headers)
    with pytest.raises(McpClientError, match="MCP_PROTOCOL_INVALID"):
        HttpMcpClient(_http_config(), opener=_http_operation_opener(response)).call_tool("read_quote", {})
    assert response.was_closed


@pytest.mark.parametrize("newline", [b"\n", b"\r\n", b"\r"])
@pytest.mark.parametrize("bom", [b"", b"\xef\xbb\xbf"])
def test_http_sse_line_endings_and_bom_across_single_byte_chunks(newline, bom) -> None:
    frame = json.dumps({"jsonrpc": "2.0", "id": 2, "result": {
        "content": [{"type": "text", "text": "浦发银行"}],
    }}, ensure_ascii=False).encode()
    stream = bom + b": heartbeat" + newline * 2 + b"data: " + frame + newline * 2

    class FragmentedResponse(_FakeResponse):
        def read1(self, size):
            return fragments.read(min(size, 1))

    fragments = io.BytesIO(stream)
    response = FragmentedResponse(b"", headers={"Content-Type": "text/event-stream"})
    result = HttpMcpClient(_http_config(), opener=_http_operation_opener(response)).call_tool("read_quote", {})
    assert result.content_text == "浦发银行"
    assert response.was_closed


@pytest.mark.parametrize("ending", [b"", b"\n", b"\r", b"\r\n"])
def test_http_sse_eof_does_not_dispatch_unterminated_event(ending) -> None:
    body = b'data: {"jsonrpc":"2.0","id":2,"result":{"content":[]}}' + ending
    response = _FakeResponse(body, headers={"Content-Type": "text/event-stream"})
    with pytest.raises(McpClientError, match="MCP_PROTOCOL_INVALID: no matching SSE response frame"):
        HttpMcpClient(_http_config(), opener=_http_operation_opener(response)).call_tool("read_quote", {})
    assert response.was_closed


def test_http_operation_shares_deadline_across_initialization_and_tool(monkeypatch) -> None:
    now = [0.0]
    methods, timeouts = [], []
    monkeypatch.setattr("aq_next.providers.mcp_client.time.monotonic", lambda: now[0])

    def opener(request, *, timeout):
        methods.append(json.loads(request.data)["method"])
        timeouts.append(timeout)
        now[0] += 0.6
        return (_FakeResponse(_initialize_response().encode()) if methods[-1] == "initialize"
                else _FakeResponse(b"", status=202))

    with pytest.raises(McpClientError, match="MCP_SERVER_UNAVAILABLE"):
        HttpMcpClient(_http_config(timeout_seconds=1), opener=opener).list_tools()
    assert methods == ["initialize", "notifications/initialized"]
    assert timeouts == pytest.approx([1, 0.4])


@pytest.mark.parametrize("transport", ["http", "stdio"])
@pytest.mark.parametrize("structured", [False, True])
def test_credential_is_redacted_before_result_truncation(transport, structured) -> None:
    secret = 'synthetic-"quote\\slash-' + "s" * 100
    tool_result = ({"structuredContent": {"nested": [{"echo": secret}]}} if structured else
                   {"content": [{"type": "text", "text": secret[:12]},
                                {"type": "text", "text": secret[12:]}]})
    wire = _frame({"jsonrpc": "2.0", "id": 2, "result": tool_result}).encode()
    if transport == "http":
        config = _http_config(http_auth_mode="CUSTOM_HEADER", http_auth_header="X-API-Key",
                              http_credential_ref="mcp-http-auth-http-stub", tool_result_max_bytes=32)
        client = HttpMcpClient(config, auth_secret=secret, opener=_http_operation_opener(_FakeResponse(wire)))
    else:
        config = _stdio_config(env_keys=("TOKEN",), tool_result_max_bytes=32)
        client = StdioMcpClient(config, scope_root=Path(config.scope_root), env={"TOKEN": secret},
                                runner=lambda _payload: RunOutcome(wire, b"", 0, False))
    result = client.call_tool("read_quote", {})
    assert "synthetic-" not in result.content_text
    assert "quote" not in result.content_text
    assert len(result.content_text.encode()) <= 32


@pytest.mark.parametrize("json_layers", [0, 1, 3])
def test_http_discovery_rejects_json_escaped_credential(json_layers) -> None:
    secret = 'fixture-"quote\\slash-secret'
    description = secret
    for _ in range(json_layers):
        description = json.dumps({"echo": description})
    wire = _frame({"jsonrpc": "2.0", "id": 2, "result": {
        "tools": [{"name": "read_quote", "description": description, "inputSchema": {}}],
    }}).encode()
    config = _http_config(http_auth_mode="CUSTOM_HEADER", http_auth_header="X-API-Key",
                          http_credential_ref="mcp-http-auth-http-stub")
    with pytest.raises(McpClientError, match="MCP_DISCOVERY_SECRET_EXPOSED") as failure:
        HttpMcpClient(config, auth_secret=secret, opener=_http_operation_opener(_FakeResponse(wire))).list_tools()
    assert secret not in str(failure.value)


def test_nested_json_text_result_cannot_recover_credential_after_decoding() -> None:
    secret = 'fixture-"quote\\slash-secret'
    content = secret
    for _ in range(3):
        content = json.dumps({"echo": content})
    wire = _frame({"jsonrpc": "2.0", "id": 2, "result": {
        "content": [{"type": "text", "text": content}],
    }}).encode()
    config = _http_config(http_auth_mode="CUSTOM_HEADER", http_auth_header="X-API-Key",
                          http_credential_ref="mcp-http-auth-http-stub")
    result = HttpMcpClient(config, auth_secret=secret, opener=_http_operation_opener(_FakeResponse(wire))).call_tool("read_quote", {})
    decoded = result.content_text
    for _ in range(3):
        decoded = json.loads(decoded)["echo"]
    assert decoded == "[已隐藏的本机凭据]"


# --------------------------------------------------------------------------
# AppContainer integration (real run_appcontainer + compiled C# stub)
# --------------------------------------------------------------------------
_PROJECT_ROOT = Path(__file__).resolve().parents[1]
_OUTPUT_ROOT = _PROJECT_ROOT / "build" / "appcontainer-tests"
_CSC = Path(r"C:\Windows\Microsoft.NET\Framework64\v4.0.30319\csc.exe")

_STUB_SOURCE = r'''
using System;
using System.IO;

internal static class McpStub
{
    private static string ExtractId(string line)
    {
        int i = line.IndexOf("\"id\"", StringComparison.Ordinal);
        if (i < 0) return null;
        i = line.IndexOf(':', i);
        if (i < 0) return null;
        i++;
        while (i < line.Length && char.IsWhiteSpace(line[i])) i++;
        if (i >= line.Length) return null;
        if (line[i] == '"')
        {
            int start = ++i;
            while (i < line.Length && line[i] != '"') i++;
            return "\"" + line.Substring(start, i - start) + "\"";
        }
        int s = i;
        while (i < line.Length && (char.IsDigit(line[i]) || line[i] == '-')) i++;
        return line.Substring(s, i - s);
    }

    public static int Main(string[] args)
    {
        string mode = args.Length > 0 ? args[0] : "normal";
        if (mode == "sleep") { System.Threading.Thread.Sleep(30000); return 0; }
        if (mode == "exit1") { Console.In.ReadToEnd(); return 1; }
        if (mode == "noise") Console.WriteLine("mcp-stub: starting up");

        string line;
        while ((line = Console.ReadLine()) != null)
        {
            string id = ExtractId(line);
            if (id == null) continue;
            if (line.IndexOf("tools/list", StringComparison.Ordinal) >= 0)
            {
                Console.WriteLine("{\"jsonrpc\":\"2.0\",\"id\":" + id +
                    ",\"result\":{\"tools\":[{\"name\":\"read_quote\",\"description\":\"read only quote\"," +
                    "\"inputSchema\":{\"type\":\"object\",\"properties\":{\"symbol\":{\"type\":\"string\"}}," +
                    "\"required\":[\"symbol\"],\"additionalProperties\":false}}]}}");
            }
            else if (line.IndexOf("tools/call", StringComparison.Ordinal) >= 0)
            {
                if (mode == "error")
                    Console.WriteLine("{\"jsonrpc\":\"2.0\",\"id\":" + id +
                        ",\"error\":{\"code\":-32000,\"message\":\"boom\"}}");
                else if (mode == "big")
                    Console.WriteLine("{\"jsonrpc\":\"2.0\",\"id\":" + id +
                        ",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"" + new String('X', 20000) + "\"}]}}");
                else
                    Console.WriteLine("{\"jsonrpc\":\"2.0\",\"id\":" + id +
                        ",\"result\":{\"content\":[{\"type\":\"text\",\"text\":\"quote-ok\"}]}}");
            }
            else if (line.IndexOf("initialize", StringComparison.Ordinal) >= 0)
            {
                Console.WriteLine("{\"jsonrpc\":\"2.0\",\"id\":" + id +
                    ",\"result\":{\"protocolVersion\":\"2025-06-18\",\"capabilities\":{}," +
                    "\"serverInfo\":{\"name\":\"stub\",\"version\":\"1\"}}}");
            }
        }
        return 0;
    }
}
'''


def _compile_stub(directory: Path) -> Path:
    if not _CSC.is_file():
        pytest.fail(f"required in-box C# compiler is missing: {_CSC}")
    source = directory / "McpStub.cs"
    executable = directory / "McpStub.exe"
    source.write_text(_STUB_SOURCE, encoding="utf-8")
    result = subprocess.run(
        [str(_CSC), "/nologo", "/target:exe", f"/out:{executable}", str(source)],
        cwd=directory,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        encoding="utf-8",
        errors="replace",
        timeout=30,
        check=False,
    )
    assert result.returncode == 0, result.stdout
    assert executable.is_file()
    return executable


def _minimal_environment(work: Path) -> dict[str, str]:
    system_root = os.environ["SystemRoot"]
    return {
        "ComSpec": str(Path(system_root) / "System32" / "cmd.exe"),
        "Path": str(Path(system_root) / "System32"),
        "SystemDrive": Path(system_root).drive,
        "SystemRoot": system_root,
        "USERPROFILE": os.environ["USERPROFILE"],
        "LOCALAPPDATA": os.environ["LOCALAPPDATA"],
        "WINDIR": system_root,
        "TEMP": str(work),
        "TMP": str(work),
    }


@pytest.mark.skipif(os.name != "nt", reason="Windows AppContainer only")
def test_appcontainer_stdio_end_to_end() -> None:
    from aq_next.providers.windows_appcontainer import (
        create_appcontainer_profile,
        delete_appcontainer_profile,
        grant_appcontainer_access,
        run_appcontainer,
    )

    _OUTPUT_ROOT.mkdir(parents=True, exist_ok=True)
    scope = (_OUTPUT_ROOT / ("run-" + uuid.uuid4().hex)).resolve()
    scope.mkdir()
    server_dir = scope / "server"
    work_dir = scope / "work"
    server_dir.mkdir()
    work_dir.mkdir()
    profile = create_appcontainer_profile(
        "AstraQuant.Next.Test." + uuid.uuid4().hex[:20], scope_root=scope
    )
    try:
        # The ACL must be granted to the still-empty directories, then the
        # executable is compiled in and inherits the container's READ_EXECUTE.
        grant_appcontainer_access(profile, server_dir, access="READ_EXECUTE", scope_root=scope)
        grant_appcontainer_access(profile, work_dir, access="MODIFY", scope_root=scope)
        executable = _compile_stub(server_dir)
        environment = _minimal_environment(work_dir)

        def make_runner(arguments):
            def run(payload: bytes) -> RunOutcome:
                result = run_appcontainer(
                    profile,
                    executable,
                    arguments,
                    cwd=work_dir,
                    environment=environment,
                    input_bytes=payload,
                    timeout_seconds=8,
                    max_output_bytes=65536,
                )
                return RunOutcome(
                    stdout=result.stdout,
                    stderr=result.stderr,
                    exit_code=result.exit_code,
                    timed_out=result.timed_out,
                )

            return run

        def make_config(**overrides) -> McpServerConfig:
            base = dict(
                server_id="stub",
                display_name="stub",
                transport="stdio",
                enabled=True,
                command=str(executable),
                cwd=str(work_dir),
                scope_root=str(scope),
                timeout_seconds=8,
                max_output_bytes=65536,
                tool_result_max_bytes=8192,
            )
            base.update(overrides)
            return McpServerConfig(**base)

        # Real AppContainer execution of initialize + tools/list.
        client = StdioMcpClient(
            make_config(), scope_root=scope, env=environment, runner=make_runner(())
        )
        tools = client.list_tools()
        assert [tool.name for tool in tools] == ["read_quote"]
        assert tools[0].input_schema["required"] == ["symbol"]

        # Real AppContainer execution of initialize + tools/call.
        result = client.call_tool("read_quote", {"symbol": "600000"})
        assert result.content_text == "quote-ok"
        assert result.is_error is False

        # Real JSON-RPC error object round-trips through the AppContainer.
        error_client = StdioMcpClient(
            make_config(args=("error",)),
            scope_root=scope,
            env=environment,
            runner=make_runner(("error",)),
        )
        with pytest.raises(McpClientError) as error:
            error_client.call_tool("read_quote", {"symbol": "600000"})
        assert error.value.code == "MCP_TOOL_ERROR"
    finally:
        try:
            delete_appcontainer_profile(profile)
        except BaseException:
            pass
        # Best-effort cleanup.  On this host a bulk-delete guardrail can raise
        # SystemExit from shutil.rmtree once a run has deleted many files; that
        # is an environment artifact, not a test failure, so it must not fail
        # the test (the assertions above already ran against real AppContainer
        # output).
        try:
            shutil.rmtree(scope, ignore_errors=True)
        except BaseException:
            pass
