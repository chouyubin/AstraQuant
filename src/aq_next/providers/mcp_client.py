"""Newline-delimited JSON-RPC 2.0 clients for the two MCP transports.

Design choice — one-shot stdio sessions (deliberate, not a shortcut)
-------------------------------------------------------------------
``providers/windows_appcontainer.run_appcontainer`` is a *batch* primitive: it
writes ``input_bytes`` once, drains stdout/stderr, waits for exit, and forbids
two concurrent runs of the same profile through ``_active_profile_ids``.  It
cannot host a long-lived ``initialize -> tools/list -> tools/call`` session.

``StdioMcpClient`` therefore performs **one one-shot AppContainer invocation per
operation**.  ``list_tools`` writes three newline-delimited frames
(``initialize`` request, ``notifications/initialized`` notification,
``tools/list`` request) and matches the response by id.  ``call_tool`` does the
same with a ``tools/call`` frame.  This is intentionally the *stricter* choice:
there is no resident process and no session state that a hostile server could
hijack across calls.  A server that needs cross-call state simply fails
(fail-closed); isolation is never relaxed to accommodate it.

Non-Windows hosts fail closed.  AstraQuant Next is a Windows-only product
(WebView2, DPAPI, w32tm); a silent fall back to a plain ``subprocess`` would
grant the server the very handles AppContainer exists to deny, so it is refused
with ``MCP_APPCONTAINER_UNAVAILABLE``.
"""

from __future__ import annotations

from dataclasses import dataclass
from http.client import HTTPException
import json
import os
from pathlib import Path
import re
import time
from typing import Any, Callable, Mapping, Sequence
from urllib.error import HTTPError, URLError
from urllib.request import Request

from aq_next.providers.budgeted import _default_opener
from aq_next.providers.mcp_config import McpConfigError, McpServerConfig, validate_server_config
from aq_next.providers.windows_appcontainer import (
    AppContainerError,
    create_appcontainer_profile,
    delete_appcontainer_profile,
    grant_appcontainer_access,
    run_appcontainer,
)


PROTOCOL_VERSION = "2025-06-18"
CLIENT_INFO: dict[str, str] = {"name": "astraquant-next", "version": "1"}


class McpClientError(RuntimeError):
    """A stable, machine-readable MCP transport/protocol failure."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


@dataclass(frozen=True)
class McpToolDescriptor:
    name: str
    description: str
    input_schema: Mapping[str, Any]


@dataclass(frozen=True)
class McpToolResult:
    content_text: str
    is_error: bool
    raw_bytes: int
    truncated: bool


@dataclass(frozen=True)
class RunOutcome:
    """Transport-neutral result of one isolated run (injectable for tests)."""

    stdout: bytes
    stderr: bytes
    exit_code: int
    timed_out: bool


Runner = Callable[[bytes], RunOutcome]


def _encode_message(message: Mapping[str, Any]) -> bytes:
    return (json.dumps(message, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")


def _initialize_request(request_id: int) -> dict[str, Any]:
    return {
        "jsonrpc": "2.0",
        "id": request_id,
        "method": "initialize",
        "params": {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {},
            "clientInfo": dict(CLIENT_INFO),
        },
    }


def _initialized_notification() -> dict[str, Any]:
    # A notification carries no id; the server must not answer it.
    return {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}}


def _decode_responses(stdout: bytes) -> dict[Any, dict[str, Any]]:
    """Map responses by id, skipping non-JSON noise (server log lines)."""
    responses: dict[Any, dict[str, Any]] = {}
    for line in stdout.split(b"\n"):
        text = line.strip()
        if not text:
            continue
        try:
            message = json.loads(text.decode("utf-8"))
        except (ValueError, UnicodeDecodeError):
            continue  # a log line, not a protocol frame
        if not isinstance(message, dict) or "id" not in message:
            continue
        if "result" in message or "error" in message:
            responses[message["id"]] = message
    return responses


def _truncate_utf8(text: str, maximum: int) -> tuple[str, bool, int]:
    data = text.encode("utf-8")
    if len(data) <= maximum:
        return text, False, len(data)
    return data[:maximum].decode("utf-8", errors="ignore"), True, len(data)


def _redact_mcp_text(text: str, values: Sequence[str]) -> str:
    # JSON text can contain an escaped credential even when the literal value
    # is absent. Replace both forms before any result is truncated or saved.
    candidates = {
        candidate
        for value in values if value
        for candidate in (value, json.dumps(value, ensure_ascii=False)[1:-1],
                          json.dumps(value, ensure_ascii=True)[1:-1])
    }
    for candidate in sorted(candidates, key=len, reverse=True):
        text = text.replace(candidate, "[已隐藏的本机凭据]")
    return text


def _redact_mcp_value(value: Any, values: Sequence[str], *, encoded_depth: int = 0) -> Any:
    if not values:
        return value
    if isinstance(value, str):
        redacted = _redact_mcp_text(value, values)
        if redacted != value or not value.lstrip().startswith(("{", "[", '"')):
            return redacted
        # Descriptions and text blocks can themselves be JSON documents. Check
        # decoded fields before an outer serialization adds another escape layer.
        try:
            nested = json.loads(value)
        except (ValueError, RecursionError):
            return value
        if encoded_depth >= 16:
            return "[已隐藏的深层编码内容]"
        safe = _redact_mcp_value(nested, values, encoded_depth=encoded_depth + 1)
        return json.dumps(safe, ensure_ascii=False, separators=(",", ":")) if safe != nested else value
    if isinstance(value, Mapping):
        return {_redact_mcp_value(str(key), values, encoded_depth=encoded_depth):
                _redact_mcp_value(item, values, encoded_depth=encoded_depth)
                for key, item in value.items()}
    if isinstance(value, list):
        return [_redact_mcp_value(item, values, encoded_depth=encoded_depth) for item in value]
    return value


def _contains_mcp_secret(value: Any, values: Sequence[str]) -> bool:
    if not values:
        return False
    if _redact_mcp_value(value, values) != value:
        return True
    # Retain conservative matching of numeric and other scalar JSON forms.
    serialized = json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    return _redact_mcp_text(serialized, values) != serialized


def _content_text(result: Mapping[str, Any], redacted_values: Sequence[str] = ()) -> str:
    parts = result.get("content", [])
    if not isinstance(parts, list):
        parts = []
    chunks = [
        part["text"]
        for part in parts
        if isinstance(part, Mapping) and isinstance(part.get("text"), str)
    ]
    if any(chunks):
        return _redact_mcp_value("".join(chunks), redacted_values)
    structured = result.get("structuredContent")
    if isinstance(structured, Mapping):
        safe = _redact_mcp_value(structured, redacted_values)
        return _redact_mcp_text(
            json.dumps(safe, ensure_ascii=False, separators=(",", ":")), redacted_values,
        )
    return ""


class _JsonRpcMixin:
    _config: McpServerConfig
    _redacted_values: tuple[str, ...] = ()

    def _tool_descriptors(self, result: Mapping[str, Any]) -> tuple[McpToolDescriptor, ...]:
        if _contains_mcp_secret(result, self._redacted_values):
            raise McpClientError("MCP_DISCOVERY_SECRET_EXPOSED")
        tools = result.get("tools")
        if not isinstance(tools, list):
            raise McpClientError("MCP_PROTOCOL_INVALID", "tools/list result has no tools array")
        descriptors = []
        for tool in tools:
            if not isinstance(tool, Mapping) or not isinstance(tool.get("name"), str):
                raise McpClientError("MCP_PROTOCOL_INVALID", "tool entry is malformed")
            schema = tool.get("inputSchema", {})
            descriptors.append(
                McpToolDescriptor(
                    name=tool["name"],
                    description=str(tool.get("description", "")),
                    input_schema=schema if isinstance(schema, Mapping) else {},
                )
            )
        return tuple(descriptors)

    def _tool_result(self, result: Mapping[str, Any]) -> McpToolResult:
        text = _content_text(result, self._redacted_values)
        truncated_text, truncated, raw_bytes = _truncate_utf8(
            text, int(self._config.tool_result_max_bytes)
        )
        return McpToolResult(
            content_text=truncated_text,
            is_error=bool(result.get("isError", False)),
            raw_bytes=raw_bytes,
            truncated=truncated,
        )


class StdioMcpClient(_JsonRpcMixin):
    """One-shot, AppContainer-isolated stdio MCP client."""

    def __init__(
        self,
        config: McpServerConfig,
        *,
        scope_root: Path,
        env: Mapping[str, str],
        runner: Runner | None = None,
    ) -> None:
        if config.transport != "stdio":
            raise McpClientError("MCP_TRANSPORT_INVALID", "StdioMcpClient requires the stdio transport")
        self._config = config
        self._scope_root = Path(scope_root)
        self._env = dict(env)
        self._redacted_values = tuple(self._env[key] for key in config.env_keys if self._env.get(key))
        self._runner = runner if runner is not None else self._make_runner()

    # -- transport -------------------------------------------------------
    def _make_runner(self) -> Runner:
        config = self._config
        scope_root = self._scope_root
        env = self._env

        def run(payload: bytes) -> RunOutcome:
            if os.name != "nt":
                # Fail closed: never downgrade to a plain subprocess.
                raise McpClientError(
                    "MCP_APPCONTAINER_UNAVAILABLE", "stdio MCP requires the Windows AppContainer"
                )
            scope = Path(scope_root)
            command = Path(config.command)
            cwd = Path(config.cwd)
            profile = None
            try:
                profile = create_appcontainer_profile(
                    "AstraQuant.Next.Test." + os.urandom(10).hex(), scope_root=scope
                )
                grant_appcontainer_access(
                    profile, command.parent, access="READ_EXECUTE", scope_root=scope
                )
                if cwd != command.parent:
                    grant_appcontainer_access(profile, cwd, access="MODIFY", scope_root=scope)
                result = run_appcontainer(
                    profile,
                    command,
                    tuple(config.args),
                    cwd=cwd,
                    environment=dict(env),
                    input_bytes=payload,
                    timeout_seconds=float(config.timeout_seconds),
                    max_output_bytes=int(config.max_output_bytes),
                )
                return RunOutcome(result.stdout, result.stderr, result.exit_code, result.timed_out)
            except AppContainerError as exc:
                raise McpClientError("MCP_APPCONTAINER_UNAVAILABLE", exc.code) from exc
            finally:
                if profile is not None:
                    try:
                        delete_appcontainer_profile(profile)
                    except AppContainerError:
                        pass

        return run

    def _exchange(self, frames: Sequence[Mapping[str, Any]], target_id: int) -> Mapping[str, Any]:
        payload = b"".join(_encode_message(frame) for frame in frames)
        outcome = self._runner(payload)
        responses = _decode_responses(outcome.stdout)
        if target_id in responses:
            response = responses[target_id]
            if "error" in response:
                raise McpClientError("MCP_TOOL_ERROR", str(response["error"]))
            result = response.get("result", {})
            return result if isinstance(result, Mapping) else {}
        if outcome.timed_out:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", "server timed out")
        if outcome.exit_code != 0:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", f"server exited with code {outcome.exit_code}")
        raise McpClientError("MCP_PROTOCOL_INVALID", "no matching response frame")

    # -- public API ------------------------------------------------------
    def list_tools(self) -> tuple[McpToolDescriptor, ...]:
        result = self._exchange(
            (_initialize_request(1), _initialized_notification(), {
                "jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {},
            }),
            2,
        )
        return self._tool_descriptors(result)

    def call_tool(self, name: str, arguments: Mapping[str, Any]) -> McpToolResult:
        result = self._exchange(
            (_initialize_request(1), _initialized_notification(), {
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": name, "arguments": dict(arguments)},
            }),
            2,
        )
        return self._tool_result(result)


class HttpMcpClient(_JsonRpcMixin):
    """Streamable-HTTP MCP client using the direct, proxy-bypassing opener."""

    def __init__(
        self,
        config: McpServerConfig,
        *,
        auth_secret: str | None = None,
        opener: Callable[..., Any] | None = None,
    ) -> None:
        if config.transport != "http":
            raise McpClientError("MCP_TRANSPORT_INVALID", "HttpMcpClient requires the http transport")
        try:
            validate_server_config(config)
        except McpConfigError as exc:
            raise McpClientError(exc.code) from None
        self._config = config
        self._opener = opener if opener is not None else _default_opener
        mode = getattr(config, "http_auth_mode", "NONE")
        if mode == "NONE":
            self._auth_secret = None
        elif mode in {"BEARER", "CUSTOM_HEADER"}:
            if type(auth_secret) is not str or not auth_secret:
                raise McpClientError("MCP_HTTP_CREDENTIAL_REQUIRED")
            if (
                len(auth_secret) > 8192
                or any(ord(char) < 0x20 or ord(char) > 0x7E for char in auth_secret)
            ):
                raise McpClientError("MCP_HTTP_CREDENTIAL_INVALID")
            if mode == "BEARER" and re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", auth_secret) is None:
                raise McpClientError("MCP_HTTP_CREDENTIAL_INVALID")
            self._auth_secret = auth_secret
        else:
            raise McpClientError("MCP_HTTP_AUTH_MODE_INVALID")
        self._redacted_values = (self._auth_secret,) if self._auth_secret else ()

    @staticmethod
    def _read_chunk(response: Any, size: int, deadline: float) -> bytes:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", "server timed out")
        stream = getattr(response, "fp", None)
        raw = getattr(stream, "raw", None)
        sock = getattr(raw, "_sock", None) or getattr(stream, "_sock", None)
        if sock is not None:
            sock.settimeout(remaining)
        read = getattr(response, "read1", None)
        if not callable(read):
            read = response.read
        try:
            block = read(size)
        except HTTPException as exc:
            raise McpClientError("MCP_PROTOCOL_INVALID", "incomplete HTTP response") from exc
        except (OSError, TimeoutError) as exc:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", str(exc)) from exc
        if time.monotonic() > deadline:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", "server timed out")
        return block

    def _read_body(self, response: Any, deadline: float) -> bytes:
        maximum = int(self._config.max_output_bytes)
        expected = self._expected_body_length(response)
        blocks: list[bytes] = []
        total = 0
        while total <= maximum:
            block = self._read_chunk(response, min(65536, maximum + 1 - total), deadline)
            if not block:
                break
            blocks.append(block)
            total += len(block)
        raw = b"".join(blocks)
        if expected is not None and len(raw) <= maximum and len(raw) != expected:
            raise McpClientError("MCP_PROTOCOL_INVALID", "incomplete HTTP response")
        return raw

    def _expected_body_length(self, response: Any) -> int | None:
        headers = getattr(response, "headers", None)
        get_all = getattr(headers, "get_all", None)
        if callable(get_all):
            lengths = get_all("Content-Length") or []
            encodings = get_all("Transfer-Encoding") or []
        else:
            length = self._header(response, "Content-Length")
            encoding = self._header(response, "Transfer-Encoding")
            lengths = [length] if length is not None else []
            encodings = [encoding] if encoding is not None else []
        if len(lengths) > 1 or (lengths and encodings) or (
            encodings and (len(encodings) != 1 or encodings[0].strip().casefold() != "chunked")
        ):
            raise McpClientError("MCP_PROTOCOL_INVALID", "ambiguous HTTP response framing")
        if not lengths:
            return None
        value = lengths[0].strip()
        if re.fullmatch(r"[0-9]+", value) is None:
            raise McpClientError("MCP_PROTOCOL_INVALID", "invalid Content-Length")
        try:
            return int(value)
        except ValueError:
            raise McpClientError("MCP_PROTOCOL_INVALID", "invalid Content-Length") from None

    @staticmethod
    def _header(response: Any, name: str) -> str | None:
        headers = getattr(response, "headers", None)
        getter = getattr(headers, "get", None)
        value = getter(name) if callable(getter) else None
        if value is None and headers is not None:
            items = getattr(headers, "items", None)
            if callable(items):
                value = next(
                    (item_value for key, item_value in items() if str(key).casefold() == name.casefold()),
                    None,
                )
        if value is None:
            getheader = getattr(response, "getheader", None)
            value = getheader(name) if callable(getheader) else None
        return value if isinstance(value, str) else None

    @staticmethod
    def _status(response: Any) -> int | None:
        status = getattr(response, "status", None)
        if status is None:
            getcode = getattr(response, "getcode", None)
            status = getcode() if callable(getcode) else None
        try:
            return int(status) if status is not None else None
        except (TypeError, ValueError):
            return None

    def _read_sse_response(self, response: Any, target_id: int, deadline: float) -> Mapping[str, Any]:
        """Read a bounded SSE stream until it contains this request's response."""
        maximum = int(self._config.max_output_bytes)
        pending = bytearray()
        data_lines: list[str] = []
        total = 0
        first_line = True
        skip_lf = False

        def dispatch_event() -> Mapping[str, Any] | None:
            if not data_lines:
                return None
            data = "\n".join(data_lines)
            data_lines.clear()
            if not data:
                return None
            try:
                message = json.loads(data)
            except (ValueError, UnicodeDecodeError):
                raise McpClientError("MCP_PROTOCOL_INVALID", "SSE event data is not JSON") from None
            if not isinstance(message, Mapping):
                raise McpClientError("MCP_PROTOCOL_INVALID", "SSE event is not a JSON-RPC object")
            if type(message.get("id")) is int and message["id"] == target_id and (
                "result" in message or "error" in message
            ):
                return message
            return None

        def process_line(raw_line: bytes) -> Mapping[str, Any] | None:
            nonlocal first_line
            if first_line:
                first_line = False
                if raw_line.startswith(b"\xef\xbb\xbf"):
                    raw_line = raw_line[3:]
            if not raw_line:
                return dispatch_event()
            try:
                line = raw_line.decode("utf-8")
            except UnicodeDecodeError:
                raise McpClientError("MCP_PROTOCOL_INVALID", "SSE stream is not UTF-8") from None
            if line.startswith(":"):
                return None
            field, separator, value = line.partition(":")
            if field == "data":
                data_lines.append(value[1:] if value.startswith(" ") else value)
            return None

        while True:
            chunk = self._read_chunk(response, min(65536, maximum + 1 - total), deadline)
            if not chunk:
                break
            total += len(chunk)
            if total > maximum:
                raise McpClientError("MCP_RESPONSE_TOO_LARGE", "response exceeded max_output_bytes")
            for byte in chunk:
                if skip_lf:
                    skip_lf = False
                    if byte == 10:
                        continue
                if byte in (10, 13):
                    message = process_line(bytes(pending))
                    pending.clear()
                    skip_lf = byte == 13
                    if message is not None:
                        return message
                else:
                    pending.append(byte)
        # EOF does not terminate an SSE event. Only a received empty line can
        # dispatch it; discard any partial line/event rather than synthesizing one.
        raise McpClientError("MCP_PROTOCOL_INVALID", "no matching SSE response frame")

    def _rpc_result(self, message: Mapping[str, Any], target_id: int) -> Mapping[str, Any]:
        if message.get("jsonrpc") != "2.0" or type(message.get("id")) is not int or message["id"] != target_id:
            raise McpClientError("MCP_PROTOCOL_INVALID", "response id mismatch")
        if "error" in message:
            raise McpClientError("MCP_TOOL_ERROR", str(message["error"]))
        result = message.get("result")
        if not isinstance(result, Mapping):
            raise McpClientError("MCP_PROTOCOL_INVALID", "response has no result object")
        return result

    def _post(
        self,
        message: Mapping[str, Any],
        target_id: int | None,
        *,
        deadline: float,
        session_id: str | None = None,
        protocol_version: str | None = None,
        notification: bool = False,
    ) -> tuple[Mapping[str, Any] | None, str | None]:
        body = json.dumps(message, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json, text/event-stream",
        }
        if session_id is not None:
            headers["MCP-Session-Id"] = session_id
        if protocol_version is not None:
            headers["MCP-Protocol-Version"] = protocol_version
        if self._config.http_auth_mode == "BEARER":
            if not self._config.http_credential_ref:
                raise McpClientError("MCP_HTTP_CREDENTIAL_REQUIRED")
            if self._auth_secret is None:
                raise McpClientError("MCP_HTTP_CREDENTIAL_REQUIRED")
            headers["Authorization"] = f"Bearer {self._auth_secret}"
        elif self._config.http_auth_mode == "CUSTOM_HEADER":
            if not self._config.http_credential_ref:
                raise McpClientError("MCP_HTTP_CREDENTIAL_REQUIRED")
            if self._auth_secret is None:
                raise McpClientError("MCP_HTTP_CREDENTIAL_REQUIRED")
            headers[self._config.http_auth_header] = self._auth_secret
        request = Request(
            self._config.base_url,
            data=body,
            headers=headers,
            method="POST",
        )
        try:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError("server timed out")
            response = self._opener(request, timeout=remaining)
        except HTTPError as exc:
            status = getattr(exc, "code", None)
            exc.close()
            if status is not None and 300 <= int(status) < 400:
                # Refuse every redirect, including same-origin redirects. The
                # default direct opener never follows them, so auth headers
                # cannot be replayed to another location.
                raise McpClientError("MCP_ENDPOINT_NOT_ALLOWED", "redirect refused") from exc
            raise McpClientError("MCP_SERVER_UNAVAILABLE", f"HTTP {status}") from exc
        except (URLError, OSError, TimeoutError) as exc:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", str(exc)) from exc
        final_url_getter = getattr(response, "geturl", None)
        final_url = final_url_getter() if callable(final_url_getter) else None
        status = self._status(response)
        if (status is not None and 300 <= status < 400) or (final_url and final_url != request.full_url):
            close = getattr(response, "close", None)
            if callable(close):
                close()
            raise McpClientError("MCP_ENDPOINT_NOT_ALLOWED", "redirect refused")
        response_session_id = self._header(response, "MCP-Session-Id")
        try:
            self._expected_body_length(response)
            if notification:
                if status != 202:
                    raise McpClientError("MCP_PROTOCOL_INVALID", "notification was not accepted with HTTP 202")
                raw = self._read_body(response, deadline)
                if raw:
                    raise McpClientError("MCP_PROTOCOL_INVALID", "notification response must be empty")
                return None, response_session_id
            if status != 200:
                raise McpClientError("MCP_SERVER_UNAVAILABLE", f"HTTP {status}")
            content_type = self._header(response, "Content-Type")
            media_type = content_type.split(";", 1)[0].strip().casefold() if content_type else ""
            if media_type == "application/json":
                raw = self._read_body(response, deadline)
                if len(raw) > int(self._config.max_output_bytes):
                    raise McpClientError("MCP_RESPONSE_TOO_LARGE", "response exceeded max_output_bytes")
                try:
                    response_message = json.loads(raw.decode("utf-8"))
                except (ValueError, UnicodeDecodeError) as exc:
                    raise McpClientError("MCP_PROTOCOL_INVALID", "response body is not JSON") from exc
                if not isinstance(response_message, Mapping):
                    raise McpClientError("MCP_PROTOCOL_INVALID", "response body is not a JSON-RPC object")
            elif media_type == "text/event-stream":
                if target_id is None:
                    raise McpClientError("MCP_PROTOCOL_INVALID", "notifications cannot receive an SSE response")
                response_message = self._read_sse_response(response, target_id, deadline)
            else:
                raise McpClientError("MCP_PROTOCOL_INVALID", "unsupported response content type")
        finally:
            close = getattr(response, "close", None)
            if callable(close):
                close()
        if target_id is None or not isinstance(response_message, Mapping):
            raise McpClientError("MCP_PROTOCOL_INVALID", "invalid request response")
        if time.monotonic() > deadline:
            raise McpClientError("MCP_SERVER_UNAVAILABLE", "server timed out")
        return self._rpc_result(response_message, target_id), response_session_id

    @staticmethod
    def _validate_session_id(session_id: str | None) -> str | None:
        if session_id is None:
            return None
        if (
            not session_id
            or len(session_id) > 1024
            or any(ord(char) < 0x21 or ord(char) > 0x7E for char in session_id)
        ):
            raise McpClientError("MCP_PROTOCOL_INVALID", "invalid MCP session id")
        return session_id

    def _begin_operation(self, *, deadline: float) -> tuple[str | None, str]:
        initialize_result, session_id = self._post(_initialize_request(1), 1, deadline=deadline)
        if not isinstance(initialize_result, Mapping):
            raise McpClientError("MCP_PROTOCOL_INVALID", "initialize result is invalid")
        protocol_version = initialize_result.get("protocolVersion")
        if type(protocol_version) is not str or protocol_version != PROTOCOL_VERSION:
            raise McpClientError("MCP_PROTOCOL_VERSION_UNSUPPORTED")
        session_id = self._validate_session_id(session_id)
        self._post(
            _initialized_notification(),
            None,
            deadline=deadline,
            session_id=session_id,
            protocol_version=protocol_version,
            notification=True,
        )
        return session_id, protocol_version

    def list_tools(self) -> tuple[McpToolDescriptor, ...]:
        deadline = time.monotonic() + float(self._config.timeout_seconds)
        session_id, protocol_version = self._begin_operation(deadline=deadline)
        result, _ = self._post(
            {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
            2,
            deadline=deadline,
            session_id=session_id,
            protocol_version=protocol_version,
        )
        if not isinstance(result, Mapping):
            raise McpClientError("MCP_PROTOCOL_INVALID", "tools/list result is invalid")
        return self._tool_descriptors(result)

    def call_tool(self, name: str, arguments: Mapping[str, Any]) -> McpToolResult:
        deadline = time.monotonic() + float(self._config.timeout_seconds)
        session_id, protocol_version = self._begin_operation(deadline=deadline)
        result, _ = self._post(
            {
                "jsonrpc": "2.0", "id": 2, "method": "tools/call",
                "params": {"name": name, "arguments": dict(arguments)},
            },
            2,
            deadline=deadline,
            session_id=session_id,
            protocol_version=protocol_version,
        )
        if not isinstance(result, Mapping):
            raise McpClientError("MCP_PROTOCOL_INVALID", "tools/call result is invalid")
        return self._tool_result(result)


__all__ = [
    "CLIENT_INFO",
    "PROTOCOL_VERSION",
    "HttpMcpClient",
    "McpClientError",
    "McpToolDescriptor",
    "McpToolResult",
    "RunOutcome",
    "StdioMcpClient",
]
