from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib
import io
import json
import os
import re
import stat
import sys
import sysconfig
from pathlib import Path, PurePosixPath
from typing import Any


MAX_REQUEST_BYTES = 1024 * 1024
MAX_RESPONSE_BYTES = 64 * 1024
MAX_PLUGIN_FILES = 2048
MAX_PLUGIN_FILE_BYTES = 64 * 1024 * 1024
MAX_PLUGIN_EXPANDED_BYTES = 256 * 1024 * 1024
MAX_PLUGIN_STDIO_CHARS = 8192
_SENSITIVE_KEYS = frozenset(
    {
        "account", "accounts", "ledger", "order", "orders", "position", "positions",
        "cash", "credential", "credentials", "password", "secret", "token",
        "accesstoken", "apikey", "authorization", "cookie", "privatekey",
        "accountid", "ledgerid", "orderid", "positionid", "cashid",
    }
)
_ENTRYPOINT_RE = re.compile(r"^([A-Za-z_][A-Za-z0-9_]*(?:\.[A-Za-z_][A-Za-z0-9_]*)*):([A-Za-z_][A-Za-z0-9_]*)$")


class _BoundedTextSink(io.TextIOBase):
    def __init__(self, limit: int = MAX_PLUGIN_STDIO_CHARS) -> None:
        self.limit = limit
        self.written = 0

    def writable(self) -> bool:
        return True

    def write(self, text: str) -> int:
        if not isinstance(text, str):
            raise TypeError("plugin output must be text")
        self.written += len(text)
        if self.written > self.limit:
            raise ValueError("plugin attempted excessive console output")
        return len(text)


def _contains_sensitive_key(value: Any) -> bool:
    if isinstance(value, dict):
        for key, child in value.items():
            normalized = re.sub(r"[^a-z0-9]", "", str(key).lower())
            if normalized in _SENSITIVE_KEYS or any(
                marker in normalized
                for marker in (
                    "account", "ledger", "order", "position", "cash", "credential",
                    "password", "secret", "token", "apikey", "authorization", "cookie",
                )
            ):
                return True
            if _contains_sensitive_key(child):
                return True
    elif isinstance(value, list):
        return any(_contains_sensitive_key(child) for child in value)
    return False


def _json_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _safe_plugin_path(root: Path, relative: str) -> Path:
    if not isinstance(relative, str) or not relative or "\\" in relative or "\x00" in relative:
        raise ValueError("invalid plugin payload path")
    path = PurePosixPath(relative)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise ValueError("plugin payload path escapes its root")
    target = root.joinpath(*path.parts)
    resolved_root = root.resolve(strict=True)
    current = target
    while current != root:
        if current.is_symlink() or _is_reparse_point(current):
            raise ValueError("plugin payload contains a reparse point")
        current = current.parent
    resolved_target = target.resolve(strict=True)
    if os.path.commonpath((str(resolved_root), str(resolved_target))) != str(resolved_root):
        raise ValueError("plugin payload path escapes its root")
    return resolved_target


def _is_reparse_point(path: Path) -> bool:
    try:
        attributes = getattr(path.stat(follow_symlinks=False), "st_file_attributes", 0)
    except OSError:
        return True
    return bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _decode_request(raw: bytes) -> dict[str, Any]:
    if not raw or len(raw) > MAX_REQUEST_BYTES:
        raise ValueError("request size is invalid")
    def reject_constant(_value: str) -> None:
        raise ValueError("non-finite JSON numbers are forbidden")
    payload = json.loads(raw.decode("utf-8"), object_pairs_hook=_json_object, parse_constant=reject_constant)
    if not isinstance(payload, dict) or set(payload) != {"manifest", "request", "max_output_bytes"}:
        raise ValueError("worker envelope fields are invalid")
    if type(payload["max_output_bytes"]) is not int or not 1 <= payload["max_output_bytes"] <= MAX_RESPONSE_BYTES:
        raise ValueError("worker output limit is invalid")
    manifest = payload["manifest"]
    request = payload["request"]
    if not isinstance(manifest, dict) or not isinstance(request, dict):
        raise ValueError("worker manifest and request must be objects")
    if set(manifest) != {"entrypoint", "capabilities", "files", "wheels"}:
        raise ValueError("worker manifest fields are invalid")
    if not isinstance(manifest["entrypoint"], str) or not _ENTRYPOINT_RE.fullmatch(manifest["entrypoint"]):
        raise ValueError("worker entrypoint is invalid")
    capabilities = manifest["capabilities"]
    if (
        not isinstance(capabilities, list)
        or any(not isinstance(item, str) for item in capabilities)
        or len(capabilities) != len(set(capabilities))
        or "data.read" not in capabilities
    ):
        raise ValueError("worker requires the data.read capability")
    if any(capability != "data.read" for capability in capabilities):
        raise NotImplementedError("this worker does not provide network or MCP egress")
    if (
        not isinstance(manifest["files"], dict)
        or not manifest["files"]
        or len(manifest["files"]) > MAX_PLUGIN_FILES
        or any(
            not isinstance(path, str)
            or not isinstance(digest, str)
            or not re.fullmatch(r"[0-9a-f]{64}", digest)
            for path, digest in manifest["files"].items()
        )
        or not isinstance(manifest["wheels"], list)
        or len(manifest["wheels"]) > 128
        or any(not isinstance(item, str) for item in manifest["wheels"])
        or len(manifest["wheels"]) != len(set(manifest["wheels"]))
    ):
        raise ValueError("worker payload map is invalid")
    if set(request) - {"operation", "parameters", "request_id"}:
        raise ValueError("request fields exceed the read-only contract")
    if request.get("operation") != "read" or not isinstance(request.get("parameters"), dict):
        raise ValueError("only read operations with object parameters are supported")
    if "request_id" in request and (
        not isinstance(request["request_id"], str) or len(request["request_id"]) > 128
    ):
        raise ValueError("request_id is invalid")
    if _contains_sensitive_key(request):
        raise ValueError("account, credential, order, and ledger fields are forbidden")
    return payload


def execute_envelope(plugin_root: str | os.PathLike[str], raw: bytes) -> bytes:
    """Execute one bounded read operation; caller must be a verified OS-isolated worker."""
    try:
        root = Path(plugin_root)
        if not root.is_absolute() or root.is_symlink() or _is_reparse_point(root) or not root.is_dir():
            raise ValueError("plugin root is not a safe absolute directory")
        payload = _decode_request(raw)
        manifest = payload["manifest"]
        total_size = 0
        for relative, expected in manifest["files"].items():
            target = _safe_plugin_path(root, relative)
            if not target.is_file():
                raise ValueError("plugin payload member is not a regular file")
            digest = hashlib.sha256()
            observed_size = 0
            with target.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    observed_size += len(chunk)
                    total_size += len(chunk)
                    if observed_size > MAX_PLUGIN_FILE_BYTES or total_size > MAX_PLUGIN_EXPANDED_BYTES:
                        raise ValueError("plugin payload exceeds its worker size limit")
                    digest.update(chunk)
            if digest.hexdigest() != expected:
                raise ValueError("plugin payload changed before worker import")
        entrypoint = manifest["entrypoint"]
        module_name, function_name = entrypoint.split(":", 1)
        module_path = module_name.replace(".", "/") + ".py"
        package_path = module_name.replace(".", "/") + "/__init__.py"
        if module_path not in manifest["files"] and package_path not in manifest["files"]:
            raise ValueError("plugin entrypoint module is not in the verified payload")
        wheels = manifest["wheels"]
        if any(not isinstance(item, str) or item not in manifest["files"] for item in wheels):
            raise ValueError("plugin wheel list is invalid")

        sys.dont_write_bytecode = True
        # Remove application and site-package paths so a plugin sees only the
        # standard library and its explicitly bundled pure-Python wheels.
        safe_paths: list[str] = []
        for key in ("stdlib", "platstdlib"):
            candidate = sysconfig.get_paths().get(key)
            if candidate and candidate not in safe_paths:
                safe_paths.append(candidate)
        for candidate in (
            str(Path(sys.base_prefix) / "DLLs"),
            str(Path(sys.base_prefix) / "Lib" / "lib-dynload"),
        ):
            if Path(candidate).is_dir() and candidate not in safe_paths:
                safe_paths.append(candidate)
        sys.path[:] = [str(root), *[str(_safe_plugin_path(root, item)) for item in wheels], *safe_paths]
        # A native boundary must start with a sanitized environment. Clear any
        # parent-process variables before plugin import as a second guard.
        os.environ.clear()
        module = importlib.import_module(module_name)
        function = getattr(module, function_name, None)
        if not callable(function):
            raise ValueError("plugin read entrypoint is not callable")

        request = payload["request"]
        call_request = {
            "operation": "read",
            "parameters": request["parameters"],
        }
        if "request_id" in request:
            call_request["request_id"] = request["request_id"]
        stdout_sink = _BoundedTextSink()
        stderr_sink = _BoundedTextSink()
        with contextlib.redirect_stdout(stdout_sink), contextlib.redirect_stderr(stderr_sink):
            result = function(call_request)
        encoded_result = json.dumps(
            result,
            ensure_ascii=False,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        if len(encoded_result) > payload["max_output_bytes"]:
            raise ValueError("plugin result exceeds the output limit")
        response = {"state": "ok", "result": result}
    except NotImplementedError:
        response = {"state": "unsupported", "error_code": "CAPABILITY_UNAVAILABLE"}
    except Exception:
        response = {"state": "error", "error_code": "PLUGIN_READ_FAILED"}
    encoded = json.dumps(response, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode("utf-8")
    if len(encoded) > MAX_RESPONSE_BYTES:
        encoded = b'{"state":"error","error_code":"RESPONSE_LIMIT_EXCEEDED"}'
    return encoded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="aqn-data-plugin-worker")
    parser.add_argument("--plugin-root", required=True)
    arguments = parser.parse_args(argv)
    raw = sys.stdin.buffer.read(MAX_REQUEST_BYTES + 1)
    response = execute_envelope(arguments.plugin_root, raw)
    sys.stdout.buffer.write(response)
    sys.stdout.buffer.flush()
    try:
        state = json.loads(response.decode("utf-8")).get("state")
    except Exception:
        return 2
    return 0 if state == "ok" else 3 if state == "unsupported" else 2


if __name__ == "__main__":
    raise SystemExit(main())
