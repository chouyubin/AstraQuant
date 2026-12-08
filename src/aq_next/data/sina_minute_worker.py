"""Killable process boundary for the bundled Sina minute request."""

from __future__ import annotations

import json
import math
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import time
from typing import Any


_WORKER_ENVIRONMENT_KEYS = {
    "PATH", "SYSTEMROOT", "WINDIR", "TEMP", "TMP", "APPDATA", "LOCALAPPDATA",
    "USERPROFILE",
    "REQUESTS_CA_BUNDLE", "CURL_CA_BUNDLE", "SSL_CERT_FILE", "SSL_CERT_DIR",
}
_PYINSTALLER_CHILD_KEYS = {
    "_PYI_APPLICATION_HOME_DIR", "_PYI_ARCHIVE_FILE", "_PYI_PARENT_PROCESS_LEVEL",
}


def _worker_environment(*, frozen: bool) -> dict[str, str]:
    environment = {
        key: value for key, value in os.environ.items()
        if key.upper() in _WORKER_ENVIRONMENT_KEYS
        or (frozen and key.upper() in _PYINSTALLER_CHILD_KEYS)
    }
    if frozen:
        # The PyInstaller child keeps its existing bootloader environment;
        # source-interpreter bytecode flags do not apply to that launch mode.
        return environment
    source_root = str(Path(__file__).resolve().parents[2])
    prior = os.environ.get("PYTHONPATH")
    environment["PYTHONPATH"] = source_root if not prior else source_root + os.pathsep + prior
    # Reconstruct these two explicit controls from the parent's effective
    # interpreter state. They may come from -B/-X and need not exist in os.environ.
    if sys.dont_write_bytecode:
        environment["PYTHONDONTWRITEBYTECODE"] = "1"
    else:
        environment.pop("PYTHONDONTWRITEBYTECODE", None)
    if sys.pycache_prefix is None:
        environment.pop("PYTHONPYCACHEPREFIX", None)
    else:
        environment["PYTHONPYCACHEPREFIX"] = os.fspath(sys.pycache_prefix)
    return environment


def _run_worker_process(
    command: list[str], *, deadline: float, environment: dict[str, str], popen_factory=None,
) -> int:
    from aq_next.data.free_market_data import FreeMarketDataError

    if deadline - time.monotonic() <= 0:
        raise FreeMarketDataError(
            "FREE_DATA_INTRADAY_TIMEOUT", "Sina minute worker deadline expired before launch"
        )
    creationflags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
    process = (popen_factory or subprocess.Popen)(
        command,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=environment,
        creationflags=creationflags,
    )
    remaining = deadline - time.monotonic()
    try:
        if remaining <= 0:
            raise subprocess.TimeoutExpired(command, timeout=0)
        process.communicate(timeout=remaining)
    except subprocess.TimeoutExpired as exc:
        try:
            process.kill()
        except OSError:
            # It may have exited between the timeout notification and kill.
            pass
        process.communicate()
        raise FreeMarketDataError(
            "FREE_DATA_INTRADAY_TIMEOUT", "Sina minute worker exceeded the absolute batch deadline"
        ) from exc
    return process.returncode


def fetch_sina_minute_batch(
    symbols: tuple[str, ...], period: int, *, deadline: float | None = None,
) -> dict[str, tuple[dict[str, Any], ...]]:
    """Run all symbol requests in one disposable child with a hard wall bound."""
    from aq_next.data.akshare_free_market_data import (
        _SINA_MAX_BATCH_BYTES,
        _SINA_MAX_SYMBOLS,
        _SINA_WORKER_WALL_SECONDS,
    )
    from aq_next.data.free_market_data import FreeMarketDataError

    entered_at = time.monotonic()
    caller_deadline = deadline
    if caller_deadline is not None:
        if isinstance(caller_deadline, bool) or not isinstance(caller_deadline, (int, float)):
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid")
        try:
            caller_deadline = float(caller_deadline)
        except (OverflowError, ValueError) as exc:
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid") from exc
        if not math.isfinite(caller_deadline):
            raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina deadline is invalid")
        if caller_deadline <= entered_at:
            raise FreeMarketDataError("FREE_DATA_INTRADAY_TIMEOUT", "Sina deadline already expired")
        absolute_deadline = min(float(caller_deadline), entered_at + _SINA_WORKER_WALL_SECONDS)
    else:
        absolute_deadline = None

    if (
        type(symbols) is not tuple
        or not symbols
        or len(symbols) > _SINA_MAX_SYMBOLS
        or type(period) is not int
        or period not in {1, 5, 15, 30, 60}
        or any(type(symbol) is not str or not symbol for symbol in symbols)
        or len(set(symbols)) != len(symbols)
    ):
        raise FreeMarketDataError("FREE_DATA_REQUEST_INVALID", "Sina worker request is invalid")

    request = json.dumps(
        {"symbols": list(symbols), "period": period},
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    with tempfile.TemporaryDirectory(prefix="aqn-sina-minute-") as temp_name:
        work = Path(temp_name)
        request_path = work / "request.json"
        result_path = work / "result.json"
        request_path.write_bytes(request)
        worker_args = ["--aqn-internal-sina-minute-worker", str(request_path), str(result_path)]
        if getattr(sys, "frozen", False):
            command = [sys.executable, *worker_args]
            environment = _worker_environment(frozen=True)
        else:
            command = [sys.executable, "-m", "aq_next.desktop", *worker_args]
            environment = _worker_environment(frozen=False)
        started = entered_at if absolute_deadline is not None else time.monotonic()
        worker_deadline = absolute_deadline or started + _SINA_WORKER_WALL_SECONDS
        try:
            # Popen/communicate plus kill-and-reap bounds DNS, TLS, headers, and
            # a slow-drip body. Socket timeouts remain a faster failure path.
            worker_return_code = _run_worker_process(
                command,
                deadline=worker_deadline,
                environment=environment,
            )
        except FreeMarketDataError:
            raise
        except OSError as exc:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_WORKER_UNAVAILABLE", "Sina minute worker could not be started"
            ) from exc
        if time.monotonic() >= worker_deadline:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_TIMEOUT", "Sina minute worker exceeded the absolute batch deadline"
            )
        # _run_worker_process waits for and reaps the child before returning.
        if worker_return_code != 0 or not result_path.is_file():
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_WORKER_FAILED", "Sina minute worker returned no result"
            )
        result_size = result_path.stat().st_size
        if result_size > _SINA_MAX_BATCH_BYTES:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE", "Sina batch result exceeds the configured limit"
            )
        try:
            result = json.loads(result_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise FreeMarketDataError(
                "FREE_DATA_INTRADAY_WORKER_FAILED", "Sina minute worker result is invalid"
            ) from exc
    if type(result) is not dict or set(result) != {"ok", "rows"}:
        raise FreeMarketDataError("FREE_DATA_INTRADAY_WORKER_FAILED", "Sina worker result schema is invalid")
    if result["ok"] is not True:
        code = result["rows"]
        if type(code) is not str or not code.startswith("FREE_DATA_"):
            code = "FREE_DATA_INTRADAY_WORKER_FAILED"
        raise FreeMarketDataError(code, "Sina minute worker request failed")
    raw_rows = result["rows"]
    if type(raw_rows) is not dict or set(raw_rows) != set(symbols):
        raise FreeMarketDataError("FREE_DATA_INTRADAY_WORKER_FAILED", "Sina worker symbol coverage is invalid")
    normalized: dict[str, tuple[dict[str, Any], ...]] = {}
    for symbol, rows in raw_rows.items():
        if type(rows) is not list or len(rows) > 1970 or any(type(row) is not dict for row in rows):
            raise FreeMarketDataError("FREE_DATA_INTRADAY_WORKER_FAILED", "Sina worker rows are invalid")
        normalized[symbol] = tuple(rows)
    if time.monotonic() >= worker_deadline:
        raise FreeMarketDataError(
            "FREE_DATA_INTRADAY_TIMEOUT", "Sina minute worker result validation exceeded the absolute deadline"
        )
    return normalized


def worker_main(argv: list[str]) -> int:
    """Internal desktop child entry; output is a bounded local JSON file."""
    from aq_next.data.akshare_free_market_data import (
        _SINA_MAX_BATCH_BYTES,
        _VerifiedSinaMinuteClient,
    )
    from aq_next.data.free_market_data import FreeMarketDataError

    if len(argv) != 2:
        return 2
    request_path, result_path = (Path(value) for value in argv)
    try:
        if request_path.stat().st_size > 64 * 1024:
            raise ValueError("worker request exceeds limit")
        request = json.loads(request_path.read_text(encoding="utf-8"))
        if (
            type(request) is not dict
            or set(request) != {"symbols", "period"}
            or type(request["symbols"]) is not list
            or not 1 <= len(request["symbols"]) <= 128
            or type(request["period"]) is not int
            or request["period"] not in {1, 5, 15, 30, 60}
        ):
            raise ValueError("worker request schema is invalid")
        symbols = request["symbols"]
        if any(type(symbol) is not str for symbol in symbols) or len(set(symbols)) != len(symbols):
            raise ValueError("worker symbol list is invalid")
        client = _VerifiedSinaMinuteClient()
        rows = {}
        serialized_size = 0
        for symbol in symbols:
            symbol_rows = client.fetch_direct(symbol, request["period"])
            rows[symbol] = list(symbol_rows)
            serialized_size += len(json.dumps(
                symbol_rows, ensure_ascii=False, separators=(",", ":"), allow_nan=False
            ).encode("utf-8"))
            if serialized_size > _SINA_MAX_BATCH_BYTES:
                raise FreeMarketDataError(
                    "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE", "Sina batch response exceeds the configured limit"
                )
        result: dict[str, Any] = {"ok": True, "rows": rows}
    except FreeMarketDataError as exc:
        result = {"ok": False, "rows": exc.code}
    except Exception:
        result = {"ok": False, "rows": "FREE_DATA_INTRADAY_WORKER_FAILED"}
    encoded = json.dumps(result, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")
    if len(encoded) > _SINA_MAX_BATCH_BYTES:
        encoded = json.dumps(
            {"ok": False, "rows": "FREE_DATA_INTRADAY_RESPONSE_TOO_LARGE"}, separators=(",", ":")
        ).encode("ascii")
    result_path.write_bytes(encoded)
    return 0
