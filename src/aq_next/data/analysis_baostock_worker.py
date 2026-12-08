"""Bound one manual BaoStock session, including SDK waits, in a child process."""
from __future__ import annotations

from dataclasses import asdict, fields
from datetime import date
from decimal import Decimal
import json
import math
import multiprocessing
from queue import Empty, Queue
import re
from threading import Thread
import time

from aq_next.data.free_market_data import DailyQuote, FreeMarketDataError, _symbol_identity

MAX_MESSAGE_BYTES = 4 * 1024 * 1024
MAX_ROWS = 1000
_SAFE_ERROR = re.compile(r"^(?:BAOSTOCK|FREE_DATA|SECURITY)_[A-Z0-9_]{1,80}$")


def _error(code: str) -> FreeMarketDataError:
    return FreeMarketDataError(code, "BaoStock manual daily query did not complete")


def _worker_entry(connection, request: dict) -> None:
    from aq_next.data.baostock_free_market_data import BaoStockAshareProvider

    try:
        quotes = BaoStockAshareProvider().fetch_daily(
            (request["symbol"],), begin=request["begin"], end=request["end"], adjusted=False,
        )
        if len(quotes) > MAX_ROWS:
            raise _error("BAOSTOCK_ROW_LIMIT_EXCEEDED")
        message = {"rows": [asdict(quote) for quote in quotes]}
        encoded = json.dumps(message, ensure_ascii=False, default=str, allow_nan=False).encode("utf-8")
        if len(encoded) > MAX_MESSAGE_BYTES:
            raise _error("FREE_DATA_RESPONSE_TOO_LARGE")
        connection.send_bytes(encoded)
    except Exception as exc:
        code = getattr(exc, "code", "")
        if not isinstance(code, str) or not _SAFE_ERROR.fullmatch(code):
            code = "BAOSTOCK_UPSTREAM_UNAVAILABLE"
        connection.send_bytes(json.dumps({"error": code}).encode("utf-8"))
    finally:
        connection.close()


def _receive(connection, queue: Queue) -> None:
    # recv_bytes can block halfway through a frame. Keep it off the deadline
    # owner thread, then terminate/reap the child before closing the pipe.
    try:
        queue.put(connection.recv_bytes(MAX_MESSAGE_BYTES))
    except Exception:
        queue.put(None)


def _quotes(raw: bytes) -> tuple[DailyQuote, ...]:
    try:
        message = json.loads(raw.decode("utf-8"))
        if type(message) is dict and set(message) == {"error"}:
            code = message["error"]
            if type(code) is str and _SAFE_ERROR.fullmatch(code):
                raise _error(code)
        if type(message) is not dict or set(message) != {"rows"}:
            raise ValueError("message shape")
        rows = message["rows"]
        if type(rows) is not list or len(rows) > MAX_ROWS:
            raise ValueError("row count")
        expected = {field.name for field in fields(DailyQuote)}
        result = []
        for row in rows:
            if (type(row) is not dict or set(row) != expected
                    or row["source_available_at"] is not None or row["source_response"] is not None):
                raise ValueError("row shape")
            row["trade_date"] = date.fromisoformat(row["trade_date"])
            for key in ("open", "high", "low", "close", "amount_cny", "turnover_rate_pct"):
                if row[key] is not None:
                    row[key] = Decimal(row[key])
            result.append(DailyQuote(**row))
        return tuple(result)
    except FreeMarketDataError:
        raise
    except Exception:
        raise _error("FREE_DATA_WORKER_IPC_INVALID") from None


def fetch_baostock_daily_guarded(
    symbol: str, *, begin: str, end: str, timeout_seconds: float, _worker_target=None,
) -> tuple[DailyQuote, ...]:
    code, exchange = _symbol_identity(symbol)
    if exchange not in {"SH", "SZ"}:
        raise _error("BAOSTOCK_EXCHANGE_UNSUPPORTED")
    try:
        first, last = date.fromisoformat(begin), date.fromisoformat(end)
    except (TypeError, ValueError):
        raise _error("FREE_DATA_DATE_INVALID") from None
    if first > last or (last - first).days >= 366:
        raise _error("FREE_DATA_DATE_RANGE_INVALID")
    if (type(timeout_seconds) not in {int, float} or not math.isfinite(timeout_seconds)
            or not 0 < timeout_seconds <= 60):
        raise _error("FREE_DATA_REQUEST_INVALID")
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=False)
    request = {"symbol": f"{code}.{exchange}", "begin": begin, "end": end}
    process = context.Process(target=_worker_target or _worker_entry, args=(child, request),
                              daemon=True, name="aq-manual-baostock")
    queue: Queue = Queue(maxsize=1)
    receiver = Thread(target=_receive, args=(parent, queue), daemon=True, name="aq-baostock-ipc")
    deadline = time.monotonic() + float(timeout_seconds)
    started, receiving = False, False
    raw = None
    try:
        process.start()
        started = True
        child.close()
        receiver.start()
        receiving = True
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise _error("FREE_DATA_OPERATION_TIMEOUT")
        try:
            raw = queue.get(timeout=remaining)
        except Empty:
            raise _error("FREE_DATA_OPERATION_TIMEOUT") from None
        if time.monotonic() >= deadline:
            raise _error("FREE_DATA_OPERATION_TIMEOUT")
        if raw is None:
            raise _error("FREE_DATA_WORKER_IPC_INVALID")
    finally:
        child.close()
        if started:
            if process.is_alive():
                process.terminate()
            process.join(timeout=0.5)
            if process.is_alive():
                process.kill()
                process.join(timeout=0.5)
            if process.is_alive():
                raise _error("FREE_DATA_WORKER_REAP_FAILED")
            process.close()
        if receiving:
            receiver.join(timeout=0.5)
        parent.close()
    return _quotes(raw)
