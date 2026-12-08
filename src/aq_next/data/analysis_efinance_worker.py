"""Killable EF transport; the live attempt authority stays in its parent.

The child receives only the fixed public daily query and a finite timeout.
Pipe payloads are bounded JSON bytes, never pickle or exception descriptions.
"""
from __future__ import annotations

import base64
from datetime import date
import hashlib
import json
import math
import multiprocessing
from queue import Empty, Full, Queue
import re
from threading import Thread
import time
from typing import Callable, Mapping, TYPE_CHECKING

from aq_next.data.free_market_data import FreeMarketDataError, _quote_id

if TYPE_CHECKING:
    import requests


MAX_RESPONSE_BYTES = 2 * 1024 * 1024
MAX_MESSAGE_BYTES = 4 * ((MAX_RESPONSE_BYTES + 2) // 3) + 1024
_POLL_SECONDS = 0.05
_FIELDS1 = "f1,f2,f3,f4,f5,f6,f7,f8,f9,f10,f11,f12,f13"
_FIELDS2 = "f51,f52,f53,f54,f55,f56,f57,f58,f59,f60,f61"
_ERROR_CODES = frozenset({
    "FREE_DATA_REQUEST_INVALID", "FREE_DATA_RESPONSE_INVALID",
    "FREE_DATA_RESPONSE_TOO_LARGE", "FREE_DATA_OPERATION_TIMEOUT",
    "FREE_DATA_UPSTREAM_UNAVAILABLE", "FREE_DATA_WORKER_IPC_INVALID",
    "FREE_DATA_ATTEMPT_REJECTED",
})


def _error(code: str) -> FreeMarketDataError:
    return FreeMarketDataError(code, "bounded history worker could not complete")


def _validate_query(query: Mapping[str, str]) -> dict[str, str]:
    expected = {"fields1", "fields2", "beg", "end", "rtntype", "secid", "klt", "fqt"}
    if not isinstance(query, Mapping) or set(query) != expected:
        raise _error("FREE_DATA_REQUEST_INVALID")
    if any(type(value) is not str or len(value) > 128 for value in query.values()):
        raise _error("FREE_DATA_REQUEST_INVALID")
    result = dict(query)
    if (result["fields1"] != _FIELDS1 or result["fields2"] != _FIELDS2
            or result["rtntype"] != "6" or result["klt"] != "101"
            or result["fqt"] not in {"0", "1"}):
        raise _error("FREE_DATA_REQUEST_INVALID")
    try:
        for key in ("beg", "end"):
            if re.fullmatch(r"[0-9]{8}", result[key]) is None:
                raise ValueError
            date.fromisoformat(result[key])
        if result["beg"] > result["end"]:
            raise ValueError
        if re.fullmatch(r"[01]\.[0-9]{6}", result["secid"]) is None:
            raise ValueError
        if _quote_id(result["secid"].split(".")[1]) != result["secid"]:
            raise ValueError
    except (ValueError, FreeMarketDataError) as exc:
        raise _error("FREE_DATA_REQUEST_INVALID") from exc
    return result


def _query_digest(query: Mapping[str, str]) -> str:
    return hashlib.sha256(json.dumps(dict(query), sort_keys=True, separators=(",", ":")).encode("ascii")).hexdigest()


def _send(connection, message: dict) -> None:
    encoded = json.dumps(message, separators=(",", ":"), allow_nan=False).encode("ascii")
    if len(encoded) > MAX_MESSAGE_BYTES:
        raise _error("FREE_DATA_WORKER_IPC_INVALID")
    connection.send_bytes(encoded)


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def _receive(connection) -> dict:
    encoded = connection.recv_bytes(MAX_MESSAGE_BYTES)
    value = json.loads(encoded.decode("ascii"), object_pairs_hook=_unique_pairs)
    if type(value) is not dict:
        raise _error("FREE_DATA_WORKER_IPC_INVALID")
    return value


def _efinance_worker_entry(connection, query: dict[str, str], timeout_seconds: float) -> None:
    """Spawn entry. Tests may replace only its child-local Session transport."""
    try:
        from aq_next.data.free_market_data import (
            _EASTMONEY_HISTORY_URL, _EASTMONEY_REQUEST_HEADERS, _verified_https_get,
        )

        query = _validate_query(query)
        digest = _query_digest(query)
        _send(connection, {"kind": "READY", "query_sha256": digest})
        if not connection.poll(timeout_seconds):
            raise _error("FREE_DATA_OPERATION_TIMEOUT")
        if _receive(connection) != {"kind": "ACK", "query_sha256": digest}:
            raise _error("FREE_DATA_ATTEMPT_REJECTED")
        response = _verified_https_get(
            _EASTMONEY_HISTORY_URL, params=query, headers=dict(_EASTMONEY_REQUEST_HEADERS),
            timeout=timeout_seconds, verify=True, allow_redirects=False,
        )
        try:
            body = response.content
            if type(body) is not bytes or len(body) > MAX_RESPONSE_BYTES:
                raise _error("FREE_DATA_RESPONSE_TOO_LARGE")
            status = response.status_code
            if type(status) is not int or not 100 <= status <= 599:
                raise _error("FREE_DATA_RESPONSE_INVALID")
            _send(connection, {"kind": "RESPONSE", "query_sha256": digest,
                               "status": status, "body_b64": base64.b64encode(body).decode("ascii")})
        finally:
            response.close()
    except BaseException as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or code not in _ERROR_CODES:
            code = "FREE_DATA_UPSTREAM_UNAVAILABLE"
        try:
            _send(connection, {"kind": "ERROR", "code": code})
        except (OSError, EOFError):
            pass
    finally:
        connection.close()


def _read_messages(connection, messages: Queue) -> None:
    # recv_bytes can block after a partial pipe frame. Keep it off the owner
    # thread, which must keep checking cancellation and the overall deadline.
    try:
        while True:
            value = _receive(connection)
            messages.put_nowait(value)
            if value.get("kind") in {"RESPONSE", "ERROR"}:
                return
    except (Exception, RecursionError):
        try:
            messages.put_nowait({"kind": "ERROR", "code": "FREE_DATA_WORKER_IPC_INVALID"})
        except Full:
            pass


def fetch_efinance_response_guarded(
    query: Mapping[str, str], *, before_wire: Callable[[], None],
    check_current: Callable[[], None], timeout_seconds: float = 10.0,
    _worker_target=None,
) -> requests.Response:
    """Fetch once, with parent admission at READY and hard process cleanup.

    ``check_current`` does not dispatch or settle DATA usage. ``before_wire``
    is called once immediately before ACK; verified snapshot saving owns final
    settlement. Neither callback is serialized into the child.
    """
    import requests

    query = _validate_query(query)
    if (not callable(before_wire) or not callable(check_current)
            or type(timeout_seconds) not in {int, float}
            or not math.isfinite(timeout_seconds) or not 0 < timeout_seconds <= 120):
        raise _error("FREE_DATA_REQUEST_INVALID")
    check_current()
    digest = _query_digest(query)
    context = multiprocessing.get_context("spawn")
    parent, child = context.Pipe(duplex=True)
    process = context.Process(target=_worker_target or _efinance_worker_entry,
                              args=(child, query, float(timeout_seconds)),
                              daemon=True, name="aq-analysis-efinance")
    messages: Queue = Queue(maxsize=4)
    receiver = Thread(target=_read_messages, args=(parent, messages),
                      daemon=True, name="aq-analysis-efinance-ipc")
    deadline = time.monotonic() + timeout_seconds
    started, receiving, admitted = False, False, False
    response = None
    try:
        process.start()
        started = True
        child.close()
        receiver.start()
        receiving = True
        while True:
            check_current()
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise _error("FREE_DATA_OPERATION_TIMEOUT")
            try:
                message = messages.get(timeout=min(_POLL_SECONDS, remaining))
            except Empty:
                continue
            check_current()
            if time.monotonic() >= deadline:
                raise _error("FREE_DATA_OPERATION_TIMEOUT")
            kind = message.get("kind")
            if kind == "READY":
                if admitted or message != {"kind": "READY", "query_sha256": digest}:
                    raise _error("FREE_DATA_WORKER_IPC_INVALID")
                # The callback marks DATA dispatch. All rejectable pure
                # checks above precede it; ACK must immediately follow it.
                before_wire()
                _send(parent, {"kind": "ACK", "query_sha256": digest})
                admitted = True
            elif kind == "RESPONSE":
                if (not admitted or set(message) != {"kind", "query_sha256", "status", "body_b64"}
                        or message["query_sha256"] != digest or type(message["status"]) is not int
                        or not 100 <= message["status"] <= 599 or type(message["body_b64"]) is not str):
                    raise _error("FREE_DATA_WORKER_IPC_INVALID")
                try:
                    body = base64.b64decode(message["body_b64"], validate=True)
                except (ValueError, UnicodeError) as exc:
                    raise _error("FREE_DATA_WORKER_IPC_INVALID") from exc
                if len(body) > MAX_RESPONSE_BYTES:
                    raise _error("FREE_DATA_RESPONSE_TOO_LARGE")
                response = requests.Response()
                response.status_code = message["status"]
                response._content = body
                response._content_consumed = True
                break
            elif kind == "ERROR" and set(message) == {"kind", "code"} and type(message["code"]) is str and message["code"] in _ERROR_CODES:
                raise _error(message["code"])
            else:
                raise _error("FREE_DATA_WORKER_IPC_INVALID")
    finally:
        child.close()
        reap_failed = False
        if started:
            if process.is_alive():
                process.terminate()
            process.join(timeout=0.5)
            if process.is_alive():
                process.kill()
                process.join(timeout=0.5)
            reap_failed = process.is_alive()
            if not reap_failed:
                process.close()
        if receiving:
            receiver.join(timeout=0.5)
        parent.close()
        if receiving and receiver.is_alive():
            receiver.join(timeout=0.5)
        if reap_failed or (receiving and receiver.is_alive()):
            raise _error("FREE_DATA_WORKER_REAP_FAILED")
    check_current()
    if time.monotonic() >= deadline:
        raise _error("FREE_DATA_OPERATION_TIMEOUT")
    return response
