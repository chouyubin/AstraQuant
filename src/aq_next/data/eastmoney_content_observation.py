"""Single-page public observations; never a qualified research provider.

Only content-addressed artifacts use the original SnapshotStore archive. No
coverage, source-rights, issuer, revision or model-input receipt is issued.
Callers must explicitly request an observation; nothing registers this reader
with the research team or follows article/PDF links.
"""

from __future__ import annotations

from datetime import date, datetime, timezone
from http.client import HTTPException
import hashlib
import json
import re
import time
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import HTTPRedirectHandler, Request, build_opener

from aq_next.data.equity_disclosures import SnapshotDisclosureEvidenceArchive


CONTRACT_ID = "EASTMONEY-PUBLIC-CONTENT-OBSERVATION/1"
SCHEMA_ID = "AQN-PUBLIC-CONTENT-CAPTURE/1"
_ANNOUNCEMENT_ENDPOINT = "https://np-anotice-stock.eastmoney.com/api/security/ann"
_NEWS_ENDPOINT = "https://search-api-web.eastmoney.com/search/jsonp"
_MAX_BYTES = 256 * 1024
_MAX_SECONDS = 8.0
_SOCKET_SECONDS = 3.0
_IDENTITY = re.compile(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}\Z")
_ARTIFACT = re.compile(r"snapshot-content:sha256:([0-9a-f]{64})\Z")
_UNKNOWN = {
    "qualification": "UNQUALIFIED_OBSERVATION",
    "source_rights": "UNKNOWN", "coverage": "UNKNOWN", "historical_pit": "UNKNOWN",
}
_CAPTURE_KEYS = frozenset({
    "schema_id", "contract_id", "query", "request_started_at", "response_received_at",
    "request_ref", "request_sha256", "response_ref", "response_sha256", "http_status",
    "content_type", "failure_code", "parsed_observation", *_UNKNOWN,
})


class ContentObservationError(ValueError):
    """Payload-free failure in the observation or original archive boundary."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _json_bytes(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def _time(value: object) -> datetime:
    if type(value) is not str or not 1 <= len(value) <= 64:
        raise ContentObservationError("PUBLIC_CONTENT_CLOCK_INVALID")
    try:
        instant = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ContentObservationError("PUBLIC_CONTENT_CLOCK_INVALID") from exc
    if instant.tzinfo is None or instant.utcoffset() is None:
        raise ContentObservationError("PUBLIC_CONTENT_CLOCK_INVALID")
    return instant


def _query(kind: str, instrument_id: str, page_number: int, page_size: int,
           start_day: str | None, end_day: str | None) -> tuple[str, dict]:
    if type(instrument_id) is not str or _IDENTITY.fullmatch(instrument_id) is None:
        raise ContentObservationError("PUBLIC_CONTENT_INSTRUMENT_INVALID")
    if (type(page_number) is not int or not 1 <= page_number <= 10
            or type(page_size) is not int or not 1 <= page_size <= 100):
        raise ContentObservationError("PUBLIC_CONTENT_PAGE_INVALID")
    query = {"kind": kind, "instrument_id": instrument_id,
             "page_number": page_number, "page_size": page_size,
             "start_day": start_day, "end_day": end_day}
    code = instrument_id[-6:]
    if kind == "ANNOUNCEMENT_METADATA":
        try:
            if type(start_day) is not str or type(end_day) is not str:
                raise ValueError("missing dates")
            start, end = date.fromisoformat(start_day), date.fromisoformat(end_day)
            if (start.isoformat() != start_day or end.isoformat() != end_day
                    or not 0 <= (end - start).days < 31):
                raise ValueError("invalid window")
        except ValueError as exc:
            raise ContentObservationError("PUBLIC_CONTENT_WINDOW_INVALID") from exc
        parameters = {"sr": "-1", "page_size": str(page_size),
                      "page_index": str(page_number), "ann_type": "A",
                      "client_source": "web", "f_node": "0", "s_node": "0",
                      "stock_list": code, "begin_time": start_day, "end_time": end_day}
        url = _ANNOUNCEMENT_ENDPOINT + "?" + urlencode(parameters)
    elif kind == "KEYWORD_NEWS" and start_day is None and end_day is None:
        parameters = {
            "uid": "", "keyword": code, "type": ["cmsArticleWebOld"],
            "client": "web", "clientType": "web", "clientVersion": "curr",
            "param": {"cmsArticleWebOld": {
                "searchScope": "default", "sort": "default", "pageIndex": page_number,
                "pageSize": page_size, "preTag": "<em>", "postTag": "</em>",
            }},
        }
        url = _NEWS_ENDPOINT + "?" + urlencode({
            "cb": "aqnPublic", "param": _json_bytes(parameters).decode("utf-8"),
        })
    else:
        raise ContentObservationError("PUBLIC_CONTENT_KIND_INVALID")
    return url, query


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class PublicContentObservationAcquirer:
    """An explicit observation, not an implementation of a provider protocol."""

    def __init__(self, archive: SnapshotDisclosureEvidenceArchive, *,
                 _opener: Callable | None = None, _clock: Callable | None = None,
                 _monotonic: Callable | None = None):
        if type(archive) is not SnapshotDisclosureEvidenceArchive:
            raise ContentObservationError("PUBLIC_CONTENT_ARCHIVE_INVALID")
        if archive.provider_contract_id != CONTRACT_ID:
            raise ContentObservationError("PUBLIC_CONTENT_ARCHIVE_CONTRACT_INVALID")
        if any(value is not None and not callable(value)
               for value in (_opener, _clock, _monotonic)):
            raise ContentObservationError("PUBLIC_CONTENT_OBSERVER_INVALID")
        self._archive = archive
        self._opener = _opener or build_opener(_NoRedirect()).open
        self._clock = _clock or (lambda: datetime.now(timezone.utc))
        self._monotonic = _monotonic or time.monotonic

    def _now(self) -> str:
        instant = self._clock()
        if type(instant) is not datetime or instant.tzinfo is None or instant.utcoffset() is None:
            raise ContentObservationError("PUBLIC_CONTENT_CLOCK_INVALID")
        return instant.astimezone(timezone.utc).isoformat()

    def acquire_announcements(self, instrument_id: str, *, start_day: str,
                              end_day: str, page_number: int = 1,
                              page_size: int = 10) -> str:
        return self._acquire("ANNOUNCEMENT_METADATA", instrument_id, page_number,
                             page_size, start_day, end_day)

    def acquire_news(self, instrument_id: str, *, page_number: int = 1,
                     page_size: int = 10) -> str:
        return self._acquire("KEYWORD_NEWS", instrument_id, page_number, page_size,
                             None, None)

    def observe_news_metadata(self, instrument_id: str, *, page_size: int = 10,
                              deadline_monotonic: float | None = None,
                              assert_current: Callable[[], None] | None = None) -> dict:
        """Read public search metadata without saving excerpts or the response body."""
        return self._acquire("KEYWORD_NEWS", instrument_id, 1, page_size, None, None,
                             retain_body=False, deadline_monotonic=deadline_monotonic,
                             assert_current=assert_current)

    def _acquire(self, kind: str, instrument_id: str, page_number: int,
                 page_size: int, start_day: str | None, end_day: str | None,
                 *, retain_body: bool = True, deadline_monotonic: float | None = None,
                 assert_current: Callable[[], None] | None = None) -> str | dict:
        url, query = _query(kind, instrument_id, page_number, page_size, start_day, end_day)
        started = self._now()
        deadline = self._monotonic() + _MAX_SECONDS
        if deadline_monotonic is not None:
            deadline = min(deadline, deadline_monotonic)
        raw = None
        status = None
        content_type = None
        failure = None
        normalized = None
        request = Request(url, headers={"Accept": "application/json,text/javascript",
                                       "Accept-Encoding": "identity",
                                       "User-Agent": "AstraQuant-Next-Personal-Research/1.0"})
        if assert_current is not None:
            assert_current()
        try:
            remaining = deadline - self._monotonic()
            if remaining <= 0:
                raise ContentObservationError("PUBLIC_CONTENT_DEADLINE_EXCEEDED")
            with self._opener(request, timeout=min(_SOCKET_SECONDS, remaining)) as response:
                status = response.status
                if type(status) is not int or not 100 <= status <= 599:
                    raise ContentObservationError("PUBLIC_CONTENT_HTTP_STATUS_INVALID")
                if response.geturl() != url:
                    raise ContentObservationError("PUBLIC_CONTENT_REQUEST_IDENTITY_CHANGED")
                content_type = response.headers.get("Content-Type")
                if content_type is not None and (type(content_type) is not str
                                                 or len(content_type) > 256):
                    raise ContentObservationError("PUBLIC_CONTENT_HTTP_HEADERS_INVALID")
                declared = response.headers.get("Content-Length")
                if declared is not None and (
                    type(declared) is not str or not declared.isascii() or not declared.isdigit()
                    or len(declared) > 12
                ):
                    raise ContentObservationError("PUBLIC_CONTENT_HTTP_HEADERS_INVALID")
                declared_length = int(declared) if declared is not None else None
                if declared_length is not None and declared_length > _MAX_BYTES:
                    raise ContentObservationError("PUBLIC_CONTENT_RESPONSE_TOO_LARGE")
                chunks = bytearray()
                while True:
                    remaining = deadline - self._monotonic()
                    if remaining <= 0:
                        raise ContentObservationError("PUBLIC_CONTENT_DEADLINE_EXCEEDED")
                    sock = getattr(getattr(getattr(response, "fp", None), "raw", None), "_sock", None)
                    if callable(getattr(sock, "settimeout", None)):
                        sock.settimeout(min(_SOCKET_SECONDS, remaining))
                    chunk = response.read(min(65536, _MAX_BYTES + 1 - len(chunks)))
                    if type(chunk) is not bytes:
                        raise ContentObservationError("PUBLIC_CONTENT_RESPONSE_INVALID")
                    chunks.extend(chunk)
                    if len(chunks) > _MAX_BYTES:
                        raise ContentObservationError("PUBLIC_CONTENT_RESPONSE_TOO_LARGE")
                    if not chunk:
                        raw = bytes(chunks)
                        break
                if declared_length is not None and len(raw) != declared_length:
                    raise ContentObservationError("PUBLIC_CONTENT_INCOMPLETE_RESPONSE")
                if self._monotonic() >= deadline:
                    raise ContentObservationError("PUBLIC_CONTENT_DEADLINE_EXCEEDED")
        except ContentObservationError as exc:
            failure = exc.code
        except HTTPError as exc:
            status = exc.code if type(exc.code) is int else None
            failure = "PUBLIC_CONTENT_HTTP_FAILURE"
            exc.close()
        except (OSError, URLError, TimeoutError, HTTPException):
            failure = "PUBLIC_CONTENT_NETWORK_FAILURE"
        received = self._now()
        if _time(received) < _time(started):
            failure = "PUBLIC_CONTENT_CLOCK_REVERSED"
        if failure is None and status != 200:
            failure = "PUBLIC_CONTENT_HTTP_FAILURE"
        if failure is None:
            # Lazy import permits independent parser/transport implementation.
            from aq_next.data.eastmoney_public_content import (
                PublicContentError, parse_announcement_page, parse_news_page,
            )
            parser = parse_announcement_page if kind == "ANNOUNCEMENT_METADATA" else parse_news_page
            try:
                normalized = parser(raw, instrument_id=instrument_id, observed_at=received,
                                    page_number=page_number, page_size=page_size)
            except PublicContentError as exc:
                failure = exc.code
        if not retain_body:
            return {"observed_at": received, "failure_code": failure, "http_status": status,
                    "records": [{key: row[key] for key in ("date", "title", "mediaName", "url")}
                                for row in (normalized or {}).get("records", ())]}
        request_raw = url.encode("utf-8")
        request_ref = self._archive.put_artifact(request_raw)
        response_ref = self._archive.put_artifact(raw) if raw is not None else None
        envelope = {
            "schema_id": SCHEMA_ID, "contract_id": CONTRACT_ID, "query": query,
            "request_started_at": started, "response_received_at": received,
            "request_ref": request_ref, "request_sha256": _sha(request_raw),
            "response_ref": response_ref,
            "response_sha256": _sha(raw) if raw is not None else None,
            "http_status": status, "content_type": content_type,
            "failure_code": failure, "parsed_observation": normalized, **_UNKNOWN,
        }
        return self._archive.put_artifact(_json_bytes(envelope))

    def read_observation(self, reference: str) -> dict | None:
        match = _ARTIFACT.fullmatch(reference) if type(reference) is str else None
        if match is None:
            raise ContentObservationError("PUBLIC_CONTENT_REFERENCE_INVALID")
        raw = self._archive.read_artifact(reference, match[1])
        if raw is None:
            return None
        if _sha(raw) != match[1] or len(raw) > 1024 * 1024:
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        try:
            envelope = json.loads(raw)
            if _json_bytes(envelope) != raw:
                raise ValueError("noncanonical capture")
        except (ValueError, UnicodeDecodeError, RecursionError) as exc:
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID") from exc
        if (type(envelope) is not dict or set(envelope) != _CAPTURE_KEYS
                or envelope.get("schema_id") != SCHEMA_ID
                or envelope.get("contract_id") != CONTRACT_ID
                or any(envelope.get(key) != value for key, value in _UNKNOWN.items())):
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        failure, status, content_type = (
            envelope["failure_code"], envelope["http_status"], envelope["content_type"],
        )
        if ((failure is not None and (type(failure) is not str
                                     or re.fullmatch(r"[A-Z0-9_]{1,100}", failure) is None))
                or (status is not None and (type(status) is not int or not 100 <= status <= 599))
                or (content_type is not None and (type(content_type) is not str or len(content_type) > 256))
                or (failure is None and status != 200)):
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        query = envelope.get("query")
        if type(query) is not dict or set(query) != {
            "kind", "instrument_id", "page_number", "page_size", "start_day", "end_day",
        }:
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        url, _ = _query(**query)
        request_raw = url.encode("utf-8")
        if (envelope.get("request_sha256") != _sha(request_raw)
                or self._archive.read_artifact(envelope.get("request_ref"), _sha(request_raw)) != request_raw):
            raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        _time(envelope.get("request_started_at"))
        _time(envelope.get("response_received_at"))
        response_ref, response_sha = envelope.get("response_ref"), envelope.get("response_sha256")
        if response_ref is None and response_sha is None:
            if envelope.get("failure_code") is None or envelope.get("parsed_observation") is not None:
                raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        else:
            response = self._archive.read_artifact(response_ref, response_sha)
            if type(response) is not bytes or len(response) > _MAX_BYTES or _sha(response) != response_sha:
                raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
            if envelope.get("failure_code") is None:
                from aq_next.data.eastmoney_public_content import parse_announcement_page, parse_news_page
                parser = parse_announcement_page if query["kind"] == "ANNOUNCEMENT_METADATA" else parse_news_page
                parsed = parser(response, instrument_id=query["instrument_id"],
                                observed_at=envelope["response_received_at"],
                                page_number=query["page_number"], page_size=query["page_size"])
                if parsed != envelope.get("parsed_observation"):
                    raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
            elif envelope.get("parsed_observation") is not None:
                raise ContentObservationError("PUBLIC_CONTENT_CAPTURE_INVALID")
        return envelope
