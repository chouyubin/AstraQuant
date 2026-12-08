"""Fixed Eastmoney single-stock listing-date metadata reader."""

from __future__ import annotations

import hashlib
import json
import math
import re
import time
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit
from urllib.request import HTTPRedirectHandler, Request

from aq_next.data.market_transport import market_opener as build_opener
from zoneinfo import ZoneInfo

PROVIDER_ID = "EASTMONEY_SINGLE_STOCK_LISTING_METADATA"
CONTRACT_ID = "EASTMONEY_SINGLE_STOCK_LISTING_METADATA/1"
SCHEMA_ID = "AQN-DAILY-LISTING-AGE/1"
ENDPOINT = "https://push2.eastmoney.com/api/qt/stock/get"
FIELDS = ("f57", "f58", "f189")
_FIELD_SET = frozenset(FIELDS)
_MAX_NAME_CHARS = 64
_PUBLIC_USER_AGENT = "AstraQuant-ListingDate/1.0"
_SHANGHAI = ZoneInfo("Asia/Shanghai")
_CODE_RE = re.compile(r"[0-9]{6}\Z")
_DATE8_RE = re.compile(r"[0-9]{8}\Z")
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")
_INSTRUMENT_RE = re.compile(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}\Z")
_OBSERVED_RE = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z\Z")


class ListingDateError(Exception):
    """Stable, payload-free refusal."""

    def __init__(self, code: str) -> None:
        self.code = code
        super().__init__(code)


def _iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _observed_ok(value: object) -> bool:
    if type(value) is not str or _OBSERVED_RE.fullmatch(value) is None:
        return False
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None and _iso_z(parsed) == value


def _identity_ok(value: object) -> bool:
    if type(value) is not str or not value or len(value) > 256 or any(ord(c) < 0x21 or ord(c) > 0x7E for c in value):
        return False
    if not value.startswith(CONTRACT_ID + "|"):
        return False
    parts = urlsplit(value[len(CONTRACT_ID) + 1:])
    return (parts.scheme == "https" and parts.netloc == "push2.eastmoney.com"
            and parts.path == "/api/qt/stock/get" and not parts.fragment
            and not parts.username and not parts.password)


def _date8(value: str) -> date:
    if _DATE8_RE.fullmatch(value) is None:
        raise ListingDateError("LISTING_DATE_INVALID")
    try:
        return date(int(value[:4]), int(value[4:6]), int(value[6:]))
    except ValueError:
        raise ListingDateError("LISTING_DATE_INVALID") from None


def _parse_payload(raw: bytes, expected_code: str) -> tuple[str, date]:
    try:
        root: Any = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError, ValueError):
        raise ListingDateError("LISTING_RESPONSE_JSON_INVALID") from None
    if type(root) is not dict or "data" not in root or type(root["data"]) is not dict:
        raise ListingDateError("LISTING_RESPONSE_ENVELOPE_INVALID")
    if type(root.get("rc")) is not int or root["rc"] != 0:
        raise ListingDateError("LISTING_RESPONSE_STATUS_INVALID")
    data = root["data"]
    if frozenset(data) != _FIELD_SET:
        raise ListingDateError("LISTING_RESPONSE_FIELDS_INVALID")
    code = data["f57"]
    if type(code) is not str or _CODE_RE.fullmatch(code) is None or code != expected_code:
        raise ListingDateError("LISTING_CODE_MISMATCH")
    name = data["f58"]
    if type(name) is not str or not name.strip() or len(name) > _MAX_NAME_CHARS:
        raise ListingDateError("LISTING_NAME_INVALID")
    value = data["f189"]
    if type(value) is bool:
        raise ListingDateError("LISTING_DATE_INVALID")
    if type(value) is int:
        text = str(value)
    elif type(value) is str:
        text = value
    else:
        raise ListingDateError("LISTING_DATE_INVALID")
    return name, _date8(text)


def _fixed_url(url: object) -> bool:
    if type(url) is not str:
        return False
    parts = urlsplit(url)
    return (parts.scheme == "https" and parts.netloc == "push2.eastmoney.com"
            and parts.path == "/api/qt/stock/get" and not parts.username
            and not parts.password and not parts.fragment)


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        return None


def _default_transport(url: str, timeout_seconds: float, max_response_bytes: int) -> bytes:
    if not _fixed_url(url):
        raise ListingDateError("LISTING_ENDPOINT_MISMATCH")
    if type(max_response_bytes) is not int or max_response_bytes <= 0:
        raise ListingDateError("LISTING_RESPONSE_LIMIT_INVALID")
    request = Request(url, headers={"User-Agent": _PUBLIC_USER_AGENT}, method="GET")
    try:
        with build_opener(_NoRedirect()).open(request, timeout=timeout_seconds) as response:
            if response.getcode() != 200:
                raise ListingDateError("LISTING_HTTP_STATUS")
            raw = response.read(max_response_bytes + 1)
    except ListingDateError:
        raise
    except HTTPError as exc:
        if 300 <= exc.code < 400:
            raise ListingDateError("LISTING_REDIRECT_REFUSED") from None
        raise ListingDateError("LISTING_HTTP_STATUS") from None
    except (URLError, TimeoutError, OSError, ValueError):
        raise ListingDateError("LISTING_TRANSPORT_FAILED") from None
    if len(raw) > max_response_bytes:
        raise ListingDateError("LISTING_RESPONSE_SIZE")
    return raw


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


def _callback_id(value: object) -> tuple[object, int]:
    return type(value), id(value)


@dataclass(frozen=True)
class ListingDateCapture:
    instrument_id: str
    listing_date: str
    name: str
    raw_bytes: bytes
    response_digest: str
    observed_at_start: str
    observed_at_end: str
    source_identity: str

    def __post_init__(self) -> None:
        if type(self.instrument_id) is not str or _INSTRUMENT_RE.fullmatch(self.instrument_id) is None:
            raise ListingDateError("LISTING_INSTRUMENT_INVALID")
        try:
            parsed = date.fromisoformat(self.listing_date)
        except (TypeError, ValueError):
            raise ListingDateError("LISTING_DATE_INVALID") from None
        if parsed.isoformat() != self.listing_date:
            raise ListingDateError("LISTING_DATE_INVALID")
        if type(self.name) is not str or not self.name.strip() or len(self.name) > _MAX_NAME_CHARS:
            raise ListingDateError("LISTING_NAME_INVALID")
        if type(self.raw_bytes) is not bytes or type(self.response_digest) is not str or _DIGEST_RE.fullmatch(self.response_digest) is None:
            raise ListingDateError("LISTING_EVIDENCE_INVALID")
        if hashlib.sha256(self.raw_bytes).hexdigest() != self.response_digest:
            raise ListingDateError("LISTING_DIGEST_INVALID")
        raw_name, raw_date = _parse_payload(self.raw_bytes, self.instrument_id[-6:])
        if raw_name != self.name or raw_date != parsed:
            raise ListingDateError("LISTING_EVIDENCE_MISMATCH")
        if not _observed_ok(self.observed_at_start) or not _observed_ok(self.observed_at_end):
            raise ListingDateError("LISTING_OBSERVED_TIME_INVALID")
        start = datetime.fromisoformat(self.observed_at_start[:-1] + "+00:00")
        end = datetime.fromisoformat(self.observed_at_end[:-1] + "+00:00")
        if end < start:
            raise ListingDateError("LISTING_CLOCK_ROLLBACK")
        if not _identity_ok(self.source_identity):
            raise ListingDateError("LISTING_SOURCE_IDENTITY_INVALID")
        if parsed > end.astimezone(_SHANGHAI).date():
            raise ListingDateError("LISTING_DATE_FUTURE")

    def facts(self) -> dict[str, str]:
        return {
            "schema": SCHEMA_ID,
            "instrument_id": self.instrument_id,
            "listing_date": self.listing_date,
            "observed_at": self.observed_at_end,
            "source_identity": self.source_identity,
            "response_digest": self.response_digest,
        }


class EastmoneyListingDateProvider:
    """Lazy provider for one strict canonical CN instrument."""

    def __init__(self, *, transport: Callable[[str, float, int], bytes] | None = None,
                 clock: Callable[[], datetime] | None = None,
                 monotonic: Callable[[], float] | None = None,
                 timeout_seconds: float = 3.0, max_response_bytes: int = 65536,
                 overall_deadline_seconds: float = 5.0) -> None:
        if type(timeout_seconds) not in (int, float) or isinstance(timeout_seconds, bool) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ListingDateError("LISTING_TIMEOUT_INVALID")
        if type(max_response_bytes) is not int or isinstance(max_response_bytes, bool) or max_response_bytes <= 0:
            raise ListingDateError("LISTING_RESPONSE_LIMIT_INVALID")
        if type(overall_deadline_seconds) not in (int, float) or isinstance(overall_deadline_seconds, bool) or not math.isfinite(overall_deadline_seconds) or overall_deadline_seconds <= 0:
            raise ListingDateError("LISTING_DEADLINE_INVALID")
        self._transport = _default_transport if transport is None else transport
        self._clock = _utc_now if clock is None else clock
        self._monotonic = time.monotonic if monotonic is None else monotonic
        if not all(callable(x) for x in (self._transport, self._clock, self._monotonic)):
            raise ListingDateError("LISTING_CALLBACK_INVALID")
        self._timeout_seconds = timeout_seconds
        self._max_response_bytes = max_response_bytes
        self._overall_deadline_seconds = overall_deadline_seconds

    def binding_snapshot(self) -> tuple:
        return (PROVIDER_ID, CONTRACT_ID, ENDPOINT, FIELDS, self._timeout_seconds,
                self._max_response_bytes, self._overall_deadline_seconds,
                _callback_id(self._transport), _callback_id(self._clock),
                _callback_id(self._monotonic), type(self))

    def _clock_value(self) -> datetime:
        try:
            value = self._clock()
        except Exception:
            raise ListingDateError("LISTING_CLOCK_INVALID") from None
        if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
            raise ListingDateError("LISTING_CLOCK_INVALID")
        return value.astimezone(timezone.utc)

    def _monotonic_value(self) -> float:
        try:
            value = self._monotonic()
        except Exception:
            raise ListingDateError("LISTING_MONOTONIC_INVALID") from None
        if type(value) not in (int, float) or not math.isfinite(value):
            raise ListingDateError("LISTING_MONOTONIC_INVALID")
        return float(value)

    def _read(self, url: str, timeout_seconds: float) -> bytes:
        try:
            raw = self._transport(url, timeout_seconds, self._max_response_bytes)
        except ListingDateError:
            raise
        except Exception:
            raise ListingDateError("LISTING_TRANSPORT_FAILED") from None
        if type(raw) is not bytes or not raw:
            raise ListingDateError("LISTING_RESPONSE_EMPTY" if raw == b"" else "LISTING_RESPONSE_TYPE_INVALID")
        if len(raw) > self._max_response_bytes:
            raise ListingDateError("LISTING_RESPONSE_SIZE")
        return raw

    def fetch(self, instrument_id: str, *, before_send=None) -> ListingDateCapture:
        if before_send is not None and not callable(before_send):
            raise ListingDateError("LISTING_CALLBACK_INVALID")
        if type(instrument_id) is not str or _INSTRUMENT_RE.fullmatch(instrument_id) is None:
            raise ListingDateError("LISTING_INSTRUMENT_INVALID")
        code = instrument_id[-6:]
        secid = ("1" if instrument_id.startswith("CN.SH.") else "0") + "." + code
        url = ENDPOINT + "?" + urlencode({"secid": secid, "fields": ",".join(FIELDS), "fltt": "2", "invt": "2"})
        source_identity = CONTRACT_ID + "|" + url
        if not _identity_ok(source_identity):
            raise ListingDateError("LISTING_SOURCE_IDENTITY_INVALID")
        # Host SOURCE/DATA admission and result validation use the original
        # bounded attempt guard (120 seconds per acquisition round). The
        # reader's five-second deadline bounds data I/O and normalization,
        # without charging those independent account/rights checks as HTTP.
        if before_send is not None:
            before_send()
        started_at = self._clock_value()
        started = self._monotonic_value()
        deadline = started + self._overall_deadline_seconds
        if not math.isfinite(deadline) or deadline <= started:
            raise ListingDateError("LISTING_DEADLINE_INVALID")
        request_timeout = min(self._timeout_seconds, deadline - started)
        if request_timeout <= 0:
            raise ListingDateError("LISTING_DEADLINE_EXCEEDED")
        raw = self._read(url, request_timeout)
        name, listing = _parse_payload(raw, code)
        completed_at = self._clock_value()
        if completed_at < started_at:
            raise ListingDateError("LISTING_CLOCK_ROLLBACK")
        digest = hashlib.sha256(raw).hexdigest()
        if listing > completed_at.astimezone(_SHANGHAI).date():
            raise ListingDateError("LISTING_DATE_FUTURE")
        capture = ListingDateCapture(instrument_id, listing.isoformat(), name, raw, digest,
                                     _iso_z(started_at), _iso_z(completed_at), source_identity)
        # Include the capture's raw/normalized consistency validation in the
        # deadline; publishing cannot precede this final processing check.
        completed = self._monotonic_value()
        if completed < started:
            raise ListingDateError("LISTING_MONOTONIC_ROLLBACK")
        if completed >= deadline:
            raise ListingDateError("LISTING_DEADLINE_EXCEEDED")
        after_response = getattr(before_send, "validate_result", None)
        if callable(after_response):
            after_response()
        return capture


__all__ = ["PROVIDER_ID", "CONTRACT_ID", "SCHEMA_ID", "ENDPOINT", "FIELDS",
           "ListingDateError", "ListingDateCapture", "EastmoneyListingDateProvider"]