"""Key-bound, bounded HTTP transport for the HiThink Finance REST contract.

The parsers in :mod:`aq_next.data.hithink_contract` and
:mod:`aq_next.data.hithink_snapshot_contract` deliberately perform **no network
I/O** -- they only bind a request to exact response bytes.  This module is the
missing other half: it dispatches exactly one pinned request to the pinned
official host and hands the raw bytes to the parser.

What this module does **not** do
--------------------------------
It grants no authority.  A fetched response is still
``paper_data_eligible == False`` and cannot confirm a Paper fill on its own,
because the pinned contract does not expose per-symbol event time or executable
capacity.  Dispatch evidence is recorded so that fact is auditable rather than
assumed.

Safety properties, each enforced per call
-----------------------------------------
* the API key is read from the environment (or injected) and **never** placed in
  evidence, logs or exceptions -- only a non-reversible ``key_ref`` is recorded;
* the request host must be the pinned official host, over HTTPS;
* redirects are refused outright, so a 3xx cannot move the request to another
  origin;
* the response is read with a hard byte bound, not buffered first;
* a non-2xx status or an unparsable body fails closed.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from typing import Any, Callable, Mapping, NamedTuple
from urllib.error import HTTPError, URLError
from urllib.parse import urlparse
from urllib.request import (
    HTTPRedirectHandler,
    HTTPSHandler,
    Request,
    ssl,
)

from aq_next.data.market_transport import market_opener as build_opener

from aq_next.data.hithink_contract import (
    BASE_URL,
    CONTRACT_ID,
    HISTORICAL_PRICE_PATH,
    MAX_RESPONSE_BYTES,
    PROVIDER_ID,
    HistoricalPriceRequest,
    HistoricalPriceResponse,
    HithinkContractError,
    parse_historical_price_response,
)
from aq_next.data.hithink_snapshot_contract import (
    SNAPSHOT_PATH,
    PriceSnapshotRequest,
    PriceSnapshotResponse,
    parse_price_snapshot_response,
)


AUTH_ENV = "HITHINK_FINANCE_API_KEY"
DEFAULT_TIMEOUT_SECONDS = 20.0
_PINNED_HOST = urlparse(BASE_URL).hostname


class HithinkTransportError(RuntimeError):
    """A transport failure carrying a stable machine-readable code."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code
        self.message = message


class HttpResponse(NamedTuple):
    status: int
    headers: Mapping[str, str]
    body: bytes


@dataclass(frozen=True)
class DispatchEvidence:
    """What actually happened on the wire.  Carries no secret."""

    provider_id: str
    contract_id: str
    method: str
    host: str
    path: str
    request_digest: str
    dispatched_at: str
    status: int
    payload_hash: str
    payload_bytes: int
    elapsed_ms: int
    key_ref: str | None
    # Cost is None when the provider's pricing is not known to this process.
    # Reporting 0 here would be a fabricated claim, not a measurement.
    cost_units: str | None = None
    notes: tuple[str, ...] = field(default_factory=tuple)

    def as_dict(self) -> dict[str, Any]:
        return {
            "provider_id": self.provider_id,
            "contract_id": self.contract_id,
            "method": self.method,
            "host": self.host,
            "path": self.path,
            "request_digest": self.request_digest,
            "dispatched_at": self.dispatched_at,
            "status": self.status,
            "payload_hash": self.payload_hash,
            "payload_bytes": self.payload_bytes,
            "elapsed_ms": self.elapsed_ms,
            "key_ref": self.key_ref,
            "cost_units": self.cost_units,
            "notes": list(self.notes),
        }


class _RefuseRedirects(HTTPRedirectHandler):
    """Turn every redirect into a hard failure.

    A redirect is the one mechanism that could move a key-bearing request to a
    host other than the pinned official one, so it is refused rather than
    followed and then validated.
    """

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # noqa: D102
        return None


def _default_opener():
    # TLS verification is deliberately on, using the platform trust store.
    return build_opener(_RefuseRedirects(), HTTPSHandler(context=ssl.create_default_context()))


def urllib_transport(*, url: str, headers: Mapping[str, str], timeout: float, max_bytes: int) -> HttpResponse:
    """The real network transport.  Bounded read, verified TLS, no redirects."""
    request = Request(url, headers=dict(headers), method="GET")
    opener = _default_opener()
    try:
        with opener.open(request, timeout=timeout) as response:
            # Read one byte past the bound so an over-sized body is detected
            # rather than silently truncated into a valid-looking payload.
            body = response.read(max_bytes + 1)
            status = int(getattr(response, "status", 200) or 200)
            return HttpResponse(status, dict(response.headers), body)
    except HTTPError as exc:
        body = b""
        try:
            body = exc.read(max_bytes + 1)
        except Exception:  # noqa: BLE001 - the status is what matters here
            body = b""
        return HttpResponse(int(exc.code or 0), dict(exc.headers or {}), body)
    except (URLError, TimeoutError, OSError) as exc:
        raise HithinkTransportError("HITHINK_DISPATCH_FAILED", type(exc).__name__) from exc


def _key_ref(api_key: str) -> str:
    """A non-reversible handle so a key can be identified without being stored."""
    return "sha256:" + hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:12]


def _now(clock: Callable[[], Any]) -> datetime:
    value = clock()
    lower = getattr(value, "lower", value)
    if not isinstance(lower, datetime):
        raise HithinkTransportError("HITHINK_CLOCK_INVALID")
    if lower.tzinfo is None or lower.utcoffset() is None:
        raise HithinkTransportError("HITHINK_CLOCK_INVALID", "clock must be timezone-aware")
    return lower


class HithinkTransport:
    """One pinned-request dispatcher for the HiThink Finance REST contract."""

    def __init__(
        self,
        *,
        api_key: str | None,
        clock: Callable[[], Any],
        transport: Callable[..., HttpResponse] = urllib_transport,
        timeout: float = DEFAULT_TIMEOUT_SECONDS,
        max_bytes: int = MAX_RESPONSE_BYTES,
        cost_units: str | None = None,
    ) -> None:
        if api_key is not None and (type(api_key) is not str or not api_key.strip()):
            raise HithinkTransportError("HITHINK_API_KEY_INVALID")
        if not (0 < timeout <= 300):
            raise HithinkTransportError("HITHINK_TIMEOUT_INVALID")
        if not (0 < max_bytes <= MAX_RESPONSE_BYTES):
            raise HithinkTransportError("HITHINK_MAX_BYTES_INVALID")
        self._api_key = api_key.strip() if isinstance(api_key, str) else None
        self._clock = clock
        self._transport = transport
        self._timeout = float(timeout)
        self._max_bytes = int(max_bytes)
        self._cost_units = cost_units

    @classmethod
    def from_environment(
        cls, *, clock: Callable[[], Any], environ: Mapping[str, str] | None = None,
        transport: Callable[..., HttpResponse] = urllib_transport, **kwargs: Any,
    ) -> "HithinkTransport":
        """Build from ``HITHINK_FINANCE_API_KEY``; a missing key is not an error."""
        import os

        source = os.environ if environ is None else environ
        return cls(api_key=source.get(AUTH_ENV), clock=clock, transport=transport, **kwargs)

    @property
    def ready(self) -> bool:
        """True only when a key is present.  Never implies data eligibility."""
        return self._api_key is not None

    @property
    def key_ref(self) -> str | None:
        return _key_ref(self._api_key) if self._api_key else None

    # -- dispatch ------------------------------------------------------------

    def _dispatch(self, *, path_and_query: str, request_digest: str) -> tuple[bytes, DispatchEvidence]:
        if self._api_key is None:
            raise HithinkTransportError(
                "HITHINK_API_KEY_MISSING", f"set {AUTH_ENV} to enable the HiThink data source"
            )
        url = BASE_URL.rstrip("/") + path_and_query
        parsed = urlparse(url)
        if parsed.scheme != "https" or parsed.hostname != _PINNED_HOST:
            # Cannot happen with the pinned constants, but a future caller
            # passing a different path must not be able to retarget the host.
            raise HithinkTransportError("HITHINK_HOST_NOT_PINNED", str(parsed.hostname))
        started = _now(self._clock)
        # The official contract carries the key in ``X-api-key``.  This was
        # verified against the live endpoint on 2026-09-19: an unauthenticated
        # GET to the pinned host returns HTTP 200 with
        # ``{"code":2003,"message":"Missing X-api-key",...}`` -- i.e. the server
        # rejects a request that uses ``Authorization: Bearer`` and the mistake
        # would only surface once a real key was configured.
        headers = {
            "X-api-key": self._api_key,
            "Accept": "application/json",
            "User-Agent": "AstraQuant-Next/hithink-transport",
        }
        response = self._transport(
            url=url, headers=headers, timeout=self._timeout, max_bytes=self._max_bytes
        )
        finished = _now(self._clock)
        elapsed_ms = max(0, int((finished - started).total_seconds() * 1000))
        if len(response.body) > self._max_bytes:
            raise HithinkTransportError("HITHINK_RESPONSE_TOO_LARGE", str(len(response.body)))
        if not (200 <= response.status < 300):
            raise HithinkTransportError("HITHINK_HTTP_STATUS", str(response.status))
        evidence = DispatchEvidence(
            provider_id=PROVIDER_ID,
            contract_id=CONTRACT_ID,
            method="GET",
            host=parsed.hostname or "",
            path=parsed.path,
            request_digest=request_digest,
            dispatched_at=finished.astimezone(timezone.utc).isoformat(),
            status=response.status,
            payload_hash=hashlib.sha256(response.body).hexdigest(),
            payload_bytes=len(response.body),
            elapsed_ms=elapsed_ms,
            key_ref=self.key_ref,
            cost_units=self._cost_units,
            notes=("TLS_VERIFIED", "REDIRECTS_REFUSED"),
        )
        return response.body, evidence

    # -- typed entry points --------------------------------------------------

    def fetch_historical(
        self, request: HistoricalPriceRequest
    ) -> tuple[HistoricalPriceResponse, DispatchEvidence]:
        if type(request) is not HistoricalPriceRequest:
            raise HithinkTransportError("HITHINK_REQUEST_TYPE_INVALID")
        body, evidence = self._dispatch(
            path_and_query=request.path_and_query, request_digest=request.digest
        )
        try:
            parsed = parse_historical_price_response(request, body)
        except HithinkContractError as exc:
            raise HithinkTransportError("HITHINK_RESPONSE_REJECTED", exc.code) from exc
        return parsed, evidence

    def fetch_snapshot(
        self, request: PriceSnapshotRequest
    ) -> tuple[PriceSnapshotResponse, DispatchEvidence]:
        if type(request) is not PriceSnapshotRequest:
            raise HithinkTransportError("HITHINK_REQUEST_TYPE_INVALID")
        body, evidence = self._dispatch(
            path_and_query=request.path_and_query, request_digest=request.digest
        )
        try:
            parsed = parse_price_snapshot_response(request, body)
        except HithinkContractError as exc:
            raise HithinkTransportError("HITHINK_RESPONSE_REJECTED", exc.code) from exc
        return parsed, evidence

    def status(self) -> dict[str, Any]:
        """Honest readiness report.  ``ready`` is about the key, nothing more."""
        return {
            "provider_id": PROVIDER_ID,
            "contract_id": CONTRACT_ID,
            "base_url": BASE_URL,
            "auth_env": AUTH_ENV,
            "key_configured": self.ready,
            "key_ref": self.key_ref,
            "timeout_seconds": self._timeout,
            "max_response_bytes": self._max_bytes,
            "cost_units": self._cost_units,
            "paper_data_eligible": False,
            "notes": (
                "transport performs the pinned request only",
                "a parsed response still grants no Paper execution authority",
                "per-symbol event time and executable capacity are not provided by this contract",
            ),
        }


def evidence_json(evidence: DispatchEvidence) -> str:
    """Canonical JSON for persisting dispatch evidence."""
    return json.dumps(evidence.as_dict(), ensure_ascii=False, sort_keys=True, separators=(",", ":"))


__all__ = [
    "AUTH_ENV",
    "DEFAULT_TIMEOUT_SECONDS",
    "DispatchEvidence",
    "HithinkTransport",
    "HithinkTransportError",
    "HttpResponse",
    "evidence_json",
    "urllib_transport",
]
