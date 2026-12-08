"""Dated-reference whole-account valuation, never order/fill authority.

Pure payloads are unqualified. Only the original phase registry's admitted
source owner may issue a live, locally revalidated result. Production catalog
admission remains outside this module; CONTROLLED owners remain CONTROLLED.
"""
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal
import hashlib
import json
import re
from collections.abc import Mapping
from time import monotonic as _monotonic

from aq_next.persistence.ledger import ClockReading, SHANGHAI, canonical, canonical_instrument_identity, instant, is_trusted_ntp_origin

SCHEMA = "AQN-PAPER-PHASE-VALUATION/1"
REQUEST_SCHEMA = "AQN-PAPER-PHASE-VALUATION-REQUEST/1"
_REFERENCE_KINDS = {"OPEN_AUCTION": "PREVIOUS_CLOSE", "FIXED_PRICE_MATCH": "OFFICIAL_CLOSE"}
_TOKEN = object()
CLOSE_AUCTION_SCHEMA = "AQN-PAPER-CLOSE-AUCTION-VALUATION/1"
CLOSE_AUCTION_REQUEST_SCHEMA = "AQN-PAPER-CLOSE-AUCTION-VALUATION-REQUEST/1"
CLOSE_AUCTION_PAYLOAD_SCHEMA = "AQN-PAPER-CLOSE-AUCTION-VALUATION-PAYLOAD/1"
_CLOSE_TOKEN = object()
_CLOSE_MARK_KEYS = {
    "instrument_id", "exchange", "price", "price_basis", "price_kind", "source_phase",
    "finality_state", "source_as_of", "publisher_available_at", "acquired_at", "session_id",
    "source_record_id", "source_revision_id", "source_revision_parent_sha256",
    "correction_chain_digest", "raw_row_digest", "status", "status_as_of", "status_digest",
    "corporate_actions_status", "corporate_actions_digest", "coverage_start", "coverage_end",
}
_CLOSE_PAYLOAD_KEYS = {
    "schema_id", "request_digest", "account_id", "ledger_version", "instrument_ids",
    "target_date", "phase_id", "provider_id", "provider_contract_id", "clock_origin",
    "verified_at", "valid_until", "source_use_rights_digest", "source_context_digest",
    "coverage_receipt_digest", "marks",
}
_CLOSE_ID_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,255}$")
_CLOSE_PRICE_RE = re.compile(r"^(?:0|[1-9][0-9]*)(?:\.[0-9]{1,2})?$")


class PhaseValuationError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _fail(code):
    raise PhaseValuationError(code)


def _hash(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def _digest(value):
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        _fail("PHASE_VALUATION_DIGEST_INVALID")


def _clock(reading, target_date):
    if (type(reading) is not ClockReading or reading.lower > reading.upper
            or not reading.origin or reading.origin == "SYSTEM_CLOCK_UNVERIFIED"
            or any(v.astimezone(SHANGHAI).date().isoformat() != target_date
                   for v in (reading.lower, reading.upper))):
        _fail("PHASE_VALUATION_CLOCK_INVALID")


class CloseAuctionValuationError(PhaseValuationError):
    def __init__(self, code, status="UNKNOWN"):
        self.status = status
        super().__init__(code)


def _close_fail(code, status="UNKNOWN"):
    raise CloseAuctionValuationError(code, status)


def _close_request_clock(reading, target_date):
    try:
        _clock(reading, target_date)
    except PhaseValuationError as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_CLOCK_INVALID") from exc
    lower = reading.lower.astimezone(SHANGHAI)
    upper = reading.upper.astimezone(SHANGHAI)
    if (lower.date().isoformat() != target_date or upper.date().isoformat() != target_date
            or lower.time().replace(tzinfo=None) < time(14, 57)
            or upper.time().replace(tzinfo=None) >= time(15, 0)):
        _close_fail("CLOSE_AUCTION_VALUATION_WINDOW_INVALID")


@dataclass(frozen=True)
class CloseAuctionValuationRequest:
    account_id: str
    ledger_version: int
    instrument_ids: tuple[str, ...]
    target_date: str
    phase_id: str
    policy_digest: str
    phase_manifest_digest: str
    resources_scope_digest: str
    requested_at: ClockReading

    def __post_init__(self):
        if (type(self.account_id) is not str or not self.account_id.strip()
                or self.account_id != self.account_id.strip() or len(self.account_id) > 256
                or type(self.ledger_version) is not int or self.ledger_version < 0
                or type(self.instrument_ids) is not tuple or not self.instrument_ids
                or len(self.instrument_ids) > 10000
                or type(self.phase_id) is not str or self.phase_id != "CLOSE_AUCTION"
                or type(self.target_date) is not str):
            _close_fail("CLOSE_AUCTION_VALUATION_REQUEST_INVALID")
        try:
            if date.fromisoformat(self.target_date).isoformat() != self.target_date:
                _close_fail("CLOSE_AUCTION_VALUATION_REQUEST_INVALID")
            canonical_ids = tuple(canonical_instrument_identity(symbol) for symbol in self.instrument_ids)
        except CloseAuctionValuationError:
            raise
        except Exception as exc:
            raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_REQUEST_INVALID") from exc
        if (canonical_ids != self.instrument_ids or tuple(sorted(set(canonical_ids))) != canonical_ids
                or any(not (symbol.startswith("CN.SH.") or symbol.startswith("CN.SZ."))
                       for symbol in canonical_ids)):
            _close_fail("CLOSE_AUCTION_VALUATION_REQUEST_INSTRUMENT_SET_INVALID")
        for digest in (self.policy_digest, self.phase_manifest_digest, self.resources_scope_digest):
            try:
                _digest(digest)
            except PhaseValuationError as exc:
                raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_REQUEST_DIGEST_INVALID") from exc
        _close_request_clock(self.requested_at, self.target_date)

    def as_dict(self):
        return {
            "schema_id": CLOSE_AUCTION_REQUEST_SCHEMA,
            "account_id": self.account_id,
            "ledger_version": self.ledger_version,
            "instrument_ids": list(self.instrument_ids),
            "target_date": self.target_date,
            "phase_id": self.phase_id,
            "policy_digest": self.policy_digest,
            "phase_manifest_digest": self.phase_manifest_digest,
            "resources_scope_digest": self.resources_scope_digest,
            "requested_at": {
                "lower": self.requested_at.lower.isoformat(),
                "upper": self.requested_at.upper.isoformat(),
                "origin": self.requested_at.origin,
            },
        }

    @property
    def request_digest(self):
        return _hash(self.as_dict())


@dataclass(frozen=True, init=False, repr=False)
class CloseAuctionValuationCapability:
    request_digest: str
    evidence_class: str
    _body: str
    _registry: object

    def __init__(self, request_digest, evidence_class, body, registry, *, _token):
        if _token is not _CLOSE_TOKEN:
            _close_fail("CLOSE_AUCTION_VALUATION_CAPABILITY_PRIVATE")
        _digest(request_digest)
        if (evidence_class not in {"SOURCE_QUALIFIED", "CONTROLLED"}
                or type(body) is not str or type(registry).__name__ != "PhaseEvidenceProviderRegistry"):
            _close_fail("CLOSE_AUCTION_VALUATION_CAPABILITY_INVALID")
        object.__setattr__(self, "request_digest", request_digest)
        object.__setattr__(self, "evidence_class", evidence_class)
        object.__setattr__(self, "_body", body)
        object.__setattr__(self, "_registry", registry)

    def __reduce_ex__(self, _protocol):
        raise TypeError("close auction valuation capabilities are process-local")


@dataclass(frozen=True, init=False, repr=False)
class CloseAuctionValuationResolution:
    status: str
    request_digest: str
    payload: dict | None
    capability: CloseAuctionValuationCapability | None
    code: str | None

    def __init__(self, status, request_digest, payload, capability, code, *, _token):
        if _token is not _CLOSE_TOKEN:
            _close_fail("CLOSE_AUCTION_VALUATION_RESOLUTION_PRIVATE")
        if status not in {"SOURCE_QUALIFIED", "CONTROLLED", "NOT_READY", "UNKNOWN", "ERROR"}:
            _close_fail("CLOSE_AUCTION_VALUATION_RESOLUTION_INVALID")
        _digest(request_digest)
        qualified = status in {"SOURCE_QUALIFIED", "CONTROLLED"}
        if (qualified != (type(payload) is dict and type(capability) is CloseAuctionValuationCapability)
                or (not qualified and (payload is not None or capability is not None))
                or (code is not None and (type(code) is not str or not code))):
            _close_fail("CLOSE_AUCTION_VALUATION_RESOLUTION_INVALID")
        object.__setattr__(self, "status", status)
        object.__setattr__(self, "request_digest", request_digest)
        object.__setattr__(self, "payload", json.loads(canonical(payload)) if qualified else None)
        object.__setattr__(self, "capability", capability)
        object.__setattr__(self, "code", code)


def _close_resolution(status, request, *, payload=None, capability=None, code=None):
    return CloseAuctionValuationResolution(
        status, request.request_digest, payload, capability, code, _token=_CLOSE_TOKEN,
    )


def _close_clock_from_payload(value):
    if type(value) is not dict or set(value) != {"lower", "upper", "origin"}:
        _close_fail("CLOSE_AUCTION_VALUATION_VERIFICATION_CLOCK_INVALID")
    try:
        if type(value["lower"]) is not str or type(value["upper"]) is not str:
            raise ValueError
        lower, upper = instant(value["lower"]), instant(value["upper"])
        if type(value["origin"]) is not str or not value["origin"]:
            raise ValueError
        return ClockReading(lower, upper, value["origin"])
    except Exception as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_VERIFICATION_CLOCK_INVALID") from exc


def _close_hash(value, code):
    if type(value) is not str or re.fullmatch(r"[0-9a-f]{64}", value) is None:
        _close_fail(code)


def _close_identifier(value, code):
    if type(value) is not str or _CLOSE_ID_RE.fullmatch(value) is None:
        _close_fail(code)


def _close_timestamp(value, code):
    if type(value) is not str:
        _close_fail(code)
    try:
        return instant(value)
    except Exception as exc:
        raise CloseAuctionValuationError(code) from exc


def validate_close_auction_valuation_payload(value, request, reading, *, max_quote_age_s):
    """Pure whole-set validation for the pre-final CLOSE_AUCTION mark payload."""
    if type(request) is not CloseAuctionValuationRequest or type(value) is not dict or set(value) != _CLOSE_PAYLOAD_KEYS:
        _close_fail("CLOSE_AUCTION_VALUATION_PAYLOAD_INVALID")
    _close_request_clock(request.requested_at, request.target_date)
    try:
        _clock(reading, request.target_date)
    except PhaseValuationError as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_CLOCK_INVALID") from exc
    current = reading.upper.astimezone(SHANGHAI)
    if type(max_quote_age_s) is not int or max_quote_age_s < 1:
        _close_fail("CLOSE_AUCTION_VALUATION_RISK_QUOTE_AGE_UNAVAILABLE", "NOT_READY")
    if (reading.origin != request.requested_at.origin
            or reading.lower < request.requested_at.lower or reading.upper < request.requested_at.upper
            or current.time().replace(tzinfo=None) >= time(15, 0)):
        _close_fail("CLOSE_AUCTION_VALUATION_CLOCK_BINDING_INVALID")
    for key, expected in (
        ("schema_id", CLOSE_AUCTION_PAYLOAD_SCHEMA),
        ("request_digest", request.request_digest),
        ("account_id", request.account_id),
        ("ledger_version", request.ledger_version),
        ("instrument_ids", list(request.instrument_ids)),
        ("target_date", request.target_date),
        ("phase_id", "CLOSE_AUCTION"),
        ("clock_origin", request.requested_at.origin),
    ):
        if type(value.get(key)) is not type(expected) or value.get(key) != expected:
            _close_fail("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
    provider_id, contract_id = value["provider_id"], value["provider_contract_id"]
    _close_identifier(provider_id, "CLOSE_AUCTION_VALUATION_PROVIDER_INVALID")
    _close_identifier(contract_id, "CLOSE_AUCTION_VALUATION_PROVIDER_INVALID")
    for key in ("source_use_rights_digest", "source_context_digest", "coverage_receipt_digest"):
        _close_hash(value[key], "CLOSE_AUCTION_VALUATION_DIGEST_INVALID")
    verified = _close_clock_from_payload(value["verified_at"])
    if (verified.origin != reading.origin or verified.lower < request.requested_at.upper
            or verified.lower > verified.upper or verified.lower > reading.lower
            or verified.upper > reading.upper):
        _close_fail("CLOSE_AUCTION_VALUATION_VERIFICATION_CLOCK_INVALID")
    verified_local = verified.lower.astimezone(SHANGHAI)
    if (verified_local.date().isoformat() != request.target_date
            or verified_local.time().replace(tzinfo=None) >= time(15, 0)):
        _close_fail("CLOSE_AUCTION_VALUATION_VERIFICATION_AFTER_CLOSE")
    expiry = _close_timestamp(value["valid_until"], "CLOSE_AUCTION_VALUATION_EXPIRY_INVALID")
    expiry_local = expiry.astimezone(SHANGHAI)
    close_end = datetime.combine(date.fromisoformat(request.target_date), time(15, 0), SHANGHAI)
    if (expiry <= reading.upper or expiry > verified.lower + timedelta(seconds=300)
            or expiry > close_end or expiry_local.date().isoformat() != request.target_date):
        _close_fail("CLOSE_AUCTION_VALUATION_EXPIRED")
    marks = value["marks"]
    if type(marks) is not list or len(marks) != len(request.instrument_ids):
        _close_fail("CLOSE_AUCTION_VALUATION_MARK_SET_INVALID")
    observed = []
    for mark in marks:
        if type(mark) is not dict or set(mark) != _CLOSE_MARK_KEYS:
            _close_fail("CLOSE_AUCTION_VALUATION_MARK_INVALID")
        symbol = mark["instrument_id"]
        observed.append(symbol)
        exchange = "SSE" if type(symbol) is str and symbol.startswith("CN.SH.") else "SZSE"
        if (type(symbol) is not str or symbol not in request.instrument_ids
                or mark["exchange"] != exchange or mark["price_basis"] != "RAW"
                or mark["price_kind"] != "CLOSE_AUCTION_INDICATIVE_REFERENCE"
                or mark["source_phase"] != "CLOSE_AUCTION" or mark["finality_state"] != "PRE_FINAL"):
            _close_fail("CLOSE_AUCTION_VALUATION_MARK_SEMANTICS_INVALID")
        if type(mark["price"]) is not str or _CLOSE_PRICE_RE.fullmatch(mark["price"]) is None:
            _close_fail("CLOSE_AUCTION_VALUATION_PRICE_INVALID")
        try:
            price = Decimal(mark["price"])
            if not price.is_finite() or not 0 < price <= Decimal("10000000"):
                raise ValueError
        except Exception as exc:
            raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_PRICE_INVALID") from exc
        for key in ("source_revision_parent_sha256", "correction_chain_digest", "raw_row_digest",
                    "status_digest", "corporate_actions_digest"):
            _close_hash(mark[key], "CLOSE_AUCTION_VALUATION_MARK_DIGEST_INVALID")
        for key in ("session_id", "source_record_id", "source_revision_id"):
            _close_identifier(mark[key], "CLOSE_AUCTION_VALUATION_MARK_ID_INVALID")
        source_as_of = _close_timestamp(mark["source_as_of"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID")
        publisher_available_at = _close_timestamp(
            mark["publisher_available_at"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID",
        )
        acquired_at = _close_timestamp(mark["acquired_at"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID")
        status_as_of = _close_timestamp(mark["status_as_of"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID")
        coverage_start = _close_timestamp(mark["coverage_start"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID")
        coverage_end = _close_timestamp(mark["coverage_end"], "CLOSE_AUCTION_VALUATION_MARK_TIME_INVALID")
        source_local = source_as_of.astimezone(SHANGHAI)
        age = reading.upper - source_as_of
        if (source_local.date().isoformat() != request.target_date
                or source_local.time().replace(tzinfo=None) < time(14, 57)
                or source_local.time().replace(tzinfo=None) >= time(15, 0)
                or source_as_of > verified.lower
                or publisher_available_at < source_as_of
                or acquired_at < publisher_available_at
                or acquired_at > verified.lower
                or age < timedelta(0) or age > timedelta(seconds=max_quote_age_s)):
            _close_fail("CLOSE_AUCTION_VALUATION_MARK_FRESHNESS_INVALID")
        if (status_as_of < source_as_of or status_as_of > verified.lower
                or coverage_start > source_as_of or coverage_end < source_as_of):
            _close_fail("CLOSE_AUCTION_VALUATION_MARK_COVERAGE_INVALID")
        if mark["status"] != "TRADABLE" or mark["corporate_actions_status"] != "NO_UNAPPLIED_ACTIONS":
            _close_fail("CLOSE_AUCTION_VALUATION_MARK_STATUS_UNKNOWN")
    if observed != list(request.instrument_ids):
        _close_fail("CLOSE_AUCTION_VALUATION_MARK_SET_INVALID")
    return json.loads(canonical(value))


@dataclass(frozen=True)
class PhaseValuationRequest:
    account_id: str
    ledger_version: int
    instrument_ids: tuple[str, ...]
    target_date: str
    phase_id: str
    policy_digest: str
    phase_manifest_digest: str
    resources_scope_digest: str
    requested_at: ClockReading

    def __post_init__(self):
        if (type(self.account_id) is not str or not self.account_id
                or type(self.ledger_version) is not int or self.ledger_version < 0
                or type(self.instrument_ids) is not tuple or not self.instrument_ids
                or len(self.instrument_ids) > 10000
                or any(type(x) is not str or canonical_instrument_identity(x) != x for x in self.instrument_ids)
                or tuple(sorted(set(self.instrument_ids))) != self.instrument_ids
                or self.phase_id not in _REFERENCE_KINDS
                or type(self.target_date) is not str or date.fromisoformat(self.target_date).isoformat() != self.target_date):
            _fail("PHASE_VALUATION_REQUEST_INVALID")
        for value in (self.policy_digest, self.phase_manifest_digest, self.resources_scope_digest):
            _digest(value)
        _clock(self.requested_at, self.target_date)
        lower, upper = (v.astimezone(SHANGHAI).time().replace(tzinfo=None)
                        for v in (self.requested_at.lower, self.requested_at.upper))
        start, end = ((time(9, 15), time(9, 25)) if self.phase_id == "OPEN_AUCTION"
                      else (time(15, 5), time(15, 30)))
        if not start <= lower <= upper < end:
            _fail("PHASE_VALUATION_WINDOW_INVALID")

    def as_dict(self):
        return dict(schema=REQUEST_SCHEMA, account_id=self.account_id,
                    ledger_version=self.ledger_version, instrument_ids=list(self.instrument_ids),
                    target_date=self.target_date, phase_id=self.phase_id,
                    policy_digest=self.policy_digest, phase_manifest_digest=self.phase_manifest_digest,
                    resources_scope_digest=self.resources_scope_digest,
                    requested_at=dict(lower=self.requested_at.lower.isoformat(),
                                      upper=self.requested_at.upper.isoformat(), origin=self.requested_at.origin))

    @property
    def request_digest(self):
        return _hash(self.as_dict())


_MARK_KEYS = {"instrument_id", "price", "price_basis", "price_kind", "provider_id",
              "event_time", "reference_date", "previous_trading_date", "available_at",
              "raw_row_digest", "status", "status_digest", "corporate_actions_digest",
              "corporate_actions_status", "coverage_start", "coverage_end"}
_BODY_KEYS = {"schema", "request_digest", "account_id", "ledger_version", "instrument_ids",
              "target_date", "phase_id", "provider_id", "provider_contract_id", "clock_origin",
              "verified_at", "valid_until", "source_use_rights_digest", "source_context_digest",
              "marks"}


def validate_phase_valuation_payload(value, request, reading, *, max_age_seconds=300):
    """Pure completeness/time validation; a digest is never qualification."""
    if type(request) is not PhaseValuationRequest or type(value) is not dict or set(value) != _BODY_KEYS:
        _fail("PHASE_VALUATION_PAYLOAD_INVALID")
    _clock(reading, request.target_date)
    if type(max_age_seconds) is not int or not 1 <= max_age_seconds <= 300:
        _fail("PHASE_VALUATION_MAX_AGE_INVALID")
    for key in ("account_id", "ledger_version", "target_date", "phase_id"):
        if type(value[key]) is not type(getattr(request, key)) or value[key] != getattr(request, key):
            _fail("PHASE_VALUATION_BINDING_MISMATCH")
    if (value["schema"] != SCHEMA or value["request_digest"] != request.request_digest
            or value["instrument_ids"] != list(request.instrument_ids)
            or type(value["marks"]) is not list or len(value["marks"]) != len(request.instrument_ids)
            or value["clock_origin"] != reading.origin or reading.origin != request.requested_at.origin
            or reading.lower < request.requested_at.lower or reading.upper < request.requested_at.upper):
        _fail("PHASE_VALUATION_BINDING_MISMATCH")
    for key in ("provider_id", "provider_contract_id"):
        if type(value[key]) is not str or not value[key]:
            _fail("PHASE_VALUATION_PROVIDER_INVALID")
    for key in ("source_use_rights_digest", "source_context_digest"):
        _digest(value[key])
    verified, expiry = instant(value["verified_at"]), instant(value["valid_until"])
    if (verified > request.requested_at.lower or verified > reading.lower
            or reading.upper - verified >= timedelta(seconds=max_age_seconds)
            or expiry <= reading.upper or expiry > verified + timedelta(seconds=300)):
        _fail("PHASE_VALUATION_VERIFICATION_STALE")
    phase_end = request.requested_at.upper.astimezone(SHANGHAI).replace(
        hour=9 if request.phase_id == "OPEN_AUCTION" else 15,
        minute=25 if request.phase_id == "OPEN_AUCTION" else 30, second=0, microsecond=0)
    if expiry > phase_end:
        _fail("PHASE_VALUATION_WINDOW_INVALID")
    seen = []
    for mark in value["marks"]:
        if type(mark) is not dict or set(mark) != _MARK_KEYS:
            _fail("PHASE_VALUATION_MARK_INVALID")
        symbol = mark["instrument_id"]
        seen.append(symbol)
        if (type(symbol) is not str or symbol not in request.instrument_ids
                or mark["provider_id"] != value["provider_id"] or mark["price_basis"] != "RAW"
                or mark["price_kind"] != _REFERENCE_KINDS[request.phase_id]
                or type(mark["price"]) is not str or len(mark["price"]) > 64):
            _fail("PHASE_VALUATION_MARK_INVALID")
        try:
            price = Decimal(mark["price"])
            if not price.is_finite() or not 0 < price <= Decimal("10000000") or price * 100 != (price * 100).to_integral_value():
                raise ValueError
        except (ValueError, ArithmeticError):
            _fail("PHASE_VALUATION_PRICE_INVALID")
        for key in ("raw_row_digest", "status_digest", "corporate_actions_digest"):
            _digest(mark[key])
        event, available = instant(mark["event_time"]), instant(mark["available_at"])
        if (event > available or available > verified or event > reading.lower
                or event.astimezone(SHANGHAI).date().isoformat() != mark["reference_date"]
                or event.astimezone(SHANGHAI).time().replace(tzinfo=None) != time(15, 0)):
            _fail("PHASE_VALUATION_REFERENCE_TIME_INVALID")
        if request.phase_id == "OPEN_AUCTION":
            if (type(mark["previous_trading_date"]) is not str
                    or mark["reference_date"] != mark["previous_trading_date"]
                    or date.fromisoformat(mark["reference_date"]) >= date.fromisoformat(request.target_date)):
                _fail("PHASE_VALUATION_PREVIOUS_CLOSE_INVALID")
        elif mark["reference_date"] != request.target_date or mark["previous_trading_date"] is not None:
            _fail("PHASE_VALUATION_OFFICIAL_CLOSE_INVALID")
        # Unknown/suspended/unreconciled securities cannot silently disappear
        # from the account denominator. More statuses need an explicit policy.
        if (mark["status"] != "TRADABLE"
                or mark["corporate_actions_status"] != "NO_UNAPPLIED_ACTIONS"
                or instant(mark["coverage_start"]) > event
                or instant(mark["coverage_end"]) < request.requested_at.lower):
            _fail("PHASE_VALUATION_EVIDENCE_INCOMPLETE")
    if seen != list(request.instrument_ids):
        _fail("PHASE_VALUATION_MARK_SET_INVALID")
    return json.loads(canonical(value))


@dataclass(frozen=True, init=False)
class PhaseValuationResult:
    request: PhaseValuationRequest
    body: str
    registry: object
    evidence_class: str

    def __init__(self, request, body, registry, evidence_class, *, _token):
        if _token is not _TOKEN:
            _fail("PHASE_VALUATION_CAPABILITY_PRIVATE")
        object.__setattr__(self, "request", request)
        object.__setattr__(self, "body", body)
        object.__setattr__(self, "registry", registry)
        object.__setattr__(self, "evidence_class", evidence_class)

    def as_dict(self):
        value = json.loads(self.body)
        value["evidence_class"] = self.evidence_class
        value["digest"] = _hash(value)
        return value


def _owner(registry):
    from aq_next.data.paper_phase_evidence import PhaseEvidenceProviderRegistry
    if type(registry) is not PhaseEvidenceProviderRegistry:
        _fail("PHASE_VALUATION_SOURCE_NOT_READY")
    entry = registry._evidence_entry
    if not registry._is_registered_evidence_entry(entry):
        _fail("PHASE_VALUATION_SOURCE_NOT_READY")
    owner = entry.evidence_owner
    if not all(callable(getattr(owner, name, None)) for name in
               ("preflight_valuation", "read_valuation", "revalidate_valuation")):
        _fail("PHASE_VALUATION_OWNER_NOT_IMPLEMENTED")
    return entry, owner


def _state(state, request, owner, reading):
    from aq_next.data.paper_phase_evidence import _PhaseEvidenceOwnerState
    if (type(state) is not _PhaseEvidenceOwnerState
            or state.owner_identity is not owner.owner_identity
            or state.request_digest != request.request_digest
            or state.resource_binding_digest != request.resources_scope_digest
            or state._controlled != owner._controlled
            or not instant(state.valid_from) <= reading.lower <= reading.upper < instant(state.valid_until)):
        _fail("PHASE_VALUATION_OWNER_NOT_READY")


def _trusted_runtime_reading(registry, owner, request, owner_state, *, reading_override=None):
    """Use the original owner-bound runtime clock for SOURCE valuation reads."""
    if owner._controlled:
        return request.requested_at if reading_override is None else reading_override
    from aq_next.data.paper_phase_evidence import ClockReading as _ClockReading

    binding = getattr(registry, "_runtime_source_binding", None)
    if (binding is None or getattr(binding, "_controlled", True)
            or getattr(binding, "source_clock", None) is not owner.source_clock):
        _fail("PHASE_SOURCE_RUNTIME_BINDING_MISMATCH")
    try:
        if owner.acquisition_authority.verify_trusted_clock(request.requested_at) is not True:
            _fail("PHASE_VALUATION_CLOCK_INVALID")
        reading = binding.source_clock()
    except PhaseValuationError:
        raise
    except Exception as exc:
        raise PhaseValuationError("PHASE_VALUATION_CLOCK_INVALID") from exc
    if (type(reading) is not _ClockReading
            or reading.origin != request.requested_at.origin
            or not is_trusted_ntp_origin(reading.origin)
            or reading.lower > reading.upper
            or reading.lower < request.requested_at.lower
            or reading.upper < request.requested_at.upper
            or owner.acquisition_authority.verify_trusted_clock(reading) is not True):
        _fail("PHASE_VALUATION_CLOCK_INVALID")
    _state(owner_state, request, owner, reading)
    return reading


def _data_provider_call_identity(request, contract, source_config):
    """Bind one DATA reservation to the exact all-instrument valuation read."""
    try:
        from aq_next.data.paper_phase_evidence import _phase_provider_contract_identity_digest

        config_bytes = canonical(dict(source_config)).encode("utf-8")
        identity = {
            "schema_id": "AQN-PAPER-PHASE-VALUATION-DATA-CALL/1",
            "provider_id": contract.provider_id,
            "provider_contract_id": contract.provider_contract_id,
            "provider_contract_identity_sha256": _phase_provider_contract_identity_digest(contract),
            "source_config_sha256": hashlib.sha256(config_bytes).hexdigest(),
            "request_digest": request.request_digest,
            "account_id": request.account_id,
            "ledger_version": request.ledger_version,
            "instrument_ids": list(request.instrument_ids),
            "target_date": request.target_date,
            "phase_id": request.phase_id,
            "policy_digest": request.policy_digest,
            "phase_manifest_digest": request.phase_manifest_digest,
            "resources_scope_digest": request.resources_scope_digest,
        }
        request_id = "phase-valuation-data:" + hashlib.sha256(canonical(identity).encode("utf-8")).hexdigest()
        return request_id, identity
    except PhaseValuationError:
        raise
    except Exception as exc:
        raise PhaseValuationError("PHASE_VALUATION_DATA_USAGE_PREFLIGHT_NOT_READY") from exc


def _reserve_data_provider_call(registry, owner, request, state, contract):
    """Reserve DATA only after the original owner has admitted rights/config."""
    from aq_next.data.paper_phase_evidence import MAX_PHASE_JSON_BYTES

    factory = getattr(registry, "_data_usage_capability_factory", None)
    if not callable(factory) or not callable(owner.preflight_data_usage):
        _fail("PHASE_VALUATION_DATA_USAGE_OWNER_NOT_READY")
    try:
        source_config = owner.preflight_data_usage(request, contract, state)
    except Exception as exc:
        raise PhaseValuationError("PHASE_VALUATION_DATA_USAGE_OWNER_NOT_READY") from exc
    if not isinstance(source_config, Mapping) or not source_config:
        _fail("PHASE_VALUATION_DATA_USAGE_OWNER_NOT_READY")
    request_id, request_identity = _data_provider_call_identity(request, contract, source_config)
    try:
        from aq_next.providers.data import DataUsageCapability
        capability = factory(source_config=source_config, max_input_bytes=MAX_PHASE_JSON_BYTES)
        if (type(capability) is not DataUsageCapability
                or dict(capability.source_config) != dict(source_config)
                or capability.max_input_bytes != MAX_PHASE_JSON_BYTES):
            _fail("PHASE_VALUATION_DATA_USAGE_CAPABILITY_INVALID")
        reservation = capability.reserve_provider_call(request_id, request_identity=request_identity)
    except PhaseValuationError:
        raise
    except Exception as exc:
        raise PhaseValuationError("PHASE_VALUATION_DATA_PROVIDER_RESERVATION_NOT_READY") from exc
    return capability, request_id, reservation


def issue_phase_valuation(registry, request):
    deadline = _monotonic() + 24.0
    def check_deadline():
        if _monotonic() >= deadline:
            _fail("PHASE_VALUATION_DEADLINE_EXCEEDED")
    if type(request) is not PhaseValuationRequest:
        _fail("PHASE_VALUATION_REQUEST_INVALID")
    entry, owner = _owner(registry)  # no reader/clock invocation on public catalog
    contract = owner.provider_contract
    if (request.phase_id not in contract.phase_ids
            or any(("SSE" if instrument.startswith("CN.SH.") else "SZSE") not in contract.exchanges
                   for instrument in request.instrument_ids)):
        _fail("PHASE_VALUATION_SOURCE_SCOPE_MISMATCH")
    state = owner.preflight_valuation(request)
    _state(state, request, owner, request.requested_at)
    if not registry._runtime_owner_state_matches(request, state):
        _fail("PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH")
    reading = _trusted_runtime_reading(registry, owner, request, state)
    check_deadline()
    data_capability = None
    data_request_id = None
    data_reserved = False
    data_settled = False
    data_indeterminate = False
    data_failure_code = "PHASE_VALUATION_DATA_PROVIDER_CALL_NOT_VALIDATED"
    try:
        if not owner._controlled:
            data_capability, data_request_id, reservation = _reserve_data_provider_call(
                registry, owner, request, state, contract,
            )
            data_reserved = True
            from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus
            if (type(reservation) is not Reservation
                    or reservation.grant_id != data_capability.grant_id
                    or reservation.request_id != data_request_id
                    or reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                    or reservation.status is not ReservationStatus.DISPATCHED
                    or reservation.newly_created is not True):
                data_failure_code = "PHASE_VALUATION_DATA_PROVIDER_RESERVATION_INVALID"
                _fail("PHASE_VALUATION_DATA_PROVIDER_RESERVATION_INVALID")
        try:
            data_indeterminate = data_reserved
            raw = owner.read_valuation(request, state, deadline=deadline)
        except Exception as exc:
            data_failure_code = "PHASE_VALUATION_PROVIDER_READ_FAILED"
            raise PhaseValuationError("PHASE_VALUATION_PROVIDER_READ_FAILED") from exc
        data_indeterminate = False
        check_deadline()
        reading = _trusted_runtime_reading(registry, owner, request, state)
        payload = validate_phase_valuation_payload(raw, request, reading)
        if (payload["provider_contract_id"] != owner.provider_contract.provider_contract_id
                or payload["provider_id"] != owner.provider_contract.provider_id
                or payload["source_use_rights_digest"] != state.source_use_rights_digest
                or payload["source_context_digest"] != state.source_context_digest):
            data_failure_code = "PHASE_VALUATION_OWNER_BINDING_MISMATCH"
            _fail("PHASE_VALUATION_OWNER_BINDING_MISMATCH")
        result = PhaseValuationResult(request, canonical(payload), registry,
                                      "CONTROLLED" if owner._controlled else "SOURCE_QUALIFIED", _token=_TOKEN)
        registry._issued_phase_valuations[id(result)] = (result, entry, owner, state, result.body, result.request)
        revalidate_phase_valuation(registry, result, request.requested_at)
        if data_reserved:
            from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus
            settled = data_capability.complete_provider_call(data_request_id)
            if (type(settled) is not Reservation
                    or settled.grant_id != data_capability.grant_id
                    or settled.request_id != data_request_id
                    or settled.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                    or settled.status is not ReservationStatus.SUCCEEDED):
                data_failure_code = "PHASE_VALUATION_DATA_PROVIDER_SETTLEMENT_INVALID"
                _fail("PHASE_VALUATION_DATA_PROVIDER_SETTLEMENT_INVALID")
            data_settled = True
        check_deadline()
        return result
    except Exception:
        if "result" in locals():
            registry._issued_phase_valuations.pop(id(result), None)
        raise
    finally:
        if data_reserved and not data_settled:
            try:
                data_capability.fail_provider_call(
                    data_request_id, data_failure_code, indeterminate=data_indeterminate,
                )
            except Exception:
                # Settlement failure cannot turn this read into a capability.
                pass


def revalidate_phase_valuation(registry, result, reading, *, max_age_seconds=300):
    if type(result) is not PhaseValuationResult or result.registry is not registry:
        _fail("PHASE_VALUATION_CAPABILITY_NOT_CURRENT")
    entry, owner = _owner(registry)
    record = registry._issued_phase_valuations.get(id(result))
    if not record or record[0] is not result or record[1] is not entry or record[2] is not owner:
        _fail("PHASE_VALUATION_CAPABILITY_NOT_CURRENT")
    if (result.body != record[4] or result.request != record[5]
            or result.evidence_class != ("CONTROLLED" if owner._controlled else "SOURCE_QUALIFIED")):
        _fail("PHASE_VALUATION_CAPABILITY_NOT_CURRENT")
    state = record[3]
    reading = _trusted_runtime_reading(
        registry, owner, result.request, state, reading_override=reading,
    )
    payload = validate_phase_valuation_payload(json.loads(result.body), result.request, reading,
                                               max_age_seconds=max_age_seconds)
    # Local-only owner revalidation authenticates the same raw records,
    # revisions, rights, calendar/status and action coverage. Never re-fetch.
    current = owner.revalidate_valuation(result.request, payload, state)
    _state(current, result.request, owner, reading)
    if not registry._runtime_owner_state_matches(result.request, current):
        _fail("PHASE_SOURCE_RUNTIME_OWNER_STATE_MISMATCH")
    if current != state:
        _fail("PHASE_VALUATION_OWNER_GENERATION_CHANGED")
    return result


def validate_issued_valuation(result, reading, *, valuation=None, max_age_seconds=300):
    if type(result) is not PhaseValuationResult:
        _fail("PHASE_VALUATION_CAPABILITY_NOT_CURRENT")
    revalidate_phase_valuation(result.registry, result, reading, max_age_seconds=max_age_seconds)
    if valuation is not None and canonical(valuation) != canonical(result.as_dict()):
        _fail("PHASE_VALUATION_BINDING_MISMATCH")
    return result.as_dict()


def _close_owner(registry, request):
    from aq_next.data.paper_phase_evidence import (
        PhaseEvidenceProviderRegistry, _PhaseEvidenceOwnerBinding,
    )
    if type(registry) is not PhaseEvidenceProviderRegistry:
        return None, None, None
    entry = registry._evidence_entry
    if not registry._is_registered_evidence_entry(entry):
        return None, None, None
    owner = entry.evidence_owner
    contract = entry.provider_contract
    if (type(owner) is not _PhaseEvidenceOwnerBinding or owner.provider_contract is not contract
            or owner._controlled != registry._is_controlled_evidence_registry):
        return entry, owner, None
    if not all(callable(getattr(owner, name, None)) for name in (
        "preflight_close_auction_valuation", "read_close_auction_valuation",
        "revalidate_close_auction_valuation",
    )):
        return entry, owner, None
    if (request.phase_id not in contract.phase_ids
            or any(("SSE" if symbol.startswith("CN.SH.") else "SZSE") not in contract.exchanges
                   for symbol in request.instrument_ids)):
        return entry, owner, None
    return entry, owner, contract


def _close_state(state, request, owner, reading):
    _state(state, request, owner, reading)
    if state.risk_max_quote_age_s is None:
        _close_fail("CLOSE_AUCTION_VALUATION_RISK_QUOTE_AGE_UNAVAILABLE", "NOT_READY")


def _close_data_call_identity(request, contract, source_config):
    try:
        from aq_next.data.paper_phase_evidence import _phase_provider_contract_identity_digest

        config_sha = hashlib.sha256(canonical(dict(source_config)).encode("utf-8")).hexdigest()
        identity = {
            "schema_id": "AQN-PAPER-CLOSE-AUCTION-VALUATION-DATA-CALL/1",
            "provider_id": contract.provider_id,
            "provider_contract_id": contract.provider_contract_id,
            "provider_contract_identity_sha256": _phase_provider_contract_identity_digest(contract),
            "source_config_sha256": config_sha,
            "request_digest": request.request_digest,
            "account_id": request.account_id,
            "ledger_version": request.ledger_version,
            "instrument_ids": list(request.instrument_ids),
            "target_date": request.target_date,
            "phase_id": request.phase_id,
            "policy_digest": request.policy_digest,
            "phase_manifest_digest": request.phase_manifest_digest,
            "resources_scope_digest": request.resources_scope_digest,
        }
        request_id = "close-auction-valuation-data:" + hashlib.sha256(
            canonical(identity).encode("utf-8"),
        ).hexdigest()
        return request_id, identity
    except Exception as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_DATA_PREFLIGHT_NOT_READY", "NOT_READY") from exc


def _reserve_close_data_call(registry, owner, request, state, contract):
    from aq_next.data.paper_phase_evidence import MAX_PHASE_JSON_BYTES

    factory = getattr(registry, "_data_usage_capability_factory", None)
    if not callable(factory) or not callable(owner.preflight_data_usage):
        _close_fail("CLOSE_AUCTION_VALUATION_DATA_AUTHORIZATION_NOT_READY", "NOT_READY")
    try:
        source_config = owner.preflight_data_usage(request, contract, state)
    except Exception as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_DATA_AUTHORIZATION_NOT_READY", "NOT_READY") from exc
    if not isinstance(source_config, Mapping) or not source_config:
        _close_fail("CLOSE_AUCTION_VALUATION_DATA_AUTHORIZATION_NOT_READY", "NOT_READY")
    request_id, identity = _close_data_call_identity(request, contract, source_config)
    try:
        from aq_next.providers.data import DataUsageCapability
        from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus

        data_capability = factory(source_config=source_config, max_input_bytes=MAX_PHASE_JSON_BYTES)
        if (type(data_capability) is not DataUsageCapability
                or dict(data_capability.source_config) != dict(source_config)
                or data_capability.max_input_bytes != MAX_PHASE_JSON_BYTES):
            _close_fail("CLOSE_AUCTION_VALUATION_DATA_AUTHORIZATION_INVALID", "NOT_READY")
        reservation = data_capability.reserve_provider_call(request_id, request_identity=identity)
        if (type(reservation) is not Reservation
                or reservation.grant_id != data_capability.grant_id
                or reservation.request_id != request_id
                or reservation.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                or reservation.status is not ReservationStatus.DISPATCHED
                or reservation.newly_created is not True):
            _close_fail("CLOSE_AUCTION_VALUATION_DATA_RESERVATION_INVALID", "NOT_READY")
        return data_capability, request_id
    except CloseAuctionValuationError:
        raise
    except Exception as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_DATA_RESERVATION_NOT_READY", "NOT_READY") from exc


def issue_close_auction_valuation(registry, request):
    """Issue one immutable, all-mark close auction reference from the original Registry owner."""
    if type(request) is not CloseAuctionValuationRequest:
        _fail("CLOSE_AUCTION_VALUATION_REQUEST_INVALID")
    entry, owner, contract = _close_owner(registry, request)
    if entry is None or owner is None or contract is None:
        return _close_resolution("NOT_READY", request, code="CLOSE_AUCTION_VALUATION_SOURCE_NOT_READY")
    if not registry._runtime_request_matches(request):
        return _close_resolution("NOT_READY", request, code="CLOSE_AUCTION_VALUATION_RUNTIME_BINDING_MISMATCH")
    deadline = _monotonic() + 24.0

    def check_deadline():
        if _monotonic() >= deadline:
            _close_fail("CLOSE_AUCTION_VALUATION_DEADLINE_EXCEEDED", "NOT_READY")

    data_capability = None
    data_request_id = None
    data_reserved = False
    data_settled = False
    data_indeterminate = False
    data_failure_code = "CLOSE_AUCTION_VALUATION_DATA_CALL_NOT_VALIDATED"
    capability = None
    try:
        owner_state = owner.preflight_close_auction_valuation(request)
        _close_state(owner_state, request, owner, request.requested_at)
        if not registry._runtime_owner_state_matches(request, owner_state):
            _close_fail("CLOSE_AUCTION_VALUATION_RUNTIME_OWNER_STATE_MISMATCH", "NOT_READY")
        reading = _trusted_runtime_reading(registry, owner, request, owner_state)
        _close_state(owner_state, request, owner, reading)
        check_deadline()
        if not owner._controlled:
            data_capability, data_request_id = _reserve_close_data_call(
                registry, owner, request, owner_state, contract,
            )
            data_reserved = True
        try:
            data_indeterminate = data_reserved
            raw = owner.read_close_auction_valuation(request, owner_state, deadline=deadline)
            data_indeterminate = False
        except Exception as exc:
            data_failure_code = "CLOSE_AUCTION_VALUATION_PROVIDER_READ_FAILED"
            raise CloseAuctionValuationError(data_failure_code, "ERROR") from exc
        check_deadline()
        reading = _trusted_runtime_reading(registry, owner, request, owner_state)
        _close_state(owner_state, request, owner, reading)
        payload = validate_close_auction_valuation_payload(
            raw, request, reading, max_quote_age_s=owner_state.risk_max_quote_age_s,
        )
        if (payload["provider_id"] != contract.provider_id
                or payload["provider_contract_id"] != contract.provider_contract_id
                or payload["source_use_rights_digest"] != owner_state.source_use_rights_digest
                or payload["source_context_digest"] != owner_state.source_context_digest):
            _close_fail("CLOSE_AUCTION_VALUATION_OWNER_BINDING_MISMATCH", "NOT_READY")
        body = canonical(payload)
        evidence_class = "CONTROLLED" if owner._controlled else "SOURCE_QUALIFIED"
        capability = CloseAuctionValuationCapability(
            request.request_digest, evidence_class, body, registry, _token=_CLOSE_TOKEN,
        )
        registry._issued_close_auction_valuations[id(capability)] = (
            capability, entry, owner, request, owner_state, body,
            evidence_class, registry._registry_generation,
        )
        revalidate_close_auction_valuation(registry, capability, request, reading)
        if data_reserved:
            from aq_next.providers.budgeted import BudgetRequestType, Reservation, ReservationStatus
            settled = data_capability.complete_provider_call(data_request_id)
            if (type(settled) is not Reservation
                    or settled.grant_id != data_capability.grant_id
                    or settled.request_id != data_request_id
                    or settled.request_type is not BudgetRequestType.DATA_PROVIDER_CALL
                    or settled.status is not ReservationStatus.SUCCEEDED):
                data_failure_code = "CLOSE_AUCTION_VALUATION_DATA_SETTLEMENT_INVALID"
                _close_fail(data_failure_code, "NOT_READY")
            data_settled = True
        check_deadline()
        return _close_resolution(
            evidence_class, request, payload=json.loads(body), capability=capability,
        )
    except CloseAuctionValuationError as exc:
        if capability is not None:
            registry._issued_close_auction_valuations.pop(id(capability), None)
        return _close_resolution(exc.status, request, code=exc.code)
    except PhaseValuationError as exc:
        if capability is not None:
            registry._issued_close_auction_valuations.pop(id(capability), None)
        return _close_resolution("NOT_READY", request, code=exc.code)
    except Exception:
        if capability is not None:
            registry._issued_close_auction_valuations.pop(id(capability), None)
        return _close_resolution("ERROR", request, code="CLOSE_AUCTION_VALUATION_ISSUER_ERROR")
    finally:
        if data_reserved and not data_settled:
            try:
                data_capability.fail_provider_call(
                    data_request_id, data_failure_code, indeterminate=data_indeterminate,
                )
            except Exception:
                pass


def revalidate_close_auction_valuation(registry, capability, exact_request, current_reading):
    if (type(capability) is not CloseAuctionValuationCapability
            or type(exact_request) is not CloseAuctionValuationRequest
            or capability._registry is not registry):
        _close_fail("CLOSE_AUCTION_VALUATION_CAPABILITY_NOT_CURRENT", "NOT_READY")
    record = registry._issued_close_auction_valuations.get(id(capability))
    if (not record or record[0] is not capability or record[1] is not registry._evidence_entry
            or record[2] is not registry._evidence_entry.evidence_owner
            or record[3] != exact_request or record[3].request_digest != exact_request.request_digest
            or capability.request_digest != exact_request.request_digest
            or capability._body != record[5] or capability.evidence_class != record[6]
            or record[7] != registry._registry_generation):
        _close_fail("CLOSE_AUCTION_VALUATION_CAPABILITY_NOT_CURRENT", "NOT_READY")
    entry, owner, contract = _close_owner(registry, exact_request)
    if entry is not record[1] or owner is not record[2] or contract is None:
        _close_fail("CLOSE_AUCTION_VALUATION_OWNER_NOT_CURRENT", "NOT_READY")
    owner_state = record[4]
    if type(current_reading) is not ClockReading:
        _close_fail("CLOSE_AUCTION_VALUATION_CLOCK_INVALID", "NOT_READY")
    reading = _trusted_runtime_reading(
        registry, owner, exact_request, owner_state, reading_override=current_reading,
    )
    _close_state(owner_state, exact_request, owner, reading)
    payload = validate_close_auction_valuation_payload(
        json.loads(record[5]), exact_request, reading,
        max_quote_age_s=owner_state.risk_max_quote_age_s,
    )
    if (payload["provider_id"] != contract.provider_id
            or payload["provider_contract_id"] != contract.provider_contract_id
            or payload["source_use_rights_digest"] != owner_state.source_use_rights_digest
            or payload["source_context_digest"] != owner_state.source_context_digest):
        _close_fail("CLOSE_AUCTION_VALUATION_OWNER_BINDING_MISMATCH", "NOT_READY")
    try:
        current_state = owner.revalidate_close_auction_valuation(exact_request, payload, owner_state)
    except CloseAuctionValuationError:
        raise
    except Exception as exc:
        raise CloseAuctionValuationError("CLOSE_AUCTION_VALUATION_LOCAL_REVALIDATION_FAILED", "NOT_READY") from exc
    _close_state(current_state, exact_request, owner, reading)
    if not registry._runtime_owner_state_matches(exact_request, current_state):
        _close_fail("CLOSE_AUCTION_VALUATION_RUNTIME_OWNER_STATE_MISMATCH", "NOT_READY")
    if current_state != owner_state:
        _close_fail("CLOSE_AUCTION_VALUATION_OWNER_GENERATION_CHANGED", "NOT_READY")
    return capability


def validate_issued_close_auction_valuation(resolution, request, reading):
    if (type(resolution) is not CloseAuctionValuationResolution
            or resolution.status not in {"SOURCE_QUALIFIED", "CONTROLLED"}
            or type(request) is not CloseAuctionValuationRequest
            or resolution.request_digest != request.request_digest
            or type(resolution.capability) is not CloseAuctionValuationCapability
            or canonical(resolution.payload) != resolution.capability._body):
        _close_fail("CLOSE_AUCTION_VALUATION_RESOLUTION_NOT_CURRENT", "NOT_READY")
    revalidate_close_auction_valuation(
        resolution.capability._registry, resolution.capability, request, reading,
    )
    return json.loads(resolution.capability._body)
