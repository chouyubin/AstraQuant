"""Strict offline execution qualification for the credit-short reducer.

The objects in this module are deliberately unreachable from the product
runtime.  They bind deterministic projections to an already registered
``PAPER_DEFAULT`` policy and calendar snapshot.  A source record proves only
internal byte consistency and provenance binding; it is not an authenticated
market feed or permission to trade.  A trusted storage/authentication anchor
is required before any future Ledger integration.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Context, Decimal, DivisionByZero, InvalidOperation, Overflow, ROUND_CEILING, localcontext
import hashlib
import json
import re
from typing import Any, Mapping

from aq_next.execution.credit_contract import CreditPolicy, _validated_policy_snapshot
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import LedgerError, OrderTerms
from aq_next.persistence.ledger import PAPER_SIMULATED_COMMIT_DEADLINE


BINDING_SCHEMA = "AQN-CREDIT-EXECUTION-BINDING/1"
EVENT_SCHEMA = "AQN-CREDIT-EXECUTION-EVENT/1"
PRICE_FLOOR_SCHEMA = "AQN-CREDIT-PRICE-FLOOR/1"
QUALIFICATION = "OFFLINE_NON_AUTHORITATIVE_PROJECTION"
_HASH = re.compile(r"[0-9a-f]{64}\Z")
_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:/@+-]{0,127}\Z")
_MONEY = re.compile(r"(?:0|[1-9][0-9]*)\.[0-9]{2}\Z")
_ARITHMETIC = Context(
    prec=64, rounding=ROUND_CEILING, Emin=-999999, Emax=999999,
    flags=[], traps=[InvalidOperation, DivisionByZero, Overflow],
)


class CreditExecutionError(ValueError):
    def __init__(self, code: str, field: str | None = None) -> None:
        self.code = code
        self.field = field
        super().__init__(code if field is None else f"{code}: {field}")


def canonical(value: Any) -> str:
    try:
        return json.dumps(
            value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
            allow_nan=False,
        )
    except (TypeError, ValueError, UnicodeError, RecursionError) as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_CANONICAL_INVALID") from exc


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value).encode("ascii")).hexdigest()


def _identifier(value: object, field: str) -> str:
    if type(value) is not str or _ID.fullmatch(value) is None:
        raise CreditExecutionError("CREDIT_EXECUTION_IDENTIFIER_INVALID", field)
    return value


def _hash(value: object, field: str) -> str:
    if type(value) is not str or _HASH.fullmatch(value) is None:
        raise CreditExecutionError("CREDIT_EXECUTION_HASH_INVALID", field)
    return value


def _instant(value: object, field: str) -> datetime:
    if type(value) is not str or value != value.strip():
        raise CreditExecutionError("CREDIT_EXECUTION_TIME_INVALID", field)
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_TIME_INVALID", field) from exc
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise CreditExecutionError("CREDIT_EXECUTION_TIME_INVALID", field)
    return parsed


def _day(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditExecutionError("CREDIT_EXECUTION_DATE_INVALID", field)
    try:
        if date.fromisoformat(value).isoformat() != value:
            raise ValueError
    except ValueError as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_DATE_INVALID", field) from exc
    return value


def _money(value: object, field: str, *, positive: bool = False) -> str:
    if (type(value) is not str or len(value) > 21
            or _MONEY.fullmatch(value) is None):
        raise CreditExecutionError("CREDIT_EXECUTION_MONEY_INVALID", field)
    amount = Decimal(value)
    if not amount.is_finite() or (positive and amount <= 0):
        raise CreditExecutionError("CREDIT_EXECUTION_MONEY_INVALID", field)
    return value


def _plain_positive_int(value: object, field: str) -> int:
    if type(value) is not int or not 1 <= value <= 10**15:
        raise CreditExecutionError("CREDIT_EXECUTION_INTEGER_INVALID", field)
    return value


def _manifest_snapshot(policy: PaperDefaultPolicy) -> dict[str, Any]:
    if type(policy) is not PaperDefaultPolicy:
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_INVALID")
    try:
        with localcontext(_ARITHMETIC):
            raw = canonical(policy.manifest())
            manifest = json.loads(raw)
            rebuilt = paper_default_policy_from_manifest(manifest)
    except (LedgerError, TypeError, ValueError) as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_INVALID") from exc
    if canonical(rebuilt.manifest()) != raw:
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_INVALID")
    return manifest


def _calendar_snapshot(days: object) -> tuple[str, ...]:
    if type(days) not in {tuple, list} or not days or len(days) > 100_000:
        raise CreditExecutionError("CREDIT_EXECUTION_CALENDAR_INVALID")
    result = tuple(_day(item, "calendar_days") for item in days)
    if result != tuple(sorted(result)) or len(set(result)) != len(result):
        raise CreditExecutionError("CREDIT_EXECUTION_CALENDAR_INVALID")
    return result


def _validate_binding(binding: object) -> "CreditExecutionBinding":
    """Revalidate a binding every time it is used; frozen objects can be bypassed."""
    if type(binding) is not CreditExecutionBinding:
        raise CreditExecutionError("CREDIT_EXECUTION_BINDING_INVALID")
    try:
        policy = _validated_policy_snapshot(binding.credit_policy)
        manifest = _manifest_snapshot(binding.execution_policy)
        days = _calendar_snapshot(binding.calendar_days)
        _identifier(binding.calendar_id, "calendar_id")
        if (
            binding.schema != BINDING_SCHEMA
            or binding.qualification != QUALIFICATION
            or binding.credit_policy_digest != policy.digest
            or binding.execution_policy_digest != digest(manifest)
            or binding.calendar_digest != digest(list(days))
        ):
            raise CreditExecutionError("CREDIT_EXECUTION_BINDING_INVALID")
    except (AttributeError, TypeError, ValueError) as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_BINDING_INVALID") from exc
    return binding


@dataclass(frozen=True)
class CreditExecutionBinding:
    credit_policy: CreditPolicy
    execution_policy: PaperDefaultPolicy
    calendar_id: str
    calendar_days: tuple[str, ...]
    credit_policy_digest: str
    execution_policy_digest: str
    calendar_digest: str
    schema: str = BINDING_SCHEMA
    qualification: str = QUALIFICATION

    def __post_init__(self) -> None:
        if self.schema != BINDING_SCHEMA or self.qualification != QUALIFICATION:
            raise CreditExecutionError("CREDIT_EXECUTION_BINDING_INVALID")
        policy = _validated_policy_snapshot(self.credit_policy)
        manifest = _manifest_snapshot(self.execution_policy)
        days = _calendar_snapshot(self.calendar_days)
        if (
            self.credit_policy_digest != policy.digest
            or self.execution_policy_digest != digest(manifest)
            or self.calendar_digest != digest(list(days))
        ):
            raise CreditExecutionError("CREDIT_EXECUTION_BINDING_INVALID")
        _identifier(self.calendar_id, "calendar_id")

    def record(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "qualification": self.qualification,
            "credit_policy_digest": self.credit_policy_digest,
            "execution_policy_id": self.execution_policy.policy_id,
            "execution_policy_digest": self.execution_policy_digest,
            "calendar_id": self.calendar_id,
            "calendar_days": list(self.calendar_days),
            "calendar_digest": self.calendar_digest,
        }


def bind_registered_credit_execution(
    *,
    credit_policy: CreditPolicy,
    execution_policy: PaperDefaultPolicy,
    policy_registry: Mapping[str, PaperDefaultPolicy],
    calendar_id: str,
    calendar_registry: Mapping[str, object],
) -> CreditExecutionBinding:
    """Take detached snapshots only from exact objects in the supplied registries."""

    if type(policy_registry) is not dict or type(calendar_registry) is not dict:
        raise CreditExecutionError("CREDIT_EXECUTION_REGISTRY_INVALID")
    if (
        type(execution_policy) is not PaperDefaultPolicy
        or policy_registry.get(execution_policy.policy_id) is not execution_policy
    ):
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_NOT_REGISTERED")
    _identifier(calendar_id, "calendar_id")
    if calendar_id not in calendar_registry:
        raise CreditExecutionError("CREDIT_EXECUTION_CALENDAR_NOT_REGISTERED")
    policy = _validated_policy_snapshot(credit_policy)
    manifest = _manifest_snapshot(execution_policy)
    days = _calendar_snapshot(calendar_registry[calendar_id])
    detached_execution_policy = paper_default_policy_from_manifest(manifest)
    return CreditExecutionBinding(
        credit_policy=policy,
        execution_policy=detached_execution_policy,
        calendar_id=calendar_id,
        calendar_days=days,
        credit_policy_digest=policy.digest,
        execution_policy_digest=digest(manifest),
        calendar_digest=digest(list(days)),
    )


def next_bound_trading_day(binding: CreditExecutionBinding, day: str) -> str:
    binding = _validate_binding(binding)
    _day(day, "day")
    try:
        index = binding.calendar_days.index(day)
        return binding.calendar_days[index + 1]
    except (ValueError, IndexError) as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_NEXT_TRADING_DAY_UNAVAILABLE") from exc


@dataclass(frozen=True)
class CreditExecutionEvent:
    evidence_id: str
    source_provider: str
    source_record_id: str
    source_payload_sha256: str
    instrument_id: str
    target_date: str
    occurred_at: str
    available_at: str
    price: str
    executable_quantity: int
    liquidity_basis: str
    execution_policy_id: str
    execution_policy_digest: str
    calendar_id: str
    calendar_digest: str
    schema: str = EVENT_SCHEMA

    def payload(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "source_provider": self.source_provider,
            "source_record_id": self.source_record_id,
            "source_payload_sha256": self.source_payload_sha256,
            "instrument_id": self.instrument_id,
            "target_date": self.target_date,
            "occurred_at": self.occurred_at,
            "available_at": self.available_at,
            "price": self.price,
            "executable_quantity": self.executable_quantity,
            "liquidity_basis": self.liquidity_basis,
            "execution_policy_id": self.execution_policy_id,
            "execution_policy_digest": self.execution_policy_digest,
            "calendar_id": self.calendar_id,
            "calendar_digest": self.calendar_digest,
        }

    def record(self) -> dict[str, Any]:
        return {"evidence_id": self.evidence_id, **self.payload()}


@dataclass(frozen=True)
class CreditPriceFloorEvidence:
    """Price-only provenance; it carries no executable quantity or fill claim."""

    evidence_id: str
    source_provider: str
    source_record_id: str
    source_payload_sha256: str
    instrument_id: str
    target_date: str
    occurred_at: str
    available_at: str
    price: str
    basis: str
    execution_policy_id: str
    execution_policy_digest: str
    calendar_id: str
    calendar_digest: str
    schema: str = PRICE_FLOOR_SCHEMA

    def payload(self) -> dict[str, Any]:
        return {
            "schema": self.schema,
            "source_provider": self.source_provider,
            "source_record_id": self.source_record_id,
            "source_payload_sha256": self.source_payload_sha256,
            "instrument_id": self.instrument_id,
            "target_date": self.target_date,
            "occurred_at": self.occurred_at,
            "available_at": self.available_at,
            "price": self.price,
            "basis": self.basis,
            "execution_policy_id": self.execution_policy_id,
            "execution_policy_digest": self.execution_policy_digest,
            "calendar_id": self.calendar_id,
            "calendar_digest": self.calendar_digest,
        }

    def record(self) -> dict[str, Any]:
        return {"evidence_id": self.evidence_id, **self.payload()}


_PRICE_FLOOR_FIELDS = {
    "schema", "evidence_id", "source_provider", "source_record_id",
    "source_payload_sha256", "instrument_id", "target_date", "occurred_at",
    "available_at", "price", "basis", "execution_policy_id",
    "execution_policy_digest", "calendar_id", "calendar_digest",
}
_PRICE_FLOOR_BASES = {
    "LATEST_TRADE", "PREVIOUS_CLOSE",
    "PAPER_SIMULATED_BAR_CLOSE", "PAPER_SIMULATED_PREVIOUS_CLOSE",
}


def credit_price_floor_from_record(
    record: object, binding: CreditExecutionBinding,
) -> CreditPriceFloorEvidence:
    """Validate standalone price evidence against the exact policy/calendar binding."""

    binding = _validate_binding(binding)
    if type(record) is not dict or any(type(key) is not str for key in record):
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_INVALID")
    if set(record) != _PRICE_FLOOR_FIELDS or record.get("schema") != PRICE_FLOOR_SCHEMA:
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_SCHEMA_INVALID")
    evidence = CreditPriceFloorEvidence(
        evidence_id=_hash(record["evidence_id"], "evidence_id"),
        source_provider=_identifier(record["source_provider"], "source_provider"),
        source_record_id=_identifier(record["source_record_id"], "source_record_id"),
        source_payload_sha256=_hash(record["source_payload_sha256"], "source_payload_sha256"),
        instrument_id=_identifier(record["instrument_id"], "instrument_id"),
        target_date=_day(record["target_date"], "target_date"),
        occurred_at=record["occurred_at"], available_at=record["available_at"],
        price=_money(record["price"], "price", positive=True),
        basis=record["basis"],
        execution_policy_id=_identifier(record["execution_policy_id"], "execution_policy_id"),
        execution_policy_digest=_hash(record["execution_policy_digest"], "execution_policy_digest"),
        calendar_id=_identifier(record["calendar_id"], "calendar_id"),
        calendar_digest=_hash(record["calendar_digest"], "calendar_digest"),
    )
    if type(evidence.basis) is not str or evidence.basis not in _PRICE_FLOOR_BASES:
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_BASIS_INVALID")
    occurred = _instant(evidence.occurred_at, "occurred_at")
    available = _instant(evidence.available_at, "available_at")
    if available < occurred or occurred.date().isoformat() != evidence.target_date:
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_TIME_INVALID")
    if evidence.target_date not in binding.calendar_days:
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_CALENDAR_MISMATCH")
    if (
        evidence.execution_policy_id != binding.execution_policy.policy_id
        or evidence.execution_policy_digest != binding.execution_policy_digest
        or evidence.calendar_id != binding.calendar_id
        or evidence.calendar_digest != binding.calendar_digest
    ):
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_BINDING_MISMATCH")
    simulated = evidence.basis.startswith("PAPER_SIMULATED_")
    if simulated:
        if binding.execution_policy.simulation_closeout_policy_id != PAPER_SIMULATED_COMMIT_DEADLINE:
            raise CreditExecutionError("CREDIT_PRICE_FLOOR_SIMULATION_POLICY_REQUIRED")
        if occurred.utcoffset() != timedelta(hours=8):
            raise CreditExecutionError("CREDIT_PRICE_FLOOR_TIMEZONE_INVALID")
        local_time = occurred.astimezone(timezone(timedelta(hours=8))).time().replace(tzinfo=None)
        if occurred.second != 0 or occurred.microsecond != 0:
            raise CreditExecutionError("CREDIT_PRICE_FLOOR_BAR_TIME_INVALID")
        if evidence.basis == "PAPER_SIMULATED_BAR_CLOSE" and not (
            (time(9, 30) <= local_time < time(11, 30))
            or (time(13, 0) <= local_time < time(15, 0))
        ):
            raise CreditExecutionError("CREDIT_PRICE_FLOOR_BAR_TIME_INVALID")
        if evidence.basis == "PAPER_SIMULATED_PREVIOUS_CLOSE" and local_time != time(15, 0):
            raise CreditExecutionError("CREDIT_PRICE_FLOOR_BAR_TIME_INVALID")
    if evidence.evidence_id != digest(evidence.payload()):
        raise CreditExecutionError("CREDIT_PRICE_FLOOR_ID_MISMATCH")
    return evidence


def make_credit_price_floor_evidence(
    binding: CreditExecutionBinding, *, source_provider: str,
    source_record_id: str, source_payload_sha256: str, instrument_id: str,
    target_date: str, occurred_at: str, available_at: str, price: str,
    basis: str,
) -> CreditPriceFloorEvidence:
    binding = _validate_binding(binding)
    payload = {
        "schema": PRICE_FLOOR_SCHEMA,
        "source_provider": source_provider,
        "source_record_id": source_record_id,
        "source_payload_sha256": source_payload_sha256,
        "instrument_id": instrument_id,
        "target_date": target_date,
        "occurred_at": occurred_at,
        "available_at": available_at,
        "price": price,
        "basis": basis,
        "execution_policy_id": binding.execution_policy.policy_id,
        "execution_policy_digest": binding.execution_policy_digest,
        "calendar_id": binding.calendar_id,
        "calendar_digest": binding.calendar_digest,
    }
    return credit_price_floor_from_record(
        {"evidence_id": digest(payload), **payload}, binding,
    )


_EVENT_FIELDS = {
    "schema", "evidence_id", "source_provider", "source_record_id",
    "source_payload_sha256", "instrument_id", "target_date", "occurred_at",
    "available_at", "price", "executable_quantity", "liquidity_basis",
    "execution_policy_id", "execution_policy_digest", "calendar_id",
    "calendar_digest",
}


def credit_execution_event_from_record(
    record: object, binding: CreditExecutionBinding,
) -> CreditExecutionEvent:
    binding = _validate_binding(binding)
    if type(record) is not dict or any(type(key) is not str for key in record):
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_INVALID")
    if set(record) != _EVENT_FIELDS or record.get("schema") != EVENT_SCHEMA:
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_SCHEMA_INVALID")
    event = CreditExecutionEvent(
        evidence_id=_hash(record["evidence_id"], "evidence_id"),
        source_provider=_identifier(record["source_provider"], "source_provider"),
        source_record_id=_identifier(record["source_record_id"], "source_record_id"),
        source_payload_sha256=_hash(record["source_payload_sha256"], "source_payload_sha256"),
        instrument_id=_identifier(record["instrument_id"], "instrument_id"),
        target_date=_day(record["target_date"], "target_date"),
        occurred_at=record["occurred_at"], available_at=record["available_at"],
        price=_money(record["price"], "price", positive=True),
        executable_quantity=_plain_positive_int(record["executable_quantity"], "executable_quantity"),
        liquidity_basis=record["liquidity_basis"],
        execution_policy_id=record["execution_policy_id"],
        execution_policy_digest=_hash(record["execution_policy_digest"], "execution_policy_digest"),
        calendar_id=record["calendar_id"],
        calendar_digest=_hash(record["calendar_digest"], "calendar_digest"),
    )
    occurred = _instant(event.occurred_at, "occurred_at")
    available = _instant(event.available_at, "available_at")
    if available < occurred or occurred.date().isoformat() != event.target_date:
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_TIME_INVALID")
    if (type(event.liquidity_basis) is not str
            or event.liquidity_basis not in {"TRADE", "ORDER_BOOK"}):
        raise CreditExecutionError("CREDIT_EXECUTION_LIQUIDITY_INVALID")
    if (
        event.execution_policy_id != binding.execution_policy.policy_id
        or event.execution_policy_digest != binding.execution_policy_digest
        or event.calendar_id != binding.calendar_id
        or event.calendar_digest != binding.calendar_digest
        or event.target_date not in binding.calendar_days
    ):
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_BINDING_MISMATCH")
    if event.evidence_id != digest(event.payload()):
        raise CreditExecutionError("CREDIT_EXECUTION_EVIDENCE_ID_MISMATCH")
    return event


def make_credit_execution_event(
    binding: CreditExecutionBinding, *, source_provider: str, source_record_id: str,
    source_payload_sha256: str, instrument_id: str, target_date: str,
    occurred_at: str, available_at: str, price: str,
    executable_quantity: int, liquidity_basis: str = "TRADE",
) -> CreditExecutionEvent:
    payload = {
        "schema": EVENT_SCHEMA,
        "source_provider": source_provider,
        "source_record_id": source_record_id,
        "source_payload_sha256": source_payload_sha256,
        "instrument_id": instrument_id,
        "target_date": target_date,
        "occurred_at": occurred_at,
        "available_at": available_at,
        "price": price,
        "executable_quantity": executable_quantity,
        "liquidity_basis": liquidity_basis,
        "execution_policy_id": binding.execution_policy.policy_id,
        "execution_policy_digest": binding.execution_policy_digest,
        "calendar_id": binding.calendar_id,
        "calendar_digest": binding.calendar_digest,
    }
    return credit_execution_event_from_record(
        {"evidence_id": digest(payload), **payload}, binding,
    )


@dataclass(frozen=True)
class CreditExecutionProjection:
    event: CreditExecutionEvent
    business_type: str
    gross_amount: str
    fee_amount: str
    fee_breakdown: tuple[tuple[str, str], ...]
    capacity_key: str


def _event_capacity_key(event: CreditExecutionEvent) -> str:
    """Stable source-row identity independent of caller timing/liquidity decoration."""
    return digest({
        "source_provider": event.source_provider,
        "source_record_id": event.source_record_id,
        "source_payload_sha256": event.source_payload_sha256,
        "instrument_id": event.instrument_id,
        "target_date": event.target_date,
    })


def credit_execution_capacity_key(event: CreditExecutionEvent) -> str:
    """Return the stable source-row key used to reconcile fills and no-fills."""
    if type(event) is not CreditExecutionEvent:
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_INVALID")
    return _event_capacity_key(event)


def _policy_evidence(binding: CreditExecutionBinding, event: CreditExecutionEvent) -> dict[str, Any]:
    return {
        "kind": "EVENT", "origin": "OBSERVED_FREE",
        "instrument_id": event.instrument_id, "target_date": event.target_date,
        "price_basis": "RAW", "policy_id": event.execution_policy_id,
        "price": event.price, "available_at": event.available_at,
        "occurred_at": event.occurred_at, "event_reference": event.evidence_id,
        "timing_policy_id": "INTRADAY_QUALIFIED_MARKET_EVENT@1",
        "execution_policy_digest": event.execution_policy_digest,
        "fee_resolution": "DETERMINED",
        "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "liquidity_basis": event.liquidity_basis,
        "executable_quantity": event.executable_quantity,
    }


def project_credit_execution(
    binding: CreditExecutionBinding, *, business_type: str, instrument_id: str,
    quantity: int, limit_price: str, accepted_at: str, observed_at: str,
    observation_cutoff: str,
    event_record: object,
) -> CreditExecutionProjection:
    if type(business_type) is not str or business_type not in {"SHORT_SELL", "BUY_TO_RETURN"}:
        raise CreditExecutionError("CREDIT_EXECUTION_BUSINESS_UNSUPPORTED")
    quantity = _plain_positive_int(quantity, "quantity")
    limit_price = _money(limit_price, "limit_price", positive=True)
    accepted = _instant(accepted_at, "accepted_at")
    observed = _instant(observed_at, "observed_at")
    cutoff = _instant(observation_cutoff, "observation_cutoff")
    if cutoff > observed:
        raise CreditExecutionError("CREDIT_EXECUTION_OBSERVATION_WINDOW_INVALID")
    event = credit_execution_event_from_record(event_record, binding)
    occurred = _instant(event.occurred_at, "occurred_at")
    available = _instant(event.available_at, "available_at")
    if not accepted < occurred <= available <= cutoff <= observed:
        raise CreditExecutionError("CREDIT_EXECUTION_OBSERVATION_WINDOW_INVALID")
    if any(moment.date().isoformat() != event.target_date for moment in (
        accepted, occurred, available, cutoff, observed,
    )):
        raise CreditExecutionError("CREDIT_EXECUTION_OBSERVATION_DATE_INVALID")
    if event.instrument_id != instrument_id or event.executable_quantity < quantity:
        raise CreditExecutionError("CREDIT_EXECUTION_EVENT_ORDER_MISMATCH")
    price = Decimal(event.price)
    limit = Decimal(limit_price)
    if (business_type == "SHORT_SELL" and price < limit) or (
        business_type == "BUY_TO_RETURN" and price > limit
    ):
        raise CreditExecutionError("CREDIT_EXECUTION_LIMIT_NOT_MET")
    terms = OrderTerms(
        instrument_id=instrument_id,
        side="SELL" if business_type == "SHORT_SELL" else "BUY",
        quantity=quantity, target_date=event.target_date,
        # Fee/policy evaluation is performed at the event-processing window;
        # the original order decision remains immutable in the reducer order.
        decision_at=observed_at, knowledge_cutoff=observation_cutoff,
        policy_id=binding.execution_policy.policy_id,
        calendar_id=binding.calendar_id, strategy_id="CREDIT_SHORT_REDUCER@1",
        limit_price=limit_price,
    )
    try:
        with localcontext(_ARITHMETIC):
            fee, breakdown = binding.execution_policy.fee_breakdown(
                terms, price, _policy_evidence(binding, event),
            )
    except LedgerError as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_REJECTED") from exc
    with localcontext(_ARITHMETIC):
        gross = price * Decimal(quantity)
    return CreditExecutionProjection(
        event=event, business_type=business_type, gross_amount=f"{gross:.2f}",
        fee_amount=f"{fee:.2f}", fee_breakdown=breakdown,
        capacity_key=credit_execution_capacity_key(event),
    )


def reservation_bound(
    binding: CreditExecutionBinding, *, business_type: str, instrument_id: str,
    quantity: int, limit_price: str, at: str,
) -> tuple[str, str]:
    """Return (gross bound, fee bound) from the bound policy's finite domain."""

    binding = _validate_binding(binding)
    quantity = _plain_positive_int(quantity, "quantity")
    limit_price = _money(limit_price, "limit_price", positive=True)
    rule = binding.execution_policy.rule_for_instrument(instrument_id)
    if quantity > rule.max_quantity or quantity % rule.buy_step:
        raise CreditExecutionError("CREDIT_EXECUTION_QUANTITY_OUT_OF_POLICY")
    bound_price = rule.upper if business_type == "SHORT_SELL" else limit_price
    bound_price = _money(bound_price, "bound_price", positive=True)
    synthetic = make_credit_execution_event(
        binding, source_provider="INTERNAL_BOUND", source_record_id="BOUND",
        source_payload_sha256="0" * 64, instrument_id=instrument_id,
        target_date=_instant(at, "at").date().isoformat(), occurred_at=at,
        available_at=at, price=bound_price, executable_quantity=quantity,
    )
    terms = OrderTerms(
        instrument_id=instrument_id,
        side="SELL" if business_type == "SHORT_SELL" else "BUY",
        quantity=quantity, target_date=synthetic.target_date,
        decision_at=at, knowledge_cutoff=at,
        policy_id=binding.execution_policy.policy_id,
        calendar_id=binding.calendar_id, strategy_id="CREDIT_SHORT_REDUCER@1",
        limit_price=(bound_price if business_type == "SHORT_SELL" else limit_price),
    )
    try:
        with localcontext(_ARITHMETIC):
            fee, _ = binding.execution_policy.fee_breakdown(
                terms, Decimal(synthetic.price), _policy_evidence(binding, synthetic),
            )
            gross = Decimal(synthetic.price) * Decimal(quantity)
    except LedgerError as exc:
        raise CreditExecutionError("CREDIT_EXECUTION_POLICY_REJECTED") from exc
    return f"{gross:.2f}", f"{fee:.2f}"


__all__ = [
    "BINDING_SCHEMA", "EVENT_SCHEMA", "PRICE_FLOOR_SCHEMA", "QUALIFICATION",
    "CreditExecutionBinding", "CreditExecutionError", "CreditExecutionEvent",
    "CreditExecutionProjection", "CreditPriceFloorEvidence",
    "bind_registered_credit_execution", "canonical", "credit_execution_capacity_key",
    "credit_execution_event_from_record", "credit_price_floor_from_record",
    "digest", "make_credit_execution_event", "make_credit_price_floor_evidence",
    "next_bound_trading_day",
    "project_credit_execution", "reservation_bound",
]
