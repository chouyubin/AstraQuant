"""Controlled, non-authoritative A-share credit Paper bar-fill projection.

This module is intentionally separate from ``CreditExecutionEvent``.  It
models a completed one-minute bar as an explicit Paper simulation assumption;
it never creates an authoritative Ledger fill, verifies a market provider, or
claims exchange-executable liquidity.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta, timezone
from decimal import Context, Decimal, DivisionByZero, InvalidOperation, Overflow, ROUND_HALF_EVEN, localcontext
import re
from typing import Literal, Sequence

from aq_next.execution.credit_execution import (
    CreditExecutionBinding,
    CreditExecutionError,
    _validate_binding,
    _identifier,
    _instant,
    _money,
    _plain_positive_int,
    credit_price_floor_from_record,
    digest,
)
from aq_next.persistence.ledger import LedgerError, PAPER_SIMULATED_COMMIT_DEADLINE


BAR_SCHEMA = "AQN-CREDIT-PAPER-MINUTE-BAR/1"
POLICY_SCHEMA = "AQN-CREDIT-PAPER-BAR-FILL-POLICY/1"
POLICY_ID = "CREDIT_PAPER_BAR_FILL@1"
CAPACITY_POLICY_ID = "CREDIT_PAPER_COMPLETED_BAR_VOLUME@1"
QUALIFICATION = "OFFLINE_NON_AUTHORITATIVE_PROJECTION"
_SHA256 = re.compile(r"[0-9a-f]{64}\Z")
_CN_TZ = timezone(timedelta(hours=8))
_BAR_FIELDS = {
    "schema", "evidence_class", "completion_basis", "instrument_id",
    "target_date", "bar_start", "bar_end", "timestamp_semantics",
    "granularity_seconds", "open", "high", "low", "close", "volume",
    "volume_unit", "adjustment", "source_provider", "source_record_id",
    "source_payload_sha256", "available_at",
}
_MAX_VOLUME = 10**15
_GROSS_AMOUNT_CONTEXT = Context(
    prec=64, rounding=ROUND_HALF_EVEN, Emin=-999999, Emax=999999,
    flags=[], traps=[InvalidOperation, DivisionByZero, Overflow],
)


class CreditPaperFillError(ValueError):
    """Malformed or contradictory controlled Paper bar evidence."""

    def __init__(self, code: str, field: str | None = None) -> None:
        self.code = code
        self.field = field
        super().__init__(code if field is None else f"{code}: {field}")


@dataclass(frozen=True)
class CreditPaperBarFillPolicy:
    schema: str = POLICY_SCHEMA
    policy_id: str = POLICY_ID
    bar_seconds: int = 60
    timestamp_semantics: str = "INTERVAL_START"
    price_basis: str = "RAW_CLOSE"
    volume_unit: str = "SHARES"
    capacity_policy_id: str = CAPACITY_POLICY_ID
    selection_policy: str = "FIRST_COMPLETE_POST_ACCEPTANCE_BAR"
    evidence_class: str = "CONTROLLED"
    completion_basis: str = "CONTROLLED_BAR_CLOSED_BEFORE_OBSERVATION"
    qualification: str = QUALIFICATION

    def __post_init__(self) -> None:
        if digest(self.record()) != digest(_POLICY_RECORD):
            raise CreditPaperFillError("CREDIT_PAPER_FILL_POLICY_INVALID")

    def record(self) -> dict[str, object]:
        return {
            "schema": self.schema,
            "policy_id": self.policy_id,
            "bar_seconds": self.bar_seconds,
            "timestamp_semantics": self.timestamp_semantics,
            "price_basis": self.price_basis,
            "volume_unit": self.volume_unit,
            "capacity_policy_id": self.capacity_policy_id,
            "selection_policy": self.selection_policy,
            "evidence_class": self.evidence_class,
            "completion_basis": self.completion_basis,
            "qualification": self.qualification,
        }

    @property
    def policy_digest(self) -> str:
        return digest(self.record())


_POLICY_RECORD = {
    "schema": POLICY_SCHEMA,
    "policy_id": POLICY_ID,
    "bar_seconds": 60,
    "timestamp_semantics": "INTERVAL_START",
    "price_basis": "RAW_CLOSE",
    "volume_unit": "SHARES",
    "capacity_policy_id": CAPACITY_POLICY_ID,
    "selection_policy": "FIRST_COMPLETE_POST_ACCEPTANCE_BAR",
    "evidence_class": "CONTROLLED",
    "completion_basis": "CONTROLLED_BAR_CLOSED_BEFORE_OBSERVATION",
    "qualification": QUALIFICATION,
}


def credit_paper_bar_fill_policy() -> CreditPaperBarFillPolicy:
    """Return the one fixed v1 policy; no runtime registry is implied."""

    return CreditPaperBarFillPolicy()


@dataclass(frozen=True)
class CreditPaperMinuteBar:
    evidence_id: str
    evidence_class: str
    completion_basis: str
    instrument_id: str
    target_date: str
    bar_start: str
    bar_end: str
    timestamp_semantics: str
    granularity_seconds: int
    open: str
    high: str
    low: str
    close: str
    volume: int
    volume_unit: str
    adjustment: str
    source_provider: str
    source_record_id: str
    source_payload_sha256: str
    available_at: str
    schema: str = BAR_SCHEMA

    def payload(self) -> dict[str, object]:
        return {
            "schema": self.schema,
            "evidence_class": self.evidence_class,
            "completion_basis": self.completion_basis,
            "instrument_id": self.instrument_id,
            "target_date": self.target_date,
            "bar_start": self.bar_start,
            "bar_end": self.bar_end,
            "timestamp_semantics": self.timestamp_semantics,
            "granularity_seconds": self.granularity_seconds,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "close": self.close,
            "volume": self.volume,
            "volume_unit": self.volume_unit,
            "adjustment": self.adjustment,
            "source_provider": self.source_provider,
            "source_record_id": self.source_record_id,
            "source_payload_sha256": self.source_payload_sha256,
            "available_at": self.available_at,
        }

    def record(self) -> dict[str, object]:
        return {"evidence_id": self.evidence_id, **self.payload()}


def credit_paper_minute_bar_from_record(record: object) -> CreditPaperMinuteBar:
    """Validate one explicit controlled completed-bar observation."""

    if type(record) is not dict or any(type(key) is not str for key in record):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_INVALID")
    if set(record) != (_BAR_FIELDS | {"evidence_id"}) or record.get("schema") != BAR_SCHEMA:
        raise CreditPaperFillError("CREDIT_PAPER_BAR_SCHEMA_INVALID")
    try:
        bar = CreditPaperMinuteBar(
            evidence_id=_hash(record["evidence_id"], "evidence_id"),
            evidence_class=_one_of(record["evidence_class"], {"CONTROLLED"}, "evidence_class"),
            completion_basis=_one_of(
                record["completion_basis"],
                {"CONTROLLED_BAR_CLOSED_BEFORE_OBSERVATION"}, "completion_basis",
            ),
            instrument_id=_identifier(record["instrument_id"], "instrument_id"),
            target_date=_day(record["target_date"], "target_date"),
            bar_start=record["bar_start"], bar_end=record["bar_end"],
            timestamp_semantics=_one_of(
                record["timestamp_semantics"], {"INTERVAL_START"}, "timestamp_semantics",
            ),
            granularity_seconds=_exact_int(record["granularity_seconds"], 60, "granularity_seconds"),
            open=_money(record["open"], "open", positive=True),
            high=_money(record["high"], "high", positive=True),
            low=_money(record["low"], "low", positive=True),
            close=_money(record["close"], "close", positive=True),
            volume=_bounded_volume(record["volume"]),
            volume_unit=_one_of(record["volume_unit"], {"SHARES"}, "volume_unit"),
            adjustment=_one_of(record["adjustment"], {"RAW"}, "adjustment"),
            source_provider=_identifier(record["source_provider"], "source_provider"),
            source_record_id=_identifier(record["source_record_id"], "source_record_id"),
            source_payload_sha256=_hash(record["source_payload_sha256"], "source_payload_sha256"),
            available_at=record["available_at"],
            schema=record["schema"],
        )
    except (KeyError, TypeError, ValueError, CreditExecutionError) as exc:
        if isinstance(exc, CreditPaperFillError):
            raise
        raise CreditPaperFillError("CREDIT_PAPER_BAR_INVALID") from exc

    start = _parse_instant(bar.bar_start, "bar_start")
    end = _parse_instant(bar.bar_end, "bar_end")
    available = _parse_instant(bar.available_at, "available_at")
    if (
        start.utcoffset() != timedelta(hours=8)
        or end.utcoffset() != timedelta(hours=8)
        or available.utcoffset() != timedelta(hours=8)
        or start.date().isoformat() != bar.target_date
        or end.date().isoformat() != bar.target_date
        or available.date().isoformat() != bar.target_date
        or start.second != 0 or start.microsecond != 0
        or end != start + timedelta(seconds=60)
        or available < end
        or not _inside_continuous_session(start.time().replace(tzinfo=None))
    ):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_TIME_INVALID")

    opening, high, low, closing = map(Decimal, (bar.open, bar.high, bar.low, bar.close))
    if not (low <= opening <= high and low <= closing <= high):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_OHLC_INVALID")
    if bar.evidence_id != digest(bar.payload()):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_ID_MISMATCH")
    return bar


def make_credit_paper_minute_bar(
    *, instrument_id: str, target_date: str, bar_start: str,
    open: str, high: str, low: str, close: str, volume: int,
    source_provider: str, source_record_id: str, source_payload_sha256: str,
    available_at: str,
) -> CreditPaperMinuteBar:
    payload = {
        "schema": BAR_SCHEMA,
        "evidence_class": "CONTROLLED",
        "completion_basis": "CONTROLLED_BAR_CLOSED_BEFORE_OBSERVATION",
        "instrument_id": instrument_id,
        "target_date": target_date,
        "bar_start": bar_start,
        "bar_end": _bar_end(bar_start),
        "timestamp_semantics": "INTERVAL_START",
        "granularity_seconds": 60,
        "open": open,
        "high": high,
        "low": low,
        "close": close,
        "volume": volume,
        "volume_unit": "SHARES",
        "adjustment": "RAW",
        "source_provider": source_provider,
        "source_record_id": source_record_id,
        "source_payload_sha256": source_payload_sha256,
        "available_at": available_at,
    }
    return credit_paper_minute_bar_from_record({"evidence_id": digest(payload), **payload})


@dataclass(frozen=True)
class CreditPaperBarClaim:
    """A full-fill or zero-use observation claim for a future Ledger coordinator."""

    claim_id: str
    account_scope_id: str
    order_id: str
    business_type: str
    requested_quantity: int
    capacity_used: int
    slot_id: str
    market_facts_digest: str
    order_terms_digest: str
    status: Literal["SIMULATED_FILL_CANDIDATE", "NO_FILL", "BLOCKED"]
    reason_code: str
    claim_digest: str

    def payload(self) -> dict[str, object]:
        return {
            "claim_id": self.claim_id,
            "account_scope_id": self.account_scope_id,
            "order_id": self.order_id,
            "business_type": self.business_type,
            "requested_quantity": self.requested_quantity,
            "capacity_used": self.capacity_used,
            "slot_id": self.slot_id,
            "market_facts_digest": self.market_facts_digest,
            "order_terms_digest": self.order_terms_digest,
            "status": self.status,
            "reason_code": self.reason_code,
        }

    def record(self) -> dict[str, object]:
        return {**self.payload(), "claim_digest": self.claim_digest}


@dataclass(frozen=True)
class CreditPaperBarFillProjection:
    qualification: str
    status: Literal["SIMULATED_FILL_CANDIDATE", "NO_FILL", "BLOCKED"]
    reason_code: str
    policy_id: str
    policy_digest: str
    account_scope_id: str
    order_id: str
    business_type: str
    instrument_id: str
    quantity: int
    limit_price: str
    accepted_at: str
    bar: CreditPaperMinuteBar | None
    slot_id: str | None
    market_facts_digest: str | None
    observation_id: str | None
    capacity_total: int | None
    capacity_used_before: int | None
    capacity_remaining_before: int | None
    gross_amount: str | None
    proposed_claim: CreditPaperBarClaim | None


def project_credit_paper_bar_fill(
    binding: CreditExecutionBinding,
    policy: CreditPaperBarFillPolicy,
    *,
    account_scope_id: str,
    order_id: str,
    business_type: str,
    instrument_id: str,
    target_date: str,
    quantity: int,
    limit_price: str,
    accepted_at: str,
    accepted_price_floor_record: object | None,
    observation_cutoff: str,
    observed_at: str,
    bar_records: Sequence[object],
    prior_claims: Sequence[CreditPaperBarClaim] = (),
) -> CreditPaperBarFillProjection:
    """Select exactly the first full bar after acceptance and project Paper capacity.

    The returned candidate and proposed slot claim are not durable.  A caller
    that lacks a complete authoritative claim history must not treat them
    as a fill or as permission to release/consume funds or securities.
    """

    if (
        type(policy) is not CreditPaperBarFillPolicy
        or digest(policy.record()) != digest(_POLICY_RECORD)
    ):
        raise CreditPaperFillError("CREDIT_PAPER_FILL_POLICY_INVALID")
    try:
        binding = _validate_binding(binding)
    except (AttributeError, TypeError, ValueError) as exc:
        raise CreditPaperFillError("CREDIT_PAPER_BINDING_INVALID") from exc
    if type(bar_records) not in {tuple, list} or len(bar_records) > 100_000:
        raise CreditPaperFillError("CREDIT_PAPER_BARS_INVALID")
    if type(prior_claims) not in {tuple, list} or len(prior_claims) > 100_000:
        raise CreditPaperFillError("CREDIT_PAPER_CLAIMS_INVALID")
    if type(business_type) is not str or business_type not in {"SHORT_SELL", "BUY_TO_RETURN"}:
        raise CreditPaperFillError("CREDIT_PAPER_BUSINESS_UNSUPPORTED")
    account_scope_id = _identifier(account_scope_id, "account_scope_id")
    order_id = _identifier(order_id, "order_id")
    instrument_id = _identifier(instrument_id, "instrument_id")
    target_date = _day(target_date, "target_date")
    quantity = _plain_positive_int(quantity, "quantity")
    limit_price = _money(limit_price, "limit_price", positive=True)
    accepted = _parse_instant(accepted_at, "accepted_at")
    cutoff = _parse_instant(observation_cutoff, "observation_cutoff")
    observed = _parse_instant(observed_at, "observed_at")
    if (
        accepted.utcoffset() != timedelta(hours=8)
        or cutoff.utcoffset() != timedelta(hours=8)
        or observed.utcoffset() != timedelta(hours=8)
        or accepted.date().isoformat() != target_date
        or cutoff.date().isoformat() != target_date
        or observed.date().isoformat() != target_date
        or not accepted < cutoff <= observed
    ):
        raise CreditPaperFillError("CREDIT_PAPER_OBSERVATION_WINDOW_INVALID")
    if target_date not in binding.calendar_days:
        raise CreditPaperFillError("CREDIT_PAPER_CALENDAR_MISMATCH")
    if binding.execution_policy.simulation_closeout_policy_id != PAPER_SIMULATED_COMMIT_DEADLINE:
        raise CreditPaperFillError("CREDIT_PAPER_SIMULATION_POLICY_REQUIRED")
    try:
        rule = binding.execution_policy.rule_for_instrument(instrument_id)
    except LedgerError as exc:
        raise CreditPaperFillError("CREDIT_PAPER_INSTRUMENT_OUT_OF_POLICY") from exc
    if quantity > rule.max_quantity or quantity % rule.buy_step:
        raise CreditPaperFillError("CREDIT_PAPER_QUANTITY_OUT_OF_POLICY")
    if not Decimal(rule.lower) <= Decimal(limit_price) <= Decimal(rule.upper):
        raise CreditPaperFillError("CREDIT_PAPER_LIMIT_OUT_OF_POLICY")

    accepted_floor_digest: str | None = None
    if business_type == "SHORT_SELL":
        if accepted_price_floor_record is None:
            raise CreditPaperFillError("CREDIT_PAPER_SHORT_PRICE_FLOOR_REQUIRED")
        floor = credit_price_floor_from_record(accepted_price_floor_record, binding)
        accepted_floor_digest = digest(floor.record())
        if (
            floor.instrument_id != instrument_id
            or floor.target_date != target_date
            or _parse_instant(floor.available_at, "floor.available_at") > accepted
            or Decimal(limit_price) < Decimal(floor.price)
        ):
            raise CreditPaperFillError("CREDIT_PAPER_SHORT_PRICE_FLOOR_MISMATCH")
    elif accepted_price_floor_record is not None:
        # The price floor is a short-sale acceptance constraint, not a return
        # order execution price or a source of fill capacity.
        raise CreditPaperFillError("CREDIT_PAPER_UNEXPECTED_PRICE_FLOOR")

    bars = [credit_paper_minute_bar_from_record(item) for item in bar_records]
    if any(bar.instrument_id != instrument_id or bar.target_date != target_date for bar in bars):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_ORDER_MISMATCH")
    expected_start = _expected_next_bar_start(accepted)
    candidates = sorted(
        (bar for bar in bars if _parse_instant(bar.bar_start, "bar_start") > accepted),
        key=lambda bar: (
            _parse_instant(bar.bar_start, "bar_start"),
            _parse_instant(bar.available_at, "available_at"),
            bar.evidence_id,
        ),
    )
    if not candidates or expected_start is None:
        return _projection(
            policy, "BLOCKED", (
                "NO_REMAINING_CONTINUOUS_SESSION" if expected_start is None
                else "NO_COMPLETE_POST_ACCEPTANCE_BAR"
            ), account_scope_id,
            order_id, business_type, instrument_id, target_date, quantity, limit_price,
            accepted_at, None,
        )
    bar = candidates[0]
    if _parse_instant(bar.bar_start, "bar_start") > expected_start:
        return _projection(
            policy, "BLOCKED", "FIRST_POST_ACCEPTANCE_BAR_MISSING", account_scope_id,
            order_id, business_type, instrument_id, target_date, quantity, limit_price,
            accepted_at, None,
        )
    same_interval = [
        item for item in candidates
        if _canonical_instant(item.bar_start) == _canonical_instant(bar.bar_start)
        and _canonical_instant(item.bar_end) == _canonical_instant(bar.bar_end)
    ]
    if len({_market_facts_digest(policy, item) for item in same_interval}) > 1:
        raise CreditPaperFillError("CREDIT_PAPER_BAR_SLOT_REVISION_CONFLICT")
    available = _parse_instant(bar.available_at, "available_at")
    if available > cutoff or available > observed:
        return _projection(
            policy, "BLOCKED", "FIRST_BAR_NOT_YET_OBSERVABLE", account_scope_id,
            order_id, business_type, instrument_id, target_date, quantity, limit_price,
            accepted_at, bar,
        )

    slot_id = _slot_id(account_scope_id, bar)
    facts_digest = _market_facts_digest(policy, bar)
    observation_id = bar.evidence_id
    claims = _validate_prior_claims(prior_claims)
    matching = [
        item for item in claims
        if item.account_scope_id == account_scope_id and item.slot_id == slot_id
    ]
    if any(item.market_facts_digest != facts_digest for item in matching):
        raise CreditPaperFillError("CREDIT_PAPER_BAR_SLOT_REVISION_CONFLICT")
    used = sum(item.capacity_used for item in matching)
    if used > bar.volume:
        raise CreditPaperFillError("CREDIT_PAPER_CAPACITY_OVERDRAWN")
    claim_id = digest({"account_scope_id": account_scope_id, "order_id": order_id})
    order_terms_digest = digest({
        "account_scope_id": account_scope_id,
        "order_id": order_id,
        "business_type": business_type,
        "instrument_id": instrument_id,
        "target_date": target_date,
        "quantity": quantity,
        "limit_price": limit_price,
        "accepted_at": accepted_at,
        "accepted_price_floor_digest": accepted_floor_digest,
        "credit_policy_digest": binding.credit_policy_digest,
        "execution_policy_digest": binding.execution_policy_digest,
        "calendar_id": binding.calendar_id,
        "calendar_digest": binding.calendar_digest,
        "paper_fill_policy_digest": policy.policy_digest,
    })
    same_order = [
        item for item in claims
        if item.account_scope_id == account_scope_id and item.claim_id == claim_id
    ]
    if same_order:
        existing = same_order[0]
        if len(same_order) != 1 or (
            existing.order_id != order_id
            or existing.business_type != business_type
            or existing.requested_quantity != quantity
            or existing.slot_id != slot_id
            or existing.market_facts_digest != facts_digest
            or existing.order_terms_digest != order_terms_digest
        ):
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_ID_CONFLICT")
        used_without_existing = used - existing.capacity_used
        return _projection(
            policy, existing.status, "IDEMPOTENT_EXISTING_CLAIM",
            account_scope_id, order_id, business_type, instrument_id, target_date,
            quantity, limit_price, accepted_at, bar, slot_id=slot_id,
            market_facts_digest=facts_digest, observation_id=observation_id,
            capacity_total=bar.volume, capacity_used=used_without_existing,
            claim=existing,
        )

    remaining = bar.volume - used
    close = Decimal(bar.close)
    limit = Decimal(limit_price)
    limit_met = (close >= limit) if business_type == "SHORT_SELL" else (close <= limit)
    if not limit_met:
        claim = _new_claim(
            claim_id, account_scope_id, order_id, business_type, quantity, 0,
            slot_id, facts_digest, order_terms_digest,
            "NO_FILL", "FIRST_BAR_LIMIT_NOT_MET",
        )
        return _projection(
            policy, "NO_FILL", "FIRST_BAR_LIMIT_NOT_MET", account_scope_id,
            order_id, business_type, instrument_id, target_date, quantity,
            limit_price, accepted_at, bar, slot_id=slot_id,
            market_facts_digest=facts_digest, observation_id=observation_id,
            capacity_total=bar.volume, capacity_used=used, claim=claim,
        )
    if remaining < quantity:
        claim = _new_claim(
            claim_id, account_scope_id, order_id, business_type, quantity, 0,
            slot_id, facts_digest, order_terms_digest,
            "BLOCKED", "SIMULATED_BAR_CAPACITY_INSUFFICIENT",
        )
        return _projection(
            policy, "BLOCKED", "SIMULATED_BAR_CAPACITY_INSUFFICIENT", account_scope_id,
            order_id, business_type, instrument_id, target_date, quantity,
            limit_price, accepted_at, bar, slot_id=slot_id,
            market_facts_digest=facts_digest, observation_id=observation_id,
            capacity_total=bar.volume, capacity_used=used, claim=claim,
        )

    claim = _new_claim(
        claim_id, account_scope_id, order_id, business_type, quantity, quantity,
        slot_id, facts_digest, order_terms_digest,
        "SIMULATED_FILL_CANDIDATE", "PAPER_BAR_LIMIT_AND_CAPACITY_MET",
    )
    return _projection(
        policy, "SIMULATED_FILL_CANDIDATE", "PAPER_BAR_LIMIT_AND_CAPACITY_MET",
        account_scope_id, order_id, business_type, instrument_id, target_date,
        quantity, limit_price, accepted_at, bar, slot_id=slot_id,
        market_facts_digest=facts_digest, observation_id=observation_id,
        capacity_total=bar.volume, capacity_used=used, claim=claim,
    )


def _projection(
    policy: CreditPaperBarFillPolicy,
    status: Literal["SIMULATED_FILL_CANDIDATE", "NO_FILL", "BLOCKED"],
    reason: str,
    account_scope_id: str,
    order_id: str,
    business_type: str,
    instrument_id: str,
    target_date: str,
    quantity: int,
    limit_price: str,
    accepted_at: str,
    bar: CreditPaperMinuteBar | None,
    *,
    slot_id: str | None = None,
    market_facts_digest: str | None = None,
    observation_id: str | None = None,
    capacity_total: int | None = None,
    capacity_used: int | None = None,
    claim: CreditPaperBarClaim | None = None,
) -> CreditPaperBarFillProjection:
    close = Decimal(bar.close) if bar is not None else None
    if close is None:
        gross = None
    else:
        with localcontext(_GROSS_AMOUNT_CONTEXT):
            gross = (close * quantity).quantize(Decimal("0.01"))
    remaining = capacity_total - capacity_used if capacity_total is not None and capacity_used is not None else None
    return CreditPaperBarFillProjection(
        qualification=QUALIFICATION,
        status=status,
        reason_code=reason,
        policy_id=policy.policy_id,
        policy_digest=policy.policy_digest,
        account_scope_id=account_scope_id,
        order_id=order_id,
        business_type=business_type,
        instrument_id=instrument_id,
        quantity=quantity,
        limit_price=limit_price,
        accepted_at=accepted_at,
        bar=bar,
        slot_id=slot_id,
        market_facts_digest=market_facts_digest,
        observation_id=observation_id,
        capacity_total=capacity_total,
        capacity_used_before=capacity_used,
        capacity_remaining_before=remaining,
        gross_amount=format(gross, ".2f") if gross is not None else None,
        proposed_claim=claim,
    )


def _new_claim(
    claim_id: str,
    account_scope_id: str,
    order_id: str,
    business_type: str,
    requested_quantity: int,
    capacity_used: int,
    slot_id: str,
    facts_digest: str,
    order_terms_digest: str,
    status: Literal["SIMULATED_FILL_CANDIDATE", "NO_FILL", "BLOCKED"],
    reason_code: str,
) -> CreditPaperBarClaim:
    payload = {
        "claim_id": claim_id,
        "account_scope_id": account_scope_id,
        "order_id": order_id,
        "business_type": business_type,
        "requested_quantity": requested_quantity,
        "capacity_used": capacity_used,
        "slot_id": slot_id,
        "market_facts_digest": facts_digest,
        "order_terms_digest": order_terms_digest,
        "status": status,
        "reason_code": reason_code,
    }
    return CreditPaperBarClaim(**payload, claim_digest=digest(payload))


def _validate_prior_claims(
    claims: Sequence[CreditPaperBarClaim],
) -> tuple[CreditPaperBarClaim, ...]:
    result: list[CreditPaperBarClaim] = []
    ids: dict[str, CreditPaperBarClaim] = {}
    for item in claims:
        if type(item) is not CreditPaperBarClaim:
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_INVALID")
        try:
            claim = CreditPaperBarClaim(
                claim_id=_hash(item.claim_id, "claim_id"),
                account_scope_id=_identifier(item.account_scope_id, "account_scope_id"),
                order_id=_identifier(item.order_id, "order_id"),
                business_type=_one_of(item.business_type, {"SHORT_SELL", "BUY_TO_RETURN"}, "business_type"),
                requested_quantity=_plain_positive_int(item.requested_quantity, "requested_quantity"),
                capacity_used=_bounded_volume(item.capacity_used),
                slot_id=_hash(item.slot_id, "slot_id"),
                market_facts_digest=_hash(item.market_facts_digest, "market_facts_digest"),
                order_terms_digest=_hash(item.order_terms_digest, "order_terms_digest"),
                status=_one_of(
                    item.status,
                    {"SIMULATED_FILL_CANDIDATE", "NO_FILL", "BLOCKED"},
                    "status",
                ),
                reason_code=_reason_code(item.reason_code),
                claim_digest=_hash(item.claim_digest, "claim_digest"),
            )
        except (TypeError, ValueError, CreditExecutionError) as exc:
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_INVALID") from exc
        expected = digest({
            "account_scope_id": claim.account_scope_id,
            "order_id": claim.order_id,
        })
        if claim.claim_id != expected:
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_ID_INVALID")
        if claim.claim_digest != digest(claim.payload()):
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_DIGEST_MISMATCH")
        if (
            claim.capacity_used > claim.requested_quantity
            or (claim.status == "SIMULATED_FILL_CANDIDATE"
                and claim.capacity_used != claim.requested_quantity)
            or (claim.status != "SIMULATED_FILL_CANDIDATE" and claim.capacity_used != 0)
            or claim.reason_code not in {
                "PAPER_BAR_LIMIT_AND_CAPACITY_MET",
                "FIRST_BAR_LIMIT_NOT_MET",
                "SIMULATED_BAR_CAPACITY_INSUFFICIENT",
            }
            or (claim.status == "SIMULATED_FILL_CANDIDATE"
                and claim.reason_code != "PAPER_BAR_LIMIT_AND_CAPACITY_MET")
            or (claim.status == "NO_FILL"
                and claim.reason_code != "FIRST_BAR_LIMIT_NOT_MET")
            or (claim.status == "BLOCKED"
                and claim.reason_code != "SIMULATED_BAR_CAPACITY_INSUFFICIENT")
        ):
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_CAPACITY_INVALID")
        prior = ids.get(claim.claim_id)
        if prior is not None and prior != claim:
            raise CreditPaperFillError("CREDIT_PAPER_CLAIM_ID_CONFLICT")
        if prior is None:
            ids[claim.claim_id] = claim
            result.append(claim)
    return tuple(result)


def _slot_id(account_scope_id: str, bar: CreditPaperMinuteBar) -> str:
    return digest({
        "account_scope_id": account_scope_id,
        "instrument_id": bar.instrument_id,
        "target_date": bar.target_date,
        "bar_start": _canonical_instant(bar.bar_start),
        "bar_end": _canonical_instant(bar.bar_end),
        "granularity_seconds": 60,
    })


def _market_facts_digest(policy: CreditPaperBarFillPolicy, bar: CreditPaperMinuteBar) -> str:
    return digest({
        "policy_id": policy.policy_id,
        "policy_digest": policy.policy_digest,
        "capacity_policy_id": policy.capacity_policy_id,
        "source_provider": bar.source_provider,
        "source_record_id": bar.source_record_id,
        "source_payload_sha256": bar.source_payload_sha256,
        "instrument_id": bar.instrument_id,
        "target_date": bar.target_date,
        "bar_start": _canonical_instant(bar.bar_start),
        "bar_end": _canonical_instant(bar.bar_end),
        "timestamp_semantics": bar.timestamp_semantics,
        "granularity_seconds": bar.granularity_seconds,
        "open": bar.open,
        "high": bar.high,
        "low": bar.low,
        "close": bar.close,
        "volume": bar.volume,
        "volume_unit": bar.volume_unit,
        "adjustment": bar.adjustment,
    })


def _bar_end(start: str) -> str:
    parsed = _parse_instant(start, "bar_start")
    return (parsed + timedelta(seconds=60)).isoformat()


def _inside_continuous_session(value: time) -> bool:
    return time(9, 30) <= value < time(11, 30) or time(13, 0) <= value < time(15, 0)


def _expected_next_bar_start(accepted: datetime) -> datetime | None:
    local = accepted.astimezone(_CN_TZ)
    candidate = local.replace(second=0, microsecond=0) + timedelta(minutes=1)
    if candidate.time() < time(9, 30):
        candidate = candidate.replace(hour=9, minute=30)
    elif time(11, 30) <= candidate.time() < time(13, 0):
        candidate = candidate.replace(hour=13, minute=0)
    if candidate.time() >= time(15, 0):
        return None
    return candidate


def _canonical_instant(value: str) -> str:
    return _parse_instant(value, "canonical_time").astimezone(_CN_TZ).isoformat(timespec="seconds")


def _parse_instant(value: object, field: str) -> datetime:
    try:
        return _instant(value, field)
    except CreditExecutionError as exc:
        raise CreditPaperFillError("CREDIT_PAPER_TIME_INVALID", field) from exc


def _day(value: object, field: str) -> str:
    if type(value) is not str:
        raise CreditPaperFillError("CREDIT_PAPER_DATE_INVALID", field)
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise CreditPaperFillError("CREDIT_PAPER_DATE_INVALID", field) from exc
    if parsed.isoformat() != value:
        raise CreditPaperFillError("CREDIT_PAPER_DATE_INVALID", field)
    return value


def _hash(value: object, field: str) -> str:
    if type(value) is not str or _SHA256.fullmatch(value) is None:
        raise CreditPaperFillError("CREDIT_PAPER_HASH_INVALID", field)
    return value


def _one_of(value: object, allowed: set[str], field: str) -> str:
    if type(value) is not str or value not in allowed:
        raise CreditPaperFillError("CREDIT_PAPER_VALUE_INVALID", field)
    return value


def _reason_code(value: object) -> str:
    if type(value) is not str or value not in {
        "PAPER_BAR_LIMIT_AND_CAPACITY_MET",
        "FIRST_BAR_LIMIT_NOT_MET",
        "SIMULATED_BAR_CAPACITY_INSUFFICIENT",
    }:
        raise CreditPaperFillError("CREDIT_PAPER_REASON_INVALID")
    return value


def _exact_int(value: object, expected: int, field: str) -> int:
    if type(value) is not int or value != expected:
        raise CreditPaperFillError("CREDIT_PAPER_VALUE_INVALID", field)
    return value


def _bounded_volume(value: object) -> int:
    if type(value) is not int or not 0 <= value <= _MAX_VOLUME:
        raise CreditPaperFillError("CREDIT_PAPER_VOLUME_INVALID")
    return value


__all__ = [
    "BAR_SCHEMA", "CAPACITY_POLICY_ID", "POLICY_ID", "POLICY_SCHEMA",
    "QUALIFICATION", "CreditPaperBarClaim", "CreditPaperBarFillPolicy",
    "CreditPaperBarFillProjection", "CreditPaperFillError", "CreditPaperMinuteBar",
    "credit_paper_bar_fill_policy", "credit_paper_minute_bar_from_record",
    "make_credit_paper_minute_bar", "project_credit_paper_bar_fill",
]
