"""Versioned, non-authorizing order planning for OPEN-11 trade phases.

This module joins dated exchange admission helpers to the existing typed phase
request schema.  It does not issue source capabilities, model fills, or mutate
the Paper Ledger.  A returned qualification means only that the existing
SOURCE market-rule checks accepted the order terms at the supplied bounded
clock; it does not mean an exchange accepted the order or that a trade exists.

PAF orders are submitted under FIXED_PRICE_ACCEPTANCE.  FIXED_PRICE_MATCH is
only the later evidence/matching phase.  The 15:30 boundary is left blocked
when the bounded clock touches it because the current rule text does not
specify exact event-timestamp semantics at that instant.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, datetime, time, timezone
from decimal import Decimal
import re
from typing import Any
from zoneinfo import ZoneInfo

from aq_next.data.paper_phase_evidence import (
    CanonicalPhaseCounterBaseline,
    CanonicalPhaseEvidence,
    CanonicalPhaseManifestBlock,
    PhaseCounterChainResolution,
    PhaseEvidenceError,
    PhaseEvidenceProviderRegistry,
    PhaseEvidenceRequest,
    PhaseEvidenceResult,
    QualifiedPhaseCounterChainCapability,
    QualifiedPhaseEvidenceCapability,
    PHASE_COUNTER_CHAIN_GENERATION_SCOPE,
    PHASE_REQUEST_SCHEMA,
)
from aq_next.execution.ashare_market_rules import (
    CalendarEvidence,
    MarketContext,
    MarketPhase,
    OrderEffect,
    OrderKind,
    OrderSide,
    PriceEvidence,
    PriceRegimeEvidence,
    SecurityMarketEvidence,
    SecurityStatus,
    SubmissionQualification,
    validate_cancellation,
    validate_limit_price,
    validate_official_close,
    validate_submission,
)
from aq_next.execution.lot_rules import QuantityRule, quantity_rule_for
from aq_next.persistence.ledger import ClockReading, LedgerError, canonical_instrument_identity


PAPER_PHASE_ORDER_CONTRACT_ID = "AQN-PAPER-PHASE-ORDER/9"
EXCHANGE_RULE_VERSION = "CN-A-SHARE-2026-07-06"
CN_TZ = ZoneInfo("Asia/Shanghai")
_UTC = timezone.utc
_DATE_RE = re.compile(r"\d{4}-\d{2}-\d{2}\Z")
_DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")

_REGISTERED_MATCH_PHASES = frozenset({
    "OPEN_AUCTION",
    "CONTINUOUS",
    "CLOSE_AUCTION",
    "FIXED_PRICE_MATCH",
})
_ORDER_KIND_BY_PHASE = {
    "OPEN_AUCTION": "LIMIT",
    "CONTINUOUS": "LIMIT",
    "CLOSE_AUCTION": "LIMIT",
    "FIXED_PRICE_MATCH": "CLOSING_PRICE",
}


def _fail(code: str) -> None:
    raise LedgerError(code)


def _exact_choice(value: object, enum_type: type, code: str) -> str:
    if type(value) is str:
        choices = {item.value for item in enum_type}
        if value in choices:
            return value
    elif type(value) is enum_type:
        return value.value
    _fail(code)


def _phase_id(value: object) -> str:
    if type(value) is not str or value not in _REGISTERED_MATCH_PHASES:
        _fail("PAPER_PHASE_NOT_REGISTERED")
    return value


def _target_date(value: object) -> date:
    if type(value) is not str or _DATE_RE.fullmatch(value) is None:
        _fail("PAPER_PHASE_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        _fail("PAPER_PHASE_DATE_INVALID")
    if parsed.isoformat() != value:
        _fail("PAPER_PHASE_DATE_INVALID")
    return parsed


def _instant(value: object, code: str) -> datetime:
    if type(value) is datetime:
        parsed = value
    elif type(value) is str:
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            _fail(code)
    else:
        _fail(code)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        _fail(code)
    return parsed.astimezone(_UTC)


def _instant_text(value: datetime) -> str:
    return value.astimezone(_UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _local_at(day: date, at: time) -> datetime:
    return datetime.combine(day, at, CN_TZ)


def _clock_bounds(clock: ClockReading, target: date) -> tuple[datetime, datetime]:
    if type(clock) is not ClockReading:
        _fail("PAPER_PHASE_CLOCK_TYPE_INVALID")
    if type(clock.lower) is not datetime or type(clock.upper) is not datetime:
        _fail("PAPER_PHASE_CLOCK_TYPE_INVALID")
    if type(clock.origin) is not str:
        _fail("PAPER_PHASE_CLOCK_TYPE_INVALID")
    if (clock.lower.tzinfo is None or clock.upper.tzinfo is None
            or clock.lower.utcoffset() is None or clock.upper.utcoffset() is None
            or clock.lower > clock.upper):
        _fail("PAPER_PHASE_CLOCK_INVALID")
    lower = clock.lower.astimezone(CN_TZ)
    upper = clock.upper.astimezone(CN_TZ)
    if lower.date() != target or upper.date() != target:
        _fail("PAPER_PHASE_CLOCK_DATE_MISMATCH")
    return lower, upper


def _same_order_kind(phase_id: str, value: object) -> str:
    order_kind = _exact_choice(value, OrderKind, "ORDER_KIND_NOT_SUPPORTED")
    if order_kind != _ORDER_KIND_BY_PHASE[phase_id]:
        _fail("PAPER_PHASE_ORDER_KIND_MISMATCH")
    return order_kind


@dataclass(frozen=True)
class PhaseOrderWindow:
    """A bounded-clock schedule plan; never an exchange or source capability."""

    phase_id: str
    session: str
    target_date: str
    instrument_id: str
    order_kind: str
    start: datetime
    end: datetime
    opportunity_end: datetime
    clock_lower: datetime
    clock_upper: datetime
    status: str
    code: str
    end_semantics: str
    qualification: str = "PLANNING_ONLY"


def phase_order_window(
    phase_id: str,
    target_date: str,
    clock: ClockReading,
    *,
    order_kind: str,
    instrument_id: str,
) -> PhaseOrderWindow:
    """Plan one registered stage window using a bounded, untrusted clock.

    ``status == 'PLANNABLE'`` says only that a bounded interval is suitable
    for scheduling this phase's evidence query: it is either contained by a
    continuous session or is after a discrete auction event. Calendar,
    security state, source freshness, order acceptance, and event availability
    are not inferred.
    """
    phase = _phase_id(phase_id)
    kind = _same_order_kind(phase, order_kind)
    target = _target_date(target_date)
    if type(instrument_id) is not str:
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    canonical_instrument = canonical_instrument_identity(instrument_id)
    if type(canonical_instrument) is not str or not canonical_instrument.startswith(("CN.SH.", "CN.SZ.", "CN.BJ.")):
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    try:
        quantity_rule = quantity_rule_for(canonical_instrument, target_date, order_kind=kind)
    except LedgerError:
        raise
    except (TypeError, ValueError):
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    if type(quantity_rule) is not QuantityRule:
        _fail("PHASE_QUANTITY_RULE_TYPE_INVALID")
    lower, upper = _clock_bounds(clock, target)

    if phase == "OPEN_AUCTION":
        session = "OPEN_AUCTION"
        start, end = _local_at(target, time(9, 15)), _local_at(target, time(9, 25))
        end_semantics = "SOURCE_ACCEPTANCE_BOUNDARY_09_25"
        if lower < end <= upper:
            status, code = "NOT_READY", "CLOCK_PHASE_UNCERTAIN"
        elif upper < end:
            status, code = "NOT_OPEN", "AUCTION_EVENT_NOT_YET_OCCURRED"
        else:
            status, code = "PLANNABLE", "AUCTION_EVENT_TIME_REACHED"
        return PhaseOrderWindow(
            phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
            lower, upper, status, code, end_semantics,
        )
    elif phase == "CONTINUOUS":
        sessions = (
            ("MORNING_CONTINUOUS", _local_at(target, time(9, 30)), _local_at(target, time(11, 30))),
            ("AFTERNOON_CONTINUOUS", _local_at(target, time(13, 0)), _local_at(target, time(14, 57))),
        )
        contained = [row for row in sessions if row[1] <= lower and upper < row[2]]
        intersects = [row for row in sessions if lower <= row[2] and upper >= row[1]]
        if len(contained) == 1:
            session, start, end = contained[0]
            starts_ends = ((start, end),)
        elif intersects:
            session, start, end = intersects[0]
            return PhaseOrderWindow(
                phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
                lower, upper, "NOT_READY", "CLOCK_PHASE_UNCERTAIN",
                "SOURCE_CONTINUOUS_SESSION_BOUNDARY",
            )
        elif upper < sessions[0][1]:
            session, start, end = sessions[0]
            starts_ends = ((start, end),)
        elif lower >= sessions[0][2] and upper < sessions[1][1]:
            session, start, end = sessions[1]
            starts_ends = ((start, end),)
        else:
            session, start, end = sessions[1]
            return PhaseOrderWindow(
                phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
                lower, upper, "CLOSED", "PHASE_WINDOW_CLOSED",
                "SOURCE_CONTINUOUS_SESSION_BOUNDARY",
            )
        end_semantics = "SOURCE_CONTINUOUS_SESSION_BOUNDARY"
    elif phase == "CLOSE_AUCTION":
        session = "CLOSE_AUCTION"
        start, end = _local_at(target, time(14, 57)), _local_at(target, time(15, 0))
        end_semantics = "SOURCE_AUCTION_EVENT_AT_15_00"
        if lower < end <= upper:
            status, code = "NOT_READY", "CLOCK_PHASE_UNCERTAIN"
        elif upper < end:
            status, code = "NOT_OPEN", "AUCTION_EVENT_NOT_YET_OCCURRED"
        else:
            status, code = "PLANNABLE", "AUCTION_EVENT_TIME_REACHED"
        return PhaseOrderWindow(
            phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
            lower, upper, status, code, end_semantics,
        )
    else:
        session = "FIXED_PRICE_MATCH"
        starts_ends = ((_local_at(target, time(15, 5)), _local_at(target, time(15, 30))),)
        end_semantics = "SOURCE_TEXT_15_05_TO_15_30_EXACT_EVENT_SEMANTICS_UNVERIFIED"

    start, end = starts_ends[0]
    fully_inside = start <= lower and upper < end
    if fully_inside:
        return PhaseOrderWindow(
            phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
            lower, upper, "PLANNABLE", "PHASE_WINDOW_PLANNED",
            end_semantics,
        )

    # Equality with a published endpoint is deliberately treated as uncertain.
    touches_window = lower <= end and upper >= start
    if phase == "FIXED_PRICE_MATCH" and touches_window and upper >= end:
        status, code = "NOT_READY", "FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED"
    elif touches_window:
        status, code = "NOT_READY", "CLOCK_PHASE_UNCERTAIN"
    elif upper < start:
        status, code = "NOT_OPEN", "PHASE_WINDOW_NOT_OPEN"
    else:
        status, code = "CLOSED", "PHASE_WINDOW_CLOSED"
    return PhaseOrderWindow(
        phase, session, target.isoformat(), canonical_instrument, kind, start, end, end,
        lower, upper, status, code, end_semantics,
    )


@dataclass(frozen=True)
class PhaseOrderQualification:
    """A SOURCE-rule admission result, not a durable or exchange acceptance."""

    contract_id: str
    phase_id: str
    submission_phase_id: str
    match_phase_id: str | None
    order_kind: str
    side: str
    effect: str
    quantity: int
    remaining_sellable: int
    limit_price: Decimal
    board: str
    rule_version: str
    qualification: str = "SOURCE_RULES_ONLY"


def validate_phase_order_submission(
    context: MarketContext,
    *,
    phase_id: str,
    order_kind: str,
    side: str,
    effect: str,
    quantity: int,
    remaining_sellable: int,
    limit_price: Decimal | str,
    previous_close: PriceEvidence | None = None,
    regime: PriceRegimeEvidence | None = None,
    best_bid: PriceEvidence | None = None,
    best_ask: PriceEvidence | None = None,
    recent_trade: PriceEvidence | None = None,
    official_close: PriceEvidence | None = None,
    close_status_at_15_00: SecurityMarketEvidence | None = None,
    minimum_listing_calendar_months: int | None = None,
) -> PhaseOrderQualification:
    """Validate a dated phase order with the existing SOURCE market rules.

    Ordinary LIMIT submissions need their full dated price/regime evidence.
    Closing-price submissions use their daytime submitted limit and never
    borrow the future official close.  The PAF match row is recorded separately
    from its FIXED_PRICE_ACCEPTANCE submission phase.
    """
    if type(context) is not MarketContext:
        _fail("MARKET_CONTEXT_TYPE_INVALID")
    if type(context.clock) is not ClockReading or type(context.calendar) is not CalendarEvidence or type(context.security) is not SecurityMarketEvidence:
        _fail("MARKET_CONTEXT_EVIDENCE_TYPE_INVALID")
    phase = _phase_id(phase_id)
    kind = _same_order_kind(phase, order_kind)
    side_value = _exact_choice(side, OrderSide, "ORDER_SIDE_INVALID")
    effect_value = _exact_choice(effect, OrderEffect, "ORDER_EFFECT_INVALID")
    if type(quantity) is not int or quantity <= 0:
        _fail("ORDER_QUANTITY_INVALID")
    if type(remaining_sellable) is not int or remaining_sellable < 0:
        _fail("ORDER_SELLABLE_QUANTITY_INVALID")

    try:
        rule = quantity_rule_for(context.instrument_id, context.target_date, order_kind=kind)
    except LedgerError:
        raise
    except (TypeError, ValueError):
        _fail("INSTRUMENT_MARKET_NOT_SUPPORTED")
    if type(rule) is not QuantityRule:
        _fail("PHASE_QUANTITY_RULE_TYPE_INVALID")
    if quantity > rule.maximum:
        _fail("ORDER_QUANTITY_EXCEEDS_EXCHANGE_MAXIMUM")
    if side_value == OrderSide.BUY.value:
        if quantity < rule.buy_minimum or (quantity - rule.buy_minimum) % rule.buy_step != 0:
            _fail("ORDER_QUANTITY_BUY_LOT_INVALID")
    else:
        if quantity > remaining_sellable:
            _fail("INSUFFICIENT_SELLABLE")
        if quantity < rule.sell_minimum and quantity != remaining_sellable:
            _fail("ORDER_QUANTITY_ODD_LOT_MUST_BE_FINAL_BALANCE")

    allow_suspended_at_close = (
        phase == "FIXED_PRICE_MATCH" and rule.board in {"SZ_MAIN", "CHINEXT"}
    )
    submission: SubmissionQualification = validate_submission(
        context,
        side_value,
        effect_value,
        kind,
        fixed_price_close_status=close_status_at_15_00,
        allow_suspended_fixed_price_submission=allow_suspended_at_close,
        minimum_listing_calendar_months=minimum_listing_calendar_months,
    )
    if type(submission) is not SubmissionQualification:
        _fail("PHASE_SUBMISSION_QUALIFICATION_TYPE_INVALID")
    expected_submission_phase = (
        "FIXED_PRICE_ACCEPTANCE" if phase == "FIXED_PRICE_MATCH" else phase
    )
    if submission.phase.value != expected_submission_phase:
        _fail("PAPER_PHASE_CONTEXT_MISMATCH")
    if phase == "FIXED_PRICE_MATCH":
        if close_status_at_15_00 is not None and type(close_status_at_15_00) is not SecurityMarketEvidence:
            _fail("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN")
        _low, high = _clock_bounds(context.clock, _target_date(context.target_date))
        if high.timetz().replace(tzinfo=None) >= time(15, 0):
            if type(close_status_at_15_00) is not SecurityMarketEvidence:
                _fail("FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN")
            # The official rules distinguish the exchanges here: SSE does not
            # accept/retain a PAF order when the security is still suspended
            # at 15:00; SZSE may accept it, but a suspended security does not
            # match.  Matching still uses validate_fixed_price_match(), whose
            # default remains strict and rejects the suspended status.
            pass
        if official_close is not None:
            closing = validate_official_close(context, official_close)
            status_value = (
                _exact_choice(
                    close_status_at_15_00.status,
                    SecurityStatus,
                    "FIXED_PRICE_CLOSE_STATUS_NOT_PROVEN",
                )
                if type(close_status_at_15_00) is SecurityMarketEvidence
                else None
            )
    elif official_close is not None or close_status_at_15_00 is not None:
        _fail("FIXED_PRICE_CLOSE_STATUS_NOT_APPLICABLE")
    price = validate_limit_price(
        context,
        side_value,
        limit_price,
        order_kind=kind,
        previous_close=previous_close,
        regime=regime,
        best_bid=best_bid,
        best_ask=best_ask,
        recent_trade=recent_trade,
        fixed_price_close_status=close_status_at_15_00,
        allow_suspended_at_close_for_submission=allow_suspended_at_close,
    )
    if (
        phase == "FIXED_PRICE_MATCH" and official_close is not None
        and high.timetz().replace(tzinfo=None) >= time(15, 5)
        and status_value == SecurityStatus.NORMAL.value
    ):
        if side_value == OrderSide.BUY.value and price < closing:
            _fail("FIXED_PRICE_LIMIT_BELOW_OFFICIAL_CLOSE")
        if side_value == OrderSide.SELL.value and price > closing:
            _fail("FIXED_PRICE_LIMIT_ABOVE_OFFICIAL_CLOSE")
    return PhaseOrderQualification(
        PAPER_PHASE_ORDER_CONTRACT_ID,
        phase,
        submission.phase.value,
        "FIXED_PRICE_MATCH" if phase == "FIXED_PRICE_MATCH" else None,
        kind,
        side_value,
        effect_value,
        quantity,
        remaining_sellable,
        price,
        submission.board,
        rule.rule_version,
    )


@dataclass(frozen=True)
class PhaseOrderCancellation:
    contract_id: str
    acceptance_phase_id: str
    order_kind: str
    qualification: str = "SOURCE_RULES_ONLY"


def validate_phase_order_cancellation(
    context: MarketContext,
    *,
    order_kind: str,
) -> PhaseOrderCancellation:
    """Apply the existing auction cancellation freeze and PAF acceptance rule."""
    if type(context) is not MarketContext:
        _fail("MARKET_CONTEXT_TYPE_INVALID")
    if type(context.clock) is not ClockReading or type(context.calendar) is not CalendarEvidence or type(context.security) is not SecurityMarketEvidence:
        _fail("MARKET_CONTEXT_EVIDENCE_TYPE_INVALID")
    kind = _exact_choice(order_kind, OrderKind, "ORDER_KIND_NOT_SUPPORTED")
    phase = validate_cancellation(context, kind)
    if type(phase) is not MarketPhase:
        _fail("PHASE_CANCELLATION_QUALIFICATION_TYPE_INVALID")
    return PhaseOrderCancellation(
        PAPER_PHASE_ORDER_CONTRACT_ID,
        phase.value,
        kind,
    )


@dataclass(frozen=True, init=False)
class PhaseOrderSpec:
    """A typed copy of one manifest row; qualification remains UNQUALIFIED."""

    manifest_digest: str
    phase_id: str
    order_kind: str
    event_model: str
    evidence_schema_id: str
    source_provider_contract_ids: tuple[str, ...]
    source_evidence_contract_id: str
    price_kind: str
    required_volume_scope: str
    capacity_policy_id: str
    qualification: str

    def __init__(self, **values: Any) -> None:
        _fail("PHASE_ORDER_SPEC_CONSTRUCTOR_PRIVATE")

    @classmethod
    def _from_manifest_row(cls, manifest_digest: str, row: dict[str, Any]) -> "PhaseOrderSpec":
        value = object.__new__(cls)
        fields = {
            "manifest_digest": manifest_digest,
            "phase_id": row["phase_id"],
            "order_kind": row["order_kind"],
            "event_model": row["event_model"],
            "evidence_schema_id": row["evidence_schema_id"],
            "source_provider_contract_ids": tuple(row["source_provider_contract_ids"]),
            "source_evidence_contract_id": row["source_evidence_contract_id"],
            "price_kind": row["price_kind"],
            "required_volume_scope": row["volume_scope"],
            "capacity_policy_id": row["capacity_policy_id"],
            "qualification": "UNQUALIFIED",
        }
        for name, item in fields.items():
            object.__setattr__(value, name, item)
        return value


def phase_order_spec_from_manifest(
    manifest: CanonicalPhaseManifestBlock,
    phase_id: str,
) -> PhaseOrderSpec:
    """Select one typed, still-unqualified row from the validated manifest DTO."""
    if type(manifest) is not CanonicalPhaseManifestBlock:
        _fail("PHASE_MANIFEST_TYPE_INVALID")
    if manifest.qualification != "UNQUALIFIED":
        _fail("PHASE_MANIFEST_QUALIFICATION_INVALID")
    phase = _phase_id(phase_id)
    raw = manifest.as_dict()
    rows = raw["phases"]
    row = next((item for item in rows if type(item) is dict and item.get("phase_id") == phase), None)
    if row is None:
        _fail("PAPER_PHASE_NOT_REGISTERED")
    if row["order_kind"] != _ORDER_KIND_BY_PHASE[phase]:
        _fail("PHASE_MANIFEST_ROW_INVALID")
    return PhaseOrderSpec._from_manifest_row(manifest.manifest_digest, row)


def _validate_spec(spec: PhaseOrderSpec) -> None:
    if type(spec) is not PhaseOrderSpec or spec.qualification != "UNQUALIFIED":
        _fail("PHASE_ORDER_SPEC_TYPE_INVALID")
    phase = _phase_id(spec.phase_id)
    if spec.order_kind != _ORDER_KIND_BY_PHASE[phase]:
        _fail("PHASE_ORDER_SPEC_INVALID")
    if type(spec.manifest_digest) is not str or _DIGEST_RE.fullmatch(spec.manifest_digest) is None:
        _fail("PHASE_ORDER_SPEC_INVALID")
    if type(spec.source_provider_contract_ids) is not tuple or any(type(item) is not str for item in spec.source_provider_contract_ids):
        _fail("PHASE_ORDER_SPEC_INVALID")


def _validate_window(window: PhaseOrderWindow, spec: PhaseOrderSpec, target: date, instrument_id: str) -> None:
    if type(window) is not PhaseOrderWindow:
        _fail("PHASE_ORDER_WINDOW_TYPE_INVALID")
    if (window.qualification != "PLANNING_ONLY"
            or window.phase_id != spec.phase_id or window.order_kind != spec.order_kind
            or window.target_date != target.isoformat() or window.instrument_id != instrument_id):
        _fail("PHASE_ORDER_WINDOW_BINDING_MISMATCH")
    if window.status != "PLANNABLE":
        _fail(window.code if type(window.code) is str else "PHASE_ORDER_WINDOW_NOT_READY")


def build_phase_request(
    *,
    spec: PhaseOrderSpec,
    window: PhaseOrderWindow,
    order_id: str,
    execution_policy_digest: str,
    instrument_id: str,
    target_date: str,
    accepted_at: str | datetime,
    freeze_at: str | datetime,
    knowledge_cutoff: str | datetime,
    requested_at: ClockReading,
) -> PhaseEvidenceRequest:
    """Build an immutable request under an exact manifest row and order window.

    Construction requests data only. The phase DTO and every parsed evidence
    object remain UNQUALIFIED until a module-owned production issuer exists.
    """
    _validate_spec(spec)
    target = _target_date(target_date)
    if type(instrument_id) is not str or canonical_instrument_identity(instrument_id) != instrument_id:
        _fail("PHASE_REQUEST_INSTRUMENT_INVALID")
    _validate_window(window, spec, target, instrument_id)
    accepted = _instant(accepted_at, "PHASE_REQUEST_ACCEPTED_AT_INVALID")
    freeze = _instant(freeze_at, "PHASE_REQUEST_FREEZE_AT_INVALID")
    cutoff = _instant(knowledge_cutoff, "PHASE_REQUEST_CUTOFF_INVALID")
    if type(requested_at) is not ClockReading:
        _fail("PHASE_CLOCK_READING_INVALID")
    if accepted >= freeze:
        _fail("PHASE_REQUEST_WINDOW_INVALID")
    if accepted.astimezone(CN_TZ).date() != target or freeze.astimezone(CN_TZ).date() != target:
        _fail("PHASE_REQUEST_TARGET_DATE_MISMATCH")
    if cutoff > requested_at.lower.astimezone(_UTC):
        _fail("PHASE_EXECUTION_CUTOFF_UNBOUNDED")
    start = window.start.astimezone(_UTC)
    end = window.opportunity_end.astimezone(_UTC)
    if spec.phase_id == "FIXED_PRICE_MATCH":
        # PAF order acceptance opens much earlier than PAF matching. Preserve
        # the original accepted_at while starting the event query no earlier
        # than both the accepted time and the 15:05 match window.
        if accepted > end or freeze <= start or freeze > end:
            _fail("PHASE_REQUEST_WINDOW_INVALID")
        if freeze >= end:
            _fail("FIXED_PRICE_15_30_EVENT_SEMANTICS_UNVERIFIED")
        query_start = max(accepted, start)
    else:
        if accepted < start or accepted > end or freeze > end:
            _fail("PHASE_REQUEST_WINDOW_INVALID")
        query_start = accepted

    close_status_time = None
    if spec.phase_id == "FIXED_PRICE_MATCH":
        close_status_time = _instant_text(_local_at(target, time(15, 0)).astimezone(_UTC))
    if instrument_id.startswith("CN.SH."):
        exchange = "SSE"
    elif instrument_id.startswith("CN.SZ."):
        exchange = "SZSE"
    elif instrument_id.startswith("CN.BJ."):
        exchange = "BSE"
    else:
        # Never infer an exchange tag from an unsupported instrument prefix.
        _fail("PHASE_REQUEST_EXCHANGE_UNSUPPORTED")
    try:
        return PhaseEvidenceRequest(
            schema_id=PHASE_REQUEST_SCHEMA,
            order_id=order_id,
            execution_policy_digest=execution_policy_digest,
            phase_id=spec.phase_id,
            exchange=exchange,
            instrument_id=instrument_id,
            target_date=target.isoformat(),
            order_kind=spec.order_kind,
            accepted_at=_instant_text(accepted),
            phase_opportunity_end_at=_instant_text(end),
            knowledge_cutoff=_instant_text(cutoff),
            query_window_start=_instant_text(query_start),
            query_window_end=_instant_text(freeze),
            event_model=spec.event_model,
            required_volume_scope=spec.required_volume_scope,
            close_status_time=close_status_time,
            requested_at=requested_at,
        )
    except PhaseEvidenceError:
        raise


@dataclass(frozen=True)
class CumulativePafReadiness:
    """Counter-chain observation result; qualification is not a fill or order commit."""

    status: str
    code: str
    increment_shares: int | None = None
    qualification: str = "NOT_READY"
    evidence_class: str | None = None
    physical_identity: tuple[str, ...] | None = None
    physical_interval_start: str | None = None
    physical_interval_end: str | None = None
    event_at: str | None = None
    counter_chain_registry: Any = field(default=None, repr=False, compare=False)
    counter_chain_capability: QualifiedPhaseCounterChainCapability | None = field(
        default=None, repr=False, compare=False,
    )
    counter_chain_request: PhaseEvidenceRequest | None = field(
        default=None, repr=False, compare=False,
    )
    counter_chain_observation: Any = field(default=None, repr=False, compare=False)


def cumulative_paf_readiness(
    *,
    request: PhaseEvidenceRequest,
    baseline: CanonicalPhaseCounterBaseline | None,
    result: PhaseEvidenceResult | None,
) -> CumulativePafReadiness:
    """Fail closed: no cumulative-share delta is consumable without authority.

    The current DTO parser deliberately returns only UNQUALIFIED baselines and
    evidence, and the audited provider catalog is empty. This function never
    infers a delta from a lone session total or turns descriptive DTOs into a
    capability.
    """
    if type(request) is not PhaseEvidenceRequest:
        _fail("PHASE_REQUEST_TYPE_INVALID")
    if (request.phase_id != "FIXED_PRICE_MATCH"
            or request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"):
        _fail("PHASE_COUNTER_SCOPE_INVALID")
    if baseline is None:
        return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_BASELINE_REQUIRED")
    if type(baseline) is not CanonicalPhaseCounterBaseline:
        return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_BASELINE_TYPE_INVALID")
    if baseline.qualification != "QUALIFIED":
        return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_BASELINE_UNQUALIFIED")
    if type(result) is not PhaseEvidenceResult or result.status != "PRESENT":
        return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_CURRENT_EVIDENCE_NOT_READY")
    if (type(result.capability) is not QualifiedPhaseEvidenceCapability
            or type(result.evidence) is not CanonicalPhaseEvidence):
        return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_SOURCE_CAPABILITY_REQUIRED")
    # No production baseline capability/chain binding exists in the current
    # schema. Keep the result blocked even if a caller forges a DTO attribute.
    return CumulativePafReadiness("NOT_READY", "PAF_COUNTER_CHAIN_QUALIFICATION_UNAVAILABLE")


def consume_cumulative_paf_counter_chain(
    *,
    registry: PhaseEvidenceProviderRegistry,
    provider_contract_id: str,
    request: PhaseEvidenceRequest,
) -> CumulativePafReadiness:
    """Use the exact source registry issuance and observation paths.

    This function never computes a counter delta. A qualified result requires
    the registry-issued capability and the typed observation returned by that
    same registry after exact-request revalidation. The returned registry and
    capability references are retained for the existing final acceptance
    guard; the observation alone is not authority.
    """
    if type(request) is not PhaseEvidenceRequest:
        return CumulativePafReadiness("NOT_READY", "PHASE_REQUEST_TYPE_INVALID")
    if (
        request.phase_id != "FIXED_PRICE_MATCH"
        or request.required_volume_scope != "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
    ):
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_SCOPE_INVALID")
    if type(registry) is not PhaseEvidenceProviderRegistry:
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_REGISTRY_INVALID")
    try:
        resolution = registry.issue_phase_counter_chain(provider_contract_id, request)
    except PhaseEvidenceError as exc:
        code = getattr(exc, "code", None)
        if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
            code = "PHASE_COUNTER_CHAIN_ISSUER_NOT_READY"
        return CumulativePafReadiness("NOT_READY", code)
    if type(resolution) is not PhaseCounterChainResolution:
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_RESOLUTION_INVALID")
    if resolution.request_digest != request.request_digest:
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_REQUEST_MISMATCH")
    if resolution.status != "QUALIFIED":
        return CumulativePafReadiness(
            "NOT_READY", resolution.code or "PHASE_COUNTER_CHAIN_NOT_READY",
        )
    capability = resolution.capability
    def revoke_chain_after_owner_failure() -> None:
        try:
            registry.revoke_phase_counter_chain(capability)
        except Exception:
            # The registry's local denial is best-effort here; the consuming
            # path still returns NOT_READY and never forwards this capability.
            pass

    if (
        type(capability) is not QualifiedPhaseCounterChainCapability
        or resolution.counter_chain_digest != capability.counter_chain_digest
        or capability.request_digest != request.request_digest
    ):
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_CAPABILITY_REQUIRED")
    try:
        current = registry.revalidate_phase_counter_chain(capability, request)
    except PhaseEvidenceError as exc:
        revoke_chain_after_owner_failure()
        code = getattr(exc, "code", None)
        if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
            code = "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"
        return CumulativePafReadiness("NOT_READY", code)
    except Exception:
        revoke_chain_after_owner_failure()
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT",
        )
    if current is not capability:
        revoke_chain_after_owner_failure()
        return CumulativePafReadiness("NOT_READY", "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT")
    observe = getattr(registry, "observe_phase_counter_chain", None)
    if not callable(observe):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_NOT_IMPLEMENTED",
        )
    try:
        observation = observe(capability, request)
    except PhaseEvidenceError as exc:
        revoke_chain_after_owner_failure()
        code = getattr(exc, "code", None)
        if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
            code = "PHASE_COUNTER_CHAIN_CAPABILITY_NOT_CURRENT"
        return CumulativePafReadiness("NOT_READY", code)
    except Exception:
        revoke_chain_after_owner_failure()
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_INVALID",
        )

    import aq_next.data.paper_phase_evidence as phase_evidence

    observation_type = getattr(phase_evidence, "PhaseCounterChainObservation", None)
    if type(observation_type) is not type or type(observation) is not observation_type:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_TYPE_INVALID",
        )
    as_dict = getattr(observation, "as_dict", None)
    if not callable(as_dict):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_INVALID",
        )
    try:
        values = as_dict()
    except Exception:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_INVALID",
        )
    if type(values) is not dict:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_INVALID",
        )
    observation_schema = getattr(phase_evidence, "PHASE_COUNTER_CHAIN_OBSERVATION_SCHEMA", None)
    capability_as_dict = getattr(capability, "as_dict", None)
    try:
        capability_projection = capability_as_dict() if callable(capability_as_dict) else None
    except Exception:
        capability_projection = None
    if (
        type(observation_schema) is not str
        or values.get("schema_id") != observation_schema
        or type(capability_projection) is not dict
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_BINDING_MISMATCH",
        )

    bound_fields = (
        "provider_contract_id", "request_digest", "evidence_digest",
        "previous_request_digest", "baseline_digest", "counter_chain_digest",
        "rights_receipt_digest", "coverage_digest", "source_generation",
        "generation_scope", "rights_generation", "revocation_generation",
    )
    if any(
        getattr(capability, name, None) is None
        or values.get(name) != getattr(capability, name)
        for name in bound_fields
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_BINDING_MISMATCH",
        )
    evidence_class = values.get("evidence_class")
    expected_evidence_class = {
        "CONTROLLED_QUALIFIED": "CONTROLLED",
        "SOURCE_QUALIFIED": "SOURCE",
    }.get(resolution.code)
    expected_qualification = (
        "CONTROLLED" if expected_evidence_class == "CONTROLLED" else "QUALIFIED"
    )
    if (
        expected_evidence_class is None
        or evidence_class not in {"SOURCE", "CONTROLLED"}
        or capability_projection.get("evidence_class") != evidence_class
        or evidence_class != expected_evidence_class
        or capability_projection.get("qualification") != expected_qualification
        or capability_projection.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
        or getattr(capability, "generation_scope", None) != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
        or values.get("generation_scope") != PHASE_COUNTER_CHAIN_GENERATION_SCOPE
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_CLASS_MISMATCH",
        )
    if (
        values.get("exchange") != request.exchange
        or values.get("instrument_id") != request.instrument_id
        or values.get("target_date") != request.target_date
        or values.get("phase_id") != request.phase_id
        or values.get("knowledge_cutoff") != request.knowledge_cutoff
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_OBSERVATION_REQUEST_MISMATCH",
        )

    physical_identity = values.get("physical_identity")
    if (
        type(physical_identity) not in {tuple, list}
        or not physical_identity
        or any(type(part) is not str or not part or part != part.strip() for part in physical_identity)
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_PHYSICAL_IDENTITY_INVALID",
        )
    increment_shares = values.get("increment_shares")
    if type(increment_shares) is not int or increment_shares <= 0:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_INCREMENT_INVALID",
        )
    try:
        interval_start = _instant(
            values.get("physical_interval_start"),
            "PHASE_COUNTER_CHAIN_INTERVAL_INVALID",
        )
        interval_end = _instant(
            values.get("physical_interval_end"),
            "PHASE_COUNTER_CHAIN_INTERVAL_INVALID",
        )
        event_at = _instant(values.get("event_at"), "PHASE_COUNTER_CHAIN_EVENT_TIME_INVALID")
    except LedgerError:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_INTERVAL_INVALID",
        )
    if (
        not interval_start < event_at <= interval_end
        or values.get("event_at") != values.get("physical_interval_end")
    ):
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_INTERVAL_INVALID",
        )
    if resolution.code not in {"SOURCE_QUALIFIED", "CONTROLLED_QUALIFIED"}:
        return CumulativePafReadiness(
            "NOT_READY", "PHASE_COUNTER_CHAIN_QUALIFICATION_INVALID",
        )
    return CumulativePafReadiness(
        "QUALIFIED",
        resolution.code,
        increment_shares=increment_shares,
        qualification=resolution.code,
        evidence_class=evidence_class,
        physical_identity=tuple(physical_identity),
        physical_interval_start=values["physical_interval_start"],
        physical_interval_end=values["physical_interval_end"],
        event_at=values["event_at"],
        counter_chain_registry=registry,
        counter_chain_capability=capability,
        counter_chain_request=request,
        counter_chain_observation=observation,
    )


__all__ = [
    "CumulativePafReadiness",
    "PAPER_PHASE_ORDER_CONTRACT_ID",
    "PhaseOrderCancellation",
    "PhaseOrderQualification",
    "PhaseOrderSpec",
    "PhaseOrderWindow",
    "build_phase_request",
    "cumulative_paf_readiness",
    "consume_cumulative_paf_counter_chain",
    "phase_order_spec_from_manifest",
    "phase_order_window",
    "validate_phase_order_cancellation",
    "validate_phase_order_submission",
]
