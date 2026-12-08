"""Read-only FACTS_ONLY consumer for one pending daily-open Ledger order.

This module performs no acquisition, persistence, registry, source/model/Paper
grant, readiness publication, or execution admission.  It only rechecks the
original Ledger snapshot bindings and then reuses the existing cold RAW bar and
daily-open evidence assemblers.  ``None`` means the trusted clock has not yet
reached the target open; MISSING/CONFLICT are local evidence statuses and are
never execution eligibility.
"""
from __future__ import annotations

from datetime import datetime
import hashlib
import json
import re

from aq_next.data.paper_daily_market_data import (
    PaperDailyMarketDataError,
    build_daily_open_bar,
)
from aq_next.execution.daily_open_evidence import (
    DailyOpenEvidenceError,
    build_daily_open_event_evidence,
    build_daily_open_status_evidence,
)
from aq_next.execution.daily_open_policy import (
    daily_order_window,
    daily_policy_from_manifest,
)
from aq_next.execution.daily_replay_time import acceptance_market_time, is_daily_replay_dual_time
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    DAILY_NEXT_OPEN_TIMING,
    PAPER_DAILY_OPEN_CLOSEOUT,
    PAPER_DAILY_OPEN_PARTIAL_FILL,
    ClockReading,
    LedgerError,
    OrderTerms,
    _SIMULATION_CLOSEOUT_SELECTION_ABSENT,
    canonical,
    canonical_instrument_identity,
    daily_open_capability,
    event_allocation_policy_id,
    execution_timing_capability,
    instant,
    money,
    partial_fill_capability,
    simulation_closeout_capability,
)


_ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,127}\Z")
_PENDING_DAILY_STATES = frozenset(
    {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}
)
_MISSING_BAR_CODES = frozenset(
    {
        "DAILY_OPEN_RAW_BAR_UNAVAILABLE",
        "DAILY_OPEN_SOURCE_EVIDENCE_MISSING",
        "DAILY_OPEN_CAPTURE_TOO_EARLY",
        "DAILY_OPEN_FUTURE_REJECTED",
    }
)


class DailyOrderFactsError(ValueError):
    """Stable local refusal code; no status DTO is manufactured on raise."""

    def __init__(self, code: str = "DAILY_ORDER_FACTS_ERROR") -> None:
        if type(code) is not str or _ERROR_CODE.fullmatch(code) is None:
            code = "DAILY_ORDER_FACTS_ERROR"
        super().__init__(code)
        self.code = code


def _reject(code: str) -> None:
    raise DailyOrderFactsError(code)


def _ledger_code(exc: LedgerError) -> str:
    code = getattr(exc, "code", None)
    return code if type(code) is str and _ERROR_CODE.fullmatch(code) else str(exc)


def _status(
    *,
    terms: OrderTerms,
    policy: object,
    reading: ClockReading,
    kind: str,
    code: str,
) -> dict:
    try:
        return build_daily_open_status_evidence(
            terms=terms,
            policy=policy,
            observed_at=reading,
            kind=kind,
            code=code,
        )
    except DailyOpenEvidenceError as exc:
        raise DailyOrderFactsError(exc.code) from exc
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc


def _validated_clock(reading: object) -> ClockReading:
    if type(reading) is not ClockReading:
        _reject("DAILY_OPEN_OBSERVED_CLOCK_INVALID")
    lower = reading.lower
    upper = reading.upper
    if (
        type(lower) is not datetime
        or type(upper) is not datetime
        or lower.tzinfo is None
        or lower.utcoffset() is None
        or upper.tzinfo is None
        or upper.utcoffset() is None
        or lower > upper
        or type(reading.origin) is not str
        or not reading.origin.strip()
    ):
        _reject("DAILY_OPEN_OBSERVED_CLOCK_INVALID")
    return reading


def _terms_from_order(raw_terms: object) -> OrderTerms:
    if type(raw_terms) is not dict:
        _reject("ORDER_TERMS_INVALID")
    try:
        terms = OrderTerms(**raw_terms)
        if canonical(terms.persisted()) != canonical(raw_terms):
            _reject("ORDER_TERMS_INVALID")
    except DailyOrderFactsError:
        raise
    except (LedgerError, TypeError, ValueError, ArithmeticError) as exc:
        raise DailyOrderFactsError("ORDER_TERMS_INVALID") from exc
    return terms


def _bound_policy(ledger_snapshot: dict, terms: OrderTerms) -> tuple[dict, object, str]:
    bindings = ledger_snapshot.get("policy_bindings")
    if type(bindings) is not dict:
        _reject("HISTORICAL_BINDING_MISMATCH")
    raw_manifest = bindings.get(terms.policy_id)
    if type(raw_manifest) is not str:
        _reject("HISTORICAL_BINDING_MISMATCH")
    try:
        manifest = json.loads(raw_manifest)
    except (TypeError, ValueError) as exc:
        raise DailyOrderFactsError("HISTORICAL_BINDING_MISMATCH") from exc
    if type(manifest) is not dict or canonical(manifest) != raw_manifest:
        _reject("HISTORICAL_BINDING_MISMATCH")

    digest = hashlib.sha256(canonical(manifest).encode("utf-8")).hexdigest()
    implementation = manifest.get("implementation")
    try:
        if implementation == "paper-default-policy/11":
            from aq_next.execution.daily_held_exit import (
                daily_held_exit_capability, enforce_daily_held_exit_request,
            )
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

            policy = paper_default_policy_from_manifest(manifest)
            exit_contract = daily_held_exit_capability(manifest)
            enforce_daily_held_exit_request(
                policy, instrument_id=terms.instrument_id, side=terms.side,
            )
            calendars = ledger_snapshot.get("calendar_bindings")
            days = calendars.get(terms.calendar_id) if type(calendars) is dict else None
            if (exit_contract["calendar_id"] != terms.calendar_id
                    or type(days) not in (list, tuple)
                    or hashlib.sha256(canonical(list(days)).encode("utf-8")).hexdigest()
                        != exit_contract["calendar_digest"]):
                _reject("DAILY_HELD_EXIT_CALENDAR_BINDING_MISMATCH")
        else:
            policy = daily_policy_from_manifest(manifest)
    except DailyOrderFactsError:
        raise
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise DailyOrderFactsError("PAPER_DEFAULT_POLICY_MANIFEST_INVALID") from exc
    if (
        implementation not in {"paper-default-policy/10", "paper-default-policy/11"}
        or policy is None
        or policy.policy_id != terms.policy_id
        or canonical(policy.manifest()) != raw_manifest
    ):
        _reject("PAPER_DEFAULT_POLICY_MANIFEST_INVALID")
    return manifest, policy, digest


def _calendar_tuple(ledger_snapshot: dict, terms: OrderTerms) -> tuple[str, ...]:
    bindings = ledger_snapshot.get("calendar_bindings")
    if type(bindings) is not dict:
        _reject("HISTORICAL_BINDING_MISMATCH")
    raw_days = bindings.get(terms.calendar_id)
    if type(raw_days) not in (list, tuple):
        _reject("HISTORICAL_BINDING_MISMATCH")
    try:
        trading_days = tuple(raw_days)
    except TypeError as exc:
        raise DailyOrderFactsError("HISTORICAL_BINDING_MISMATCH") from exc
    if (
        not trading_days
        or any(type(day) is not str for day in trading_days)
        or terms.target_date not in trading_days
    ):
        _reject("POLICY_OR_CALENDAR_UNAVAILABLE")
    return trading_days


def _daily_contracts(
    manifest: dict,
    terms: OrderTerms,
    trading_days: tuple[str, ...],
) -> tuple[datetime, datetime]:
    try:
        timing = execution_timing_capability(manifest)
        daily = daily_open_capability(manifest)
        closeout = simulation_closeout_capability(manifest)
        partial = partial_fill_capability(manifest)
        allocation = event_allocation_policy_id(manifest)
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc

    if daily is None:
        _reject("DAILY_OPEN_CAPABILITY_INVALID")
    if timing.get("policy_id") != DAILY_NEXT_OPEN_TIMING or (
        terms.timing_policy_id != DAILY_NEXT_OPEN_TIMING
    ):
        _reject("TIMING_POLICY_BINDING_MISMATCH")
    if (
        partial is None
        or terms.fill_policy_id != PAPER_DAILY_OPEN_PARTIAL_FILL
        or partial.get("policy_id") != terms.fill_policy_id
    ):
        _reject("PARTIAL_FILL_POLICY_BINDING_MISMATCH")
    if (
        closeout is None
        or terms.simulation_closeout_policy_id != PAPER_DAILY_OPEN_CLOSEOUT
        or closeout.get("policy_id") != terms.simulation_closeout_policy_id
        or terms.reference_interval_seconds is not None
        or terms.settle_by is not None
    ):
        _reject("SIMULATION_CLOSEOUT_POLICY_BINDING_MISMATCH")
    if (
        allocation != DECLARED_CAPACITY_EVENT_ALLOCATION
        or terms.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION
    ):
        _reject("EVENT_ALLOCATION_POLICY_BINDING_MISMATCH")
    if terms.selected_closeout_policy_id is not _SIMULATION_CLOSEOUT_SELECTION_ABSENT:
        _reject("SIMULATION_CLOSEOUT_SELECTION_BINDING_MISMATCH")
    if any(
        value is not None
        for value in (
            terms.phase_evidence_contract_id,
            terms.phase_manifest_digest,
            terms.phase_order_contract_id,
            terms.phase_id,
        )
    ):
        _reject("PHASE_ORDER_TERMS_INVALID")

    try:
        session_start, freeze = daily_order_window(
            trading_days=trading_days,
            knowledge_cutoff=terms.knowledge_cutoff,
            decision_at=terms.decision_at,
            target_date=terms.target_date,
        )
        if (
            terms.market_session_start != session_start.isoformat()
            or terms.market_session_end != freeze.isoformat()
            or terms.expires_at is None
            or instant(terms.expires_at) != freeze
        ):
            _reject("DAILY_ORDER_WINDOW_INVALID")
    except DailyOrderFactsError:
        raise
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise DailyOrderFactsError("DAILY_ORDER_WINDOW_INVALID") from exc
    return session_start, freeze


def _validate_order(
    ledger_snapshot: dict,
    order_id: str,
) -> tuple[OrderTerms, object, tuple[str, ...], datetime]:
    account_id = ledger_snapshot.get("account_id")
    version = ledger_snapshot.get("version")
    if type(account_id) is not str or not account_id:
        _reject("LEDGER_ACCOUNT_BINDING_MISMATCH")
    if type(version) is bool or type(version) is not int or version < 0:
        _reject("LEDGER_VERSION_BINDING_MISMATCH")

    orders = ledger_snapshot.get("orders")
    if type(orders) is not dict:
        _reject("LEDGER_SNAPSHOT_INVALID")
    order = orders.get(order_id)
    if type(order) is not dict:
        _reject("ORDER_NOT_PENDING")
    if order.get("state") not in _PENDING_DAILY_STATES:
        _reject("ORDER_NOT_PENDING")
    if type(order.get("fill_progress")) is not dict:
        _reject("FILL_PROGRESS_INVALID")

    terms = _terms_from_order(order.get("terms"))
    if (
        terms.side not in {"BUY", "SELL"}
        or type(terms.quantity) is not int
        or terms.quantity <= 0
        or not all(
            (terms.instrument_id, terms.strategy_id, terms.calendar_id, terms.policy_id)
        )
    ):
        _reject("INVALID_ORDER")
    try:
        if canonical_instrument_identity(terms.instrument_id) != terms.instrument_id:
            _reject("INVALID_ORDER")
        if money(terms.limit_price) <= 0:
            _reject("INVALID_PRICE")
    except DailyOrderFactsError:
        raise
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise DailyOrderFactsError("INVALID_ORDER") from exc

    manifest, policy, manifest_digest = _bound_policy(ledger_snapshot, terms)
    if order.get("execution_policy_digest") != manifest_digest:
        _reject("EXECUTION_POLICY_DIGEST_MISMATCH")

    trading_days = _calendar_tuple(ledger_snapshot, terms)
    _, freeze = _daily_contracts(manifest, terms, trading_days)

    try:
        accepted_raw = order.get("accepted_at")
        freeze_raw = order.get("freeze_at")
        if type(accepted_raw) is not str or type(freeze_raw) is not str:
            _reject("ACCEPTANCE_TIME_UNVERIFIED")
        accepted_at = acceptance_market_time(terms, accepted_raw)
        order_freeze = instant(freeze_raw)
        cutoff = instant(terms.knowledge_cutoff)
        decision = instant(terms.decision_at)
    except DailyOrderFactsError:
        raise
    except LedgerError as exc:
        raise DailyOrderFactsError(_ledger_code(exc)) from exc
    except (TypeError, ValueError) as exc:
        raise DailyOrderFactsError("ACCEPTANCE_TIME_UNVERIFIED") from exc
    if (
        order_freeze != freeze
        or accepted_at >= freeze
        or cutoff > decision
        or decision > accepted_at
    ):
        _reject("ACCEPTANCE_TIME_UNVERIFIED")
    return terms, policy, trading_days, freeze


def resolve_daily_order_facts(
    *,
    ledger_snapshot: dict,
    order_id: str,
    source_snapshot,
    reading,
    market_cursor: str | None = None,
) -> dict | None:
    """Resolve one read-only daily fact without granting execution rights."""
    if type(ledger_snapshot) is not dict:
        _reject("LEDGER_SNAPSHOT_INVALID")
    if type(order_id) is not str or not order_id:
        _reject("ORDER_ID_INVALID")

    terms, policy, trading_days, freeze = _validate_order(
        ledger_snapshot,
        order_id,
    )
    trusted_reading = _validated_clock(reading)
    if trusted_reading.lower < instant(ledger_snapshot["orders"][order_id]["accepted_at"]):
        _reject("ACCEPTANCE_TIME_UNVERIFIED")

    if is_daily_replay_dual_time(terms.replay_clock_contract_id):
        if market_cursor is None:
            _reject("DAILY_REPLAY_MARKET_CURSOR_REQUIRED")
        try:
            cursor = instant(market_cursor)
        except (TypeError, ValueError, LedgerError) as exc:
            raise DailyOrderFactsError("DAILY_REPLAY_MARKET_CURSOR_INVALID") from exc
        if cursor < freeze:
            return None
    else:
        if trusted_reading.upper < freeze:
            return None
        if trusted_reading.lower < freeze <= trusted_reading.upper:
            return None

    if source_snapshot is None:
        return _status(
            terms=terms,
            policy=policy,
            reading=trusted_reading,
            kind="MISSING",
            code="DAILY_OPEN_SOURCE_EVIDENCE_MISSING",
        )

    try:
        bar = build_daily_open_bar(
            source_snapshot,
            instrument_id=terms.instrument_id,
            trading_day=terms.target_date,
            observed_at=trusted_reading,
        )
    except PaperDailyMarketDataError as exc:
        kind = "MISSING" if exc.code in _MISSING_BAR_CODES else "CONFLICT"
        return _status(
            terms=terms,
            policy=policy,
            reading=trusted_reading,
            kind=kind,
            code=exc.code,
        )

    try:
        return build_daily_open_event_evidence(
            bar=bar,
            terms=terms,
            policy=policy,
            trading_days=trading_days,
            observed_at=trusted_reading,
            market_cursor=market_cursor,
        )
    except DailyOpenEvidenceError as exc:
        return _status(
            terms=terms,
            policy=policy,
            reading=trusted_reading,
            kind="CONFLICT",
            code=exc.code,
        )


