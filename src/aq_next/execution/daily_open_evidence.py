"""Bounded assembly of daily-open evidence DTOs for the existing Ledger/Policy.

This module only binds already-validated DailyOpenBar facts or a local
evidence-status observation to the original policy event contract.  It grants
no source, model, execution, or provider-publication authority and performs no
financial recomputation beyond reusing the original daily-open helpers.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
import hashlib
import re

from aq_next.execution.daily_open_policy import (
    daily_order_window,
    daily_policy_manifest,
)
from aq_next.execution.daily_open_simulation import (
    DailyOpenBar,
    daily_open_opportunity,
)
from aq_next.persistence.ledger import (
    DAILY_NEXT_OPEN_TIMING,
    PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
    PAPER_DAILY_OPEN_CLOSEOUT,
    PAPER_DAILY_VOLUME_PARTICIPATION,
    ClockReading,
    LedgerError,
    OrderTerms,
    canonical,
    canonical_instrument_identity,
    instant,
)


_EVENT_ORIGIN = "OBSERVED_FREE"
_EVENT_EXECUTION_MODE = "PAPER_SIMULATION"
_EVENT_DEFINITION = "PAPER_SIMULATED_DAILY_OPEN"
_STATUS_DEFINITION = "LOCAL_DAILY_EVIDENCE_STATUS"
_EVENT_LIQUIDITY_BASIS = "PAPER_SIMULATED_DAILY_OPEN"
_VOLUME_UNIT = "SHARE"
_FEE_RESOLUTION = "DETERMINED"

_ERROR_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,127}\Z")
_STATUS_CODE = re.compile(r"[A-Z][A-Z0-9_]{0,63}\Z")
_LOCAL_DAILY_STATUS_FIELDS = frozenset({
    "kind", "origin", "definition", "code", "instrument_id", "target_date",
    "policy_id", "timing_policy_id", "available_at", "execution_policy_digest",
})


class DailyOpenEvidenceError(ValueError):
    """Stable local refusal code for daily-open evidence assembly."""

    def __init__(self, code: str = "DAILY_OPEN_EVIDENCE_ERROR") -> None:
        if type(code) is not str or _ERROR_CODE.fullmatch(code) is None:
            code = "DAILY_OPEN_EVIDENCE_ERROR"
        super().__init__(code)
        self.code = code


def _wrap_error(exc: BaseException) -> DailyOpenEvidenceError:
    candidate = (
        getattr(exc, "code", None)
        if isinstance(exc, LedgerError)
        else str(exc)
    )
    if type(candidate) is not str or _ERROR_CODE.fullmatch(candidate) is None:
        candidate = "DAILY_OPEN_EVIDENCE_ERROR"
    return DailyOpenEvidenceError(candidate)


def _is_aware_datetime(value: object) -> bool:
    if type(value) is not datetime:
        return False
    try:
        return value.tzinfo is not None and value.utcoffset() is not None
    except (TypeError, ValueError):
        return False


def _validate_status_clock(observed_at: object) -> ClockReading:
    if type(observed_at) is not ClockReading:
        raise DailyOpenEvidenceError("OBSERVED_CLOCK_INVALID")
    lower = observed_at.lower
    upper = observed_at.upper
    origin = observed_at.origin
    if (
        not _is_aware_datetime(lower)
        or not _is_aware_datetime(upper)
        or lower > upper
        or type(origin) is not str
        or not origin.strip()
    ):
        raise DailyOpenEvidenceError("OBSERVED_CLOCK_INVALID")
    return observed_at


def _validate_target_date(value: object) -> str:
    if type(value) is not str:
        raise DailyOpenEvidenceError("TARGET_DATE_INVALID")
    try:
        parsed = date.fromisoformat(value)
    except ValueError as exc:
        raise DailyOpenEvidenceError("TARGET_DATE_INVALID") from exc
    if parsed.isoformat() != value:
        raise DailyOpenEvidenceError("TARGET_DATE_INVALID")
    return value


def _canonical_terms_instrument(terms: OrderTerms) -> str:
    try:
        return canonical_instrument_identity(terms.instrument_id)
    except (LedgerError, TypeError, ValueError) as exc:
        raise DailyOpenEvidenceError("INSTRUMENT_IDENTITY_INVALID") from exc


def _exact_cent_text(value: str) -> str:
    try:
        parsed = Decimal(value)
        quantized = parsed.quantize(Decimal("0.01"))
    except (TypeError, ValueError, ArithmeticError) as exc:
        raise DailyOpenEvidenceError("PRICE_NOT_EXACT_CENT") from exc
    if parsed != quantized:
        raise DailyOpenEvidenceError("PRICE_NOT_EXACT_CENT")
    return format(quantized, "f")


def _policy_block(policy: object) -> dict:
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy

    if type(policy) is PaperDefaultPolicy and policy.daily_held_exit_json is not None:
        # Keep the exact SELL-only manifest and digest. The ordinary /10
        # serializer intentionally refuses to downgrade an exit version.
        from aq_next.execution.daily_held_exit import daily_held_exit_capability

        manifest = policy.manifest()
        daily_held_exit_capability(manifest)
    else:
        manifest = daily_policy_manifest(policy)
    if type(manifest) is not dict:
        raise DailyOpenEvidenceError("PAPER_DAILY_POLICY_INVALID")
    block = manifest.get("daily_open_simulation")
    if type(block) is not dict:
        raise DailyOpenEvidenceError("PAPER_DAILY_POLICY_INVALID")
    return block


def _policy_digest(policy: object) -> str:
    return hashlib.sha256(canonical(policy.manifest()).encode("utf-8")).hexdigest()


def _is_local_daily_status_evidence(evidence) -> bool:
    """Recognize the exact nonfinancial producer envelope, not source authority."""
    if (type(evidence) is not dict or evidence.keys() != _LOCAL_DAILY_STATUS_FIELDS
            or any(type(key) is not str or type(value) is not str for key, value in evidence.items())
            or evidence["kind"] not in {"MISSING", "CONFLICT"}
            or evidence["origin"] != _EVENT_ORIGIN or evidence["definition"] != _STATUS_DEFINITION
            or evidence["timing_policy_id"] != DAILY_NEXT_OPEN_TIMING or not evidence["policy_id"]
            or _STATUS_CODE.fullmatch(evidence["code"]) is None
            or re.fullmatch(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}", evidence["instrument_id"]) is None
            or re.fullmatch(r"[0-9a-f]{64}", evidence["execution_policy_digest"]) is None
            or len(evidence["available_at"]) > 64):
        return False
    try:
        _validate_target_date(evidence["target_date"])
        return instant(evidence["available_at"]).isoformat() == evidence["available_at"]
    except (LedgerError, ValueError):
        return False


def build_daily_open_event_evidence(
    *,
    bar: DailyOpenBar,
    terms: OrderTerms,
    policy: object,
    trading_days: tuple[str, ...],
    observed_at: ClockReading,
    market_cursor: str | None = None,
) -> dict:
    """Assemble one observed daily-open EVENT DTO from the original helpers."""
    try:
        if type(bar) is not DailyOpenBar:
            raise DailyOpenEvidenceError("DAILY_OPEN_BAR_INVALID")
        if type(terms) is not OrderTerms:
            raise DailyOpenEvidenceError("ORDER_TERMS_INVALID")

        block = _policy_block(policy)
        if terms.policy_id != policy.policy_id:
            raise DailyOpenEvidenceError("TERMS_POLICY_MISMATCH")

        source_ids = block.get("source_provider_contract_ids")
        if (
            type(source_ids) not in (list, tuple)
            or bar.provider_contract_id not in source_ids
        ):
            raise DailyOpenEvidenceError("SOURCE_CONTRACT_MISMATCH")

        terms_instrument = _canonical_terms_instrument(terms)
        if terms_instrument != bar.instrument_id:
            raise DailyOpenEvidenceError("INSTRUMENT_MISMATCH")

        start, _opening = daily_order_window(
            trading_days=trading_days,
            knowledge_cutoff=terms.knowledge_cutoff,
            decision_at=terms.decision_at,
            target_date=terms.target_date,
        )
        research_day = start.date().isoformat()

        facts = daily_open_opportunity(
            bar,
            research_day=research_day,
            target_day=terms.target_date,
            trading_days=trading_days,
            side=terms.side,
            limit_price=terms.limit_price,
            participation_rate=policy.participation_rate,
            consumed_quantity=0,
            observed_at=observed_at,
        )

        evidence = {
            "kind": "EVENT",
            "origin": _EVENT_ORIGIN,
            "execution_mode": _EVENT_EXECUTION_MODE,
            "definition": _EVENT_DEFINITION,
            "liquidity_basis": _EVENT_LIQUIDITY_BASIS,
            "price_basis": "RAW",
            "instrument_id": bar.instrument_id,
            "target_date": bar.trading_day,
            "policy_id": policy.policy_id,
            "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
            "source_evidence_contract_id": PAPER_DAILY_BAR_SOURCE_CONTRACT_ID,
            "source_provider_contract_id": bar.provider_contract_id,
            "source_volume_unit": _VOLUME_UNIT,
            "simulation_capacity_policy_id": PAPER_DAILY_VOLUME_PARTICIPATION,
            "simulation_closeout_policy_id": PAPER_DAILY_OPEN_CLOSEOUT,
            "participation_rate": policy.participation_rate,
            "simulation_quantity": facts["total_capacity"],
            "occurred_at": facts["effective_at"].isoformat(),
            "available_at": bar.received_at.isoformat(),
            "price": _exact_cent_text(bar.open),
            "fee_resolution": _FEE_RESOLUTION,
            "daily_bar": bar.as_dict(),
            "execution_policy_digest": _policy_digest(policy),
        }
        from aq_next.execution.daily_replay_time import validate_confirmation_time
        cursor = validate_confirmation_time(
            terms, market_cursor, available_at=evidence["available_at"], wall_lower=observed_at.lower,
        )
        if cursor is not None:
            evidence["replay_confirmation_at"] = cursor.isoformat()
        policy.validate_event(terms, evidence)
        return evidence
    except DailyOpenEvidenceError:
        raise
    except (LedgerError, ValueError) as exc:
        raise _wrap_error(exc) from exc


def build_daily_open_status_evidence(
    *,
    terms: OrderTerms,
    policy: object,
    observed_at: ClockReading,
    kind: str = "MISSING",
    code: str,
) -> dict:
    """Assemble a local MISSING/CONFLICT status DTO without market facts."""
    try:
        if type(terms) is not OrderTerms:
            raise DailyOpenEvidenceError("ORDER_TERMS_INVALID")
        if type(kind) is not str or kind not in {"MISSING", "CONFLICT"}:
            raise DailyOpenEvidenceError("STATUS_KIND_INVALID")
        if type(code) is not str or _STATUS_CODE.fullmatch(code) is None:
            raise DailyOpenEvidenceError("STATUS_CODE_INVALID")
        clock = _validate_status_clock(observed_at)

        _policy_block(policy)
        if terms.policy_id != policy.policy_id:
            raise DailyOpenEvidenceError("TERMS_POLICY_MISMATCH")
        if terms.timing_policy_id != DAILY_NEXT_OPEN_TIMING:
            raise DailyOpenEvidenceError("TERMS_TIMING_MISMATCH")

        instrument_id = _canonical_terms_instrument(terms)
        target_date = _validate_target_date(terms.target_date)

        evidence = {
            "kind": kind,
            "origin": _EVENT_ORIGIN,
            "definition": _STATUS_DEFINITION,
            "code": code,
            "instrument_id": instrument_id,
            "target_date": target_date,
            "policy_id": policy.policy_id,
            "timing_policy_id": DAILY_NEXT_OPEN_TIMING,
            "available_at": clock.lower.isoformat(),
            "execution_policy_digest": _policy_digest(policy),
        }
        policy.validate_event(terms, evidence)
        return evidence
    except DailyOpenEvidenceError:
        raise
    except (LedgerError, ValueError) as exc:
        raise _wrap_error(exc) from exc
