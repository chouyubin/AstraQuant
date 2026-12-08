"""D011/D012 pure candidate-day selection for the existing daily NAV host.

This module only chooses dated days already evidenced by the original Ledger
snapshot or by the actual reading day.  It performs no NAV access, no source
lookup, no financial recomputation, and no final eligibility decision.
"""

from __future__ import annotations

from datetime import date, datetime
import hashlib
import json
import re

from aq_next.execution.daily_open_policy import daily_policy_from_manifest
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME
from aq_next.persistence.ledger import (
    ClockReading,
    DAILY_NEXT_OPEN_TIMING,
    INTRADAY_MARKET_EVENT_TIMING,
    SHANGHAI,
    canonical,
)


_DAILY_POLICY_IMPLEMENTATION = "paper-default-policy/10"
_DIGEST_RE = re.compile(r"[0-9a-f]{64}")
_ERROR_CODE_RE = re.compile(r"[A-Z][A-Z0-9_]{0,127}\Z")
_TIMING_DIGEST_REQUIRED = {
    DAILY_NEXT_OPEN_TIMING,
    INTRADAY_MARKET_EVENT_TIMING,
}


class DailyNavCandidatesError(ValueError):
    """Stable refusal code for candidate-day selection."""

    def __init__(self, code: str = "DAILY_NAV_CANDIDATES_ERROR") -> None:
        if type(code) is not str or _ERROR_CODE_RE.fullmatch(code) is None:
            code = "DAILY_NAV_CANDIDATES_ERROR"
        super().__init__(code)
        self.code = code


def _is_aware(value: object) -> bool:
    if type(value) is not datetime:
        return False
    try:
        return value.tzinfo is not None and value.utcoffset() is not None
    except (TypeError, ValueError):
        return False


def _date_text(value: object, *, code: str) -> str:
    if type(value) is not str:
        raise DailyNavCandidatesError(code)
    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise DailyNavCandidatesError(code) from exc
    if parsed.isoformat() != value:
        raise DailyNavCandidatesError(code)
    return value


def _validate_days(value: object, *, code: str) -> list[str]:
    if type(value) is not list or not value:
        raise DailyNavCandidatesError(code)
    days = [_date_text(day, code=code) for day in value]
    if tuple(sorted(set(days))) != tuple(days):
        raise DailyNavCandidatesError(code)
    return days


def _manifest_info(raw: object, *, code: str) -> tuple[dict, str]:
    if type(raw) is not str or not raw:
        raise DailyNavCandidatesError(code)
    try:
        manifest = json.loads(raw)
    except (TypeError, ValueError, json.JSONDecodeError) as exc:
        raise DailyNavCandidatesError(code) from exc
    if type(manifest) is not dict or canonical(manifest) != raw:
        raise DailyNavCandidatesError(code)
    return manifest, hashlib.sha256(raw.encode("utf-8")).hexdigest()


def _validated_clock(snapshot: dict, reading: object) -> ClockReading:
    if type(reading) is not ClockReading:
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")
    lower, upper = reading.lower, reading.upper
    if not _is_aware(lower) or not _is_aware(upper) or lower > upper:
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")
    try:
        local_lower = lower.astimezone(SHANGHAI)
        local_upper = upper.astimezone(SHANGHAI)
    except (TypeError, ValueError, OverflowError) as exc:
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED") from exc
    if local_lower.date() != local_upper.date():
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")
    origin = reading.origin
    if type(origin) is not str or not origin.strip():
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")
    if origin == "SYNTHETIC" and snapshot.get("origin") != "SYNTHETIC":
        raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")

    for field, bound in (("last_clock_lower", lower), ("last_clock_upper", upper)):
        if field not in snapshot:
            continue
        raw = snapshot[field]
        if type(raw) is not str:
            raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
        try:
            previous = datetime.fromisoformat(raw)
        except (TypeError, ValueError, OverflowError) as exc:
            raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID") from exc
        if not _is_aware(previous):
            raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
        if previous > bound:
            raise DailyNavCandidatesError("DAILY_NAV_CLOCK_UNTRUSTED")
    return reading


def daily_nav_candidate_days(
    ledger_snapshot: dict,
    *,
    policy: object,
    calendar_id: str,
    trading_days: tuple[str, ...],
    reading: object,
) -> tuple[str, ...]:
    """Return evidenced candidate days, newest first, for one bound Ledger.

    A day is retained only when its own 15:35 boundary has passed in the
    actual Shanghai reading day.  Orders contribute their original target
    dates regardless of terminal state; the original RiskOrderContext remains
    responsible for rejecting an unsettled baseline.
    """
    if type(ledger_snapshot) is not dict:
        raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
    snapshot = ledger_snapshot
    orders = snapshot.get("orders")
    policy_bindings = snapshot.get("policy_bindings")
    calendar_bindings = snapshot.get("calendar_bindings")
    origin = snapshot.get("origin")
    if (
        type(orders) is not dict
        or type(policy_bindings) is not dict
        or type(calendar_bindings) is not dict
        or type(origin) is not str
        or not origin
    ):
        raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
    if (
        snapshot.get("account_type") == "PAPER_CREDIT"
        and (len(policy_bindings) != 1 or len(calendar_bindings) != 1)
    ):
        raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")

    clock = _validated_clock(snapshot, reading)

    if type(policy) is not PaperDefaultPolicy:
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID")
    policy_id = getattr(policy, "policy_id", None)
    manifest_fn = getattr(policy, "manifest", None)
    if type(policy_id) is not str or not policy_id or not callable(manifest_fn):
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID")
    try:
        manifest = manifest_fn()
    except Exception as exc:  # the original policy owns its refusal details
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID") from exc
    if (
        type(manifest) is not dict
        or manifest.get("implementation") not in {_DAILY_POLICY_IMPLEMENTATION, "paper-default-policy/11"}
        or manifest.get("policy_id") != policy_id
    ):
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID")
    try:
        expected_manifest = canonical(manifest)
        held_exit = None
        if manifest["implementation"] == "paper-default-policy/11":
            from aq_next.execution.daily_held_exit import daily_held_exit_capability
            from aq_next.execution.paper_default_policy import paper_default_policy_from_manifest

            cold_policy = paper_default_policy_from_manifest(json.loads(expected_manifest))
            held_exit = daily_held_exit_capability(cold_policy.manifest())
        else:
            cold_policy = daily_policy_from_manifest(json.loads(expected_manifest))
        if canonical(cold_policy.manifest()) != expected_manifest:
            raise ValueError("daily policy cold projection changed")
    except (TypeError, ValueError) as exc:
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID") from exc
    if policy_bindings.get(policy_id) != expected_manifest:
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_BINDING_MISMATCH")
    daily_block = manifest.get("daily_open_simulation")
    providers = daily_block.get("source_provider_contract_ids") if type(daily_block) is dict else None
    if type(providers) is not list or not providers:
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_INVALID")
    from aq_next.persistence.ledger import _current_daily_fact_adapter_contract_ids

    if not set(providers) & set(_current_daily_fact_adapter_contract_ids()):
        # Reuse the original adapter owner's current fact; this selector never
        # issues source rights and a removed normalizer invalidates /10 here.
        raise DailyNavCandidatesError("DAILY_NAV_POLICY_SOURCE_UNAVAILABLE")

    if type(calendar_id) is not str or not calendar_id:
        raise DailyNavCandidatesError("DAILY_NAV_CALENDAR_INVALID")
    if type(trading_days) is not tuple:
        raise DailyNavCandidatesError("DAILY_NAV_CALENDAR_INVALID")
    days = _validate_days(list(trading_days), code="DAILY_NAV_CALENDAR_INVALID")
    if calendar_bindings.get(calendar_id) != days:
        raise DailyNavCandidatesError("DAILY_NAV_CALENDAR_BINDING_MISMATCH")
    if held_exit is not None and (
        held_exit["calendar_id"] != calendar_id
        or held_exit["calendar_digest"] != hashlib.sha256(canonical(days).encode("utf-8")).hexdigest()
    ):
        raise DailyNavCandidatesError("DAILY_NAV_CALENDAR_BINDING_MISMATCH")

    policy_digests: dict[str, str] = {}
    for bound_id, raw in policy_bindings.items():
        if type(bound_id) is not str or not bound_id:
            raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
        _manifest, digest = _manifest_info(raw, code="DAILY_NAV_SNAPSHOT_INVALID")
        policy_digests[bound_id] = digest
    for bound_calendar, bound_days in calendar_bindings.items():
        if type(bound_calendar) is not str or not bound_calendar:
            raise DailyNavCandidatesError("DAILY_NAV_SNAPSHOT_INVALID")
        _validate_days(bound_days, code="DAILY_NAV_SNAPSHOT_INVALID")

    candidates: set[str] = set()
    for order_id, order in orders.items():
        if type(order_id) is not str or not order_id or type(order) is not dict:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        if order.get("order_id") != order_id or order.get("state") is None:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        if type(order["state"]) is not str or not order["state"]:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        terms = order.get("terms")
        if type(terms) is not dict:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        bound_policy = terms.get("policy_id")
        bound_calendar = terms.get("calendar_id")
        target = terms.get("target_date")
        if (
            type(bound_policy) is not str or not bound_policy
            or type(bound_calendar) is not str or not bound_calendar
        ):
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        target = _date_text(target, code="DAILY_NAV_ORDER_INVALID")
        if bound_policy not in policy_digests or bound_calendar not in calendar_bindings:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_BINDING_MISMATCH")
        if target not in calendar_bindings[bound_calendar]:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_BINDING_MISMATCH")
        timing = terms.get("timing_policy_id", "TARGET_DAY_FIRST_EVENT_0915@1")
        if type(timing) is not str or not timing:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        digest = order.get("execution_policy_digest")
        if timing in _TIMING_DIGEST_REQUIRED and digest is None:
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_INVALID")
        if digest is not None and (
            type(digest) is not str
            or _DIGEST_RE.fullmatch(digest) is None
            or digest != policy_digests[bound_policy]
        ):
            raise DailyNavCandidatesError("DAILY_NAV_ORDER_BINDING_MISMATCH")
        if bound_policy == policy_id and bound_calendar == calendar_id:
            if held_exit is not None:
                from aq_next.execution.daily_held_exit import enforce_daily_held_exit_request

                try:
                    enforce_daily_held_exit_request(
                        cold_policy, instrument_id=terms.get("instrument_id"),
                        side=terms.get("side"), calendar_id=bound_calendar,
                    )
                except ValueError as exc:
                    raise DailyNavCandidatesError("DAILY_NAV_ORDER_BINDING_MISMATCH") from exc
            candidates.add(target)

    physical_day = clock.lower.astimezone(SHANGHAI).date()
    if physical_day.isoformat() in set(days):
        candidates.add(physical_day.isoformat())

    eligible = set()
    for day in candidates:
        parsed = date.fromisoformat(day)
        complete_at = datetime.combine(parsed, DAILY_COMPLETION_TIME, SHANGHAI)
        if complete_at <= clock.lower:
            eligible.add(day)
    return tuple(sorted(eligible, reverse=True))

