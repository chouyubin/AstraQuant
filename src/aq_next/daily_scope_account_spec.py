"""Account-observation data projection without selector or authority claims.

The caller must obtain both inputs from its original owners: ``root_spec``
from the original CONFIG/7 application and ``account_context`` from Main's
exact ``resolve_daily_scope_account_context`` selector, with ``schedule`` from
the original verified Scheduler mapping.  This module performs pure
consistency validation only; a caller-constructed context is never evidence
that the real account held book, calendar lineage or schedule was selected.
No lookup, latest-scope choice, Source use, readiness upgrade or execution
policy override happens here.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
from datetime import date, datetime
import re

from aq_next.daily_scope_account import DailyScopeAccountContext
from aq_next.daily_scope_lineage import DailyScopeVersion, _policy_rule_symbol_order
from aq_next.daily_scope_spec import (
    DailyScopeSpecError,
    _build_and_validate_bundle,
    _validate_future_binding,
    _source_ids,
    _static_schedule,
    _validate_policy_projection,
    _validate_root,
    _validate_root_scope,
)
from aq_next.data.paper_daily_risk_observation import _select_reference, _validate_calendar
from aq_next.execution.daily_data_time import daily_completion_datetime
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.paper_application import PaperApplicationSpec, _validate_spec
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import SHANGHAI, ClockReading


class DailyScopeAccountSpecError(ValueError):
    """Stable public refusal for an account-observation spec projection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


_ROOT_INVALID = "DAILY_SCOPE_ACCOUNT_SPEC_ROOT_INVALID"
_CONTEXT_INVALID = "DAILY_SCOPE_ACCOUNT_SPEC_CONTEXT_INVALID"
_POLICY_INVALID = "DAILY_SCOPE_ACCOUNT_SPEC_POLICY_INVALID"
_PROJECTION_INVALID = "DAILY_SCOPE_ACCOUNT_SPEC_PROJECTION_INVALID"

_INSTRUMENT_ID = re.compile(r"CN\.(SH|SZ|BJ)\.[0-9]{6}")
_READ_SYMBOL = re.compile(r"[0-9]{6}\.(SH|SZ|BJ)")
_SHA256 = re.compile(r"[0-9a-f]{64}")

_UNCHANGED_SPEC_FIELDS = (
    "mode",
    "account_id",
    "initial_cash",
    "strategy_version",
    "model_grant_id",
    "model_grant_version",
    "model_account_id",
    "model_name",
    "model_provider_id",
    "data_binding_id",
    "clock_binding_id",
    "exclude_symbols",
    "research_universe_max",
    "universe_mode",
    "research_mode",
    "catalog_binding",
    "research_interval_minutes",
    "market_observation_interval_seconds",
    "account_configuration_schema",
    "account_configuration_digest",
    "phase_execution_binding_json",
)


@dataclass(frozen=True)
class DailyScopeAccountSpecDraft:
    """Frozen account-observation record; every authority flag stays false."""

    spec: PaperApplicationSpec
    scope_id: str
    root_configuration_digest: str
    read_symbols: tuple[str, ...]
    observation_trading_day: str
    reference_trading_day: str
    closing: bool
    source_authority: bool = field(init=False, default=False)
    activation_authority: bool = field(init=False, default=False)
    execution_authority: bool = field(init=False, default=False)


def _refuse(code: str, detail: str = "") -> DailyScopeAccountSpecError:
    return DailyScopeAccountSpecError(code, detail)


def _translated(exc: Exception, code: str, detail: str) -> DailyScopeAccountSpecError:
    if isinstance(exc, DailyScopeAccountSpecError):
        return exc
    return _refuse(code, detail)


def _validated_root(root_spec: object) -> PaperApplicationSpec:
    try:
        return _validate_root(root_spec)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _ROOT_INVALID, "CONFIG/7 daily root") from exc


def _canonical_day(value: object, name: str) -> date:
    if type(value) is not str:
        raise _refuse(_CONTEXT_INVALID, name)
    try:
        parsed = date.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise _refuse(_CONTEXT_INVALID, name) from exc
    if parsed.isoformat() != value:
        raise _refuse(_CONTEXT_INVALID, name)
    return parsed


def _validate_reading(context: DailyScopeAccountContext) -> None:
    reading = context.reading
    if (
        type(reading) is not ClockReading
        or type(reading.origin) is not str
        or not reading.origin.strip()
        or type(reading.lower) is not datetime
        or type(reading.upper) is not datetime
        or reading.lower.tzinfo is None
        or reading.lower.utcoffset() is None
        or reading.upper.tzinfo is None
        or reading.upper.utcoffset() is None
        or reading.lower > reading.upper
    ):
        raise _refuse(_CONTEXT_INVALID, "observation clock")


def _validate_observation(context: DailyScopeAccountContext) -> None:
    _validate_reading(context)
    observation = _canonical_day(
        context.observation_trading_day, "observation trading day",
    )
    reference = _canonical_day(context.reference_trading_day, "reference trading day")
    if type(context.closing) is not bool:
        raise _refuse(_CONTEXT_INVALID, "closing flag")

    reading = context.reading
    if context.closing:
        if (
            observation != reference
            or observation.isoformat() not in context.scope.trading_days
            or daily_completion_datetime(observation, SHANGHAI) > reading.lower
        ):
            raise _refuse(_CONTEXT_INVALID, "late-day observation")
        return

    expected_observation = reading.lower.astimezone(SHANGHAI).date()
    if observation != expected_observation:
        raise _refuse(_CONTEXT_INVALID, "observation trading day")
    try:
        expected_reference, _valid_until = _select_reference(
            _validate_calendar(context.scope.trading_days), reading,
        )
    except Exception as exc:
        raise _refuse(_CONTEXT_INVALID, "reference trading day") from exc
    if reference.isoformat() != expected_reference:
        raise _refuse(_CONTEXT_INVALID, "reference trading day")


def _validate_held_reads(
    *, scope: DailyScopeVersion, context: DailyScopeAccountContext,
) -> None:
    held = context.held_instrument_ids
    read_symbols = context.read_symbols
    if type(held) is not tuple or type(read_symbols) is not tuple:
        raise _refuse(_CONTEXT_INVALID, "held read shape")
    if any(
        type(instrument) is not str
        or _INSTRUMENT_ID.fullmatch(instrument) is None
        for instrument in held
    ):
        raise _refuse(_CONTEXT_INVALID, "held instrument identity")
    if tuple(sorted(set(held))) != held:
        raise _refuse(_CONTEXT_INVALID, "held instrument ordering")
    if any(
        type(symbol) is not str or _READ_SYMBOL.fullmatch(symbol) is None
        for symbol in read_symbols
    ):
        raise _refuse(_CONTEXT_INVALID, "read symbol identity")
    if tuple(sorted(set(read_symbols))) != read_symbols:
        raise _refuse(_CONTEXT_INVALID, "read symbol ordering")

    held_reads = set()
    for instrument in held:
        _prefix, exchange, code = instrument.split(".")
        held_reads.add(f"{code}.{exchange}")
    expected = set(scope.symbols) | held_reads
    if set(read_symbols) != expected:
        raise _refuse(_CONTEXT_INVALID, "held read union")


def _validate_account_context(
    *, root_spec: PaperApplicationSpec, account_context: object,
    schedule: ScheduleManifest,
) -> DailyScopeAccountContext:
    if type(account_context) is not DailyScopeAccountContext:
        raise _refuse(_CONTEXT_INVALID, "context type")
    context = account_context
    if context.root_configuration_digest != root_spec.account_configuration_digest:
        raise _refuse(_CONTEXT_INVALID, "root configuration digest")

    scope = context.scope
    if type(scope) is not DailyScopeVersion or type(schedule) is not ScheduleManifest:
        raise _refuse(_CONTEXT_INVALID, "scope or schedule type")
    if type(scope.policy) is not PaperDefaultPolicy:
        raise _refuse(_CONTEXT_INVALID, "scope policy type")
    if scope.policy.manifest().get("implementation") != "paper-default-policy/10":
        raise _refuse(_CONTEXT_INVALID, "scope policy mode")
    try:
        expected_symbols = _policy_rule_symbol_order(scope.policy)
    except ValueError as exc:
        raise _refuse(_CONTEXT_INVALID, "scope symbols") from exc
    if type(scope.symbols) is not tuple or scope.symbols != expected_symbols:
        raise _refuse(_CONTEXT_INVALID, "scope symbols")
    try:
        schedule.validated()
    except Exception as exc:
        raise _refuse(_CONTEXT_INVALID, "schedule") from exc
    if (
        schedule.calendar_id != scope.calendar_id
        or schedule.trading_days != scope.trading_days
        or schedule.daily_scope_binding_json != scope.binding_json
    ):
        raise _refuse(_CONTEXT_INVALID, "schedule scope binding")

    if scope.binding_json is None:
        if schedule != root_spec.schedule:
            raise _refuse(_CONTEXT_INVALID, "root schedule selection")
        try:
            _validate_root_scope(root_spec=root_spec, scope=scope)
        except DailyScopeSpecError as exc:
            raise _translated(exc, _CONTEXT_INVALID, "root scope") from exc
    else:
        try:
            _validate_future_binding(
                root_spec=root_spec, scope=scope, schedule=schedule,
            )
        except DailyScopeSpecError as exc:
            raise _translated(exc, _CONTEXT_INVALID, "scope binding") from exc

    try:
        root_sources = _source_ids(root_spec.policy, _CONTEXT_INVALID)
        scope_sources = _source_ids(scope.policy, _CONTEXT_INVALID)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _CONTEXT_INVALID, "source identity") from exc
    if root_sources != scope_sources:
        raise _refuse(_CONTEXT_INVALID, "root policy source identity")

    if (
        type(context.ledger_version) is not int
        or context.ledger_version < 0
        or type(context.ledger_state_digest) is not str
        or _SHA256.fullmatch(context.ledger_state_digest) is None
        or type(context.scheduler_head) is not tuple
        or len(context.scheduler_head) != 2
        or type(context.scheduler_head[0]) is not int
        or context.scheduler_head[0] < 0
        or type(context.scheduler_head[1]) is not str
        or _SHA256.fullmatch(context.scheduler_head[1]) is None
    ):
        raise _refuse(_CONTEXT_INVALID, "owner observation identity")

    _validate_observation(context)
    _validate_held_reads(scope=scope, context=context)
    return context


def build_daily_scope_account_spec_draft(
    *,
    root_spec: PaperApplicationSpec,
    account_context: DailyScopeAccountContext,
    schedule: ScheduleManifest,
) -> DailyScopeAccountSpecDraft:
    """Project one already-selected account observation into data-only specs.

    Pure validation cannot prove a caller-constructed context: Main's exact
    original account selector must re-prove the held book, calendar lineage,
    source-use rights and verified Scheduler mapping before calling this
    builder.  The context selects only the scope it carries; no latest policy,
    execution-policy override or readiness/source authority is available.
    """
    root = _validated_root(root_spec)
    context = _validate_account_context(
        root_spec=root, account_context=account_context, schedule=schedule,
    )

    scope = context.scope
    try:
        policy = _validate_policy_projection(selected=scope.policy, supplied=None)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _POLICY_INVALID, "registered policy shape") from exc
    try:
        execution_bundle_json = _build_and_validate_bundle(
            policy=policy, scope=scope, schedule=schedule,
        )
    except DailyScopeSpecError as exc:
        raise _translated(
            exc, _PROJECTION_INVALID, "daily execution bundle",
        ) from exc

    try:
        projected = replace(
            root,
            policy=policy,
            symbols=scope.symbols,
            calendar_id=scope.calendar_id,
            calendar_days=scope.trading_days,
            schedule=schedule,
            execution_bundle_json=execution_bundle_json,
            real_data_ready=False,
            trusted_clock_ready=False,
            model_ready=False,
            paper_fill_ready=False,
        )
        _validate_spec(
            replace(projected, schedule=_static_schedule(schedule)),
            allow_config7_policy=True,
        )
        if (
            projected.real_data_ready is not False
            or projected.trusted_clock_ready is not False
            or projected.model_ready is not False
            or projected.paper_fill_ready is not False
        ):
            raise ValueError("readiness flags were not forced false")
        if any(
            getattr(projected, name) != getattr(root, name)
            for name in _UNCHANGED_SPEC_FIELDS
        ):
            raise ValueError("root identity or business universe mode changed")
        return DailyScopeAccountSpecDraft(
            spec=projected,
            scope_id=scope.scope_id,
            root_configuration_digest=root.account_configuration_digest,
            read_symbols=context.read_symbols,
            observation_trading_day=context.observation_trading_day,
            reference_trading_day=context.reference_trading_day,
            closing=context.closing,
        )
    except DailyScopeAccountSpecError:
        raise
    except Exception as exc:
        raise _refuse(_PROJECTION_INVALID, "spec projection") from exc


__all__ = [
    "DailyScopeAccountSpecDraft",
    "DailyScopeAccountSpecError",
    "build_daily_scope_account_spec_draft",
]