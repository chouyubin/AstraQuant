"""Data-only projection of one committed-order daily scope into a Paper spec.

The caller must obtain ``order_context`` from the original committed-order
selector and ``schedule`` from the original verified Scheduler mapping for that
same selected scope.  This module performs pure consistency validation only: a
caller-constructed context is never evidence of a real order receipt, Source
use, READY state or authority.  It never performs IO, archive/latest lookup,
order execution, model/data calls, or an execution-policy override.
"""
from __future__ import annotations

from dataclasses import dataclass, field, fields, replace
import hashlib
import json
import re

from aq_next.daily_scope_lineage import DailyScopeVersion, _policy_rule_symbol_order
from aq_next.daily_scope_order import DailyScopeOrderContext, _instrument_symbol
from aq_next.daily_scope_spec import (
    DailyScopeSpecError,
    _build_and_validate_bundle,
    _source_ids,
    _static_schedule,
    _validate_future_binding,
    _validate_policy_projection,
    _validate_root,
    _validate_root_scope,
)
from aq_next.execution.daily_held_exit import daily_held_exit_capability
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_manifest,
)
from aq_next.paper_account_config import _preset_policy_nonrisk_projection
from aq_next.paper_application import PaperApplicationSpec, _validate_spec
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import canonical


class DailyScopeOrderSpecError(ValueError):
    """Stable public refusal for a committed-order data-only spec projection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


_ROOT_INVALID = "DAILY_SCOPE_ORDER_SPEC_ROOT_INVALID"
_CONTEXT_INVALID = "DAILY_SCOPE_ORDER_SPEC_CONTEXT_INVALID"
_SCHEDULE_INVALID = "DAILY_SCOPE_ORDER_SPEC_SCHEDULE_INVALID"
_POLICY_INVALID = "DAILY_SCOPE_ORDER_SPEC_POLICY_INVALID"
_PROJECTION_INVALID = "DAILY_SCOPE_ORDER_SPEC_PROJECTION_INVALID"
_EXIT_BINDING_ID = re.compile(r"daily-held-exit-binding-[0-9a-f]{64}\Z")


_ALLOWED_SPEC_FIELDS = frozenset({
    "policy",
    "symbols",
    "calendar_id",
    "calendar_days",
    "schedule",
    "execution_bundle_json",
    "real_data_ready",
    "trusted_clock_ready",
    "model_ready",
    "paper_fill_ready",
})


@dataclass(frozen=True)
class DailyScopeOrderSpecDraft:
    """Frozen data-only record; none of its flags grant an authority."""

    spec: PaperApplicationSpec
    order_id: str
    scope_id: str
    execution_policy: PaperDefaultPolicy
    root_configuration_digest: str
    read_symbols: tuple[str, ...]
    source_authority: bool = field(init=False, default=False)
    activation_authority: bool = field(init=False, default=False)
    execution_authority: bool = field(init=False, default=False)


def _refuse(code: str, detail: str = "") -> DailyScopeOrderSpecError:
    return DailyScopeOrderSpecError(code, detail)


def _translated(exc: Exception, code: str, detail: str) -> DailyScopeOrderSpecError:
    if isinstance(exc, DailyScopeOrderSpecError):
        return exc
    return _refuse(code, detail)


def _validated_root(root_spec: object) -> PaperApplicationSpec:
    try:
        if (type(root_spec) is PaperApplicationSpec
                and root_spec.model_ready is root_spec.paper_fill_ready is True):
            # The committed-order reader validates the static CONFIG/7
            # bundle. Formal runtime publication changes these two flags,
            # but conveys no additional source rights to this data view.
            root_spec = replace(root_spec, model_ready=False, paper_fill_ready=False)
        return _validate_root(root_spec)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _ROOT_INVALID, "CONFIG/7 daily root") from exc


def _validate_schedule(
    *, root_spec: PaperApplicationSpec, scope: DailyScopeVersion,
    schedule: object,
) -> ScheduleManifest:
    if type(schedule) is not ScheduleManifest:
        raise _refuse(_SCHEDULE_INVALID, "schedule type")
    try:
        schedule.validated()
    except Exception as exc:
        raise _refuse(_SCHEDULE_INVALID, "schedule manifest") from exc
    if (
        schedule.calendar_id != scope.calendar_id
        or schedule.trading_days != scope.trading_days
        or schedule.daily_scope_binding_json != scope.binding_json
    ):
        raise _refuse(_SCHEDULE_INVALID, "scope schedule binding")

    if scope.binding_json is None:
        if schedule != root_spec.schedule:
            raise _refuse(_SCHEDULE_INVALID, "root schedule selection")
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
    return schedule


def _validate_context(
    *, root_spec: PaperApplicationSpec, order_context: object,
    schedule: object,
) -> DailyScopeOrderContext:
    if type(order_context) is not DailyScopeOrderContext:
        raise _refuse(_CONTEXT_INVALID, "context type")
    context = order_context
    if type(context.order_id) is not str or not context.order_id:
        raise _refuse(_CONTEXT_INVALID, "order identity")
    if context.root_configuration_digest != root_spec.account_configuration_digest:
        raise _refuse(_CONTEXT_INVALID, "root configuration digest")

    scope = context.scope
    if type(scope) is not DailyScopeVersion:
        raise _refuse(_CONTEXT_INVALID, "scope type")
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
    if (
        type(context.calendar_id) is not str
        or context.calendar_id != scope.calendar_id
        or type(context.trading_days) is not tuple
        or context.trading_days != scope.trading_days
    ):
        raise _refuse(_CONTEXT_INVALID, "order calendar")

    _validate_schedule(root_spec=root_spec, scope=scope, schedule=schedule)
    try:
        root_sources = _source_ids(root_spec.policy, _POLICY_INVALID)
        scope_sources = _source_ids(scope.policy, _POLICY_INVALID)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _POLICY_INVALID, "source identity") from exc
    if root_sources != scope_sources:
        raise _refuse(_POLICY_INVALID, "root policy source identity")

    execution_policy = context.execution_policy
    if type(execution_policy) is not PaperDefaultPolicy:
        raise _refuse(_POLICY_INVALID, "execution policy type")
    try:
        _validate_policy_projection(selected=scope.policy, supplied=None)
        execution_manifest = execution_policy.manifest()
        implementation = execution_manifest.get("implementation")
        if implementation == "paper-default-policy/10":
            if context.held_exit_binding_id is not None or context.read_symbols is not None:
                raise _refuse(_CONTEXT_INVALID, "ordinary order exit metadata")
            _validate_policy_projection(selected=execution_policy, supplied=None)
            if (
                _preset_policy_nonrisk_projection(execution_manifest)
                != _preset_policy_nonrisk_projection(scope.policy.manifest())
            ):
                raise _refuse(_POLICY_INVALID, "non-risk execution projection")
        elif implementation == "paper-default-policy/11":
            if (_EXIT_BINDING_ID.fullmatch(context.held_exit_binding_id or "") is None):
                raise _refuse(_CONTEXT_INVALID, "exit archive identity")
            exit_block = daily_held_exit_capability(execution_manifest)
            expected_calendar_digest = hashlib.sha256(
                canonical(list(context.trading_days)).encode("utf-8")
            ).hexdigest()
            expected_read_symbols = tuple(sorted(
                set(scope.symbols)
                | {_instrument_symbol(value) for value in exit_block["held_instrument_ids"]}
            ))
            if (
                exit_block["scope_id"] != scope.scope_id
                or exit_block["configuration_id"] != root_spec.account_configuration_digest
                or exit_block["calendar_id"] != context.calendar_id
                or exit_block["calendar_digest"] != expected_calendar_digest
                or context.calendar_id != scope.calendar_id
                or context.trading_days != scope.trading_days
                or type(context.read_symbols) is not tuple
                or context.read_symbols != expected_read_symbols
            ):
                raise _refuse(_CONTEXT_INVALID, "exit archive/scope/calendar linkage")
            parsed = paper_default_policy_from_manifest(
                json.loads(canonical(execution_manifest))
            )
            if (
                type(parsed) is not PaperDefaultPolicy
                or canonical(parsed.manifest()) != canonical(execution_manifest)
            ):
                raise _refuse(_POLICY_INVALID, "exit policy manifest roundtrip")
        else:
            raise _refuse(_POLICY_INVALID, "execution policy mode")
        execution_sources = _source_ids(execution_policy, _POLICY_INVALID)
    except DailyScopeSpecError as exc:
        raise _translated(exc, _POLICY_INVALID, "execution policy projection") from exc
    except DailyScopeOrderSpecError:
        raise
    except Exception as exc:
        raise _refuse(_POLICY_INVALID, "execution policy contract") from exc
    if execution_sources != root_sources:
        raise _refuse(_POLICY_INVALID, "execution policy source identity")
    return context


def _project_spec(
    *, root_spec: PaperApplicationSpec, context: DailyScopeOrderContext,
    schedule: ScheduleManifest,
) -> PaperApplicationSpec:
    scope = context.scope
    try:
        policy = _validate_policy_projection(selected=scope.policy, supplied=None)
        execution_bundle_json = _build_and_validate_bundle(
            policy=policy, scope=scope, schedule=schedule,
        )
        projected = replace(
            root_spec,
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
        if projected.policy is not scope.policy:
            raise ValueError("selected scope policy was not preserved")
        changed = {
            item.name
            for item in fields(projected)
            if getattr(projected, item.name) != getattr(root_spec, item.name)
        }
        if not changed <= _ALLOWED_SPEC_FIELDS:
            raise ValueError("root identity or business universe changed")
        return projected
    except DailyScopeOrderSpecError:
        raise
    except DailyScopeSpecError as exc:
        raise _translated(exc, _PROJECTION_INVALID, "daily execution bundle") from exc
    except Exception as exc:
        raise _refuse(_PROJECTION_INVALID, "spec projection") from exc


def build_daily_scope_order_spec_draft(
    *,
    root_spec: PaperApplicationSpec,
    order_context: DailyScopeOrderContext,
    schedule: ScheduleManifest,
) -> DailyScopeOrderSpecDraft:
    """Project one already-selected committed order into data-only specs.

    Main must re-prove the original order context and supply the original
    verified scope manifest before calling this builder.  The returned draft
    retains the exact frozen ``execution_policy`` separately while projecting
    the selected immutable scope policy for SOURCE DATA reads; it grants no
    Source, READY, admission, approval or execution authority.
    """
    root = _validated_root(root_spec)
    context = _validate_context(
        root_spec=root, order_context=order_context, schedule=schedule,
    )
    projected = _project_spec(
        root_spec=root, context=context, schedule=schedule,
    )
    scope = context.scope
    return DailyScopeOrderSpecDraft(
        spec=projected,
        order_id=context.order_id,
        scope_id=scope.scope_id,
        execution_policy=context.execution_policy,
        root_configuration_digest=root.account_configuration_digest,
        read_symbols=(
            scope.symbols
            if context.read_symbols is None
            else context.read_symbols
        ),
    )


__all__ = [
    "DailyScopeOrderSpecDraft",
    "DailyScopeOrderSpecError",
    "build_daily_scope_order_spec_draft",
]
