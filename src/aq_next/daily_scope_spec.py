"""Data-only projection of one selected daily scope into a Paper spec draft.

This module is deliberately not an assembled-root, Source, READY, activation
or execution path.  It validates an already-selected immutable task context,
projects only the selected daily scope data onto the original CONFIG/7 spec,
and returns a frozen record whose authority flags are all false.  The original
root spec and its canonical CONFIG/7 identity are never mutated.
"""
from __future__ import annotations

from dataclasses import dataclass, field, replace
import json

from aq_next.daily_scope_binding import parse_daily_scope_task_binding
from aq_next.daily_scope_lineage import DailyScopeVersion, root_daily_scope_version
from aq_next.daily_scope_task import DailyScopeTaskContext
from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_manifest,
)
from aq_next.paper_account_config import (
    _canonical,
    _preset_policy_nonrisk_projection,
)
from aq_next.paper_application import PaperApplicationSpec, _validate_spec
from aq_next.paper_daily_execution_bundle import (
    build_daily_execution_bundle,
    validate_daily_execution_bundle,
)
from aq_next.paper_profile import policy_binding_digest
from aq_next.paper_scheduler import ScheduleManifest
from aq_next.persistence.ledger import daily_open_capability


class DailyScopeSpecError(ValueError):
    """Stable public refusal for a data-only daily scope spec projection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


_ROOT_INVALID = "DAILY_SCOPE_SPEC_ROOT_INVALID"
_CONTEXT_INVALID = "DAILY_SCOPE_SPEC_CONTEXT_INVALID"
_POLICY_INVALID = "DAILY_SCOPE_SPEC_POLICY_INVALID"
_POLICY_NONRISK_CHANGE_REFUSED = "DAILY_SCOPE_SPEC_POLICY_NONRISK_CHANGE_REFUSED"
_PROJECTION_INVALID = "DAILY_SCOPE_SPEC_PROJECTION_INVALID"


@dataclass(frozen=True)
class DailyScopeSpecDraft:
    """Frozen data-only record; none of its flags grant an authority."""

    spec: PaperApplicationSpec
    scope_id: str
    task_key: str
    root_configuration_digest: str
    source_authority: bool = field(init=False, default=False)
    activation_authority: bool = field(init=False, default=False)
    execution_authority: bool = field(init=False, default=False)


def _refuse(code: str, detail: str = "") -> DailyScopeSpecError:
    return DailyScopeSpecError(code, detail)


def _static_schedule(schedule: ScheduleManifest) -> ScheduleManifest:
    """Return the original schedule body used by the static bundle parser.

    A bound schedule carries an extra declarative binding key that the
    original static bundle validator intentionally excludes.  The bound
    schedule itself is validated separately by ``ScheduleManifest.validated``
    and the original binding parser.
    """
    if schedule.daily_scope_binding_json is None:
        return schedule
    return replace(schedule, daily_scope_binding_json=None)


def _source_ids(policy: PaperDefaultPolicy, code: str) -> tuple[str, ...]:
    try:
        block = daily_open_capability(policy.manifest())
        if type(block) is not dict:
            raise ValueError("missing daily capability")
        ids = block.get("source_provider_contract_ids")
        if type(ids) is not list or not ids:
            raise ValueError("missing daily sources")
        return tuple(ids)
    except Exception as exc:
        raise _refuse(code, "source identity") from exc


def _validate_root(root_spec: object) -> PaperApplicationSpec:
    try:
        if type(root_spec) is not PaperApplicationSpec:
            raise TypeError("root spec type")
        _validate_spec(root_spec, allow_config7_policy=True)
        if (
            root_spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or type(root_spec.policy) is not PaperDefaultPolicy
            or root_spec.policy.manifest().get("implementation")
            != "paper-default-policy/10"
        ):
            raise ValueError("not original daily CONFIG/7")
        return root_spec
    except DailyScopeSpecError:
        raise
    except Exception as exc:
        raise _refuse(_ROOT_INVALID, "CONFIG/7 daily root") from exc


def _validate_root_scope(
    *, root_spec: PaperApplicationSpec, scope: DailyScopeVersion,
) -> None:
    expected = root_daily_scope_version(root_spec)
    try:
        if (
            scope.parent_scope_id is not None
            or scope.binding_json is not None
            or scope.scope_id != expected.scope_id
            or scope.universe_id != expected.universe_id
            or scope.calendar_id != expected.calendar_id
            or scope.trading_days != expected.trading_days
            or scope.symbols != expected.symbols
            or type(scope.policy) is not PaperDefaultPolicy
            or _canonical(scope.policy.manifest())
            != _canonical(expected.policy.manifest())
        ):
            raise ValueError("root scope mismatch")
    except Exception as exc:
        raise _refuse(_CONTEXT_INVALID, "root scope") from exc


def _validate_future_binding(
    *, root_spec: PaperApplicationSpec, scope: DailyScopeVersion,
    schedule: ScheduleManifest,
) -> None:
    encoded = scope.binding_json
    if type(encoded) is not str or schedule.daily_scope_binding_json != encoded:
        raise _refuse(_CONTEXT_INVALID, "scope binding presence")
    try:
        binding = parse_daily_scope_task_binding(encoded)
        if (
            binding["account_id"] != root_spec.account_id
            or binding["root_configuration_digest"]
            != root_spec.account_configuration_digest
            or binding["scope_id"] != scope.scope_id
            or binding["parent_scope_id"] != scope.parent_scope_id
            or binding["calendar_id"] != scope.calendar_id
            or binding["universe_id"] != scope.universe_id
            or binding["policy_id"] != scope.policy.policy_id
        ):
            raise ValueError("binding identity mismatch")
    except DailyScopeSpecError:
        raise
    except Exception as exc:
        raise _refuse(_CONTEXT_INVALID, "scope binding") from exc


def _validate_context(
    *, root_spec: PaperApplicationSpec, task_context: object,
) -> DailyScopeTaskContext:
    if type(task_context) is not DailyScopeTaskContext:
        raise _refuse(_CONTEXT_INVALID, "context type")
    if type(task_context.task_key) is not str or not task_context.task_key:
        raise _refuse(_CONTEXT_INVALID, "task key")
    if task_context.root_configuration_digest != root_spec.account_configuration_digest:
        raise _refuse(_CONTEXT_INVALID, "root configuration digest")

    scope = task_context.scope
    schedule = task_context.schedule
    if type(scope) is not DailyScopeVersion or type(schedule) is not ScheduleManifest:
        raise _refuse(_CONTEXT_INVALID, "scope or schedule type")
    if type(scope.policy) is not PaperDefaultPolicy:
        raise _refuse(_CONTEXT_INVALID, "scope policy type")
    if scope.policy.manifest().get("implementation") != "paper-default-policy/10":
        raise _refuse(_CONTEXT_INVALID, "scope policy mode")
    if type(scope.symbols) is not tuple or not scope.symbols:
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
        _validate_root_scope(root_spec=root_spec, scope=scope)
    else:
        _validate_future_binding(
            root_spec=root_spec, scope=scope, schedule=schedule,
        )

    root_sources = _source_ids(root_spec.policy, _CONTEXT_INVALID)
    scope_sources = _source_ids(scope.policy, _CONTEXT_INVALID)
    if root_sources != scope_sources:
        raise _refuse(_CONTEXT_INVALID, "root policy source identity")
    return task_context


def _validate_policy_projection(
    *, selected: PaperDefaultPolicy, supplied: PaperDefaultPolicy | None,
) -> PaperDefaultPolicy:
    if supplied is None:
        policy = selected
    else:
        if type(supplied) is not PaperDefaultPolicy:
            raise _refuse(_POLICY_INVALID, "policy type")
        if supplied.manifest().get("implementation") != "paper-default-policy/10":
            raise _refuse(_POLICY_INVALID, "policy mode")
        try:
            if (
                _preset_policy_nonrisk_projection(supplied.manifest())
                != _preset_policy_nonrisk_projection(selected.manifest())
            ):
                raise _refuse(
                    _POLICY_NONRISK_CHANGE_REFUSED,
                    "non-risk policy terms",
                )
        except DailyScopeSpecError:
            raise
        except Exception as exc:
            raise _refuse(_POLICY_INVALID, "policy projection") from exc
        policy = supplied

    try:
        parsed = paper_default_policy_from_manifest(
            json.loads(_canonical(policy.manifest()))
        )
        if (
            type(parsed) is not PaperDefaultPolicy
            or _canonical(parsed.manifest()) != _canonical(policy.manifest())
        ):
            raise ValueError("policy manifest roundtrip mismatch")
    except DailyScopeSpecError:
        raise
    except Exception as exc:
        raise _refuse(_POLICY_INVALID, "manifest roundtrip") from exc
    return policy


def _build_and_validate_bundle(
    *, policy: PaperDefaultPolicy, scope: DailyScopeVersion,
    schedule: ScheduleManifest,
) -> str:
    try:
        bundle = build_daily_execution_bundle(policy)
        validate_daily_execution_bundle(
            bundle,
            policy_id=policy.policy_id,
            policy_digest=policy_binding_digest(policy.manifest()),
            symbols=scope.symbols,
            schedule=_static_schedule(schedule).body(),
            selected_source_ids=_source_ids(policy, _PROJECTION_INVALID),
        )
        return _canonical(bundle)
    except DailyScopeSpecError:
        raise
    except Exception as exc:
        raise _refuse(_PROJECTION_INVALID, "daily execution bundle") from exc


def build_daily_scope_task_spec_draft(
    *,
    root_spec: PaperApplicationSpec,
    task_context: DailyScopeTaskContext,
    execution_policy: PaperDefaultPolicy | None = None,
) -> DailyScopeSpecDraft:
    """Project one already-selected historical scope into data-only specs.

    The caller's context is validated for internal consistency, but this
    builder does not certify a caller-constructed context: only Main's
    original selector, Source and preset gates can authorize its use.  The
    context selects the scope it already carries; this function never looks
    up or substitutes the latest scope.
    """
    root = _validate_root(root_spec)
    context = _validate_context(root_spec=root, task_context=task_context)
    scope = context.scope
    policy = _validate_policy_projection(
        selected=scope.policy, supplied=execution_policy,
    )
    execution_bundle_json = _build_and_validate_bundle(
        policy=policy, scope=scope, schedule=context.schedule,
    )

    try:
        projected = replace(
            root,
            policy=policy,
            symbols=scope.symbols,
            calendar_id=scope.calendar_id,
            calendar_days=scope.trading_days,
            schedule=context.schedule,
            execution_bundle_json=execution_bundle_json,
            real_data_ready=False,
            trusted_clock_ready=False,
            model_ready=False,
            paper_fill_ready=False,
        )
        # Validate the original static spec contract with only the declarative
        # schedule binding removed; the actual bound schedule was already
        # checked by its own original parser above.
        _validate_spec(
            replace(projected, schedule=_static_schedule(context.schedule)),
            allow_config7_policy=True,
        )
        if (
            projected.real_data_ready is not False
            or projected.trusted_clock_ready is not False
            or projected.model_ready is not False
            or projected.paper_fill_ready is not False
        ):
            raise ValueError("readiness flags were not forced false")
        return DailyScopeSpecDraft(
            spec=projected,
            scope_id=scope.scope_id,
            task_key=context.task_key,
            root_configuration_digest=root.account_configuration_digest,
        )
    except DailyScopeSpecError:
        raise
    except Exception as exc:
        raise _refuse(_PROJECTION_INVALID, "spec projection") from exc


__all__ = [
    "DailyScopeSpecDraft",
    "DailyScopeSpecError",
    "build_daily_scope_task_spec_draft",
]
