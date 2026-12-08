"""Prepare D032 versions during an original consumed-task callback only.

Registration uses the existing App/Session control path before task Source
qualification. Neither registration nor an archive authorizes an order.
"""
from __future__ import annotations

import hashlib
from dataclasses import dataclass


EXIT_BIND_COMMAND_PREFIX = "daily-held-exit-bind-"


class DailyScopeExitPreparationError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyHeldExitVersionDraft:
    """Inert deterministic contract data; no registration or Source rights."""

    policy: object
    origin_order_ids: tuple[str, ...]


def build_daily_held_exit_version_drafts(*, root_spec, held_context, current_risk_policy):
    """Group only identical projected contracts, retaining every origin."""
    from aq_next.daily_scope_exit import DailyScopeHeldExitContext
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_application import PaperApplicationSpec

    if (type(root_spec) is not PaperApplicationSpec
            or type(held_context) is not DailyScopeHeldExitContext
            or type(current_risk_policy) is not PaperDefaultPolicy
            or held_context.account_context.root_configuration_digest
                != root_spec.account_configuration_digest):
        raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_OWNER_INVALID")
    return build_daily_held_exit_version_drafts_from_lots(
        root_spec=root_spec, scope=held_context.account_context.scope,
        lots=held_context.lots, current_risk_policy=current_risk_policy,
    )


def build_daily_held_exit_version_drafts_from_lots(*, root_spec, scope, lots, current_risk_policy):
    """Pure draft computation from separately proved frozen lots and scope.

    Cold Session proof uses this entry without manufacturing a clock reading
    or a continuous-observation context for historical identity facts.
    """
    from aq_next.daily_scope_exit import DailyScopeHeldExitLot
    from aq_next.daily_scope_lineage import DailyScopeVersion
    from aq_next.execution.daily_held_exit import build_daily_held_exit_policy
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_application import PaperApplicationSpec
    from aq_next.persistence.ledger import canonical

    if (type(root_spec) is not PaperApplicationSpec or type(scope) is not DailyScopeVersion
            or type(lots) is not tuple or any(type(lot) is not DailyScopeHeldExitLot for lot in lots)
            or type(current_risk_policy) is not PaperDefaultPolicy):
        raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_OWNER_INVALID")
    all_instruments = tuple(sorted({lot.instrument_id for lot in lots}))
    if not all_instruments:
        return ()
    calendar_digest = hashlib.sha256(canonical(list(scope.trading_days)).encode("utf-8")).hexdigest()

    def project(original, instruments, policy_id):
        return build_daily_held_exit_policy(
            original_daily_policy=original, current_risk_policy=current_risk_policy,
            held_instrument_ids=instruments, policy_id=policy_id,
            calendar_id=scope.calendar_id, calendar_digest=calendar_digest,
            scope_id=scope.scope_id, configuration_id=root_spec.account_configuration_digest,
        )

    groups = {}
    for lot in lots:
        original = lot.order_context.execution_policy
        # Compare actual projected execution/fee/quantity contracts under the
        # same approved current risk and identity set. Historical risk-only
        # differences do not invent incompatible financial contracts.
        projection = project(original, all_instruments, "daily-held-exit-contract-projection")
        key = canonical(projection.manifest())
        group = groups.setdefault(key, {"policy": original, "instruments": set(), "origins": set()})
        group["instruments"].add(lot.instrument_id)
        group["origins"].add(lot.originating_order_id)
    seen = set()
    for group in groups.values():
        if seen & group["instruments"]:
            raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED")
        seen.update(group["instruments"])
    result = []
    for key, group in sorted(groups.items()):
        origins = tuple(sorted(group["origins"]))
        instruments = tuple(sorted(group["instruments"]))
        identity = hashlib.sha256(canonical({
            "configuration_digest": root_spec.account_configuration_digest,
            "scope_id": scope.scope_id, "original_contract_projection": key,
            "risk_policy": current_risk_policy.manifest(), "origin_order_ids": origins,
            "held_instrument_ids": instruments,
        }).encode("utf-8")).hexdigest()
        result.append(DailyHeldExitVersionDraft(
            policy=project(group["policy"], instruments, "daily-held-exit-" + identity),
            origin_order_ids=origins,
        ))
    return tuple(result)


def prepare_daily_held_exit_versions_for_task(
    application, *, task, draft, current_risk_policy,
):
    """Archive and bind exact per-acquisition-contract versions, never READY."""
    from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy, _register_and_bind
    from aq_next.daily_scope_exit import resolve_daily_scope_held_exit_contexts
    from aq_next.daily_scope_exit_archive import archive_daily_held_exit_binding
    from aq_next.daily_scope_spec import DailyScopeSpecDraft
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_account_config import _preset_policy_risk_terms
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_scheduler import ScheduledPaperResearch
    from aq_next.persistence.ledger import canonical
    from aq_next.runtime import _validate_preset_activation_binding

    if (type(application) is not PaperApplication
            or type(task) is not ScheduledPaperResearch
            or type(draft) is not DailyScopeSpecDraft
            or type(current_risk_policy) is not PaperDefaultPolicy
            or task.preset_activation_binding is None):
        raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_OWNER_INVALID")
    ledger = application._runtime._ledger
    scheduler = application._scheduler
    root = application._spec
    store = application._runtime._snapshot_store
    with application._control_serialization_lock, application._lock, application._profile_lease.operation():
        with scheduler._lock, scheduler._profile_lock:
            # A caller-supplied task/draft/policy is not approval. Re-enter the
            # actual durable callback and original consumed-preset owners.
            application._assert_daily_scope_callback_current(task=task, draft=draft)
            activation = _validate_preset_activation_binding(
                task.preset_activation_binding, task_key=task.task_key,
            )
            application._assert_preset_activation_current(activation)
            projection = application._resolve_preset_configuration(activation)
            approved = PaperApplication._resolve_preset_execution_spec(
                application, task, activation, projection,
            )
            account_context = PaperApplication._resolve_daily_scope_account_context(application)
            held = resolve_daily_scope_held_exit_contexts(
                ledger=ledger, scheduler=scheduler, snapshot_store=store,
                root_spec=root, reading=account_context.reading,
            )
            if (held.account_context != account_context
                    or account_context.scope.scope_id != draft.scope_id
                    or account_context.closing):
                raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_SCOPE_CHANGED")
            scope = account_context.scope
            expected = scope.policy
            if (_preset_policy_risk_terms(approved.policy.manifest())
                    != _preset_policy_risk_terms(expected.manifest())):
                expected = _rebuild_daily_scope_risk_policy(
                    scope, approved.policy, root_policy=root.policy,
                )
            risk = ledger.policies.get(expected.policy_id)
            state = ledger.snapshot()
            if (type(risk) is not PaperDefaultPolicy
                    or canonical(risk.manifest()) != canonical(expected.manifest())
                    or canonical(risk.manifest()) != canonical(current_risk_policy.manifest())
                    or state["policy_bindings"].get(risk.policy_id) != canonical(risk.manifest())
                    or state["calendar_bindings"].get(scope.calendar_id) != list(scope.trading_days)):
                raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_RISK_UNBOUND")
            if not held.lots:
                return ()

            drafts = build_daily_held_exit_version_drafts(
                root_spec=root, held_context=held, current_risk_policy=risk,
            )

            before = ledger.snapshot()
            head = scheduler._read_verified()["head"]
            if (before["version"] != held.ledger_version
                    or hashlib.sha256(canonical(before).encode("utf-8")).hexdigest() != held.ledger_state_digest
                    or head != held.scheduler_head):
                raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_SCOPE_CHANGED")
            bindings = []
            for version in drafts:
                policy, origins = version.policy, version.origin_order_ids
                binding = archive_daily_held_exit_binding(
                    store, account_id=root.account_id,
                    configuration_digest=root.account_configuration_digest,
                    scope_id=scope.scope_id, origin_order_ids=origins,
                    execution_policy=policy, trading_days=scope.trading_days,
                )
                command_key = EXIT_BIND_COMMAND_PREFIX + binding.binding_id.removeprefix("daily-held-exit-binding-")
                existing = ledger.snapshot()["policy_bindings"].get(policy.policy_id)
                if existing is not None:
                    receipt = ledger.command_receipt(command_key)
                    if receipt.get("status") != "COMMITTED" or existing != canonical(policy.manifest()):
                        raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_BIND_MISMATCH")
                _register_and_bind(
                    ledger, policy, scope.calendar_id, scope.trading_days,
                    command_key=command_key, application=application,
                )
                receipt = ledger.command_receipt(command_key)
                session_receipt = application._runtime._session_store.load_control_receipt(
                    action="BIND_EXECUTION_POLICY", control_key=command_key,
                )
                if receipt.get("status") != "COMMITTED" or session_receipt is None:
                    raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_BIND_MISMATCH")
                bindings.append(binding)
            after = ledger.snapshot()
            if (application._spec is not root or scheduler._read_verified()["head"] != head
                    or any(canonical(after[field]) != canonical(before[field])
                           for field in before.keys() - {"version", "policy_bindings", "calendar_bindings"})):
                raise DailyScopeExitPreparationError("DAILY_HELD_EXIT_PREPARATION_STATE_CHANGED")
            application._assert_daily_scope_callback_current(task=task, draft=draft)
            return tuple(bindings)
