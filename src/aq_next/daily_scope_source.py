"""Task-local data selection on the original daily market owner.

This view never grants SOURCE use, model access, readiness or execution. The
separate data.daily_scope_source module owns live proposal pins; a cold task
view cannot recreate such a pin or replace the audited source-rights factory.
"""
from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field, replace
import hashlib
import json
import os
import re
from threading import get_ident, local

from aq_next.daily_scope_spec import build_daily_scope_task_spec_draft
from aq_next.paper_application import PaperApplication
from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.paper_scheduler import PaperScheduler, ScheduledPaperResearch
from aq_next.persistence.ledger import LedgerError, canonical, canonical_instrument_identity
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.runtime import ApplicationRuntime
from aq_next.data.configured_daily_paper import ConfiguredDailyPaperFactory
from aq_next.data.paper_market_data import ObservedPaperMarketData


_SELECTIONS = local()
_MANUAL_RIGHTS_RESOURCE_SCOPE = ContextVar("aqn_manual_rights_resource_scope", default=None)
_MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE = ContextVar(
    "aqn_manual_source_local_validation_scope", default=None,
)
_MANUAL_SOURCE_LOCAL_VALIDATION_ISSUER = object()
_ISSUER = object()
_APP_SELECTOR = PaperApplication._resolve_daily_scope_task_context
_ACCOUNT_SELECTOR = PaperApplication._resolve_daily_scope_account_context
_ORDER_SELECTOR = PaperApplication._resolve_daily_scope_order_context
_ORDER_SCHEDULER_READ = PaperScheduler._read_verified
_APP_RUNTIME_QUALIFIED = PaperApplication._assert_runtime_qualified
_APP_MANUAL_ADMISSION = PaperApplication._assert_manual_order_admission
_APP_PRESET_CONTEXT = PaperApplication._manual_order_preset_context
_ROOT_BINDING = _RuntimeQualificationOwner._daily_execution_consumers_binding
_FACTORY_CURRENT = ConfiguredDailyPaperFactory.assert_current
_SOURCE_ISSUE = ObservedPaperMarketData.issue_qualification_source_rights
_SOURCE_REVALIDATE = ObservedPaperMarketData.revalidate_qualification_source_rights
_MANUAL_RESOURCE_SCOPE_DIGEST = PaperRuntimeResources.daily_manual_resources_scope_digest


class DailyScopeSourceViewError(ValueError):
    def __init__(self, code):
        self.code = code
        super().__init__(code)


def _reject(code="PAPER_DAILY_SCOPE_SOURCE_VIEW_NOT_CURRENT"):
    raise DailyScopeSourceViewError(code)


def _same_root_data(left, right):
    return (
        type(left) is type(right) and left.policy is right.policy
        and replace(
            left, model_ready=right.model_ready, real_data_ready=right.real_data_ready,
            trusted_clock_ready=right.trusted_clock_ready, paper_fill_ready=right.paper_fill_ready,
        ) == right
    )


def _owner_graph(owner, resources, application):
    if (type(owner) is not ObservedPaperMarketData
            or type(resources) is not PaperRuntimeResources
            or type(application) is not PaperApplication):
        _reject()
    runtime = application._runtime
    scheduler = application._scheduler
    lease = application._profile_lease
    if (type(runtime) is not ApplicationRuntime
            or type(scheduler) is not PaperScheduler
            or type(lease) is not ProfileLease
            or runtime.profile_lease is not lease
            or scheduler._profile_lease is not lease
            or runtime._emergency_control_owner is not scheduler
            or owner._runtime is not runtime
            or runtime._daily_research_spec is not application._spec
            or application._runtime_qualification_resources is not resources
            or application._closed or application._closing):
        _reject()
    lease.assert_owner()
    qualification = PaperRuntimeResources._issued_runtime_qualification_owner(resources)
    if (type(qualification) is not _RuntimeQualificationOwner
            or qualification._retired
            or _RuntimeQualificationOwner._daily_execution_consumers_binding is not _ROOT_BINDING):
        _reject()
    _quote, checked = _ROOT_BINDING(
        qualification, resources=resources, application=application,
        profile_lease=lease, execution_policy=application._spec.policy,
    )
    if checked is not owner or len(owner._provider_factories) != 1:
        _reject()
    factory = owner._provider_factories[0]
    if (type(factory) is not ConfiguredDailyPaperFactory
            or factory._profile_lease is not lease
            or ConfiguredDailyPaperFactory.assert_current is not _FACTORY_CURRENT
            or getattr(factory.assert_current, "__func__", None) is not _FACTORY_CURRENT):
        _reject()
    _FACTORY_CURRENT(factory)
    return factory, qualification, lease


def _selected_binding(application, spec):
    ledger = application._runtime._ledger
    state = ledger.snapshot()
    if (ledger.policies.get(spec.policy.policy_id) is not spec.policy
            or state.get("policy_bindings", {}).get(spec.policy.policy_id)
            != canonical(spec.policy.manifest())
            or tuple(ledger.calendars.get(spec.calendar_id, ())) != spec.calendar_days
            or state.get("calendar_bindings", {}).get(spec.calendar_id) != list(spec.calendar_days)
            or state.get("account_id") != spec.account_id
            or any((spec.model_ready, spec.real_data_ready,
                    spec.trusted_clock_ready, spec.paper_fill_ready))):
        _reject()


def _root_owners(owner, resources, application, task):
    factory, qualification, lease = _owner_graph(owner, resources, application)
    selector = getattr(application._runtime, "_daily_scope_task_validator", None)
    app_selector = getattr(application, "_resolve_daily_scope_task_context", None)
    if (qualification._revoked or type(task) is not ScheduledPaperResearch
            or getattr(selector, "__self__", None) is not application
            or getattr(selector, "__func__", None) is not _APP_SELECTOR
            or getattr(app_selector, "__self__", None) is not application
            or getattr(app_selector, "__func__", None) is not _APP_SELECTOR
            or PaperApplication._resolve_daily_scope_task_context is not _APP_SELECTOR):
        _reject()
    # Call only the verified original selector, never an attached callback.
    context = _APP_SELECTOR(application, task)
    draft = build_daily_scope_task_spec_draft(
        root_spec=application._spec, task_context=context,
    )
    spec = draft.spec
    if (draft.task_key != task.task_key
            or draft.root_configuration_digest != application._spec.account_configuration_digest):
        _reject()
    _selected_binding(application, spec)
    from aq_next.daily_scope_research_reads import (
        resolve_daily_scope_research_read_context,
    )

    read_context = resolve_daily_scope_research_read_context(
        scheduler=application._scheduler,
        ledger=application._runtime._ledger,
        snapshot_store=application._runtime._snapshot_store,
        root_spec=application._spec,
        task=task,
    )
    if (read_context.task_key != context.task_key
            or read_context.scope_id != context.scope.scope_id
            or read_context.business_symbols != spec.symbols
            or read_context.daily_scope_binding_json != task.daily_scope_binding_json):
        _reject()
    return spec, factory, qualification, lease, read_context


def _account_owners(owner, resources, application, *, reading=None, trading_day=None):
    from aq_next.daily_scope_account_spec import build_daily_scope_account_spec_draft

    factory, qualification, lease = _owner_graph(owner, resources, application)
    selector = getattr(application, "_resolve_daily_scope_account_context", None)
    if (getattr(selector, "__self__", None) is not application
            or getattr(selector, "__func__", None) is not _ACCOUNT_SELECTOR
            or PaperApplication._resolve_daily_scope_account_context is not _ACCOUNT_SELECTOR):
        _reject()
    context = _ACCOUNT_SELECTOR(application, reading=reading, trading_day=trading_day)
    draft = build_daily_scope_account_spec_draft(
        root_spec=application._spec, account_context=context, schedule=context.schedule,
    )
    _selected_binding(application, draft.spec)
    if (draft.scope_id != context.scope.scope_id
            or draft.root_configuration_digest != application._spec.account_configuration_digest
            or draft.read_symbols != context.read_symbols):
        _reject()
    return draft.spec, factory, qualification, lease, context


def _manual_account_selection(application, *, reading=None):
    from aq_next.daily_scope_account_spec import build_daily_scope_account_spec_draft

    selector = getattr(application, "_resolve_daily_scope_account_context", None)
    if (getattr(selector, "__self__", None) is not application
            or getattr(selector, "__func__", None) is not _ACCOUNT_SELECTOR
            or PaperApplication._resolve_daily_scope_account_context is not _ACCOUNT_SELECTOR):
        _reject()
    context = _ACCOUNT_SELECTOR(application, reading=reading, trading_day=None)
    draft = build_daily_scope_account_spec_draft(
        root_spec=application._spec, account_context=context, schedule=context.schedule,
    )
    _selected_binding(application, draft.spec)
    if (draft.scope_id != context.scope.scope_id
            or draft.root_configuration_digest != application._spec.account_configuration_digest
            or draft.read_symbols != context.read_symbols
            or draft.source_authority is not False
            or draft.activation_authority is not False
            or draft.execution_authority is not False):
        _reject()
    return draft.spec, context


def _assert_manual_root_qualification(
    owner, resources, application, qualification, lease, *, view=None,
    manual_scope_fence=None,
):
    """Revalidate the original new-work gate against the saved Root view."""
    from aq_next.paper_runtime_qualification import PaperRuntimeQualifiedCapability

    entry = getattr(_SELECTIONS, "entry", None)
    if view is None:
        if entry is not None:
            _reject()
    elif (type(entry) is not tuple or len(entry) != 2
          or entry[0] is not owner or entry[1] is not view):
        _reject()
    if manual_scope_fence is not None and (
            view is None
            or getattr(manual_scope_fence, "view", None) is not view
            or getattr(manual_scope_fence, "active", None) is not True
            or getattr(manual_scope_fence, "application", None) is not application
            or getattr(manual_scope_fence, "resources", None) is not resources
            or getattr(manual_scope_fence, "profile_lease", None) is not lease):
        _reject()
    if application._uses_personal_research_tasks():
        method = getattr(application, "_assert_manual_order_admission", None)
        if (PaperApplication._assert_manual_order_admission is not _APP_MANUAL_ADMISSION
                or getattr(method, "__self__", None) is not application
                or getattr(method, "__func__", None) is not _APP_MANUAL_ADMISSION
                or application._runtime_qualification_resources is not resources
                or application._profile_lease is not lease):
            _reject()
        # The original manual owner validates local control/policy/clock facts,
        # without MODEL, NEWS, a task permit or global readiness publication.
        if _APP_MANUAL_ADMISSION(
                application, _manual_scope_fence=manual_scope_fence) is not qualification:
            _reject()
        return
    capability = getattr(application, "_runtime_qualified_capability", None)
    if (PaperApplication._assert_runtime_qualified is not _APP_RUNTIME_QUALIFIED
            or getattr(application, "_assert_runtime_qualified", None) is None
            or getattr(application._assert_runtime_qualified, "__self__", None) is not application
            or getattr(application._assert_runtime_qualified, "__func__", None) is not _APP_RUNTIME_QUALIFIED
            or type(capability) is not PaperRuntimeQualifiedCapability
            or qualification._retired or qualification._revoked
            or qualification._published is not capability
            or capability._generation != qualification._generation
            or application._runtime_qualification_resources is not resources
            or application._profile_lease is not lease):
        _reject()
    if view is not None:
        del _SELECTIONS.entry
    try:
        _APP_RUNTIME_QUALIFIED(application)
    except Exception:
        _reject()
    finally:
        if view is not None:
            nested = getattr(_SELECTIONS, "entry", None)
            _SELECTIONS.entry = (owner, view)
            if nested is not None:
                _reject()
    if (qualification._retired or qualification._revoked
            or qualification._published is not capability
            or capability._generation != qualification._generation
            or application._runtime_qualified_capability is not capability):
        _reject()


def _manual_owners(
    owner, resources, application, *, reading=None, view=None,
    manual_scope_fence=None,
):
    factory, qualification, lease = _owner_graph(owner, resources, application)
    _assert_manual_root_qualification(
        owner, resources, application, qualification, lease, view=view,
        manual_scope_fence=manual_scope_fence,
    )
    spec, context = _manual_account_selection(application, reading=reading)
    if context.root_configuration_digest != application._spec.account_configuration_digest:
        _reject()
    return spec, factory, qualification, lease, context


def _manual_pending_context_delta_matches(before, current, *, view, fence):
    """Allow only an exact ACCEPT or CONFIG7 REPLACE delta proved by this fence."""
    try:
        from aq_next.daily_scope_account import DailyScopeAccountContext
        from aq_next.persistence.ledger import (
            _PendingDurabilityCommitProof, _PENDING_DURABILITY_COMMIT_PROOF_TOKEN,
        )

        observation = getattr(fence, "pending_durability_observation", None)
        pending_snapshot = getattr(fence, "pending_snapshot", None)
        proof = observation.get("proof") if type(observation) is dict else None
        before_book = observation.get("before_book") if type(observation) is dict else None
        application = getattr(view, "application", None)
        ledger = getattr(getattr(application, "_runtime", None), "_ledger", None)
        preview_record = getattr(fence, "preview_record", None)
        confirmation = getattr(fence, "receipt_record", None)
        command_key = getattr(fence, "command_key", None)
        expected_version = getattr(fence, "expected_ledger_version", None)
        operation = preview_record.get("operation") if type(preview_record) is dict else None
        expected_action = {"SUBMIT": "ACCEPT", "REPLACE": "REPLACE"}.get(operation)
        if (type(before) is not DailyScopeAccountContext
                or type(current) is not DailyScopeAccountContext
                or getattr(view, "account_context", None) != before
                or getattr(fence, "active", None) is not True
                or getattr(fence, "view", None) is not view
                or getattr(fence, "application", None) is not application
                or getattr(fence, "runtime", None) is not application._runtime
                or getattr(fence, "resources", None) is not view.resources
                or view.resources is not application._runtime_qualification_resources
                or getattr(fence, "profile_lease", None) is not application._profile_lease
                or getattr(fence, "ledger", None) is not ledger
                or getattr(ledger, "profile_lease", None) is not application._profile_lease
                or type(observation) is not dict
                or type(pending_snapshot) is not dict
                or type(before_book) is not dict
                or type(preview_record) is not dict
                or type(confirmation) is not dict
                or type(command_key) is not str or not command_key
                or type(expected_version) is not int
                or operation not in {"SUBMIT", "REPLACE"}
                or expected_version != before.ledger_version
                or preview_record.get("command_key") != command_key
                or confirmation.get("command_key") != command_key
                or confirmation.get("operation") != operation
                or preview_record.get("ledger_version") != expected_version
                or confirmation.get("ledger_version") != expected_version
                or type(proof) is not _PendingDurabilityCommitProof
                or proof._token is not _PENDING_DURABILITY_COMMIT_PROOF_TOKEN
                or getattr(proof, "_ledger", None) is not ledger
                or getattr(proof, "_profile_lease", None) is not application._profile_lease
                or getattr(proof, "_thread_id", None) != get_ident()
                or getattr(proof, "_stage", None) != "PENDING"
                or getattr(proof, "_active", None) is not False
                or getattr(proof, "_action", None) != expected_action
                or getattr(proof, "_expected_version", None) != expected_version
                or getattr(proof, "_command_version", None) != expected_version + 1
                or observation.get("key") != (
                    "manual-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()
                    if operation == "SUBMIT" else command_key)
                or getattr(proof, "_key", None) != observation.get("key")
                or before_book.get("version") != expected_version
                or pending_snapshot.get("version") != current.ledger_version
                or current.ledger_version != expected_version + 1
                or before_book.get("account_id") != preview_record.get("account_id")
                or pending_snapshot.get("account_id") != preview_record.get("account_id")
                or before.ledger_state_digest != hashlib.sha256(
                    canonical(before_book).encode("utf-8")).hexdigest()
                or current.ledger_state_digest != hashlib.sha256(
                    canonical(pending_snapshot).encode("utf-8")).hexdigest()
                or (pending_snapshot.get("version"),
                    ledger._pending_durability_anchor(pending_snapshot)) != proof._after_anchor
                or replace(
                    current, ledger_version=before.ledger_version,
                    ledger_state_digest=before.ledger_state_digest,
                ) != before):
            return False
        if operation == "REPLACE":
            request = observation.get("request")
            result = observation.get("result")
            operation_request = preview_record.get("operation_request")
            preview_input = preview_record.get("request")
            operation_call = preview_record.get("operation_call")
            payload = request.get("payload") if type(request) is dict else None
            old_order_id = (
                operation_request.get("order_id")
                if type(operation_request) is dict else None
            )
            before_orders = before_book.get("orders")
            old_order = before_orders.get(old_order_id) if type(before_orders) is dict else None
            new_order_id = "O-" + hashlib.sha256(
                observation["key"].encode("utf-8")
            ).hexdigest()[:24]
            if (application._spec.account_configuration_schema
                    != "AQN-PAPER-ACCOUNT-CONFIG/7"
                    or type(operation_request) is not dict
                    or set(operation_request) != {"action", "order_id", "terms"}
                    or operation_request.get("action") != "REPLACE"
                    or type(operation_call) is not dict
                    or set(operation_call) != {"command_key", "order_id", "terms"}
                    or operation_call.get("command_key") != command_key
                    or operation_call.get("order_id") != old_order_id
                    or operation_call.get("terms") != operation_request.get("terms")
                    or type(preview_input) is not dict
                    or preview_input.get("operation") != "REPLACE"
                    or preview_input.get("command_key") != command_key
                    or preview_input.get("order_id") != old_order_id
                    or canonical(confirmation.get("operation_request"))
                        != canonical(operation_request)
                    or type(request) is not dict
                    or request.get("expected_version") != expected_version
                    or type(payload) is not dict
                    or set(payload) not in (
                        {"action", "order_id", "terms"},
                        {"action", "order_id", "terms", "risk_admission"},
                    )
                    or payload.get("action") != "REPLACE"
                    or payload.get("order_id") != old_order_id
                    or payload.get("terms") != operation_request.get("terms")
                    or type(result) is not dict
                    or result.get("state") != "ACCEPTED"
                    or result.get("order_id") != new_order_id
                    or result.get("version") != expected_version + 1
                    or result.get("timing_status") != "VERIFIED"
                    or type(old_order) is not dict
                    or type(old_order.get("terms")) is not dict
                    or before_book.get("account_id") != preview_record.get("account_id")
                    or preview_record.get("original_terms_digest") != hashlib.sha256(
                        canonical(old_order["terms"]).encode("utf-8")
                    ).hexdigest()):
                return False
        return True
    except Exception:
        return False


def daily_manual_preset_context(
    view, *, activation_binding, daily_scope_context, manual_scope_fence=None,
):
    """Reinspect the original manual preset owner in its Root data selection."""
    if (type(view) is not _DailyScopeSourceView
            or view._issuer is not _ISSUER
            or view.purpose != "MANUAL_NEW_ORDER"):
        _reject()
    application = view.application
    if (manual_scope_fence is not None
            and (getattr(manual_scope_fence, "active", None) is not True
                 or getattr(manual_scope_fence, "view", None) is not view
                 or getattr(manual_scope_fence, "application", None) is not application
                 or getattr(manual_scope_fence, "resources", None) is not view.resources
                 or getattr(manual_scope_fence, "profile_lease", None)
                    is not application._profile_lease
                 or getattr(manual_scope_fence, "ledger", None)
                    is not application._runtime._ledger)):
        _reject()
    if (view.account_context != daily_scope_context
            and not _manual_pending_context_delta_matches(
                view.account_context, daily_scope_context,
                view=view, fence=manual_scope_fence,
            )):
        _reject()
    view.assert_current(_manual_scope_fence=manual_scope_fence)
    method = getattr(application, "_manual_order_preset_context", None)
    entry = getattr(_SELECTIONS, "entry", None)
    if (PaperApplication._manual_order_preset_context is not _APP_PRESET_CONTEXT
            or getattr(method, "__self__", None) is not application
            or getattr(method, "__func__", None) is not _APP_PRESET_CONTEXT
            or type(entry) is not tuple or len(entry) != 2
            or entry[0] is not view.owner or entry[1] is not view):
        _reject()
    del _SELECTIONS.entry
    try:
        result = _APP_PRESET_CONTEXT(
            application, activation_binding,
            daily_scope_context=daily_scope_context,
        )
    finally:
        nested = getattr(_SELECTIONS, "entry", None)
        _SELECTIONS.entry = (view.owner, view)
        if nested is not None:
            _reject()
    view.assert_current(_manual_scope_fence=manual_scope_fence)
    return result


def _singleton_root_schedule_entry(verified, root_schedule):
    from aq_next.paper_scheduler import ScheduleManifest

    if type(root_schedule) is not ScheduleManifest or root_schedule.daily_scope_binding_json is not None:
        return None
    key = (root_schedule.schedule_id, root_schedule.version)
    manifests, state = verified["manifests"], verified["state"]
    if (len(manifests) != 1 or verified["preset_activations"]
            or type(state["schedule_id"]) is not str or type(state["manifest_version"]) is not int
            or (state["schedule_id"], state["manifest_version"]) != key):
        return None
    entry = manifests.get(key)
    # The original full fold has already checked the manifest bytes and digest.
    if (type(entry) is not tuple or len(entry) != 2
            or type(entry[0]) is not ScheduleManifest or entry[0] != root_schedule):
        return None
    return key, entry


def _singleton_root_order_scope_schedule(
    *, ledger, scheduler, store, lease, root_spec, context, before_book, before_scheduler,
):
    """Re-prove only the unlinked root case after the exact order selector."""
    from aq_next.daily_scope_lineage import DailyScopeLineageError, DailyScopeVersion, root_daily_scope_version
    from aq_next.daily_scope_order import DailyScopeOrderContext
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.persistence.ledger import PaperLedgerStore

    if (type(context) is not DailyScopeOrderContext or type(context.scope) is not DailyScopeVersion
            or context.held_exit_binding_id is not None or context.read_symbols is not None
            or context.scope.binding_json is not None
            or type(ledger) is not PaperLedgerStore or type(scheduler) is not PaperScheduler
            or type(store) is not SnapshotStore or type(lease) is not ProfileLease
            or ledger.profile_lease is not lease or store._profile_lease is not lease
            or scheduler._profile_lease is not lease
            or PaperScheduler._read_verified is not _ORDER_SCHEDULER_READ
            or getattr(scheduler._read_verified, "__func__", None) is not _ORDER_SCHEDULER_READ):
        return None
    try:
        root = root_daily_scope_version(root_spec)
    except DailyScopeLineageError:
        return None
    entry = _singleton_root_schedule_entry(before_scheduler, root_spec.schedule)
    if entry is None:
        return None
    order = before_book["orders"].get(context.order_id)
    terms = order.get("terms") if type(order) is dict else None
    policy_json = canonical(root.policy.manifest())
    if (context.scope.record() != root.record() or context.scope.policy is not root.policy
            or context.execution_policy is not root.policy
            or context.root_configuration_digest != root_spec.account_configuration_digest
            or context.calendar_id != root.calendar_id or context.trading_days != root.trading_days
            or before_book["origin"] != "PAPER_DEFAULT" or before_book["account_id"] != root_spec.account_id
            or ledger.policies.get(root.policy.policy_id) is not root.policy
            or before_book["policy_bindings"].get(root.policy.policy_id) != policy_json
            or tuple(ledger.calendars.get(root.calendar_id, ())) != root.trading_days
            or before_book["calendar_bindings"].get(root.calendar_id) != list(root.trading_days)
            or type(terms) is not dict or order.get("state") != "ACCEPTED"
            or type(order.get("accepted_at")) is not str
            or terms.get("policy_id") != root.policy.policy_id or terms.get("calendar_id") != root.calendar_id
            or order.get("execution_policy_digest") != hashlib.sha256(policy_json.encode("utf-8")).hexdigest()
            or root_spec.schedule.calendar_id != root.calendar_id
            or root_spec.schedule.trading_days != root.trading_days):
        return None
    # This local projection uses the captured verified entry. _order_owners
    # re-reads and compares the Scheduler head and entry after draft creation.
    return entry[1][0], before_scheduler, entry


def _order_scope_schedule(
    *, ledger, scheduler, store, lease, root_spec, context, before_book, before_scheduler, allow_singleton,
):
    from aq_next.daily_scope_lineage import read_daily_scope_lineage

    if allow_singleton:
        selected = _singleton_root_order_scope_schedule(
            ledger=ledger, scheduler=scheduler, store=store, lease=lease,
            root_spec=root_spec, context=context, before_book=before_book,
            before_scheduler=before_scheduler,
        )
        if selected is not None:
            return selected
    # Successor/held-exit/ambiguous paths still re-read the original lineage,
    # including any linked proposal bytes, then re-verify the Scheduler.
    lineage = read_daily_scope_lineage(
        scheduler=scheduler, ledger=ledger, store=store, root_spec=root_spec,
    )
    versions = [value for value in lineage.versions if value.scope_id == context.scope.scope_id]
    if (len(versions) != 1 or versions[0].record() != context.scope.record()
            or versions[0].policy is not context.scope.policy):
        _reject()
    verified = scheduler._read_verified()
    candidates = [
        schedule for identity, (schedule, _digest) in verified["manifests"].items()
        if lineage.schedule_versions.get(identity) is versions[0]
    ]
    if not candidates:
        _reject()
    return min(candidates, key=lambda value: value.version), verified, None


def _order_owners(owner, resources, application, order_id):
    from aq_next.daily_scope_order_spec import build_daily_scope_order_spec_draft

    factory, qualification, lease = _owner_graph(owner, resources, application)
    selector = getattr(application, "_resolve_daily_scope_order_context", None)
    if (getattr(selector, "__self__", None) is not application
            or getattr(selector, "__func__", None) is not _ORDER_SELECTOR
            or PaperApplication._resolve_daily_scope_order_context is not _ORDER_SELECTOR):
        _reject()
    runtime = application._runtime
    ledger = runtime._ledger
    scheduler = application._scheduler
    original_store = runtime._snapshot_store
    before = ledger.snapshot()
    initial = scheduler._read_verified()
    head = initial["head"]
    context = _ORDER_SELECTOR(application, order_id)

    def original_owners_current():
        return (not application._closing and not application._closed
                and application._runtime is runtime and runtime._ledger is ledger
                and application._scheduler is scheduler and application._profile_lease is lease
                and ledger.profile_lease is lease and scheduler._profile_lease is lease
                and application._runtime_qualification_resources is resources
                and runtime._snapshot_store is original_store is resources.snapshot_store)

    root_spec = application._spec
    schedule, verified, root_entry = _order_scope_schedule(
        ledger=ledger, scheduler=scheduler, store=application._runtime._snapshot_store, lease=lease,
        root_spec=root_spec, context=context, before_book=before, before_scheduler=initial,
        allow_singleton=original_owners_current(),
    )
    draft = build_daily_scope_order_spec_draft(
        root_spec=application._spec, order_context=context, schedule=schedule,
    )
    _selected_binding(application, draft.spec)
    expected_read_symbols = (
        context.scope.symbols
        if context.read_symbols is None
        else context.read_symbols
    )
    if (draft.order_id != order_id or draft.execution_policy is not context.execution_policy
            or draft.read_symbols != expected_read_symbols
            or canonical(ledger.snapshot()) != canonical(before)
            or verified["head"] != head):
        _reject()
    final = (_ORDER_SCHEDULER_READ(scheduler) if root_entry is not None else scheduler._read_verified())
    if (final["head"] != head
            or (root_entry is not None and (
                not original_owners_current()
                or original_store._profile_lease is not lease
                or not _same_root_data(application._spec, root_spec)
                or _singleton_root_schedule_entry(final, application._spec.schedule) != root_entry
            ))):
        _reject()
    book_digest = hashlib.sha256(canonical(before).encode("utf-8")).hexdigest()
    return draft.spec, factory, qualification, lease, context, book_digest, before["version"], head


@dataclass(frozen=True)
class _DailyResearchBatchInput:
    """One original in-process snapshot request; no reusable permission."""

    task: ScheduledPaperResearch
    read_context: object
    batch: object
    snapshot: object
    requested_ids: tuple[str, ...]
    increase_ids: frozenset[str]
    pending_only_ids: frozenset[str]


@dataclass
class _CompletedResultExecution:
    result: object
    result_fingerprint: str
    snapshot_binding: dict
    snapshot_binding_fingerprint: str
    initial_book_json: str
    session_id: str
    session_profile_binding: str
    session_head: tuple
    research_batch_input: _DailyResearchBatchInput
    active: bool = True
    completed: bool = False
    daily_valuation_basis: object = None
    daily_valuation_token: object = field(default_factory=object, init=False, repr=False, compare=False)


def _assert_research_result_registration(
    runtime, *, task_key, proof, expected_ledger_version=None,
    expected_snapshot=None,
):
    """Verify Runtime/Session result identity without granting a DATA scope.

    A scheduled personal task may have no daily-scope Source view.  Its
    personal execution proof still has to point at the exact Runtime-issued
    result and Snapshot binding before the existing Session/ledger receipt
    verifier can accept it.  This common predicate deliberately does not
    reconstruct a batch or grant rights; callers that own a daily batch add
    those narrower checks separately.
    """
    from aq_next.runtime import (
        RuntimeResearchResult, _fingerprint, _research_result_fingerprint,
        _research_result_unsigned,
    )
    from aq_next.data.snapshots import Snapshot

    result = getattr(proof, "result", None)
    result_fingerprint = getattr(proof, "result_fingerprint", None)
    snapshot_binding = getattr(proof, "snapshot_binding", None)
    snapshot_binding_fingerprint = getattr(proof, "snapshot_binding_fingerprint", None)
    if (
        type(runtime) is not ApplicationRuntime
        or type(task_key) is not str or not task_key
        or type(result) is not RuntimeResearchResult
        or not result.task.instrument_ids
        or result.task.task_id != task_key
        or result.task.strategy_version != runtime._strategy_version
        or (expected_ledger_version is not None
            and result.ledger_version != expected_ledger_version)
        or type(result.ledger_version) is not int or result.ledger_version < 0
        or result.mode != "PAPER" or result.acceptable_for_paper is not True
        or result.result_id != _fingerprint(_research_result_unsigned(result))
        or runtime._issued_results.get(result.result_id) != result_fingerprint
        or _research_result_fingerprint(result) != result_fingerprint
        or type(snapshot_binding) is not dict
        or runtime._result_snapshot_bindings.get(result.result_id) is not snapshot_binding
        or _fingerprint(snapshot_binding) != snapshot_binding_fingerprint
        or result.task.snapshot_id != result.provenance.snapshot_ref
        or result.provenance.snapshot_ref != snapshot_binding.get("snapshot_ref")
        or result.provenance.snapshot_content_hash != snapshot_binding.get("snapshot_content_hash")
        or result.provenance.data_origin != snapshot_binding.get("snapshot_origin")
    ):
        _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")

    if expected_snapshot is not None:
        if type(expected_snapshot) is not Snapshot:
            _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")
        runtime._verify_issued_snapshot(expected_snapshot)
        if (
            runtime._snapshot_ref(expected_snapshot) != result.provenance.snapshot_ref
            or expected_snapshot.snapshot_id != snapshot_binding.get("snapshot_id")
            or expected_snapshot.revision_id != snapshot_binding.get("snapshot_revision_id")
            or expected_snapshot.knowledge_cutoff.isoformat() != snapshot_binding.get("snapshot_cutoff")
            or expected_snapshot.content_hash != snapshot_binding.get("snapshot_content_hash")
            or expected_snapshot.source.origin.value != snapshot_binding.get("snapshot_origin")
        ):
            _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")

    runtime._verify_snapshot_binding(snapshot_binding)
    return result


def _assert_completed_result_registration(view, execution):
    """Verify the registered result plus its exact selected DATA batch."""
    runtime = view.application._runtime
    batch_input = _daily_research_batch_input(view, task=view.task)
    if execution.research_batch_input is not batch_input:
        _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")
    result = _assert_research_result_registration(
        runtime,
        task_key=view.task.task_key,
        proof=execution,
        expected_ledger_version=batch_input.read_context.ledger_version,
        expected_snapshot=batch_input.snapshot,
    )
    if not set(result.task.instrument_ids).issubset(batch_input.requested_ids):
        _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")
    return result


def _verified_result_acceptances(view, execution, result):
    from aq_next.paper_session import PaperSessionStore
    from aq_next.runtime import (
        _fingerprint, _research_causality_kwargs, _split_acceptance_receipt,
    )

    runtime = view.application._runtime
    store = runtime._session_store
    if (
        type(store) is not PaperSessionStore
        or store._profile_lease is not view.application._profile_lease
        or store._configuration_digest != view.root_spec.account_configuration_digest
    ):
        _reject("DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT")
    try:
        meta, rows, session_head, _previous = store._read_verified()
    except Exception:
        _reject("DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT")
    if (
        meta.get("session_id") != execution.session_id
        or meta.get("profile_binding") != execution.session_profile_binding
        or meta.get("account_id") != view.root_spec.account_id
        or meta.get("mode") != "PAPER"
        or session_head[0] < execution.session_head[0]
    ):
        _reject("DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT")

    rows_by_key = {row[0]: row for row in rows}
    result_key = "research:" + result.result_id
    research_row = rows_by_key.get(result_key)
    if research_row is None or research_row[1] != "RESEARCH":
        _reject("DAILY_SCOPE_RESULT_RESEARCH_HANDLE_MISSING")
    research_body = research_row[2]
    research_binding = research_body.get("binding") if type(research_body) is dict else None
    if (
        type(research_binding) is not dict
        or research_body.get("result_fingerprint") != execution.result_fingerprint
        or research_binding.get("result_id") != result.result_id
        or research_binding.get("result_fingerprint") != execution.result_fingerprint
        or research_binding.get("account_id") != view.root_spec.account_id
        or research_binding.get("mode") != "PAPER"
        or research_binding.get("snapshot_ref") != result.provenance.snapshot_ref
        or research_binding.get("snapshot_content_hash")
            != execution.snapshot_binding.get("snapshot_content_hash")
        or research_binding.get("snapshot_id")
            != execution.snapshot_binding.get("snapshot_id")
        or research_binding.get("snapshot_revision_id")
            != execution.snapshot_binding.get("snapshot_revision_id")
        or research_binding.get("snapshot_cutoff")
            != execution.snapshot_binding.get("snapshot_cutoff")
        or research_binding.get("snapshot_origin") != result.provenance.data_origin
        or research_binding.get("strategy_version") != result.task.strategy_version
        or research_binding.get("ledger_version") != result.ledger_version
        or research_binding.get("preset_activation_binding")
            != result.preset_activation_binding
        or research_binding.get("team_run_id") != result.team_run_id
        or research_binding.get("team_binding_hash") != result.team_binding_hash
    ):
        _reject("DAILY_SCOPE_RESULT_RESEARCH_HANDLE_INVALID")
    research_binding_hash = research_row[3]

    intent_rows = tuple(result.intents)
    intent_by_symbol = {intent.instrument_id: intent for intent in intent_rows}
    if len(intent_by_symbol) != len(intent_rows):
        _reject("DAILY_SCOPE_RESULT_INTENTS_INVALID")
    expected_keys = {
        "acceptance:" + result.result_id + ":" + instrument_id
        for instrument_id in intent_by_symbol
    }
    prepared_keys = {
        "acceptance-prepared:" + result.result_id + ":" + instrument_id
        for instrument_id in intent_by_symbol
    }
    for key, kind, _body, _binding_hash, sequence in rows:
        if ((key.startswith("acceptance:" + result.result_id + ":")
             and key not in expected_keys)
                or (key.startswith("acceptance-prepared:" + result.result_id + ":")
                    and key not in prepared_keys)):
            _reject("DAILY_SCOPE_RESULT_SESSION_FOREIGN_HANDLE")
        if sequence <= execution.session_head[0]:
            continue
        if key in expected_keys and kind == "ACCEPTANCE":
            continue
        if key in prepared_keys and kind == "ACCEPTANCE_PREPARED":
            continue
        _reject("DAILY_SCOPE_RESULT_SESSION_FOREIGN_HANDLE")

    accepted_facts = []
    preparation_facts = []
    for intent in intent_rows:
        instrument_id = intent.instrument_id
        acceptance_key = "acceptance:" + result.result_id + ":" + instrument_id
        prepared_key = "acceptance-prepared:" + result.result_id + ":" + instrument_id
        acceptance = rows_by_key.get(acceptance_key)
        prepared = rows_by_key.get(prepared_key)
        intent_key = (result.result_id, instrument_id)
        if prepared is None:
            if (acceptance is not None
                    or runtime._prepared_acceptances.get(intent_key) is not None
                    or runtime._accepted_intents.get(intent_key) is not None):
                _reject("DAILY_SCOPE_RESULT_PREPARED_HANDLE_MISSING")
            continue

        prepared_binding = prepared[2].get("binding") if type(prepared[2]) is dict else None
        if (
            prepared[1] != "ACCEPTANCE_PREPARED"
            or type(prepared_binding) is not dict
            or prepared_binding.get("result_id") != result.result_id
            or prepared_binding.get("instrument_id") != instrument_id
            or prepared_binding.get("account_id") != view.root_spec.account_id
            or prepared_binding.get("session_id") != execution.session_id
            or prepared_binding.get("profile_binding") != execution.session_profile_binding
            or prepared_binding.get("mode") != "PAPER"
            or prepared_binding.get("research_binding_hash") != research_binding_hash
            or type(prepared_binding.get("acceptance_request")) is not str
            or type(prepared_binding.get("expected_version")) is not int
            or type(prepared[4]) is not int
        ):
            _reject("DAILY_SCOPE_RESULT_PREPARED_HANDLE_INVALID")
        prepared_payload = {
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "target_date": prepared_binding.get("target_date"),
            "policy_id": prepared_binding.get("policy_id"),
            "calendar_id": prepared_binding.get("calendar_id"),
        }
        if result.preset_activation_binding is not None:
            prepared_payload["preset_activation_binding"] = result.preset_activation_binding
        if (
            any(type(prepared_payload[name]) is not str or not prepared_payload[name]
                for name in ("target_date", "policy_id", "calendar_id"))
            or prepared_binding["acceptance_request"] != _fingerprint(prepared_payload)
        ):
            _reject("DAILY_SCOPE_RESULT_PREPARED_HANDLE_INVALID")
        expected_prepared = runtime._prepared_acceptances.get(intent_key)
        if expected_prepared != (
            prepared_binding["acceptance_request"],
            prepared_binding["expected_version"], prepared[3],
        ):
            _reject("DAILY_SCOPE_RESULT_PREPARED_HANDLE_INVALID")
        preparation_facts.append({
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "acceptance_request": prepared_binding["acceptance_request"],
            "expected_version": prepared_binding["expected_version"],
            "research_binding_hash": research_binding_hash,
            "prepared_binding_hash": prepared[3],
            "session_sequence": prepared[4],
            "target_date": prepared_binding["target_date"],
            "policy_id": prepared_binding["policy_id"],
            "calendar_id": prepared_binding["calendar_id"],
        })
        if acceptance is None:
            if runtime._accepted_intents.get(intent_key) is not None:
                _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_MISSING")
            continue
        if acceptance[4] <= prepared[4] or acceptance[1] != "ACCEPTANCE":
            _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_ORDER_INVALID")

        acceptance_body = acceptance[2]
        binding = acceptance_body.get("binding") if type(acceptance_body) is dict else None
        receipt = acceptance_body.get("receipt") if type(acceptance_body) is dict else None
        if (
            type(binding) is not dict or type(receipt) is not dict
            or set(acceptance_body) not in ({"receipt", "binding"}, {"receipt", "sizing", "binding"})
            or type(prepared[2]) is not dict
            or type(prepared[2].get("binding")) is not dict
        ):
            _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID")
        prepared_binding = prepared[2]["binding"]
        required = {
            "session_id": execution.session_id,
            "profile_binding": execution.session_profile_binding,
            "account_id": view.root_spec.account_id,
            "mode": "PAPER",
            "result_id": result.result_id,
            "research_binding_hash": research_binding_hash,
            "instrument_id": instrument_id,
            "prepared_binding_hash": prepared[3],
        }
        if (any(binding.get(name) != value for name, value in required.items())
                or prepared_binding.get("research_binding_hash") != research_binding_hash):
            _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID")
        for field in ("target_date", "policy_id", "calendar_id"):
            if type(binding.get(field)) is not str or not binding[field]:
                _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID")
        payload = {
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "target_date": binding["target_date"],
            "policy_id": binding["policy_id"],
            "calendar_id": binding["calendar_id"],
        }
        if result.preset_activation_binding is not None:
            payload["preset_activation_binding"] = result.preset_activation_binding
        acceptance_request = _fingerprint(payload)
        expected_version = binding.get("expected_version")
        if (
            binding.get("acceptance_request") != acceptance_request
            or prepared_binding.get("target_date") != binding["target_date"]
            or prepared_binding.get("policy_id") != binding["policy_id"]
            or prepared_binding.get("calendar_id") != binding["calendar_id"]
            or prepared_binding.get("result_id") != result.result_id
            or prepared_binding.get("instrument_id") != instrument_id
            or prepared_binding.get("account_id") != view.root_spec.account_id
            or prepared_binding.get("session_id") != execution.session_id
            or prepared_binding.get("profile_binding") != execution.session_profile_binding
            or prepared_binding.get("mode") != "PAPER"
            or prepared_binding.get("acceptance_request") != acceptance_request
            or prepared_binding.get("expected_version") != expected_version
            or type(expected_version) is not int
            or runtime._accepted_intents.get((result.result_id, instrument_id))
                != (acceptance_request, expected_version)
            or runtime._prepared_acceptances.get((result.result_id, instrument_id))
                != (acceptance_request, expected_version, prepared[3])
        ):
            _reject("DAILY_SCOPE_RESULT_ACCEPTANCE_HANDLE_INVALID")

        try:
            verified = runtime._coordinator.reconcile_intent(
                intent, target_date=binding["target_date"],
                policy_id=binding["policy_id"], calendar_id=binding["calendar_id"],
                expected_version=expected_version,
                approved_policy_id=binding["policy_id"],
                require_durable_order_receipt=False,
                **_research_causality_kwargs(result, execution.snapshot_binding),
                **({"preset_activation_binding": result.preset_activation_binding}
                   if result.preset_activation_binding is not None else {}),
            )
            verified_receipt, sizing = _split_acceptance_receipt(verified, intent)
        except Exception:
            _reject("DAILY_SCOPE_RESULT_LEDGER_RECEIPT_INVALID")
        if (
            verified_receipt != receipt
            or ("sizing" in acceptance_body) != (sizing is not None)
            or sizing is not None and acceptance_body.get("sizing") != sizing
        ):
            _reject("DAILY_SCOPE_RESULT_LEDGER_RECEIPT_INVALID")
        accepted_facts.append({
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "intent_action": intent.action,
            "acceptance_request": acceptance_request,
            "expected_version": expected_version,
            "command_version": binding.get("command_version"),
            "receipt": receipt,
            "verified_receipt": verified_receipt,
            "receipt_hash": binding.get("receipt_hash"),
            "ledger_state_hash": binding.get("ledger_state_hash"),
            "research_binding_hash": research_binding_hash,
            "prepared_binding_hash": prepared[3],
            "session_sequence": acceptance[4],
            "prepared_sequence": prepared[4],
        })
    accepted_facts.sort(key=lambda fact: fact["session_sequence"])
    running_version = result.ledger_version
    for fact in accepted_facts:
        if type(fact["command_version"]) is int:
            running_version = fact["command_version"]
    if runtime._result_expected_versions.get(result.result_id) != running_version:
        _reject("DAILY_SCOPE_RESULT_EXPECTED_VERSION_STALE")
    preparation_facts.sort(key=lambda fact: fact["session_sequence"])
    return tuple(accepted_facts), tuple(preparation_facts)


def _assert_completed_result_execution_current(
    view, execution, read_context, *, allow_completed=False,
):
    if (
        execution is not view._completed_result_execution
        or not (execution.active or allow_completed and execution.completed)
        or view._initial_book_json != execution.initial_book_json
    ):
        _reject("DAILY_SCOPE_RESULT_EXECUTION_NOT_CURRENT")
    result = _assert_completed_result_registration(view, execution)
    try:
        initial_book = json.loads(execution.initial_book_json)
        current_book = view.application._runtime._ledger.snapshot()
    except Exception:
        _reject("DAILY_SCOPE_RESULT_BOOK_NOT_CURRENT")
    accepted_facts, preparation_facts = _verified_result_acceptances(view, execution, result)
    from aq_next.daily_scope_result_receipts import (
        DailyScopeResultReceiptError, validate_daily_scope_result_receipts,
    )

    intents = tuple({
        "instrument_id": intent.instrument_id,
        "action": intent.action,
    } for intent in result.intents)
    try:
        validate_daily_scope_result_receipts(
            initial_book=initial_book, current_book=current_book,
            original_context=view.research_read_context.binding(),
            current_context=read_context.binding(),
            result_id=result.result_id, result_task_id=result.task.task_id,
            result_ledger_version=result.ledger_version,
            intents=intents, acceptances=accepted_facts,
            preparations=preparation_facts,
        )
    except DailyScopeResultReceiptError:
        _reject("DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT")


def _task_view_current_owners(view):
    spec, factory, qualification, lease, read_context = _root_owners(
        view.owner, view.resources, view.application, view.task,
    )
    if (
        not _same_root_data(view.application._spec, view.root_spec)
        or spec != view.spec or spec.policy is not view.spec.policy
        or factory is not view._factory
        or factory.source_revision != view._factory_revision
        or qualification is not view._qualification
        or view.owner._qualification_source_rights_generation != view._owner_generation
        or lease.lifecycle_generation != view._lease_generation
    ):
        _reject()
    return read_context


@dataclass(frozen=True)
class _DailyScopeSourceView:
    owner: object
    resources: object
    application: object
    task: object
    root_spec: object
    spec: object
    _factory: object
    _factory_revision: str
    _qualification: object
    _owner_generation: int
    _lease_generation: object
    _issuer: object
    purpose: str = "RESEARCH_TASK"
    _initial_book_json: str | None = None
    _completed_result_execution: object = None
    _account_context: object = None
    _order_context: object = None
    _research_read_context: object = None
    _research_batch_input: _DailyResearchBatchInput | None = None
    _order_book_digest: str | None = None
    _order_book_version: int | None = None
    _order_scheduler_head: object = None

    @property
    def read_symbols(self):
        if self.purpose == "RESEARCH_TASK":
            context = self._research_read_context
            if context is None:
                _reject()
            return context.read_symbols
        if self._account_context is not None:
            return self._account_context.read_symbols
        if self._order_context is not None:
            return (
                self.spec.symbols
                if self._order_context.read_symbols is None
                else self._order_context.read_symbols
            )
        return self.spec.symbols

    @property
    def account_context(self):
        return self._account_context

    @property
    def order_context(self):
        return self._order_context

    @property
    def research_read_context(self):
        return self._research_read_context

    @property
    def financial_only_execution_active(self):
        execution = self._completed_result_execution
        return bool(execution is not None and execution.active)

    def assert_current(self, *, _manual_scope_fence=None):
        entry = getattr(_SELECTIONS, "entry", None)
        if (type(entry) is not tuple or len(entry) != 2
                or entry[0] is not self.owner or entry[1] is not self
                or self._issuer is not _ISSUER):
            _reject()
        if (_manual_scope_fence is not None
                and self.purpose != "MANUAL_NEW_ORDER"):
            _reject()
        if self.purpose == "RESEARCH_TASK" and self._account_context is None and self._order_context is None:
            read_context = _task_view_current_owners(self)
            execution = self._completed_result_execution
            if execution is None:
                if read_context != self._research_read_context:
                    _reject()
            else:
                _assert_completed_result_execution_current(self, execution, read_context)
        elif (self.purpose == "ACCOUNT_OBSERVATION" and self.task is None
              and self._account_context is not None and self._order_context is None):
            spec, factory, qualification, lease, context = _account_owners(
                self.owner, self.resources, self.application,
                reading=self._account_context.reading,
                trading_day=(self._account_context.observation_trading_day
                             if self._account_context.closing else None),
            )
            if context != self._account_context:
                _reject()
            read_context = None
        elif (self.purpose == "MANUAL_NEW_ORDER" and self.task is None
              and self._account_context is not None and self._order_context is None):
            if (_manual_scope_fence is not None
                    and getattr(_manual_scope_fence, "view", None) is not self):
                _reject()
            spec, factory, qualification, lease, context = _manual_owners(
                self.owner, self.resources, self.application, view=self,
                manual_scope_fence=_manual_scope_fence,
            )
            current_context = replace(context, reading=self._account_context.reading)
            if (current_context != self._account_context
                    and not _manual_pending_context_delta_matches(
                        self._account_context, current_context,
                        view=self, fence=_manual_scope_fence,
                    )):
                _reject()
            read_context = None
        elif (self.purpose == "COMMITTED_ORDER" and self.task is None
              and self._account_context is None and self._order_context is not None):
            spec, factory, qualification, lease, context, book_digest, version, head = _order_owners(
                self.owner, self.resources, self.application, self._order_context.order_id,
            )
            if (context != self._order_context
                    or context.held_exit_binding_id != self._order_context.held_exit_binding_id
                    or context.read_symbols != self._order_context.read_symbols
                    or book_digest != self._order_book_digest
                    or version != self._order_book_version or head != self._order_scheduler_head):
                _reject()
            read_context = None
        else:
            _reject()
        if (self.purpose != "RESEARCH_TASK"
                and (not _same_root_data(self.application._spec, self.root_spec)
                     or spec != self.spec or spec.policy is not self.spec.policy
                     or factory is not self._factory
                     or factory.source_revision != self._factory_revision
                     or qualification is not self._qualification
                     or self.owner._qualification_source_rights_generation != self._owner_generation
                     or lease.lifecycle_generation != self._lease_generation
                     or read_context != self._research_read_context)):
            _reject()


def _manual_resource_scope_matches(scope, owner, view):
    if (type(scope) is not tuple or len(scope) != 8
            or type(view) is not _DailyScopeSourceView):
        return False
    try:
        return (
            scope[0] is owner
            and scope[1] is view
            and scope[2] is view.resources
            and scope[3] is view.application
            and scope[4] is view.application._profile_lease
            and scope[5] is view.application._spec.policy
            and scope[6] is _MANUAL_RESOURCE_SCOPE_DIGEST
            and PaperRuntimeResources.daily_manual_resources_scope_digest is scope[6]
            and type(scope[7]) is str
        )
    except Exception:
        return False


def _manual_source_local_validation_scope_matches(scope, owner, view):
    if (type(scope) is not tuple or len(scope) != 15
            or type(view) is not _DailyScopeSourceView):
        return False
    try:
        selected = getattr(_SELECTIONS, "entry", None)
        resources, application, lease, qualification = scope[5:9]
        runtime = application._runtime
        scheduler = application._scheduler
        manual_scope = _MANUAL_RIGHTS_RESOURCE_SCOPE.get()
        return (
            scope[0] is _MANUAL_SOURCE_LOCAL_VALIDATION_ISSUER
            and scope[1] is not None
            and scope[2] is owner and scope[3] is view
            and scope[4] == get_ident()
            and selected is not None and type(selected) is tuple and len(selected) == 2
            and selected[0] is owner and selected[1] is view
            and view.owner is owner and view.resources is resources
            and view.application is application and view.task is None
            and view.root_spec is scope[12] and view.spec is scope[13]
            and view._account_context is scope[14]
            and view.purpose == "MANUAL_NEW_ORDER" and view._issuer is _ISSUER
            and view._account_context is not None and view._order_context is None
            and application._runtime_qualification_resources is resources
            and owner._runtime is runtime and runtime.profile_lease is lease
            and application._spec is view.root_spec
            and runtime._daily_research_spec is view.root_spec
            and runtime._emergency_control_owner is scheduler
            and application._profile_lease is lease and scheduler._profile_lease is lease
            and not application._closed and not application._closing
            and not getattr(application, "_close_research_quiesced", False)
            and resources._runtime_qualification_owner is qualification
            and type(qualification) is _RuntimeQualificationOwner
            and not qualification._retired and not qualification._revoked
            and qualification._generation == scope[11]
            and owner._qualification_source_rights_generation == scope[9]
            and scope[9] == view._owner_generation
            and lease.lifecycle_generation == scope[10]
            and scope[10] == view._lease_generation
            and lease.lifecycle_state == "ACTIVE" and lease._fd >= 0
            and lease._pid == os.getpid()
            and type(owner._provider_factories) is tuple
            and len(owner._provider_factories) == 1
            and owner._provider_factories[0] is view._factory
            and view._factory._profile_lease is lease
            and ConfiguredDailyPaperFactory.assert_current is _FACTORY_CURRENT
            and _RuntimeQualificationOwner._daily_execution_consumers_binding is _ROOT_BINDING
            and _MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.get() is scope
            and (manual_scope is None
                 or _manual_resource_scope_matches(manual_scope, owner, view))
        )
    except Exception:
        return False


@contextmanager
def _manual_source_local_validation_scope(owner):
    """Recheck one manual view around synchronous, local receipt validation."""
    selected = getattr(_SELECTIONS, "entry", None)
    if (type(selected) is not tuple or len(selected) != 2
            or selected[0] is not owner
            or type(selected[1]) is not _DailyScopeSourceView
            or selected[1].purpose != "MANUAL_NEW_ORDER"):
        yield None
        return
    view = selected[1]
    if (view.owner is not owner or view.task is not None
            or view._account_context is None or view._order_context is not None
            or _MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.get() is not None
            or _MANUAL_RIGHTS_RESOURCE_SCOPE.get() is not None):
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")

    view.assert_current()
    application = view.application
    qualification = view._qualification
    scope = (
        _MANUAL_SOURCE_LOCAL_VALIDATION_ISSUER, object(), owner, view, get_ident(),
        view.resources, application, application._profile_lease, qualification,
        view._owner_generation, view._lease_generation, qualification._generation,
        view.root_spec, view.spec, view._account_context,
    )
    token = _MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.set(scope)
    try:
        yield view
    finally:
        try:
            view.assert_current()
        finally:
            _MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.reset(token)


def current_daily_scope_source_view(owner, *, manual_scope_fence=None):
    entry = getattr(_SELECTIONS, "entry", None)
    manual_scope = _MANUAL_RIGHTS_RESOURCE_SCOPE.get()
    validation_scope = _MANUAL_SOURCE_LOCAL_VALIDATION_SCOPE.get()
    if entry is None:
        if (manual_scope is not None or validation_scope is not None
                or manual_scope_fence is not None):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        return None
    if type(entry) is not tuple or len(entry) != 2:
        _reject()
    if entry[0] is not owner:
        if (manual_scope is not None or validation_scope is not None
                or manual_scope_fence is not None):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        return None
    view = entry[1]
    if type(view) is not _DailyScopeSourceView or view.owner is not owner:
        _reject()
    if manual_scope_fence is not None:
        application = view.application
        runtime = getattr(application, "_runtime", None)
        if (view.purpose != "MANUAL_NEW_ORDER"
                or getattr(manual_scope_fence, "active", None) is not True
                or getattr(manual_scope_fence, "view", None) is not view
                or getattr(manual_scope_fence, "application", None) is not application
                or getattr(manual_scope_fence, "resources", None) is not view.resources
                or getattr(manual_scope_fence, "profile_lease", None)
                    is not getattr(application, "_profile_lease", None)
                or getattr(manual_scope_fence, "runtime", None) is not runtime
                or getattr(manual_scope_fence, "ledger", None)
                    is not getattr(runtime, "_ledger", None)):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    if manual_scope is not None:
        if not _manual_resource_scope_matches(manual_scope, owner, view):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    if validation_scope is not None:
        if not _manual_source_local_validation_scope_matches(
                validation_scope, owner, view):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        if manual_scope_fence is None:
            return view
    if manual_scope is not None:
        if manual_scope_fence is None:
            return view
    if manual_scope_fence is None:
        view.assert_current()
    else:
        view.assert_current(_manual_scope_fence=manual_scope_fence)
    return view


def daily_source_selected_spec(owner):
    view = current_daily_scope_source_view(owner)
    if view is not None:
        return view.spec
    return getattr(getattr(owner, "_runtime", None), "_daily_research_spec", None)


def daily_source_read_symbols(owner, spec):
    """Account-held read membership is separate from business universe rules."""
    view = current_daily_scope_source_view(owner)
    if view is not None and view.spec is spec:
        return view.read_symbols
    return spec.symbols


def _daily_read_source_purpose_allowed(read_purpose, purpose):
    """Keep listing metadata exclusive to the current manual new-order view."""
    if read_purpose not in {
        "RESEARCH_TASK", "ACCOUNT_OBSERVATION", "COMMITTED_ORDER", "MANUAL_NEW_ORDER",
    }:
        return False
    if purpose in {"DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"}:
        return True
    return purpose == "DAILY_LISTING_FACTS" and read_purpose == "MANUAL_NEW_ORDER"


def daily_read_source_rights_binding(owner, *, purpose="DAILY_PAPER_FACTS"):
    """Describe scoped field use on its original owners.

    The original acquisition also needs MODEL_QUALIFICATION for normalized
    research fields in RAW responses and QFQ. That static source prerequisite
    never authorizes any actual model call from an account-observation view.
    DAILY_LISTING_FACTS is admitted only for the manual new-order view.
    """
    view = current_daily_scope_source_view(owner)
    return _daily_read_source_rights_binding_from_view(owner, view, purpose=purpose)


def _daily_read_source_rights_binding_from_view(owner, view, *, purpose="DAILY_PAPER_FACTS"):
    """Build a non-authorizing DATA binding from a just-validated local view.

    Callers that use this projection must keep it in the synchronous local
    calculation and pass any candidate capability through the original rights
    revalidation method before using it. This helper does not validate freshness
    or grant authority.
    """
    entry = getattr(_SELECTIONS, "entry", None)
    if (type(view) is not _DailyScopeSourceView or view._issuer is not _ISSUER
            or view.owner is not owner or type(entry) is not tuple or len(entry) != 2
            or entry[0] is not owner or entry[1] is not view):
        _reject()
    if view is None or not _daily_read_source_purpose_allowed(view.purpose, purpose):
        _reject()
    context = view.account_context or view.order_context
    resource_digest_reader = (
        PaperRuntimeResources.daily_manual_resources_scope_digest
        if view.purpose == "MANUAL_NEW_ORDER"
        else PaperRuntimeResources.daily_read_resources_scope_digest
    )
    manual_scope = _MANUAL_RIGHTS_RESOURCE_SCOPE.get()
    if manual_scope is None:
        digest_kwargs = {
            "application": view.application,
            "profile_lease": view.application._profile_lease,
            "execution_policy": view.application._spec.policy,
        }
        if view.purpose == "COMMITTED_ORDER":
            digest_kwargs["_validated_daily_read_view"] = view
        resources_digest = resource_digest_reader(view.resources, **digest_kwargs)
    else:
        if (resource_digest_reader is not _MANUAL_RESOURCE_SCOPE_DIGEST
                or not _manual_resource_scope_matches(manual_scope, owner, view)):
            _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        resources_digest = manual_scope[7]
    body = {
        "schema_id": "AQN-PAPER-DAILY-READ-SCOPE/1",
        "read_purpose": view.purpose,
        "source_purpose": purpose,
        "resource_binding_digest": resources_digest,
        "policy_digest": hashlib.sha256(canonical(view.spec.policy.manifest()).encode("utf-8")).hexdigest(),
        "calendar_id": view.spec.calendar_id,
        "trading_days": list(view.spec.calendar_days),
        "read_symbols": list(view.read_symbols),
    }
    if view.purpose == "RESEARCH_TASK":
        context = view.research_read_context
        if context is None:
            _reject()
        body.update({
            "root_configuration_digest": context.root_configuration_digest,
            "scope_id": context.scope_id,
            "task_key": context.task_key,
            "ledger_version": context.ledger_version,
            "ledger_state_digest": context.ledger_state_digest,
            "scheduler_head": list(context.scheduler_head),
            "research_read_context": context.binding(),
        })
    elif view.purpose == "ACCOUNT_OBSERVATION":
        if context is None:
            _reject()
        body.update({
            "root_configuration_digest": context.root_configuration_digest,
            "scope_id": context.scope.scope_id,
            "observation_trading_day": context.observation_trading_day,
            "reference_trading_day": context.reference_trading_day,
            "closing": context.closing,
            "ledger_version": context.ledger_version,
            "ledger_state_digest": context.ledger_state_digest,
            "scheduler_head": context.scheduler_head,
        })
    elif view.purpose == "COMMITTED_ORDER":
        if context is None:
            _reject()
        body.update({
            "root_configuration_digest": context.root_configuration_digest,
            "scope_id": context.scope.scope_id,
            "order_id": context.order_id,
            "execution_policy_digest": hashlib.sha256(canonical(context.execution_policy.manifest()).encode("utf-8")).hexdigest(),
            "ledger_version": view._order_book_version,
            "ledger_state_digest": view._order_book_digest,
            "scheduler_head": view._order_scheduler_head,
        })
    else:
        if context is None:
            _reject()
        body.update({
            "root_configuration_digest": context.root_configuration_digest,
            "manual_decision_trading_day": context.observation_trading_day,
            "reference_trading_day": context.reference_trading_day,
            "scope_id": context.scope.scope_id,
            "ledger_version": context.ledger_version,
            "ledger_state_digest": context.ledger_state_digest,
            "scheduler_head": list(context.scheduler_head),
        })
    return {
        "resources": view.resources, "application": view.application,
        "profile_lease": view.application._profile_lease,
        "execution_policy": view.spec.policy,
        "configuration_digest": context.root_configuration_digest,
        "resource_binding_digest": resources_digest,
        "qualified_scope_digest": hashlib.sha256(canonical(body).encode("utf-8")).hexdigest(),
        "symbols": view.read_symbols, "purpose": purpose,
    }


def daily_account_source_rights_binding(owner, *, purpose="DAILY_PAPER_FACTS"):
    view = current_daily_scope_source_view(owner)
    if view is None or view.purpose != "ACCOUNT_OBSERVATION":
        _reject()
    return daily_read_source_rights_binding(owner, purpose=purpose)


def daily_manual_source_rights_binding(owner, *, purpose="DAILY_PAPER_FACTS"):
    view = current_daily_scope_source_view(owner)
    if view is None or view.purpose != "MANUAL_NEW_ORDER":
        _reject()
    return daily_read_source_rights_binding(owner, purpose=purpose)


@contextmanager
def _manual_rights_resource_validation_scope(owner):
    """Reuse one locally validated manual resource digest for one rights call."""
    selected = getattr(_SELECTIONS, "entry", None)
    if (type(selected) is not tuple or len(selected) != 2
            or selected[0] is not owner):
        _reject()
    view = selected[1]
    if (type(view) is not _DailyScopeSourceView or view.owner is not owner
            or view.purpose != "MANUAL_NEW_ORDER" or view.task is not None):
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    if (PaperRuntimeResources.daily_manual_resources_scope_digest
            is not _MANUAL_RESOURCE_SCOPE_DIGEST
            or _MANUAL_RIGHTS_RESOURCE_SCOPE.get() is not None):
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    application = view.application
    resources = view.resources
    try:
        profile_lease = application._profile_lease
        execution_policy = application._spec.policy
    except Exception:
        _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
    reader = _MANUAL_RESOURCE_SCOPE_DIGEST
    initial_digest = reader(
        resources, application=application,
        profile_lease=profile_lease, execution_policy=execution_policy,
    )
    scope = (
        owner, view, resources, application, profile_lease,
        execution_policy, reader, initial_digest,
    )
    token = _MANUAL_RIGHTS_RESOURCE_SCOPE.set(scope)
    body_error = None
    try:
        yield None
    except BaseException as exc:
        body_error = exc
        raise
    finally:
        _MANUAL_RIGHTS_RESOURCE_SCOPE.reset(token)
        try:
            selected = getattr(_SELECTIONS, "entry", None)
            if (type(selected) is not tuple or len(selected) != 2
                    or selected[0] is not owner or selected[1] is not view):
                _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
            if PaperRuntimeResources.daily_manual_resources_scope_digest is not reader:
                _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
            final_digest = reader(
                resources, application=application,
                profile_lease=profile_lease, execution_policy=execution_policy,
            )
            if final_digest != initial_digest:
                _reject("PAPER_DAILY_MANUAL_RESOURCES_SCOPE_NOT_CURRENT")
        except BaseException:
            if body_error is None or isinstance(body_error, Exception):
                raise


def _require_daily_read_source_rights(owner, *, purpose, read_purpose):
    """Check daily read rights, reusing only the manual call's local policy read."""
    if read_purpose == "MANUAL_NEW_ORDER":
        from aq_next.data.paper_daily_acquisition import _factory_policy_validation_scope

        with _factory_policy_validation_scope(owner):
            with _manual_rights_resource_validation_scope(owner):
                return _require_daily_read_source_rights_current(
                    owner, purpose=purpose, read_purpose=read_purpose,
                )
    return _require_daily_read_source_rights_current(
        owner, purpose=purpose, read_purpose=read_purpose,
    )


def _require_daily_read_source_rights_current(owner, *, purpose, read_purpose):
    """Consume exact original source-use rights, without granting model/order authority."""
    from aq_next.data.paper_market_data import (
        PaperMarketDataError, PaperMarketQualificationSourceRights, _personal_daily_qualification,
    )

    view = current_daily_scope_source_view(owner)
    if view is None or view.purpose != read_purpose:
        _reject()
    binding = daily_read_source_rights_binding(owner, purpose=purpose)
    if (ObservedPaperMarketData.issue_qualification_source_rights is not _SOURCE_ISSUE
            or ObservedPaperMarketData.revalidate_qualification_source_rights is not _SOURCE_REVALIDATE):
        _reject()

    def permitted(capability):
        if type(capability) is not PaperMarketQualificationSourceRights:
            return False
        if capability.qualification == "SOURCE":
            return True
        if (read_purpose not in {"RESEARCH_TASK", "ACCOUNT_OBSERVATION", "COMMITTED_ORDER", "MANUAL_NEW_ORDER"}
                or not _personal_daily_qualification(capability.qualification,
                    capability.provider_contract_id, capability.provider_id)):
            return False
        from aq_next.data.personal_research_source import personal_source_policy

        # Model qualification may have ended or been revoked for an accepted
        # order. Its current data policy still must be the original resource's
        # same-revision, same-Lease assertion; no task/model capability is read.
        check = view.resources.personal_research_policy_assert_current
        if (not callable(check)
                or check is not view._qualification._resource_bindings.get("personal_research_policy_assert_current")):
            raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_REVOKED")
        policy = personal_source_policy(owner)
        if policy is None or check() != policy:
            raise PaperMarketDataError("PERSONAL_RESEARCH_POLICY_REVOKED")
        # Every true result is consumed immediately by the original exact
        # _SOURCE_REVALIDATE below, which rechecks this capability's source,
        # view, owner, and Lease. The enclosing call-local manual scope keeps
        # the full clock/control admission at its own entry and exit.
        return True
    # Reuse only an exact current original-owner capability. New account-book
    # or reference-day facts get a different scope; no Root grant is relabelled.
    for entry in reversed(tuple(owner._qualification_source_rights_issued.values())):
        if type(entry) is not tuple or len(entry) != 5:
            continue
        capability = entry[0]
        if (type(capability) is not PaperMarketQualificationSourceRights
                or capability._owner is not owner
                or capability._policy is not binding["execution_policy"]
                or capability.purpose != binding["purpose"]
                or capability.resource_binding_digest != binding["resource_binding_digest"]
                or capability.qualified_scope_digest != binding["qualified_scope_digest"]
                or capability.symbols != binding["symbols"]):
            continue
        if not permitted(capability):
            continue
        checked = _SOURCE_REVALIDATE(
            owner, capability, **binding,
        )
        if checked is capability:
            return capability
    if view.financial_only_execution_active:
        raise PaperMarketDataError("PAPER_DAILY_SCOPE_FINANCIAL_ONLY")
    capability = _SOURCE_ISSUE(owner, **binding)
    if not permitted(capability):
        raise PaperMarketDataError(
            owner.last_qualification_source_rights_error or "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
        )
    if _SOURCE_REVALIDATE(owner, capability, **binding) is not capability:
        raise PaperMarketDataError("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")
    return capability


def require_daily_account_source_rights(owner, *, purpose="DAILY_PAPER_FACTS"):
    return _require_daily_read_source_rights(owner, purpose=purpose, read_purpose="ACCOUNT_OBSERVATION")


def require_daily_order_source_rights(owner, *, purpose="DAILY_PAPER_FACTS"):
    return _require_daily_read_source_rights(owner, purpose=purpose, read_purpose="COMMITTED_ORDER")


def require_daily_manual_source_rights(owner, *, purpose="DAILY_PAPER_FACTS"):
    return _require_daily_read_source_rights(owner, purpose=purpose, read_purpose="MANUAL_NEW_ORDER")


def require_daily_research_source_rights(owner, *, purpose="DAILY_PAPER_FACTS"):
    return _require_daily_read_source_rights(owner, purpose=purpose, read_purpose="RESEARCH_TASK")


@contextmanager
def daily_scope_source_view(*, owner, resources, application, task):
    if getattr(_SELECTIONS, "entry", None) is not None:
        _reject()
    spec, factory, qualification, lease, read_context = _root_owners(
        owner, resources, application, task,
    )
    initial_book = application._runtime._ledger.snapshot()
    initial_book_json = canonical(initial_book)
    if (
        type(initial_book.get("version")) is not int
        or initial_book["version"] != read_context.ledger_version
        or hashlib.sha256(initial_book_json.encode("utf-8")).hexdigest()
            != read_context.ledger_state_digest
    ):
        _reject("DAILY_SCOPE_RESEARCH_READ_CHANGED")
    view = _DailyScopeSourceView(
        owner=owner, resources=resources, application=application, task=task,
        root_spec=application._spec, spec=spec, _factory=factory,
        _factory_revision=factory.source_revision,
        _qualification=qualification,
        _owner_generation=owner._qualification_source_rights_generation,
        _lease_generation=lease.lifecycle_generation, _issuer=_ISSUER,
        _research_read_context=read_context, _initial_book_json=initial_book_json,
    )
    _SELECTIONS.entry = (owner, view)
    try:
        view.assert_current()
        yield view
        execution = view._completed_result_execution
        if execution is None:
            view.assert_current()
        else:
            current_context = _task_view_current_owners(view)
            _assert_completed_result_execution_current(
                view, execution, current_context, allow_completed=True,
            )
    finally:
        _SELECTIONS.__dict__.clear()


def _assert_daily_research_batch_view(view, *, task):
    entry = getattr(_SELECTIONS, "entry", None)
    if (type(view) is not _DailyScopeSourceView
            or view._issuer is not _ISSUER or view.purpose != "RESEARCH_TASK"
            or type(task) is not ScheduledPaperResearch or view.task is not task
            or type(entry) is not tuple or len(entry) != 2
            or entry[0] is not view.owner or entry[1] is not view):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")


def _daily_research_batch_input(view, *, task):
    _assert_daily_research_batch_view(view, task=task)
    bound = view._research_batch_input
    if (type(bound) is not _DailyResearchBatchInput or bound.task is not task
            or bound.read_context is not view.research_read_context):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    return bound


def bind_daily_scope_research_batch_input(
    view, *, task, runner, snapshot, batch, screened_symbols, excluded_symbols,
):
    """Bind the original App selection once, before research/model dispatch."""
    from aq_next.daily_scope_automatic_exit import (
        DailyScopeResearchBatch, select_daily_scope_research_batch,
    )
    from aq_next.data.snapshots import Snapshot
    from aq_next.paper_application import _ScheduledResearchRunner, _cycle_index

    _assert_daily_research_batch_view(view, task=task)
    if (type(runner) is not _ScheduledResearchRunner
            or view.application._scheduler._runner is not runner
            or runner._runtime is not view.application._runtime
            or type(snapshot) is not Snapshot or type(batch) is not DailyScopeResearchBatch
            or type(excluded_symbols) is not tuple
            or view._research_batch_input is not None or view._completed_result_execution is not None):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    view.assert_current()
    context = view.research_read_context
    if (batch != select_daily_scope_research_batch(
            context, business_symbols=view.spec.symbols, screened_symbols=screened_symbols,
            cycle_index=_cycle_index(view.spec.schedule, task.scheduled_for), limit=batch.limit)):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")

    by_id = canonical_instrument_identity
    excluded_ids = set(map(by_id, excluded_symbols))
    if (task.preset_activation_binding is None
            and excluded_ids != set(map(by_id, view.root_spec.exclude_symbols))):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    requested = tuple(map(by_id, batch.research_symbols))
    runtime = view.application._runtime
    if runtime._instrument_ids(snapshot, batch.research_symbols) != requested:
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    held, pending = set(map(by_id, batch.held_symbols)), set(map(by_id, batch.pending_symbols))
    pending_only = pending - held
    # Membership in the full obligation list is not screening. Preserve a
    # held name already selected by the original screen, but never treat a
    # pending-only name as approval to increase exposure.
    screened_ids = set(map(by_id, batch.screened_symbols))
    business_ids = set(map(by_id, context.business_symbols))
    increase = (set(requested) & screened_ids & business_ids) - excluded_ids - pending_only
    object.__setattr__(view, "_research_batch_input", _DailyResearchBatchInput(
        task, context, batch, snapshot, requested, frozenset(increase), frozenset(pending_only),
    ))


def assert_daily_scope_research_input(runtime, *, task, snapshot, symbols):
    """Bind this live read to its exact bounded request, without granting rights."""
    entry = getattr(_SELECTIONS, "entry", None)
    if entry is None:
        # Original standalone read/diagnostic contexts do not issue any new
        # scheduled order authority; the fresh acceptance guard is mandatory.
        return
    view = entry[1] if type(entry) is tuple and len(entry) == 2 else None
    bound = _daily_research_batch_input(view, task=task)
    if (view.application._runtime is not runtime or bound.snapshot is not snapshot
            or type(symbols) is not tuple or symbols != bound.batch.research_symbols):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    view.assert_current()


def daily_scope_research_intent_guard(runtime, *, task, result, intent):
    """Return a local check for one issued result's fresh scheduled action."""
    entry = getattr(_SELECTIONS, "entry", None)
    view = entry[1] if type(entry) is tuple and len(entry) == 2 else None
    bound = _daily_research_batch_input(view, task=task)
    execution = view._completed_result_execution
    if (view.application._runtime is not runtime or type(execution) is not _CompletedResultExecution
            or execution.result is not result or execution.research_batch_input is not bound):
        _reject("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
    view.assert_current()
    instrument = canonical_instrument_identity(intent.instrument_id)

    def verify(*, terms=None):
        # May run under the original Ledger commit/gate lock. This check takes
        # no locks, reads no store, and cannot recreate a missing batch.
        try:
            same_batch = _daily_research_batch_input(view, task=task) is bound
        except DailyScopeSourceViewError as exc:
            raise LedgerError(exc.code) from None
        if (not same_batch or view._completed_result_execution is not execution
                or not execution.active or execution.result is not result
                or result.intent_for(intent.instrument_id) is not intent
                or instrument not in bound.requested_ids):
            raise LedgerError("DAILY_SCOPE_RESEARCH_BATCH_NOT_CURRENT")
        if instrument in bound.pending_only_ids and intent.action != "HOLD":
            raise LedgerError("DAILY_SCOPE_PENDING_ORDER_REVIEW_ONLY")
        if intent.action in {"BUY", "ADD"} and instrument not in bound.increase_ids:
            raise LedgerError("DAILY_SCOPE_RESEARCH_INCREASE_NOT_SCREENED")
        if terms is not None and (
            type(terms) is not dict or canonical_instrument_identity(terms.get("instrument_id")) != instrument
            or terms.get("side") != {"BUY": "BUY", "ADD": "BUY", "REDUCE": "SELL", "EXIT": "SELL"}.get(intent.action)
        ):
            raise LedgerError("DAILY_SCOPE_RESEARCH_BATCH_TERMS_MISMATCH")

    return verify


@contextmanager
def daily_scope_completed_result_execution(*, owner, resources, application, task, result):
    """Allow only exact original result receipts to advance a selected task book.

    This nested stage never refreshes a research input or grants data/model
    authority. Its only book change is a contiguous chain of Session anchored,
    original Coordinator/Ledger accepts for this registered result.
    """
    view = current_daily_scope_source_view(owner)
    if (
        view is None or view.purpose != "RESEARCH_TASK"
        or view.owner is not owner or view.resources is not resources
        or view.application is not application or view.task is not task
        or view._completed_result_execution is not None
    ):
        _reject("DAILY_SCOPE_RESULT_EXECUTION_NOT_CURRENT")
    view.assert_current()
    runtime = application._runtime
    from aq_next.runtime import (
        RuntimeResearchResult, _fingerprint, _research_result_fingerprint,
    )
    from aq_next.paper_session import PaperSessionStore

    if type(result) is not RuntimeResearchResult:
        _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")
    initial_book = json.loads(view._initial_book_json)
    if (
        type(result.ledger_version) is not int
        or result.ledger_version > view.research_read_context.ledger_version
        or runtime._ledger.snapshot() != initial_book
    ):
        _reject("DAILY_SCOPE_RESULT_BOOK_NOT_CURRENT")
    binding = runtime._result_snapshot_bindings.get(getattr(result, "result_id", None))
    if type(binding) is not dict:
        _reject("DAILY_SCOPE_RESULT_REGISTRATION_NOT_CURRENT")
    batch_input = _daily_research_batch_input(view, task=task)
    result_fingerprint = _research_result_fingerprint(result)
    store = runtime._session_store
    if (
        type(store) is not PaperSessionStore
        or store._profile_lease is not application._profile_lease
        or store._configuration_digest != application._spec.account_configuration_digest
    ):
        _reject("DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT")
    try:
        meta, _rows, session_head, _previous = store._read_verified()
    except Exception:
        _reject("DAILY_SCOPE_RESULT_SESSION_NOT_CURRENT")
    execution = _CompletedResultExecution(
        result=result, result_fingerprint=result_fingerprint,
        snapshot_binding=binding,
        snapshot_binding_fingerprint=_fingerprint(binding),
        initial_book_json=view._initial_book_json,
        session_id=meta.get("session_id"),
        session_profile_binding=meta.get("profile_binding"),
        session_head=session_head,
        research_batch_input=batch_input,
    )
    # Before the financial-only scope is published, check the actual issued
    # result and its existing common Snapshot. No new acquisition or search.
    from aq_next.data.paper_daily_source_consumer import _prepare_completed_daily_valuation

    _assert_completed_result_registration(view, execution)
    execution.daily_valuation_basis = _prepare_completed_daily_valuation(owner, view, execution)
    object.__setattr__(view, "_completed_result_execution", execution)
    try:
        current_context = _task_view_current_owners(view)
        _assert_completed_result_execution_current(view, execution, current_context)
        yield view
    finally:
        try:
            current_context = _task_view_current_owners(view)
            _assert_completed_result_execution_current(view, execution, current_context)
        except Exception:
            execution.active = False
            execution.completed = False
            raise
        execution.active = False
        execution.completed = True


class _PausedDailyResearchRights:
    def __init__(self, *, owner, application, instrument_ids, request_id, assert_current, issuer):
        if issuer is not _ISSUER or not callable(assert_current):
            _reject()
        self._owner = owner
        self._application = application
        self._spec = application._spec
        self._instruments = instrument_ids
        self._request_id = request_id
        self._nonce = object()
        self._assert_current = assert_current
        self._thread = get_ident()
        self._active = True
        self._entries = {}
        self._rights = {}

    def registry(self, owner):
        if (not self._active or get_ident() != self._thread or owner is not self._owner
                or self._application._spec is not self._spec):
            _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")
        return self._entries

    def require_request(self, owner, request_id, instrument_ids):
        self.registry(owner)
        if request_id != self._request_id or tuple(instrument_ids) != self._instruments:
            _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")

    def __call__(self, owner, spec, instruments, *, purpose):
        self.registry(owner)
        self._assert_current()
        if (spec is not self._spec or tuple(instruments) != self._instruments
                or purpose not in self._rights):
            _reject("PAPER_DAILY_SOURCE_RIGHTS_NOT_READY")
        cap, binding = self._rights[purpose]
        return _SOURCE_REVALIDATE(owner, cap, **binding, _research_registry=self)


@contextmanager
def paused_daily_research_source_rights(
    *, owner, resources, application, instrument_ids, request_id, assert_current,
):
    """Issue only current market input rights into a request-local registry."""
    from aq_next.data.paper_market_data import PaperMarketDataError
    from aq_next.data.personal_research_source import personal_source_policy, personal_supported_symbols

    assert_current()
    if application._auto_tick or application._scheduler.status().get("plan_state") not in {"PAUSED", "STOPPED"}:
        _reject("DAILY_OBSERVATION_REQUIRES_SAME_PAUSED_ACCOUNT")
    spec = application._spec
    scope = resources.model_qualification_probe_scope(
        application=application, profile_lease=application._profile_lease, execution_policy=spec.policy,
    )
    eligible = scope.symbols
    if personal_source_policy(owner) is not None:
        eligible = personal_supported_symbols(owner, eligible)
    if not instrument_ids or any(re.fullmatch(r"CN\.(SH|SZ|BJ)\.\d{6}", item) is None for item in instrument_ids):
        _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
    requested = {f"{item[6:]}.{item[3:5]}" for item in instrument_ids}
    bound_symbols = tuple(item for item in eligible if item in requested)
    if set(bound_symbols) != requested:
        _reject("PAPER_DAILY_SOURCE_SCOPE_OUT_OF_OWNER")
    scoped = _PausedDailyResearchRights(
        owner=owner, application=application, instrument_ids=instrument_ids, request_id=request_id,
        assert_current=assert_current, issuer=_ISSUER,
    )
    try:
        for purpose in ("DAILY_PAPER_FACTS", "MODEL_QUALIFICATION"):
            assert_current()
            binding = dict(resources=resources, application=application, profile_lease=application._profile_lease,
                           execution_policy=spec.policy, configuration_digest=spec.account_configuration_digest,
                           resource_binding_digest=scope.resource_binding_digest, qualified_scope_digest=scope.qualified_scope_digest,
                           symbols=bound_symbols, purpose=purpose)
            capability = _SOURCE_ISSUE(owner, **binding, _research_registry=scoped)
            if capability is None or capability.qualification not in {"SOURCE", "PERSONAL_RESEARCH"}:
                raise PaperMarketDataError(
                    owner.last_qualification_source_rights_error or "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
                )
            scoped._rights[purpose] = capability, binding
        yield scoped
        assert_current()
    finally:
        # No ordinary consumer can see these entries, and no global
        # revocation is needed to end the request.
        scoped._active = False
        scoped._entries.clear()
        scoped._rights.clear()


@contextmanager
def daily_scope_account_source_view(*, owner, resources, application, reading=None, trading_day=None):
    """D028 account-only data view; it cannot act as a research task."""
    if getattr(_SELECTIONS, "entry", None) is not None:
        _reject()
    spec, factory, qualification, lease, context = _account_owners(
        owner, resources, application, reading=reading, trading_day=trading_day,
    )
    view = _DailyScopeSourceView(
        owner=owner, resources=resources, application=application, task=None,
        root_spec=application._spec, spec=spec, _factory=factory,
        _factory_revision=factory.source_revision, _qualification=qualification,
        _owner_generation=owner._qualification_source_rights_generation,
        _lease_generation=lease.lifecycle_generation, _issuer=_ISSUER,
        purpose="ACCOUNT_OBSERVATION", _account_context=context,
    )
    _SELECTIONS.entry = (owner, view)
    try:
        view.assert_current()
        yield view
        view.assert_current()
    finally:
        _SELECTIONS.__dict__.clear()


@contextmanager
def daily_scope_manual_source_view(*, owner, resources, application, reading=None):
    """Select current effective-day data for a new manual-order preview only.

    This remains a data view. It rechecks the original Root qualification and
    account selection on use; SOURCE, model, readiness and execution authority
    remain with their existing owners.
    """
    if getattr(_SELECTIONS, "entry", None) is not None:
        _reject()
    spec, factory, qualification, lease, context = _manual_owners(
        owner, resources, application, reading=reading,
    )
    view = _DailyScopeSourceView(
        owner=owner, resources=resources, application=application, task=None,
        root_spec=application._spec, spec=spec, _factory=factory,
        _factory_revision=factory.source_revision, _qualification=qualification,
        _owner_generation=owner._qualification_source_rights_generation,
        _lease_generation=lease.lifecycle_generation, _issuer=_ISSUER,
        purpose="MANUAL_NEW_ORDER", _account_context=context,
    )
    _SELECTIONS.entry = (owner, view)
    try:
        view.assert_current()
        yield view
        view.assert_current()
    finally:
        _SELECTIONS.__dict__.clear()


@contextmanager
def daily_scope_order_source_view(*, owner, resources, application, order_id):
    """Read one original committed order through its own frozen data scope."""
    if getattr(_SELECTIONS, "entry", None) is not None:
        _reject()
    spec, factory, qualification, lease, context, book_digest, version, head = _order_owners(
        owner, resources, application, order_id,
    )
    view = _DailyScopeSourceView(
        owner=owner, resources=resources, application=application, task=None,
        root_spec=application._spec, spec=spec, _factory=factory,
        _factory_revision=factory.source_revision, _qualification=qualification,
        _owner_generation=owner._qualification_source_rights_generation,
        _lease_generation=lease.lifecycle_generation, _issuer=_ISSUER,
        purpose="COMMITTED_ORDER", _order_context=context,
        _order_book_digest=book_digest, _order_book_version=version, _order_scheduler_head=head,
    )
    _SELECTIONS.entry = (owner, view)
    try:
        view.assert_current()
        yield view
        view.assert_current()
    finally:
        _SELECTIONS.__dict__.clear()
