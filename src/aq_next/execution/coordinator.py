"""Trusted synthetic runtime orchestration; research intents carry no write capability."""
from contextlib import closing, contextmanager, nullcontext
from collections.abc import Mapping
from dataclasses import dataclass, replace as dataclass_replace
from datetime import date, datetime, time, timedelta
from decimal import Context, Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext
import hashlib
import inspect
import json
import math
import os
from pathlib import Path
import re
import secrets
import sqlite3
import stat
import threading
import time as monotonic_time
from threading import local

from aq_next.execution.finite_policy import SyntheticFinitePolicy
from aq_next.execution.lot_rules import board_lot_for
from aq_next.execution.round_quota_ledger import RoundQuotaAdmission, order_round_binding
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.persistence.ledger import (INTRADAY_MARKET_EVENT_TIMING, LEGACY_TARGET_DAY_TIMING,
                                        DAILY_NEXT_OPEN_TIMING, daily_open_capability,
                                        PAPER_SIMULATION_REFERENCE_SECONDS,
                                        PAPER_SIMULATION_SETTLE_SECONDS,
                                        ClockReading, LedgerError, OrderTerms, PaperLedgerStore, SHANGHAI,
                                        TERMINAL, canonical, event_allocation_policy_id, money,
                                        canonical_instrument_identity,
                                        execution_timing_capability, intraday_session_bounds,
                                        minute_bar_source_capability,
                                        instant, simulation_closeout_capability,
                                        selected_closeout_policy_capability,
                                        simulation_closeout_settle_by,
                                        PAPER_PHASE_EVIDENCE_CONTRACT_ID,
                                        phase_continuous_source_capability, _phase_v2_order)
from aq_next.execution.ashare_market_rules import (
    MarketContext,
    PriceEvidence,
    continuous_minute_bar_opportunity,
)
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.research.decision_pipeline import ResearchIntent, research_intent_payload


def manual_daily_scope_execution_policy(
    ledger, context, *, policy_id, calendar_id, held_exit_binding=None,
    current_risk_policy=None,
):
    """Validate an exact registered daily execution policy without granting authority."""
    from aq_next.daily_scope_account import DailyScopeAccountContext
    from aq_next.data.paper_daily_source_consumer import _bound_daily_valuation_policy
    from aq_next.execution.daily_held_exit import daily_held_exit_capability
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy

    if (type(context) is not DailyScopeAccountContext
            or context.scope.calendar_id != calendar_id
            or tuple(ledger.calendars.get(calendar_id, ())) != context.scope.trading_days
            or ledger.snapshot().get("calendar_bindings", {}).get(calendar_id)
                != list(context.scope.trading_days)
            or ledger.snapshot().get("policy_bindings", {}).get(context.scope.policy.policy_id)
                != canonical(context.scope.policy.manifest())):
        raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
    policy = ledger.policies.get(policy_id)
    if held_exit_binding is None:
        if (type(policy) is PaperDefaultPolicy
                and policy.daily_held_exit_json is not None):
            raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_REQUIRED")
        # This proves compatibility only; original App approval and final
        # financial admission remain separate owners.
        return _bound_daily_valuation_policy(
            ledger, context.scope.policy, policy,
        )

    from aq_next.daily_scope_exit_archive import (
        DailyHeldExitBinding, describe_daily_held_exit_binding,
    )

    state = ledger.snapshot()
    if (type(held_exit_binding) is not DailyHeldExitBinding
            or type(current_risk_policy) is not PaperDefaultPolicy
            or current_risk_policy.daily_held_exit_json is not None
            or ledger.policies.get(current_risk_policy.policy_id) is not current_risk_policy
            or state.get("policy_bindings", {}).get(current_risk_policy.policy_id)
                != canonical(current_risk_policy.manifest())
            or type(policy) is not PaperDefaultPolicy
            or canonical(policy.manifest()) != canonical(held_exit_binding.policy.manifest())
            or state.get("policy_bindings", {}).get(policy_id) != canonical(policy.manifest())):
        raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
    try:
        block = daily_held_exit_capability(policy.manifest())
        risk_digest = hashlib.sha256(
            canonical(current_risk_policy.manifest()).encode("utf-8")
        ).hexdigest()
        calendar_digest = hashlib.sha256(
            canonical(list(context.scope.trading_days)).encode("utf-8")
        ).hexdigest()
    except Exception as exc:
        raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID") from exc
    try:
        expected_binding = describe_daily_held_exit_binding(
            account_id=held_exit_binding.account_id,
            configuration_digest=held_exit_binding.configuration_digest,
            scope_id=held_exit_binding.scope_id,
            origin_order_ids=held_exit_binding.origin_order_ids,
            execution_policy=policy,
            trading_days=held_exit_binding.trading_days,
        )
    except Exception as exc:
        raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID") from exc
    if (
        held_exit_binding.account_id != state.get("account_id")
        or held_exit_binding.configuration_digest != context.root_configuration_digest
        or held_exit_binding.scope_id != context.scope.scope_id
        or held_exit_binding.calendar_id != calendar_id
        or tuple(held_exit_binding.trading_days) != tuple(context.scope.trading_days)
        or held_exit_binding.risk_policy_id != current_risk_policy.policy_id
        or held_exit_binding.risk_policy_digest != risk_digest
        or block["risk_policy_id"] != current_risk_policy.policy_id
        or block["risk_policy_digest"] != risk_digest
        or block["calendar_id"] != calendar_id
        or block["calendar_digest"] != calendar_digest
        or block["scope_id"] != context.scope.scope_id
        or block["configuration_id"] != context.root_configuration_digest
        or expected_binding != held_exit_binding
    ):
        raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
    return policy


def manual_daily_scope_exit_binding(
    selection, *, instrument_id=None, side=None, close_available=False,
):
    """Select one current registered version for an actual SELL identity."""
    from aq_next.daily_scope_exit_archive import DailyHeldExitBinding
    from aq_next.daily_scope_exit_selection import DailyScopeHeldExitSelection
    from aq_next.execution.daily_held_exit import daily_held_exit_capability

    if type(selection) is not DailyScopeHeldExitSelection:
        raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_INVALID")
    held = selection.held_context
    lots = tuple(getattr(held, "lots", ()))
    bindings = tuple(selection.bindings)
    if side != "SELL" and not close_available:
        if any(type(item) is DailyHeldExitBinding for item in bindings):
            return None
        return None
    if close_available:
        if not lots:
            return None
        if len(bindings) != 1 or type(bindings[0]) is not DailyHeldExitBinding:
            raise LedgerError("DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED")
        binding = bindings[0]
        block = daily_held_exit_capability(binding.policy.manifest())
        instruments = {lot.instrument_id for lot in lots}
        origins = {lot.originating_order_id for lot in lots}
        if (set(block["held_instrument_ids"]) != instruments
                or set(binding.origin_order_ids) != origins):
            raise LedgerError("DAILY_HELD_EXIT_CONTRACT_GROUP_PARTITION_REQUIRED")
        return binding
    if type(instrument_id) is not str:
        raise LedgerError("DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND")
    try:
        identity = canonical_instrument_identity(instrument_id)
    except Exception as exc:
        raise LedgerError("DAILY_HELD_EXIT_INSTRUMENT_NOT_BOUND") from exc
    target_lots = tuple(lot for lot in lots if lot.instrument_id == identity)
    if not target_lots:
        return None
    origins = {lot.originating_order_id for lot in target_lots}
    candidates = []
    for binding in bindings:
        if type(binding) is not DailyHeldExitBinding:
            continue
        block = daily_held_exit_capability(binding.policy.manifest())
        group_origins = {
            lot.originating_order_id for lot in lots
            if lot.instrument_id in set(block["held_instrument_ids"])
        }
        if (identity in block["held_instrument_ids"]
                and origins.issubset(set(binding.origin_order_ids))
                and group_origins == set(binding.origin_order_ids)):
            candidates.append(binding)
    if len(candidates) != 1:
        raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_NOT_READY")
    return candidates[0]


def manual_daily_scope_binding(context, *, account_id):
    """Freeze the original selected daily account scope into a manual preview."""
    from aq_next.daily_scope_account import DailyScopeAccountContext
    from aq_next.daily_scope_lineage import DailyScopeVersion
    from aq_next.paper_scheduler import ScheduleManifest

    if (type(context) is not DailyScopeAccountContext
            or type(context.scope) is not DailyScopeVersion
            or type(context.schedule) is not ScheduleManifest
            or type(account_id) is not str or not account_id
            or type(context.root_configuration_digest) is not str
            or not context.root_configuration_digest
            or type(context.ledger_version) is not int or context.ledger_version < 0
            or type(context.ledger_state_digest) is not str
            or re.fullmatch(r"[0-9a-f]{64}", context.ledger_state_digest) is None
            or type(context.read_symbols) is not tuple
            or type(context.held_instrument_ids) is not tuple
            or type(context.scheduler_head) is not tuple
            or type(context.closing) is not bool):
        raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
    scope = context.scope
    schedule = context.schedule
    if (type(scope.policy) is not PaperDefaultPolicy
            or schedule.calendar_id != scope.calendar_id
            or tuple(schedule.trading_days) != tuple(scope.trading_days)
            or any(type(value) is not str or not value for value in context.read_symbols)
            or any(type(value) is not str or not value for value in context.held_instrument_ids)):
        raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
    policy_manifest = scope.policy.manifest()
    calendar_days = list(scope.trading_days)
    schedule_body = {
        "schema": schedule.schema,
        "schedule_id": schedule.schedule_id,
        "version": schedule.version,
        "calendar_id": schedule.calendar_id,
        "trading_days": list(schedule.trading_days),
        "run_times": list(schedule.run_times),
        "window_start": schedule.window_start,
        "window_end": schedule.window_end,
        "freeze_time": schedule.freeze_time,
        "max_lateness_seconds": schedule.max_lateness_seconds,
        "max_clock_uncertainty_seconds": schedule.max_clock_uncertainty_seconds,
        "timezone": schedule.timezone,
        "daily_scope_binding_json": schedule.daily_scope_binding_json,
    }
    scope_record = scope.record()
    return {
        "schema": "AQN-PAPER-MANUAL-DAILY-SCOPE-BINDING/1",
        "account_id": account_id,
        "root_configuration_digest": context.root_configuration_digest,
        "scope_id": scope.scope_id,
        "scope_record": scope_record,
        "scope_digest": hashlib.sha256(canonical(scope_record).encode("utf-8")).hexdigest(),
        "schedule_id": schedule.schedule_id,
        "schedule_version": schedule.version,
        "schedule_digest": hashlib.sha256(canonical(schedule_body).encode("utf-8")).hexdigest(),
        "policy_id": scope.policy.policy_id,
        "policy_manifest_digest": hashlib.sha256(canonical(policy_manifest).encode("utf-8")).hexdigest(),
        "calendar_id": scope.calendar_id,
        "calendar_digest": hashlib.sha256(canonical(calendar_days).encode("utf-8")).hexdigest(),
        "observation_trading_day": context.observation_trading_day,
        "reference_trading_day": context.reference_trading_day,
        "closing": context.closing,
        "read_symbols": list(context.read_symbols),
        "held_instrument_ids": list(context.held_instrument_ids),
        "ledger_version": context.ledger_version,
        "ledger_state_digest": context.ledger_state_digest,
        "scheduler_head": list(context.scheduler_head),
    }


def manual_daily_scope_binding_status(
    saved, current, *, allow_book_change=False, allow_position_change_ids=(),
):
    """Return a public stale classification without weakening stable scope pins."""
    if type(saved) is not dict or type(current) is not dict:
        return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
    if saved.get("account_id") != current.get("account_id"):
        return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
    book_fields = {"ledger_version", "ledger_state_digest"}
    if not allow_book_change and any(saved.get(name) != current.get(name) for name in book_fields):
        return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
    position_fields = {"held_instrument_ids", "read_symbols"}
    allowed_ids = set(allow_position_change_ids)
    if any(type(value) is not str
           or re.fullmatch(r"CN\.(SH|SZ|BJ)\.[0-9]{6}", value) is None
           for value in allowed_ids):
        return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
    allowed_symbols = {
        parts[2] + "." + parts[1]
        for value in allowed_ids
        if len(parts := value.split(".")) == 3 and parts[0] == "CN"
    }
    saved_static = {
        name: value for name, value in saved.items()
        if name not in book_fields | position_fields
    }
    current_static = {
        name: value for name, value in current.items()
        if name not in book_fields | position_fields
    }
    if canonical(saved_static) != canonical(current_static):
        return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
    saved_held = saved.get("held_instrument_ids")
    current_held = current.get("held_instrument_ids")
    saved_symbols = saved.get("read_symbols")
    current_symbols = current.get("read_symbols")
    if (type(saved_held) is not list or type(current_held) is not list
            or type(saved_symbols) is not list or type(current_symbols) is not list
            or any(type(value) is not str or not value for value in saved_held + current_held)
            or any(type(value) is not str or not value for value in saved_symbols + current_symbols)
            or len(set(saved_held)) != len(saved_held)
            or len(set(current_held)) != len(current_held)
            or len(set(saved_symbols)) != len(saved_symbols)
            or len(set(current_symbols)) != len(current_symbols)
            or (set(saved_held) ^ set(current_held)) - allowed_ids
            or (set(saved_symbols) ^ set(current_symbols)) - allowed_symbols):
        return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
    return None


@dataclass(frozen=True)
class _AutomaticWeightPlanScope:
    coordinator: object
    ledger: object
    profile_lease: object
    clock_owner: object
    risk_owner: object
    command_key: str
    request_body: str
    plan_body: str


_PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_LOCK = threading.RLock()
_PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_ISSUED = threading.local()
_PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_SCHEMA = (
    "AQN-PAPER-COORDINATOR-SESSION-POINTER-REBIND/1"
)
_PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_FIELD = (
    "paper_session_binding.session_seq/session_digest"
)
_PRESET_ACTIVATION_BINDING_FIELDS = frozenset({
    "schema_id", "activation_command_key", "activation_task_key", "task_key",
    "schedule_id", "manifest_version", "scheduled_for", "preset_ref",
    "preset_digest", "configuration_digest", "qualification_report_digest",
    "request_digest", "activation_generation",
})
_APPROVED_STRATEGY_SWITCH_FIELDS = frozenset({
    "schema_id", "strategy_version", "strategy_digest",
    "expected_ledger_version", "old_order_snapshot_digest",
    "old_order_disposition",
})


def _validated_approved_strategy_switch(value):
    if not isinstance(value, Mapping) or set(value) != _APPROVED_STRATEGY_SWITCH_FIELDS:
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID")
    if (
        value.get("schema_id") != "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1"
        or type(value.get("strategy_version")) is not str
        or not value["strategy_version"]
        or len(value["strategy_version"]) > 128
        or any(ord(char) < 0x20 for char in value["strategy_version"])
        or type(value.get("expected_ledger_version")) is not int
        or value["expected_ledger_version"] < 0
        or value.get("old_order_disposition") not in {
            "KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS",
        }
        or any(
            type(value.get(name)) is not str
            or re.fullmatch(r"[0-9a-f]{64}", value[name]) is None
            for name in ("strategy_digest", "old_order_snapshot_digest")
        )
    ):
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID")
    return dict(value)


def _validated_preset_activation_binding(value, *, task_key):
    has_switch = isinstance(value, Mapping) and "strategy_switch" in value
    fields = _PRESET_ACTIVATION_BINDING_FIELDS | (
        {"strategy_switch"} if has_switch else set()
    )
    if not isinstance(value, Mapping) or set(value) != fields:
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID")
    ref = value.get("preset_ref")
    expected_schema = (
        "AQN-PAPER-PRESET-TASK-BINDING/2" if has_switch
        else "AQN-PAPER-PRESET-TASK-BINDING/1"
    )
    if (value.get("schema_id") != expected_schema
            or value.get("task_key") != task_key
            or type(value.get("activation_command_key")) is not str
            or not 1 <= len(value["activation_command_key"]) <= 256
            or any(ord(char) < 0x20 for char in value["activation_command_key"])
            or type(value.get("activation_task_key")) is not str
            or not value["activation_task_key"] or len(value["activation_task_key"]) > 256
            or type(value.get("schedule_id")) is not str or not value["schedule_id"]
            or type(value.get("manifest_version")) is not int or value["manifest_version"] < 1
            or type(value.get("scheduled_for")) is not str
            or type(value.get("activation_generation")) is not int
            or value["activation_generation"] < 1
            or not isinstance(ref, Mapping) or set(ref) != {"preset_id", "version"}
            or type(ref.get("preset_id")) is not str or not ref["preset_id"]
            or type(ref.get("version")) is not int or ref["version"] < 1
            or any(type(value.get(name)) is not str
                   or re.fullmatch(r"[0-9a-f]{64}", value[name]) is None
                   for name in ("preset_digest", "configuration_digest",
                                "qualification_report_digest", "request_digest"))):
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID")
    try:
        scheduled_for = datetime.fromisoformat(value["scheduled_for"])
    except ValueError as exc:
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID") from exc
    if scheduled_for.tzinfo is None or scheduled_for.utcoffset() is None:
        raise LedgerError("PAPER_PRESET_ACTIVATION_BINDING_INVALID")
    normalized = {**dict(value), "preset_ref": dict(ref)}
    if has_switch:
        normalized["strategy_switch"] = _validated_approved_strategy_switch(
            value["strategy_switch"]
        )
    return normalized


def _paper_coordinator_successor_registry() -> dict[int, tuple[object, dict[str, object]]]:
    """Return and prune only this thread's issued Coordinator successor rows."""
    registry = getattr(_PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_ISSUED, "rows", None)
    if registry is None:
        registry = {}
        _PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_ISSUED.rows = registry
    for key, (prior, _prior_facts) in tuple(registry.items()):
        try:
            prior._target_profile_lease.assert_snapshot_cut(prior._target_snapshot_cut)
        except Exception:
            registry.pop(key, None)
    return registry


def _coordinator_session_head_from_semantic_payload(payload: object) -> tuple[int, str]:
    """Read the verified PaperSession head from its complete semantic payload."""
    if type(payload) is not dict or type(payload.get("table_rows")) is not dict:
        raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
    rows = payload["table_rows"].get("handle_events")
    if type(rows) is not list:
        raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
    parsed = []
    for row in rows:
        if (
            type(row) is not list or len(row) != 7
            or type(row[0]) is not int or row[0] < 1
            or type(row[6]) is not str or re.fullmatch(r"[0-9a-f]{64}", row[6]) is None
        ):
            raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
        parsed.append((row[0], row[6]))
    if not parsed:
        return (0, "GENESIS")
    parsed.sort(key=lambda item: item[0])
    if [item[0] for item in parsed] != list(range(1, len(parsed) + 1)):
        raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
    return parsed[-1]


def _coordinator_pointer_rebinding_seal(
    *, session_rebinding, source_pointer, target_pointer,
    source_owner_head_sha256: str, target_owner_head_sha256: str,
) -> str:
    from aq_next.persistence.profile_backup import _owner_path_rebinding_payload

    fields = {
        "schema_id": _PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_SCHEMA,
        "owner_id": "PaperCoordinator",
        "field_path": _PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_FIELD,
        "relative_path": "jobs.sqlite3",
        "source_binding_sha256": session_rebinding.source_binding_sha256,
        "target_binding_sha256": session_rebinding.target_binding_sha256,
        "owner_operation_id": session_rebinding.owner_operation_id,
        "owner_operation_schema_id": session_rebinding.owner_operation_schema_id,
        "source_proof_sha256": session_rebinding.source_proof_sha256,
        "target_lease_generation": session_rebinding.target_lease_generation,
    }
    payload = {
        "schema": _PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_SCHEMA,
        "fields": fields,
        "session_owner_rebinding": _owner_path_rebinding_payload(session_rebinding),
        "source_pointer": list(source_pointer),
        "target_pointer": list(target_pointer),
        "source_coordinator_owner_head_sha256": source_owner_head_sha256,
        "target_coordinator_owner_head_sha256": target_owner_head_sha256,
    }
    return hashlib.sha256(canonical(payload).encode("utf-8")).hexdigest()


def _coordinator_make_session_pointer_rebinding(
    *, session_rebinding, source_pointer, target_pointer,
    source_owner_head_sha256: str, target_owner_head_sha256: str,
):
    from aq_next.persistence.profile_backup import OwnerPathRebinding

    if (
        type(source_pointer) is not tuple or len(source_pointer) != 2
        or type(target_pointer) is not tuple or len(target_pointer) != 2
        or source_pointer == target_pointer
    ):
        raise LedgerError("PAPER_COORDINATOR_SESSION_POINTER_REBIND_INVALID")
    return OwnerPathRebinding(
        schema_id=_PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_SCHEMA,
        owner_id="PaperCoordinator",
        field_path=_PROFILE_BACKUP_V8_COORDINATOR_SESSION_POINTER_REBIND_FIELD,
        relative_path="jobs.sqlite3",
        source_binding_sha256=session_rebinding.source_binding_sha256,
        target_binding_sha256=session_rebinding.target_binding_sha256,
        owner_operation_id=session_rebinding.owner_operation_id,
        owner_operation_schema_id=session_rebinding.owner_operation_schema_id,
        source_proof_sha256=session_rebinding.source_proof_sha256,
        target_lease_generation=session_rebinding.target_lease_generation,
        owner_seal=_coordinator_pointer_rebinding_seal(
            session_rebinding=session_rebinding,
            source_pointer=source_pointer,
            target_pointer=target_pointer,
            source_owner_head_sha256=source_owner_head_sha256,
            target_owner_head_sha256=target_owner_head_sha256,
        ),
    )
class PaperCoordinator:
    _MAX_CONFIRM_REPLANS = 2
    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "PaperCoordinator._verify/1"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 1
    _MANUAL_AUTO_PRICING = "PAPER_OBSERVED_PROTECTIVE_LIMIT@1"
    _MANUAL_AUTO_QUOTE_SCHEMA = "AQN-MANUAL-AUTO-QUOTE/1"
    _MANUAL_PREVIEW_REQUEST_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
    _MANUAL_CONFIRM_REQUEST_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"
    _MANUAL_PREVIEW_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW/1"
    _MANUAL_CONFIRM_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
    _MANUAL_PREVIEW_PLAN_SCHEMA = "AQN-PAPER-MANUAL-ORDER-PREVIEW-PLAN/1"
    _MANUAL_CONFIRM_PLAN_SCHEMA = "AQN-PAPER-MANUAL-ORDER-CONFIRM-PLAN/1"
    _MANUAL_PREVIEW_TTL = timedelta(minutes=2)
    _MANUAL_QUOTE_WAIT_SECONDS = 2.0
    _MANUAL_QUOTE_POLL_SECONDS = 0.05

    @contextmanager
    def _automatic_weight_plan_scope(self, key, request, plan):
        """Pin the verified original Jobs plan for this one admission only."""
        holder = self._automatic_weight_plan_inputs
        if getattr(holder, "value", None) is not None:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID")
        original = self._existing_plan(key, request)
        if (type(original) is not dict or canonical(original) != canonical(plan)
                or original.get("decision_schema_version") != 2
                or type(original.get("terms")) is not dict
                or type(original.get("valid_until")) is not str):
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID")
        scope = _AutomaticWeightPlanScope(
            self, self.ledger, self.profile_lease, self.ledger.clock,
            self.risk_gate, key, canonical(request), canonical(original),
        )
        holder.value = holder.issued = scope
        try:
            yield
        finally:
            holder.__dict__.clear()

    def _assert_automatic_weight_plan_current(
        self, *, risk_owner, terms, command_key, expected_version, reading,
    ):
        """Pure final fence; caller DTOs cannot create the original scope."""
        holder = self._automatic_weight_plan_inputs
        scope = getattr(holder, "value", None)
        if type(scope) is not _AutomaticWeightPlanScope:
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_NOT_READY")
        plan = json.loads(scope.plan_body)
        if (scope is not getattr(holder, "issued", None)
                or scope.coordinator is not self or scope.ledger is not self.ledger
                or scope.profile_lease is not self.profile_lease
                or scope.clock_owner is not self.ledger.clock
                or scope.risk_owner is not risk_owner or self.risk_gate is not risk_owner
                or scope.command_key != command_key
                or plan.get("expected_version") != expected_version
                or canonical(plan.get("terms")) != canonical(terms)
                or type(reading) is not ClockReading or reading.lower > reading.upper):
            raise LedgerError("PHASE_SELECTION_INTENT_BINDING_INVALID")
        self.profile_lease.assert_owner()
        if reading.upper >= instant(plan["valid_until"]):
            raise LedgerError("PAPER_WEIGHT_PLAN_EXPIRED")
        valuation = plan.get("valuation")
        if isinstance(valuation, dict) and valuation.get("schema") == "AQN-PAPER-PHASE-VALUATION/1":
            from aq_next.data.paper_phase_valuation import validate_issued_valuation
            validate_issued_valuation(self._phase_valuation_results.get(valuation.get("digest")), reading, valuation=valuation)
        elif isinstance(valuation, dict) and valuation.get("schema") == "AQN-PAPER-CLOSE-AUCTION-VALUATION/1":
            bound = self._close_auction_valuation_results.get(valuation.get("digest"))
            if type(bound) is not tuple or len(bound) != 2:
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
            resolution, prepared = bound
            current = self._bound_close_auction_valuation(resolution, prepared, reading)
            if canonical(current) != canonical(valuation):
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")

    @contextmanager
    def _admission_scope(self, commit_guard):
        with (commit_guard() if callable(commit_guard) else nullcontext()):
            try:
                yield
            except LedgerError as exc:
                refusal = getattr(exc, "risk_refusal", None)
                request = getattr(exc, "risk_request", None)
                if isinstance(refusal, dict) and isinstance(request, dict):
                    # The failed Ledger transaction is already closed. Persist
                    # its actual diagnostic in the existing verified job audit;
                    # it is not an admission and cannot create an order.
                    key = "risk-refusal:" + hashlib.sha256(canonical([request, refusal]).encode()).hexdigest()
                    self._saved_plan(key, request, lambda: {"refusal": refusal})
                raise
            finally:
                clear = getattr(self.risk_gate, "clear_admission_inputs", None)
                if callable(clear):
                    clear()

    def _assert_profile_transfer_acceptance_allowed(self):
        """Read the original migration authority inside the acceptance Lease scope."""
        from aq_next.persistence.profile_cut_authority import (
            ProfileCutAuthorityError,
            assert_profile_transfer_execution_allowed,
        )

        try:
            assert_profile_transfer_execution_allowed(profile_lease=self.profile_lease)
        except ProfileCutAuthorityError as exc:
            raise LedgerError(exc.code) from exc
        except Exception as exc:
            raise LedgerError("PROFILE_TRANSFER_STATE_INVALID") from exc

    def _risk_valuation(self, key, terms, version, valuation=None):
        """Acquire needed RAW inputs before entering the short admission guard."""
        if valuation is not None or self.ledger.command_receipt(key)["status"] != "ABSENT":
            return valuation
        daily_reference_required = (
            terms.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING
        )
        required = getattr(self.risk_gate, "valuation_required", None)
        if callable(required):
            # Older gates expose a zero-argument predicate. Bind before calling so
            # a TypeError raised inside a current gate cannot silently downgrade it.
            try:
                inspect.signature(required).bind(side=terms.get("side"))
            except (TypeError, ValueError):
                needs_valuation = required()
            else:
                needs_valuation = required(side=terms.get("side"))
        else:
            needs_valuation = False
        # Daily-next-open admission always binds its original daily reference,
        # even when the independent risk rules do not require quote valuation.
        if not needs_valuation and not daily_reference_required:
            return None
        state = self.ledger.snapshot()
        if state["version"] != version:
            raise LedgerError("VERSION_CONFLICT")
        if not callable(self._valuation_resolver):
            if daily_reference_required:
                raise LedgerError("PAPER_VALUATION_RESOLVER_UNAVAILABLE")
            if any(lot["quantity"] > 0 for lot in state["lots"]):
                raise LedgerError("DATA_STALE")
            return None  # cash-only NAV needs no fabricated market price
        policy = self.ledger.policies.get(terms.get("policy_id"))
        canonical_ids = (
            isinstance(policy, PaperDefaultPolicy)
            and policy.partial_fill_policy_id is not None
        )
        identity = canonical_instrument_identity if canonical_ids else (lambda value: value)
        symbols = tuple(sorted(
            {identity(lot["instrument_id"]) for lot in state["lots"] if lot["quantity"] > 0}
            | {identity(terms["instrument_id"])}
        ))
        with localcontext(Context(prec=50)):
            if isinstance(policy, PaperDefaultPolicy) and daily_open_capability(policy.manifest()) is not None:
                from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks

                reader = getattr(self.ledger.clock, "commit_reading", None)
                if not callable(reader):
                    raise LedgerError("PAPER_TRUSTED_CLOCK_COMMIT_READ_UNAVAILABLE")
                reading = reader()
                try:
                    cutoff = terms["knowledge_cutoff"]
                    decision = terms["decision_at"]
                    days = self.ledger.calendars[terms["calendar_id"]]
                except (KeyError, TypeError) as exc:
                    raise LedgerError("DAILY_DECISION_BINDING_INVALID") from exc
                marks = json.loads(canonical(dict(self._valuation_resolver(
                    symbols, terms["target_date"], knowledge_cutoff=cutoff,
                    decision_at=decision, reading=reading, policy=policy,
                    trading_days=days, account_id=state["account_id"],
                    ledger_version=state["version"],
                    **({"replay_clock_contract_id": terms["replay_clock_contract_id"]}
                       if terms.get("replay_clock_contract_id") else {}),
                ))))
                validate_daily_decision_marks(
                    marks, account_id=state["account_id"], ledger_version=state["version"],
                    instrument_ids=symbols, target_date=terms["target_date"], trading_days=days,
                    knowledge_cutoff=cutoff, decision_at=decision, policy=policy, reading=reading,
                    replay_clock_contract_id=terms.get("replay_clock_contract_id"),
                )
                return marks
            return json.loads(canonical(dict(self._valuation_resolver(symbols, terms["target_date"]))))

    def __init__(self, ledger: PaperLedgerStore, jobs_path: Path, *,
                 profile_lease: ProfileLease, price_resolver=None,
                 valuation_resolver=None, strict_sell_lots: bool = False,
                 risk_gate=None, phase_selection_resolver=None,
                 phase_selection_resources_scope_digest=None,
                 daily_listing_resolver=None):
        if (
            type(profile_lease) is not ProfileLease
            or profile_lease is not getattr(ledger, "profile_lease", None)
        ):
            raise LedgerError("PROFILE_LEASE_REQUIRED")
        self.profile_lease = profile_lease
        self.ledger = ledger
        # Optional pre-trade risk gate (T07a).  None keeps the legacy
        # behaviour exactly; a supplied gate sees every AUTO/MANUAL/REPLACE/
        # CANCEL command just before its durable ledger write.
        self.risk_gate = risk_gate
        # `/11` selection remains transient and belongs to the same Resources-
        # bound market-data owner as the original Paper runtime.  The digest
        # callback is only a scope input; the Registry must independently
        # validate it against its own owner identity and rights.
        self._phase_selection_resolver = phase_selection_resolver
        self._phase_selection_resources_scope_digest = phase_selection_resources_scope_digest
        if daily_listing_resolver is not None and not callable(daily_listing_resolver):
            raise LedgerError("DAILY_LISTING_RESOLVER_INVALID")
        self._daily_listing_resolver = daily_listing_resolver
        self._emergency_control_owner = None
        try:
            self.jobs_path = profile_lease.assert_store_path(jobs_path)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        except PathGuardError as exc:
            raise LedgerError("PAPER_COORDINATOR_CUT_PATH_UNTRUSTED") from exc
        # Optional product capability.  Controlled callers retain the legacy
        # finite-domain fallback; the real Paper product supplies a resolver
        # backed by a fresh observed quote before quantity/risk calculation.
        self._price_resolver = price_resolver
        self._valuation_resolver = valuation_resolver
        self._phase_valuation_results = {}
        self._close_auction_valuation_results = {}
        if type(strict_sell_lots) is not bool:
            raise LedgerError("STRICT_SELL_LOT_MODE_INVALID")
        self._strict_sell_lots = strict_sell_lots
        self._automatic_weight_plan_inputs = local()
        # Construction binds the original owner and target only. The first
        # authorized plan write creates the schema inside the Lease commit gate.

    def _require_daily_listing_age(
        self,
        *,
        instrument_id,
        target_date,
        policy,
        reading,
        knowledge_cutoff,
        decision_at,
    ) -> None:
        """Validate injected data-only listing facts for a new daily BUY."""
        resolver = self._daily_listing_resolver
        if not callable(resolver):
            raise LedgerError("DAILY_LISTING_RESOLVER_UNAVAILABLE")
        try:
            facts = resolver(
                instrument_id,
                target_date,
                policy=policy,
                reading=reading,
                knowledge_cutoff=knowledge_cutoff,
                decision_at=decision_at,
            )
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("DAILY_LISTING_FACTS_UNAVAILABLE") from exc
        if not isinstance(facts, Mapping):
            raise LedgerError("DAILY_LISTING_FACTS_UNAVAILABLE")
        minimum = getattr(policy, "effective_minimum_listing_calendar_months", None)
        if type(minimum) is not int:
            raise LedgerError("LISTING_AGE_POLICY_INVALID")
        from aq_next.execution.daily_listing_age import validate_daily_listing_age

        validate_daily_listing_age(
            facts,
            instrument_id=instrument_id,
            target_date=target_date,
            minimum_listing_calendar_months=minimum,
            knowledge_cutoff=knowledge_cutoff,
            decision_at=decision_at,
            reading=reading,
        )

    def bind_emergency_control_owner(self, scheduler) -> None:
        from aq_next.paper_scheduler import PaperScheduler

        if (type(scheduler) is not PaperScheduler
                or getattr(scheduler, "_profile_lease", None) is not self.profile_lease):
            raise LedgerError("PAPER_EMERGENCY_STOP_OWNER_INVALID")
        if self._emergency_control_owner not in {None, scheduler}:
            raise LedgerError("PAPER_EMERGENCY_STOP_OWNER_CONFLICT")
        self._emergency_control_owner = scheduler

    def _assert_emergency_stop_clear(self) -> None:
        owner = self._emergency_control_owner
        if owner is None:
            return
        try:
            status = owner.emergency_stop_status()
        except Exception as exc:
            raise LedgerError("PAPER_EMERGENCY_STOP_STATUS_UNAVAILABLE") from exc
        if type(status) is not dict or type(status.get("active")) is not bool:
            raise LedgerError("PAPER_EMERGENCY_STOP_STATUS_UNAVAILABLE")
        if status["active"]:
            raise LedgerError("PAPER_EMERGENCY_STOP_ACTIVE")

    def _db(self, *, write=False):
        try:
            self.profile_lease.assert_store_path(self.jobs_path)
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        if write:
            self.jobs_path.parent.mkdir(parents=True, exist_ok=True)
            try:
                self.profile_lease.assert_store_path(self.jobs_path)
            except ProfileLeaseError as exc:
                raise LedgerError(exc.code) from exc
            assert_owned_directory(self.jobs_path.parent)
            assert_sqlite_owned_paths(self.jobs_path, allow_missing=True)
            db = sqlite3.connect(self.jobs_path, timeout=5, isolation_level=None)
        else:
            assert_owned_directory(self.jobs_path.parent)
            assert_sqlite_owned_paths(self.jobs_path, allow_missing=False)
            if not self.jobs_path.is_file():
                raise LedgerError("JOB_STORE_NOT_INITIALIZED")
            db = sqlite3.connect(
                f"{self.jobs_path.as_uri()}?mode=ro", uri=True,
                timeout=5, isolation_level=None,
            )
        try:
            if write:
                assert_sqlite_owned_paths(self.jobs_path, allow_missing=False)
                db.execute("PRAGMA synchronous=FULL")
            else:
                db.execute("PRAGMA query_only=ON")
                assert_sqlite_owned_paths(self.jobs_path, allow_missing=False)
        except BaseException:
            db.close()
            raise
        return db

    @contextmanager
    def _read_db(self):
        try:
            with self.profile_lease.operation():
                if self.jobs_path.is_file():
                    db = self._db()
                else:
                    # An untouched profile has no job DB yet. A pure in-memory
                    # empty view preserves read-only status semantics without
                    # initializing the profile during a query.
                    self.profile_lease.assert_store_path(self.jobs_path)
                    assert_sqlite_owned_paths(self.jobs_path, allow_missing=True)
                    db = sqlite3.connect(":memory:", isolation_level=None)
                    self._ensure_schema(db)
                try:
                    yield db
                finally:
                    db.close()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    @staticmethod
    def _ensure_schema(db):
        db.execute("CREATE TABLE IF NOT EXISTS jobs(key TEXT PRIMARY KEY, input TEXT NOT NULL, plan TEXT NOT NULL)")
        db.execute("CREATE TABLE IF NOT EXISTS job_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, input TEXT NOT NULL, plan TEXT NOT NULL, previous TEXT NOT NULL, digest TEXT NOT NULL)")

    def initialize_storage(self) -> None:
        """Create the original jobs schema at an explicit owner mutation boundary.

        Construction and all query paths stay read-only. Session creation needs
        this empty, verified store before appending its binding sentinel.
        """
        try:
            with self.profile_lease.commit_operation():
                db = self._db(write=True)
                try:
                    db.execute("BEGIN IMMEDIATE")
                    self._ensure_schema(db)
                    self._verify(db)
                    db.commit()
                except BaseException:
                    db.rollback()
                    raise
                finally:
                    db.close()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    @staticmethod
    def _verify(db):
        expected, previous = {}, "GENESIS"
        for seq, key, request, plan, prior, digest in db.execute("SELECT * FROM job_events ORDER BY seq"):
            body = canonical([seq, key, request, plan, prior])
            if seq != len(expected) + 1 or prior != previous or hashlib.sha256(body.encode()).hexdigest() != digest or key in expected:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            expected[key] = (request, plan)
            previous = digest
        actual = {k: (i, p) for k, i, p in db.execute("SELECT key,input,plan FROM jobs")}
        if actual != expected:
            raise LedgerError("JOB_INTEGRITY_FAILURE")
        return len(expected), previous

    @staticmethod
    def _profile_backup_v8_root_identity(profile_lease):
        try:
            profile_lease.assert_owner()
            device_id, file_id = profile_lease._root_identity
            from aq_next.paper_profile import profile_binding

            binding = profile_binding(profile_lease.profile_root)
        except Exception as exc:
            raise LedgerError("PAPER_COORDINATOR_CUT_ROOT_INVALID") from exc
        if (type(device_id) is not int or type(file_id) is not int
                or type(binding) is not str or re.fullmatch(r"[0-9a-f]{64}", binding) is None):
            raise LedgerError("PAPER_COORDINATOR_CUT_ROOT_INVALID")
        return {
            "profile_binding_sha256": binding,
            "volume_id": str(device_id),
            "file_id": str(file_id),
        }

    @staticmethod
    def _profile_backup_v8_assert_exact_sqlite_schema(db, expected_sql):
        normalize = lambda value: re.sub(r"\s+", "", str(value)).casefold()
        objects = tuple(db.execute(
            "SELECT type,name,sql FROM sqlite_master "
            "WHERE substr(name,1,7) <> 'sqlite_' ORDER BY name"
        ))
        if (
            any(kind != "table" for kind, _name, _sql in objects)
            or {name for _kind, name, _sql in objects} != set(expected_sql)
        ):
            raise LedgerError("PAPER_COORDINATOR_CUT_SCHEMA_INVALID")
        for kind, name, sql in objects:
            expected = expected_sql.get(name)
            if kind != "table" or type(sql) is not str or normalize(sql) != normalize(expected):
                raise LedgerError("PAPER_COORDINATOR_CUT_SCHEMA_INVALID")
        return frozenset(expected_sql)

    @classmethod
    def _profile_backup_v8_assert_coordinator_schema(cls, db):
        return cls._profile_backup_v8_assert_exact_sqlite_schema(db, {
            "jobs": (
                "CREATE TABLE jobs(key TEXT PRIMARY KEY, input TEXT NOT NULL, "
                "plan TEXT NOT NULL)"
            ),
            "job_events": (
                "CREATE TABLE job_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, "
                "input TEXT NOT NULL, plan TEXT NOT NULL, previous TEXT NOT NULL, "
                "digest TEXT NOT NULL)"
            ),
            "paper_session_binding": (
                "CREATE TABLE paper_session_binding(id INTEGER PRIMARY KEY CHECK(id=1), "
                "token TEXT NOT NULL, session_seq INTEGER NOT NULL, "
                "session_digest TEXT NOT NULL, jobs_count INTEGER NOT NULL, "
                "jobs_digest TEXT NOT NULL)"
            ),
        } if "paper_session_binding" in {
            row[0] for row in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' "
                "AND substr(name,1,7) <> 'sqlite_'"
            )
        } else {
            "jobs": (
                "CREATE TABLE jobs(key TEXT PRIMARY KEY, input TEXT NOT NULL, "
                "plan TEXT NOT NULL)"
            ),
            "job_events": (
                "CREATE TABLE job_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, "
                "input TEXT NOT NULL, plan TEXT NOT NULL, previous TEXT NOT NULL, "
                "digest TEXT NOT NULL)"
            ),
        })

    @staticmethod
    def _profile_backup_v8_read_owned_file(path, *, max_bytes):
        before = assert_regular_owned_file(path)
        if before is None:
            raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
        flags = os.O_RDONLY | getattr(os, "O_BINARY", 0)
        flags |= getattr(os, "O_CLOEXEC", 0) | getattr(os, "O_NOFOLLOW", 0)
        fd = os.open(path, flags)
        try:
            opened = os.fstat(fd)
            if (
                not stat.S_ISREG(opened.st_mode) or opened.st_nlink != 1
                or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
                or opened.st_size > max_bytes
            ):
                raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            chunks, total = [], 0
            while True:
                chunk = os.read(fd, min(65_536, max_bytes + 1 - total))
                if not chunk:
                    break
                chunks.append(chunk)
                total += len(chunk)
                if total > max_bytes:
                    raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            raw = b"".join(chunks)
        finally:
            os.close(fd)
        marker = lambda value: (
            value.st_dev, value.st_ino, value.st_size, value.st_mtime_ns
        )
        after = assert_regular_owned_file(path)
        if after is None or marker(before) != marker(opened) or marker(opened) != marker(after):
            raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
        return raw

    @classmethod
    def _profile_backup_v8_session_binding_from_profile(
        cls, *, profile_root, jobs_db, expected_account_id,
        source_root_identity, profile_lease=None,
    ):
        """Validate Session's optional jobs sentinel and return its stable facts.

        Session remains the owner of its database. Coordinator reads it through
        Session's pure verifier only to establish that the third jobs table is
        the exact account/configuration-bound sentinel installed by that owner.
        """
        try:
            root_identity = (
                dict(source_root_identity)
                if isinstance(source_root_identity, Mapping) else None
            )
        except Exception:
            root_identity = None
        if (
            type(expected_account_id) is not str or not expected_account_id
            or type(root_identity) is not dict
            or set(root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
            or type(root_identity.get("profile_binding_sha256")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", root_identity["profile_binding_sha256"]) is None
            or any(type(root_identity.get(key)) is not str or not root_identity[key]
                   for key in ("volume_id", "file_id"))
        ):
            raise LedgerError("PAPER_COORDINATOR_CUT_BINDING_INVALID")

        try:
            from aq_next.paper_profile import (
                FILE_NAME, MAX_BYTES, _canonical as profile_canonical,
                parse_paper_profile,
            )
            from aq_next.paper_account_config import (
                FILE_NAME as ACCOUNT_CONFIG_FILE_NAME,
                MAX_BYTES as ACCOUNT_CONFIG_MAX_BYTES,
                SCHEMA as ACCOUNT_CONFIG_SCHEMA,
                SCHEMA_V4 as ACCOUNT_CONFIG_SCHEMA_V4,
                SCHEMA_V5 as ACCOUNT_CONFIG_SCHEMA_V5,
                SCHEMA_V6 as ACCOUNT_CONFIG_SCHEMA_V6,
                PaperAccountConfigError,
                inspect_account_configuration,
                profile_configuration_lock,
            )
            from aq_next.paper_session import (
                PaperSessionStore, _canonical as session_canonical,
            )

            if profile_lease is not None:
                if type(profile_lease) is not ProfileLease:
                    raise LedgerError("PAPER_COORDINATOR_CUT_BINDING_INVALID")
                profile_lease.assert_owner()
                root = profile_lease.profile_root
                if Path(profile_root).resolve(strict=True) != root.resolve(strict=True):
                    raise LedgerError("PAPER_COORDINATOR_CUT_PATH_INVALID")
                profile_path = profile_lease.assert_store_path(root / FILE_NAME)
                session_path = profile_lease.assert_store_path(
                    root / PaperSessionStore.FILE_NAME
                )
            else:
                root = Path(profile_root).expanduser().resolve(strict=True)
                profile_path = root / FILE_NAME
                session_path = root / PaperSessionStore.FILE_NAME
                assert_owned_directory(root, allow_missing=False)

            session_state = assert_regular_owned_file(session_path, allow_missing=True)
            for suffix in ("-journal", "-wal", "-shm"):
                if assert_regular_owned_file(
                    Path(str(session_path) + suffix), allow_missing=True
                ) is not None:
                    raise LedgerError("PAPER_COORDINATOR_SESSION_SIDECAR_UNVERIFIED")

            if jobs_db is None:
                if session_state is not None:
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
                return None

            coordinator_tables = cls._profile_backup_v8_assert_coordinator_schema(jobs_db)
            cls._verify(jobs_db)
            has_binding_table = "paper_session_binding" in coordinator_tables
            if session_state is None:
                if has_binding_table:
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
                return None
            if not has_binding_table:
                raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")

            profile_state = assert_regular_owned_file(profile_path, allow_missing=True)
            if profile_state is None:
                raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
            profile_identity = (
                profile_state.st_dev, profile_state.st_ino, profile_state.st_size,
                profile_state.st_mtime_ns,
            )
            profile_raw = cls._profile_backup_v8_read_owned_file(
                profile_path, max_bytes=MAX_BYTES,
            )
            manifest = parse_paper_profile(profile_raw)
            expected_profile_binding = root_identity["profile_binding_sha256"]
            if (
                manifest.account_id != expected_account_id
                or manifest.profile_binding != expected_profile_binding
            ):
                raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
            stable_configuration = manifest.body()
            stable_configuration.pop("profile_binding", None)
            configuration_semantics_sha256 = hashlib.sha256(
                profile_canonical(stable_configuration)
            ).hexdigest()

            account_configuration_path = root / ACCOUNT_CONFIG_FILE_NAME
            account_configuration_state = assert_regular_owned_file(
                account_configuration_path, allow_missing=True,
            )
            account_configuration_identity = (
                (
                    account_configuration_state.st_dev,
                    account_configuration_state.st_ino,
                    account_configuration_state.st_size,
                    account_configuration_state.st_mtime_ns,
                )
                if account_configuration_state is not None else None
            )
            if account_configuration_state is None:
                # Older direct-profile sessions used the published manifest
                # digest.  Keep that exact form only when the original C16
                # account-configuration owner file is absent.
                expected_configuration_digest = manifest.digest
                configuration_digest_source = "PAPER_PROFILE_MANIFEST"
                configuration_digest_sha256 = configuration_semantics_sha256
            else:
                account_configuration_raw = cls._profile_backup_v8_read_owned_file(
                    account_configuration_path,
                    max_bytes=ACCOUNT_CONFIG_MAX_BYTES,
                )
                account_configuration_raw_sha256 = hashlib.sha256(
                    account_configuration_raw
                ).hexdigest()
                with profile_configuration_lock(root):
                    locked_state = assert_regular_owned_file(account_configuration_path)
                    if locked_state is None or account_configuration_identity != (
                        locked_state.st_dev, locked_state.st_ino,
                        locked_state.st_size, locked_state.st_mtime_ns,
                    ):
                        raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
                    try:
                        account_configuration = inspect_account_configuration(root)
                    except PaperAccountConfigError as exc:
                        raise LedgerError(
                            "PAPER_COORDINATOR_SESSION_BINDING_INVALID"
                        ) from exc
                    account_configuration_after = cls._profile_backup_v8_read_owned_file(
                        account_configuration_path,
                        max_bytes=ACCOUNT_CONFIG_MAX_BYTES,
                    )
                if hashlib.sha256(account_configuration_after).hexdigest() != (
                    account_configuration_raw_sha256
                ):
                    raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
                configuration = account_configuration.get("configuration")
                if (
                    account_configuration.get("status") != "CONFIGURED"
                    or type(configuration) is not dict
                    or configuration.get("schema") not in {
                        ACCOUNT_CONFIG_SCHEMA,
                        ACCOUNT_CONFIG_SCHEMA_V4,
                        ACCOUNT_CONFIG_SCHEMA_V5,
                        ACCOUNT_CONFIG_SCHEMA_V6,
                    }
                    or configuration.get("status") != "CONFIGURED"
                    or configuration.get("account_id") != expected_account_id
                    or configuration.get("initial_cash") != manifest.initial_cash
                    or configuration.get("strategy_version") != manifest.strategy_version
                    or type(configuration.get("digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", configuration["digest"]) is None
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
                expected_configuration_digest = configuration["digest"]
                configuration_digest_source = "PAPER_ACCOUNT_CONFIG"
                configuration_digest_sha256 = configuration["digest"]

            assert_sqlite_owned_paths(session_path, allow_missing=False)
            immutable = profile_lease is None
            query = "mode=ro&immutable=1" if immutable else "mode=ro"
            session_before = assert_regular_owned_file(session_path)
            if session_before is None:
                raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
            session_identity = (
                session_before.st_dev, session_before.st_ino, session_before.st_size,
                session_before.st_mtime_ns,
            )
            with closing(sqlite3.connect(
                session_path.resolve(strict=True).as_uri() + "?" + query,
                uri=True, timeout=5, isolation_level=None,
            )) as session_db:
                session_db.execute("PRAGMA query_only=ON")
                session_db.execute("BEGIN")
                cls._profile_backup_v8_assert_exact_sqlite_schema(session_db, {
                    "metadata": (
                        "CREATE TABLE metadata(id INTEGER PRIMARY KEY CHECK(id=1), "
                        "body TEXT NOT NULL)"
                    ),
                    "handles": (
                        "CREATE TABLE handles(key TEXT PRIMARY KEY, kind TEXT NOT NULL, "
                        "body TEXT NOT NULL, binding_hash TEXT NOT NULL)"
                    ),
                    "handle_events": (
                        "CREATE TABLE handle_events(seq INTEGER PRIMARY KEY, key TEXT NOT NULL, "
                        "kind TEXT NOT NULL, body TEXT NOT NULL, binding_hash TEXT NOT NULL, "
                        "previous TEXT NOT NULL, digest TEXT NOT NULL)"
                    ),
                })
                meta, _rows, session_head, _previous_head = PaperSessionStore._verify_db(
                    session_db
                )
                token = meta.get("jobs_binding_token")
                digest_pattern = r"[0-9a-f]{64}"
                if (
                    meta.get("schema") != PaperSessionStore.SCHEMA
                    or meta.get("account_id") != expected_account_id
                    or meta.get("profile_binding") != expected_profile_binding
                    or meta.get("mode") != "PAPER"
                    or meta.get("strategy_version") != manifest.strategy_version
                    or meta.get("configuration_digest") != expected_configuration_digest
                    or meta.get("jobs_file") != "jobs.sqlite3"
                    or type(meta.get("session_id")) is not str
                    or re.fullmatch(r"paper-[0-9a-f]{32}", meta["session_id"]) is None
                    or type(token) is not str
                    or re.fullmatch(r"[0-9a-f]{32}", token) is None
                    or type(meta.get("broker_capability")) is not bool
                    or meta.get("broker_capability") is not False
                    or type(meta.get("live_capability")) is not bool
                    or meta.get("live_capability") is not False
                    or re.fullmatch(digest_pattern, str(meta.get("ledger_binding_hash"))) is None
                    or type(meta.get("initial_ledger_version")) is not int
                    or meta["initial_ledger_version"] < 0
                    or re.fullmatch(
                        digest_pattern, str(meta.get("initial_ledger_state_hash"))
                    ) is None
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")

                jobs_count, _jobs_digest, digests = PaperSessionStore._verify_jobs_db(jobs_db)
                binding_row = jobs_db.execute(
                    "SELECT token,session_seq,session_digest,jobs_count,jobs_digest "
                    "FROM paper_session_binding WHERE id=1"
                ).fetchone()
                binding = tuple(binding_row) if binding_row is not None else None
                binding_count = jobs_db.execute(
                    "SELECT COUNT(*) FROM paper_session_binding"
                ).fetchone()[0]
                sentinel_key = "paper-session:" + token
                sentinel_input = session_canonical({"session_binding": token})
                sentinel_plan = session_canonical({
                    "session_binding": token, "authority": False,
                })
                sentinel_job = jobs_db.execute(
                    "SELECT input,plan FROM jobs WHERE key=?", (sentinel_key,)
                ).fetchone()
                # jobs_count is a moving verified checkpoint. Session advances
                # it as later jobs are committed, while this sentinel keeps its
                # original event identity. Resolve the sentinel by that identity
                # and separately require it to be covered by the checkpoint.
                sentinel_events = jobs_db.execute(
                    "SELECT seq,key,input,plan FROM job_events WHERE key=? ORDER BY seq",
                    (sentinel_key,),
                ).fetchall()
                sentinel_event = sentinel_events[0] if len(sentinel_events) == 1 else None
                if (
                    binding is None or binding_count != 1
                    or binding[0] != token
                    or type(binding[1]) is not int or binding[1] != session_head[0]
                    or binding[2] != session_head[1]
                    or type(binding[3]) is not int or binding[3] < 1
                    or binding[3] > jobs_count or digests.get(binding[3]) != binding[4]
                    or sentinel_job is None
                    or tuple(sentinel_job) != (sentinel_input, sentinel_plan)
                    or sentinel_event is None
                    or type(sentinel_event[0]) is not int
                    or sentinel_event[0] < 1
                    or sentinel_event[0] > binding[3]
                    or digests.get(sentinel_event[0]) is None
                    or tuple(sentinel_event[1:]) != (
                        sentinel_key, sentinel_input, sentinel_plan,
                    )
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
                session_db.commit()

            profile_after = assert_regular_owned_file(profile_path)
            if profile_after is None or profile_identity != (
                profile_after.st_dev, profile_after.st_ino, profile_after.st_size,
                profile_after.st_mtime_ns,
            ):
                raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            session_after = assert_regular_owned_file(session_path)
            if session_after is None or session_identity != (
                session_after.st_dev, session_after.st_ino, session_after.st_size,
                session_after.st_mtime_ns,
            ):
                raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            account_configuration_after = assert_regular_owned_file(
                account_configuration_path, allow_missing=True,
            )
            if account_configuration_identity is None:
                if account_configuration_after is not None:
                    raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            elif account_configuration_after is None or account_configuration_identity != (
                account_configuration_after.st_dev,
                account_configuration_after.st_ino,
                account_configuration_after.st_size,
                account_configuration_after.st_mtime_ns,
            ) or hashlib.sha256(cls._profile_backup_v8_read_owned_file(
                account_configuration_path, max_bytes=ACCOUNT_CONFIG_MAX_BYTES,
            )).hexdigest() != account_configuration_raw_sha256:
                raise LedgerError("PAPER_COORDINATOR_CUT_INPUT_CHANGED")
            if any(assert_regular_owned_file(
                Path(str(session_path) + suffix), allow_missing=True
            ) is not None for suffix in ("-journal", "-wal", "-shm")):
                raise LedgerError("PAPER_COORDINATOR_SESSION_SIDECAR_UNVERIFIED")

            return {
                "schema": meta["schema"],
                "account_id": meta["account_id"],
                "mode": meta["mode"],
                "strategy_version": meta["strategy_version"],
                "configuration_semantics_sha256": configuration_semantics_sha256,
                "configuration_digest_sha256": configuration_digest_sha256,
                "configuration_digest_source": configuration_digest_source,
                "session_id_sha256": hashlib.sha256(
                    meta["session_id"].encode("utf-8")
                ).hexdigest(),
                "ledger_binding_hash": meta["ledger_binding_hash"],
                "initial_ledger_version": meta["initial_ledger_version"],
                "initial_ledger_state_hash": meta["initial_ledger_state_hash"],
                "jobs_file": meta["jobs_file"],
                "jobs_binding_token": token,
                "session_head": [session_head[0], session_head[1]],
                "binding": {
                    "id": 1,
                    "token": binding[0],
                    "session_seq": binding[1],
                    "session_digest": binding[2],
                    "jobs_count": binding[3],
                    "jobs_digest": binding[4],
                },
                "broker_capability": False,
                "live_capability": False,
            }
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID") from exc

    @classmethod
    def _profile_backup_v8_cut_owner_row_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation, session_binding=None,
    ):
        try:
            source_root_identity = (
                dict(source_root_identity) if isinstance(source_root_identity, Mapping) else None
            )
        except Exception:
            source_root_identity = None
        if (type(expected_account_id) is not str or not expected_account_id
                or type(profile_lease_generation) is not int or profile_lease_generation < 1
                or type(source_root_identity) is not dict
                or set(source_root_identity) != {"profile_binding_sha256", "volume_id", "file_id"}
                or type(source_root_identity.get("profile_binding_sha256")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", source_root_identity["profile_binding_sha256"]) is None
                or any(type(source_root_identity.get(key)) is not str or not source_root_identity[key]
                       for key in ("volume_id", "file_id"))):
            raise LedgerError("PAPER_COORDINATOR_CUT_BINDING_INVALID")
        tables = cls._profile_backup_v8_assert_coordinator_schema(db)
        if ("paper_session_binding" in tables) != (session_binding is not None):
            raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
        sequence, audit_digest = cls._verify(db)
        job_rows = [
            {"key": key, "input": request, "plan": plan}
            for key, request, plan in db.execute(
                "SELECT key,input,plan FROM jobs ORDER BY key"
            )
        ]
        event_rows = [
            {"seq": seq, "key": key, "input": request, "plan": plan,
             "previous": previous, "digest": digest}
            for seq, key, request, plan, previous, digest in db.execute(
                "SELECT seq,key,input,plan,previous,digest FROM job_events ORDER BY seq"
            )
        ]
        state_digest = hashlib.sha256(
            canonical({
                "jobs": job_rows, "job_events": event_rows,
                "session_binding": session_binding,
            }).encode("utf-8")
        ).hexdigest()
        financial_plan_digest = hashlib.sha256(
            canonical([{"key": row["key"], "plan": row["plan"]} for row in job_rows]).encode("utf-8")
        ).hexdigest()
        owner_head = {
            "owner_id": "PaperCoordinator",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "state_sha256": state_digest,
            "financial_plan_sha256": financial_plan_digest,
            "audit_sequence": sequence,
            "audit_digest": audit_digest,
            "source_root_identity": source_root_identity,
            "profile_lease_generation": profile_lease_generation,
        }
        return {
            "owner_id": "PaperCoordinator",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": ["jobs.sqlite3"],
            "disposition": "INITIALIZED",
            "head_sha256": hashlib.sha256(canonical(owner_head).encode("utf-8")).hexdigest(),
            "validation_result": "PASS",
        }

    @classmethod
    def _profile_backup_v8_semantic_projection_from_connection(
        cls, db, *, expected_account_id, source_root_identity,
        profile_lease_generation, session_binding=None,
    ):
        """Return complete Coordinator rows plus the ordinary V8 cut row.

        The returned dictionary is inspection data, not a sealed proof. The
        source root and lease generation validate the V8 row but are excluded
        from the semantic payload compared across profiles.
        """
        owner_row = cls._profile_backup_v8_cut_owner_row_from_connection(
            db, expected_account_id=expected_account_id,
            source_root_identity=source_root_identity,
            profile_lease_generation=profile_lease_generation,
            session_binding=session_binding,
        )
        jobs = [
            {"key": key, "input": request, "plan": plan}
            for key, request, plan in db.execute(
                "SELECT key,input,plan FROM jobs ORDER BY key"
            )
        ]
        events = [
            {"seq": seq, "key": key, "input": request, "plan": plan,
             "previous": previous, "digest": digest}
            for seq, key, request, plan, previous, digest in db.execute(
                "SELECT seq,key,input,plan,previous,digest FROM job_events ORDER BY seq"
            )
        ]
        return {
            "owner_id": "PaperCoordinator",
            "owner_row": owner_row,
            "disposition": "INITIALIZED",
            "absence_kind": None,
            "semantic_payload": {
                "account_id": expected_account_id,
                "jobs": jobs,
                "job_events": events,
                "session_binding": session_binding,
            },
        }

    def capture_profile_backup_v8_owner_semantic_projection(
        self, *, expected_account_id, target_snapshot_cut,
    ):
        """Read Coordinator semantics under the exact target snapshot token.

        This is complete source data for the shared checkpoint builder, not an
        owner-issued successor proof or capability.
        """
        if type(self) is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        lease = self.profile_lease
        try:
            lease.assert_snapshot_cut(target_snapshot_cut)
            bound_path = lease.assert_store_path(self.jobs_path)
            if bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix() != "jobs.sqlite3":
                raise LedgerError("PAPER_COORDINATOR_CUT_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("PAPER_COORDINATOR_CUT_PARTIAL_STORE")
                self._profile_backup_v8_session_binding_from_profile(
                    profile_root=lease.profile_root, jobs_db=None,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity, profile_lease=lease,
                )
                owner_row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(target_snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("PAPER_COORDINATOR_CUT_PARTIAL_STORE")
                return {
                    "owner_id": "PaperCoordinator",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(bound_path, allow_missing=False)
            with closing(sqlite3.connect(
                bound_path.as_uri() + "?mode=ro", uri=True, timeout=5,
                isolation_level=None,
            )) as db:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
                session_binding = self._profile_backup_v8_session_binding_from_profile(
                    profile_root=lease.profile_root, jobs_db=db,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity, profile_lease=lease,
                )
                projection = self._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=target_snapshot_cut.generation,
                    session_binding=session_binding,
                )
                db.commit()
            lease.assert_snapshot_cut(target_snapshot_cut)
            return projection
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc
        except PathGuardError as exc:
            raise LedgerError("PAPER_COORDINATOR_CUT_PATH_UNTRUSTED") from exc

    @classmethod
    def recompute_profile_backup_v8_owner_semantic_projection(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute complete Coordinator semantics from its immutable cut copy."""
        if cls is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "jobs.sqlite3":
            raise LedgerError("PAPER_COORDINATOR_CUT_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
                cls._profile_backup_v8_session_binding_from_profile(
                    profile_root=path.parent, jobs_db=None,
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                )
                owner_row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
                return {
                    "owner_id": "PaperCoordinator",
                    "owner_row": owner_row,
                    "disposition": "NOT_INITIALIZED",
                    "absence_kind": "FILE_ABSENT",
                    "semantic_payload": {"account_id": expected_account_id},
                }
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                session_binding = cls._profile_backup_v8_session_binding_from_profile(
                    profile_root=path.parent, jobs_db=db,
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                )
                projection = cls._profile_backup_v8_semantic_projection_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                    session_binding=session_binding,
                )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
            return projection
        except LedgerError:
            raise
        except (sqlite3.Error, OSError, TypeError, ValueError) as exc:
            raise LedgerError("PAPER_COORDINATOR_CUT_RECOMPUTE_FAILED") from exc

    @classmethod
    def _profile_backup_v8_owner_successor_material(
        cls, *, authority_verified_cut_evidence, authority_verified_owner_row,
        restore_target_grant, bundle_dir, target_profile_lease,
        target_snapshot_cut, paper_session_owner_successor=None,
    ):
        from aq_next.persistence.profile_backup import (
            ProfileBackupOwnerSuccessorCheckpointRow,
            _canonical as backup_canonical,
            _profile_backup_owner_successor_checkpoint_row_payload,
            _sha256_bytes,
        )
        from aq_next.persistence.profile_backup_owner_successor import (
            _source_target_context,
            _validate_projection,
            issued_row_snapshot,
        )

        def _target_store_factory(lease, path):
            ledger_path = lease.assert_store_path(
                Path(lease.profile_root).absolute() / "paper.sqlite3",
            )
            target_ledger = PaperLedgerStore(
                ledger_path, policies={}, calendars={}, profile_lease=lease,
            )
            return cls(target_ledger, path, profile_lease=lease)

        context = _source_target_context(
            owner_id="PaperCoordinator",
            owner_path="jobs.sqlite3",
            error_cls=LedgerError,
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
        )
        evidence = context["evidence"]
        source_projection = cls.recompute_profile_backup_v8_owner_semantic_projection(
            cold_owned_path=context["source_path"],
            expected_account_id=evidence.account_id,
            source_root_identity={
                "profile_binding_sha256": evidence.source_root_identity.profile_binding_sha256,
                "volume_id": evidence.source_root_identity.volume_id,
                "file_id": evidence.source_root_identity.file_id,
            },
            profile_lease_generation=evidence.lease_cut_generation,
        )
        source_projection = _validate_projection(
            source_projection,
            owner_id="PaperCoordinator",
            owner_path="jobs.sqlite3",
            error_cls=LedgerError,
            allow_shared_namespace_absence=False,
        )
        if source_projection["owner_row"] != context["source_owner_row"]:
            raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_SOURCE_MISMATCH")

        target_path = target_profile_lease.assert_store_path(
            Path(target_profile_lease.profile_root).absolute() / "jobs.sqlite3",
        )
        target_store = _target_store_factory(target_profile_lease, target_path)
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        target_projection = target_store.capture_profile_backup_v8_owner_semantic_projection(
            expected_account_id=evidence.account_id,
            target_snapshot_cut=target_snapshot_cut,
        )
        target_projection = _validate_projection(
            target_projection,
            owner_id="PaperCoordinator",
            owner_path="jobs.sqlite3",
            error_cls=LedgerError,
            allow_shared_namespace_absence=False,
        )
        target_profile_lease.assert_snapshot_cut(target_snapshot_cut)

        session_source_head = None
        session_target_head = None
        session_rebindings = ()
        if paper_session_owner_successor is not None:
            from aq_next.paper_session import PaperSessionStore
            from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow

            if (
                type(paper_session_owner_successor) is not ProfileBackupOwnerSuccessorRow
                or paper_session_owner_successor.owner_id != "PaperSessionStore"
            ):
                raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
            PaperSessionStore.assert_profile_backup_v8_owner_successor_row_current(
                paper_session_owner_successor,
                authority_verified_cut_evidence=authority_verified_cut_evidence,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            session_checkpoint = _profile_backup_owner_successor_checkpoint_row_payload(
                paper_session_owner_successor.checkpoint_row,
            )
            if (
                session_checkpoint["owner_id"] != "PaperSessionStore"
                or paper_session_owner_successor.target_lease_generation
                != target_snapshot_cut.generation
            ):
                raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
            session_rebindings = paper_session_owner_successor.checkpoint_row.path_rebindings
            if session_checkpoint["source_disposition"] == "INITIALIZED":
                if session_checkpoint["target_disposition"] != "INITIALIZED":
                    raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")
                session_source_head = _coordinator_session_head_from_semantic_payload(
                    session_checkpoint["source_semantic_payload"],
                )
                session_target_head = _coordinator_session_head_from_semantic_payload(
                    session_checkpoint["target_semantic_payload"],
                )
            elif session_checkpoint["target_disposition"] != "NOT_INITIALIZED":
                raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_INVALID")

        source_payload = source_projection["semantic_payload"]
        target_payload = target_projection["semantic_payload"]
        if (
            source_projection["disposition"] != target_projection["disposition"]
            or source_projection["absence_kind"] != target_projection["absence_kind"]
        ):
            raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_DISPOSITION_MISMATCH")

        path_rebindings = ()
        comparison_kind = (
            "EXACT_ABSENCE_MATCH"
            if source_projection["absence_kind"] is not None
            else "EXACT_SEMANTIC_MATCH"
        )
        if source_projection["disposition"] != "INITIALIZED":
            if source_payload != target_payload or session_rebindings:
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_SEMANTIC_MISMATCH")
        else:
            if (
                type(source_payload) is not dict
                or type(target_payload) is not dict
                or set(source_payload) != {
                    "account_id", "jobs", "job_events", "session_binding",
                }
                or set(target_payload) != set(source_payload)
                or type(source_payload["jobs"]) is not list
                or type(target_payload["jobs"]) is not list
                or type(source_payload["job_events"]) is not list
                or type(target_payload["job_events"]) is not list
                or source_payload["account_id"] != evidence.account_id
                or target_payload["account_id"] != evidence.account_id
            ):
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_PROJECTION_INVALID")
            source_session_binding = source_payload.get("session_binding")
            target_session_binding = target_payload.get("session_binding")
            if session_source_head is None and session_target_head is None:
                if (
                    source_payload != target_payload
                    or session_rebindings
                    or (
                        source_session_binding is not None
                        and evidence.profile_binding_sha256
                        != context["target_root_identity"].profile_binding_sha256
                    )
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_REQUIRED")
            else:
                if (
                    type(source_session_binding) is not dict
                    or type(target_session_binding) is not dict
                    or session_source_head is None or session_target_head is None
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")

                def _pointer(binding, expected_head):
                    required_top = {
                        "schema", "account_id", "mode", "strategy_version",
                        "configuration_semantics_sha256", "configuration_digest_sha256",
                        "configuration_digest_source", "session_id_sha256",
                        "ledger_binding_hash", "initial_ledger_version",
                        "initial_ledger_state_hash", "jobs_file", "jobs_binding_token",
                        "session_head", "binding", "broker_capability", "live_capability",
                    }
                    binding_row = binding.get("binding") if type(binding) is dict else None
                    if (
                        set(binding) != required_top
                        or type(binding.get("session_head")) is not list
                        or binding["session_head"] != list(expected_head)
                        or type(binding_row) is not dict
                        or set(binding_row) != {
                            "id", "token", "session_seq", "session_digest",
                            "jobs_count", "jobs_digest",
                        }
                        or type(binding_row.get("session_seq")) is not int
                        or type(binding_row.get("session_digest")) is not str
                        or (binding_row["session_seq"], binding_row["session_digest"])
                        != expected_head
                    ):
                        raise LedgerError("PAPER_COORDINATOR_SESSION_BINDING_INVALID")
                    return (binding_row["session_seq"], binding_row["session_digest"])

                source_pointer = _pointer(source_session_binding, session_source_head)
                target_pointer = _pointer(target_session_binding, session_target_head)
                source_without_pointer = json.loads(backup_canonical(source_payload))
                target_without_pointer = json.loads(backup_canonical(target_payload))
                for semantic in (source_without_pointer, target_without_pointer):
                    session_binding = semantic["session_binding"]
                    session_binding.pop("session_head")
                    session_binding["binding"].pop("session_seq")
                    session_binding["binding"].pop("session_digest")
                if (
                    source_without_pointer != target_without_pointer
                    or source_payload["jobs"] != target_payload["jobs"]
                    or source_payload["job_events"] != target_payload["job_events"]
                ):
                    raise LedgerError("PAPER_COORDINATOR_SESSION_POINTER_REBIND_SEMANTIC_MISMATCH")

                if source_pointer != target_pointer:
                    if len(session_rebindings) != 1:
                        raise LedgerError("PAPER_COORDINATOR_SESSION_REBIND_PROOF_REQUIRED")
                    session_rebinding = session_rebindings[0]
                    mapping = _coordinator_make_session_pointer_rebinding(
                        session_rebinding=session_rebinding,
                        source_pointer=source_pointer,
                        target_pointer=target_pointer,
                        source_owner_head_sha256=source_projection["owner_row"]["head_sha256"],
                        target_owner_head_sha256=target_projection["owner_row"]["head_sha256"],
                    )
                    path_rebindings = (mapping,)
                    comparison_kind = "SESSION_OWNER_ATOMIC_POINTER_REBIND_EXACT"
                # A valid Session owner may rebind profile-bound metadata while
                # preserving the empty Session head. Its opaque proof was
                # revalidated above; with no Coordinator pointer change, require
                # the complete Coordinator payload to remain identical.
                elif source_payload != target_payload:
                    raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_SEMANTIC_MISMATCH")

        source_payload = json.loads(backup_canonical(source_payload))
        target_payload = json.loads(backup_canonical(target_payload))
        source_semantic_sha256 = _sha256_bytes(backup_canonical(source_payload))
        target_semantic_sha256 = _sha256_bytes(backup_canonical(target_payload))
        checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
            schema_id="AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1",
            policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
            owner_id="PaperCoordinator",
            source_disposition=source_projection["disposition"],
            source_absence_kind=source_projection["absence_kind"],
            target_disposition=target_projection["disposition"],
            target_absence_kind=target_projection["absence_kind"],
            source_semantic_payload=source_payload,
            target_semantic_payload=target_payload,
            source_semantic_sha256=source_semantic_sha256,
            target_semantic_sha256=target_semantic_sha256,
            comparison_kind=comparison_kind,
            source_owner_head_sha256=context["source_owner_row"]["head_sha256"],
            target_owner_head_sha256=target_semantic_sha256,
            path_rebindings=path_rebindings,
        )
        return {
            "context": context,
            "source_projection": source_projection,
            "target_projection": target_projection,
            "source_semantic_payload": source_payload,
            "target_semantic_payload": target_payload,
            "checkpoint_row": checkpoint_row,
            "stable_target_semantic_head": target_semantic_sha256,
            "current_target_proof_head": target_projection["owner_row"]["head_sha256"],
            "target_store": target_store,
            "paper_session_owner_successor": paper_session_owner_successor,
            "paper_session_owner_successor_snapshot": (
                issued_row_snapshot(paper_session_owner_successor)
                if paper_session_owner_successor is not None else None
            ),
        }

    @classmethod
    def verify_profile_backup_v8_owner_successor(
        cls,
        *,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir,
        target_profile_lease,
        target_snapshot_cut,
        paper_session_owner_successor=None,
    ) -> "ProfileBackupOwnerSuccessorRow":
        if cls is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            issued_row_snapshot,
        )
        material = cls._profile_backup_v8_owner_successor_material(
            authority_verified_cut_evidence=authority_verified_cut_evidence,
            authority_verified_owner_row=authority_verified_owner_row,
            restore_target_grant=restore_target_grant,
            bundle_dir=bundle_dir,
            target_profile_lease=target_profile_lease,
            target_snapshot_cut=target_snapshot_cut,
            paper_session_owner_successor=paper_session_owner_successor,
        )
        context = material["context"]
        grant = restore_target_grant
        receipt = context["receipt"]
        target_root = context["target_root_identity"]
        row = ProfileBackupOwnerSuccessorRow(
            checkpoint_row=material["checkpoint_row"],
            stable_target_semantic_head=material["stable_target_semantic_head"],
            current_target_proof_head=material["current_target_proof_head"],
            target_profile_id=grant.profile_id,
            target_account_id=grant.account_id,
            target_profile_binding=target_root.profile_binding_sha256,
            target_root_identity=target_root,
            source_cut_id=receipt.cut_id,
            source_cut_receipt_sha256=context["receipt_sha256"],
            source_manifest_sha256=context["evidence"].manifest_sha256,
            grant_id=grant.grant_id,
            grant_sha256=context["grant_sha256"],
            stopped_marker_sha256=grant.marker_sha256,
            target_lease_generation=context["target_lease_generation"],
            owner_seal=_PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_SEAL,
            _target_profile_lease=target_profile_lease,
            _target_snapshot_cut=target_snapshot_cut,
        )
        facts = {
            "material": material,
            "authority_verified_cut_evidence": context["revalidation"],
            "restore_target_grant": grant,
            "bundle_dir": context["bundle_root"],
            "target_profile_lease": target_profile_lease,
            "target_snapshot_cut": target_snapshot_cut,
            "issued_row_snapshot": issued_row_snapshot(row),
        }
        with _PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_LOCK:
            _paper_coordinator_successor_registry()[id(row)] = (row, facts)
        return row

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value,
        *,
        authority_verified_cut_evidence,
        restore_target_grant,
        target_profile_lease,
        target_snapshot_cut,
        paper_session_owner_successor=None,
    ) -> None:
        if cls is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        from aq_next.persistence.profile_backup import ProfileBackupOwnerSuccessorRow
        from aq_next.persistence.profile_backup_owner_successor import (
            assert_owner_successor_material_current,
            issued_row_snapshot,
        )
        from aq_next.persistence.profile_cut_authority import (
            _assert_profile_cut_revalidation_issued,
        )

        try:
            if (
                type(value) is not ProfileBackupOwnerSuccessorRow
                or value.owner_id != "PaperCoordinator"
                or value.owner_seal is not _PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_SEAL
                or value._target_profile_lease is not target_profile_lease
                or value._target_snapshot_cut is not target_snapshot_cut
            ):
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE")
            with _PROFILE_BACKUP_PAPER_COORDINATOR_SUCCESSOR_LOCK:
                issued = _paper_coordinator_successor_registry().get(id(value))
            if issued is None or issued[0] is not value:
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE")
            facts = issued[1]
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE")
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            source_rows = [
                row for row in evidence.owners if row.owner_id == "PaperCoordinator"
            ]
            if (
                facts["authority_verified_cut_evidence"] is not revalidation
                or facts["restore_target_grant"] is not restore_target_grant
                or facts["target_profile_lease"] is not target_profile_lease
                or facts["target_snapshot_cut"] is not target_snapshot_cut
                or facts["material"]["paper_session_owner_successor"]
                is not paper_session_owner_successor
                or len(source_rows) != 1
            ):
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE")
            if (
                paper_session_owner_successor is not None
                and issued_row_snapshot(paper_session_owner_successor)
                != facts["material"]["paper_session_owner_successor_snapshot"]
            ):
                raise LedgerError("PAPER_COORDINATOR_SESSION_SUCCESSOR_STALE")
            fresh_material = cls._profile_backup_v8_owner_successor_material(
                authority_verified_cut_evidence=revalidation,
                authority_verified_owner_row=source_rows[0],
                restore_target_grant=restore_target_grant,
                bundle_dir=facts["bundle_dir"],
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
                paper_session_owner_successor=paper_session_owner_successor,
            )
            assert_owner_successor_material_current(
                value=value,
                owner_id="PaperCoordinator",
                error_cls=LedgerError,
                material=facts["material"],
                fresh_material=fresh_material,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if issued_row_snapshot(value) != facts["issued_row_snapshot"]:
                raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE")
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PAPER_COORDINATOR_OWNER_SUCCESSOR_STALE") from exc

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut, expected_account_id,
    ):
        """Capture this original Coordinator's semantic head inside its exact profile cut."""
        if type(self) is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        lease = self.profile_lease
        try:
            lease.assert_snapshot_cut(snapshot_cut)
            bound_path = lease.assert_store_path(self.jobs_path)
            relative = bound_path.relative_to(Path(lease.profile_root).absolute()).as_posix()
            if relative != "jobs.sqlite3":
                raise LedgerError("PAPER_COORDINATOR_CUT_PATH_INVALID")
            assert_owned_directory(bound_path.parent, allow_missing=False)
            root_identity = self._profile_backup_v8_root_identity(lease)
            main = assert_regular_owned_file(bound_path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("PAPER_COORDINATOR_CUT_PARTIAL_STORE")
                self._profile_backup_v8_session_binding_from_profile(
                    profile_root=lease.profile_root, jobs_db=None,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity, profile_lease=lease,
                )
                row = self._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                )
                lease.assert_snapshot_cut(snapshot_cut)
                if (assert_regular_owned_file(bound_path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(bound_path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("PAPER_COORDINATOR_CUT_PARTIAL_STORE")
                return row
            db = self._db()
            try:
                db.execute("BEGIN")
                session_binding = self._profile_backup_v8_session_binding_from_profile(
                    profile_root=lease.profile_root, jobs_db=db,
                    expected_account_id=expected_account_id,
                    source_root_identity=root_identity, profile_lease=lease,
                )
                row = self._profile_backup_v8_cut_owner_row_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=root_identity,
                    profile_lease_generation=snapshot_cut.generation,
                    session_binding=session_binding,
                )
                db.commit()
            finally:
                db.close()
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    @classmethod
    def _profile_backup_v8_file_absent_owner_row(
        cls, *, expected_account_id, source_root_identity, profile_lease_generation,
    ):
        try:
            root = dict(source_root_identity) if isinstance(source_root_identity, Mapping) else None
        except Exception:
            root = None
        if (
            type(expected_account_id) is not str or not expected_account_id
            or type(profile_lease_generation) is not int or profile_lease_generation < 1
            or type(root) is not dict
            or set(root) != {"profile_binding_sha256", "volume_id", "file_id"}
            or type(root.get("profile_binding_sha256")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", root["profile_binding_sha256"]) is None
            or any(type(root.get(key)) is not str or not root[key] for key in ("volume_id", "file_id"))
        ):
            raise LedgerError("PAPER_COORDINATOR_CUT_BINDING_INVALID")
        record = {
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "owner_id": "PaperCoordinator",
            "disposition": "NOT_INITIALIZED",
            "absence_kind": "FILE_ABSENT",
            "owned_path": "jobs.sqlite3",
            "account_id": expected_account_id,
            "source_root_identity": root,
            "profile_lease_generation": profile_lease_generation,
        }
        head_sha256 = hashlib.sha256(json.dumps(
            record, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")).hexdigest()
        return {
            "owner_id": "PaperCoordinator",
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [],
            "disposition": "NOT_INITIALIZED",
            "head_sha256": head_sha256,
            "validation_result": "PASS",
        }

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path, expected_account_id, source_root_identity,
        profile_lease_generation,
    ):
        """Recompute only the Coordinator's row from its immutable staged copy."""
        if type(cls) is not type or cls is not PaperCoordinator:
            raise LedgerError("PAPER_COORDINATOR_ORIGINAL_OWNER_REQUIRED")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != "jobs.sqlite3":
            raise LedgerError("PAPER_COORDINATOR_CUT_COPY_INVALID")
        try:
            assert_owned_directory(path.parent, allow_missing=False)
            main = assert_regular_owned_file(path, allow_missing=True)
            sidecars = tuple(
                suffix for suffix in ("-journal", "-wal", "-shm")
                if assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
            )
            if main is None:
                if sidecars:
                    raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
                cls._profile_backup_v8_session_binding_from_profile(
                    profile_root=path.parent, jobs_db=None,
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                )
                row = cls._profile_backup_v8_file_absent_owner_row(
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                )
                if (assert_regular_owned_file(path, allow_missing=True) is not None
                        or any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                               for suffix in ("-journal", "-wal", "-shm"))):
                    raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
                return row
            assert_sqlite_owned_paths(path, allow_missing=False)
            if sidecars:
                raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
            from aq_next.persistence.profile_backup import _Deadline, _readonly_database
            with closing(_readonly_database(path, _Deadline(30.0), immutable=True)) as db:
                db.execute("BEGIN")
                session_binding = cls._profile_backup_v8_session_binding_from_profile(
                    profile_root=path.parent, jobs_db=db,
                    expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                )
                row = cls._profile_backup_v8_cut_owner_row_from_connection(
                    db, expected_account_id=expected_account_id,
                    source_root_identity=source_root_identity,
                    profile_lease_generation=profile_lease_generation,
                    session_binding=session_binding,
                )
                db.commit()
            if any(assert_regular_owned_file(Path(str(path) + suffix), allow_missing=True) is not None
                   for suffix in ("-journal", "-wal", "-shm")):
                raise LedgerError("PAPER_COORDINATOR_CUT_SIDECAR_UNVERIFIED")
            return row
        except (sqlite3.Error, OSError, TypeError, ValueError) as exc:
            if isinstance(exc, LedgerError):
                raise
            raise LedgerError("PAPER_COORDINATOR_CUT_RECOMPUTE_FAILED") from exc

    def event_facts(self, *, cursor=None, limit=100, references=None):
        """Expose verified persisted plans for presentation, without resubmission."""
        from aq_next.persistence.event_facts import source_page
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            return source_page(db, "SELECT seq,digest,input AS body,key,plan FROM job_events", cursor=cursor, limit=limit, references=references,
                decode=lambda row: dict(seq=row[0], digest=row[1], body=json.loads(row[2]),
                                        key=row[3], plan=json.loads(row[4])))

    def _saved_plan(self, key, request, make_plan):
        request = canonical(request)
        try:
            with self.profile_lease.commit_operation():
                db = self._db(write=True)
                try:
                    db.execute("BEGIN IMMEDIATE")
                    self._ensure_schema(db)
                    # A rejected first plan must leave a verifiable empty
                    # store. Rolling back its DDL left a schema-less file,
                    # so receipt reconciliation reported UNKNOWN instead of
                    # the original deterministic refusal.
                    self._verify(db)
                    db.commit()
                    db.execute("BEGIN IMMEDIATE")
                    count, previous = self._verify(db)
                    row = db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone()
                    if row:
                        if row[0] != request: raise LedgerError("INTENT_IDEMPOTENCY_CONFLICT")
                        plan = json.loads(row[1])
                    else:
                        plan = make_plan()
                        encoded = canonical(plan)
                        db.execute("INSERT INTO jobs VALUES(?,?,?)", (key, request, encoded))
                        digest = hashlib.sha256(canonical([count + 1, key, request, encoded, previous]).encode()).hexdigest()
                        db.execute("INSERT INTO job_events VALUES(?,?,?,?,?,?)", (count + 1, key, request, encoded, previous, digest))
                    db.commit()
                    return plan
                except BaseException:
                    db.rollback()
                    raise
                finally:
                    db.close()
        except ProfileLeaseError as exc:
            raise LedgerError(exc.code) from exc

    def _existing_plan(self, key, request):
        """Read one integrity-checked plan without creating or changing it."""
        request = canonical(request)
        with self._read_db() as db:
            db.execute("BEGIN")
            try:
                self._verify(db)
                row = db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone()
                if row is None:
                    db.commit()
                    return None
                if row[0] != request:
                    raise LedgerError("INTENT_IDEMPOTENCY_CONFLICT")
                plan = json.loads(row[1])
                db.commit()
                return plan
            except BaseException:
                db.rollback()
                raise

    def _existing_plan_record(self, key):
        """Read one integrity-checked intent request and its frozen plan."""
        with self._read_db() as db:
            db.execute("BEGIN")
            try:
                self._verify(db)
                row = db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone()
                if row is None:
                    db.commit()
                    return None
                request = json.loads(row[0])
                plan = json.loads(row[1])
                if type(request) is not dict or type(plan) is not dict:
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                db.commit()
                return request, plan
            except BaseException:
                db.rollback()
                raise

    def _accept_receipt_first(self, key, request):
        """Replay an exact accepted command before any present-day phase read.

        The jobs plan binds the caller's original intent/manual inputs.  Once
        that binding and the Ledger request agree, the Ledger's receipt-first
        branch returns the original accepted result without requiring a live
        phase selection or Risk cache entry.
        """
        receipt = self.ledger.command_receipt(key)
        if receipt.get("status") == "ABSENT":
            return None
        plan = self._existing_plan(key, request)
        if type(plan) is not dict or type(plan.get("terms")) is not dict:
            raise LedgerError("ORDER_PLAN_MISSING")
        binding_id = request.get("daily_exit_binding_id")
        if binding_id is not None:
            expected_execution_binding = {
                "schema_id": "AQN-PAPER-AUTOMATIC-EXIT-BINDING/1",
                "approved_policy_id": request.get("approved_policy_id"),
                "effective_policy_id": request.get("policy_id"),
                "daily_exit_binding_id": binding_id,
            }
            if (plan.get("automatic_execution_binding") != expected_execution_binding
                    or plan["terms"].get("policy_id") != request.get("policy_id")
                    or plan["terms"].get("calendar_id") != request.get("calendar_id")):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
        elif plan.get("automatic_execution_binding") is not None:
            raise LedgerError("INTENT_IDEMPOTENCY_CONFLICT")
        located = receipt.get("request")
        payload = located.get("payload") if type(located) is dict else None
        if (
            type(payload) is not dict
            or payload.get("action") != "ACCEPT"
            or set(payload) not in ({"action", "terms"}, {"action", "terms", "risk_admission"})
            or canonical(payload.get("terms")) != canonical(plan["terms"])
            or located.get("expected_version") != plan.get("expected_version")
        ):
            raise LedgerError("IDEMPOTENCY_CONFLICT")
        admission_payload = payload.get("risk_admission")
        admission = (
            RoundQuotaAdmission.from_payload(admission_payload)
            if admission_payload is not None else None
        )
        result = self.ledger.accept(
            key,
            plan["expected_version"],
            OrderTerms(**plan["terms"]),
            risk_admission=admission,
        )
        return self._v2_receipt(result, plan)

    @staticmethod
    def _selection_order_id(command_key):
        return "O-" + hashlib.sha256(command_key.encode("utf-8")).hexdigest()[:24]

    def _phase_resources_scope_digest(self):
        reader = self._phase_selection_resources_scope_digest
        if not callable(reader):
            raise LedgerError("PHASE_SELECTION_RESOURCES_SCOPE_NOT_READY")
        try:
            digest = reader()
        except Exception as exc:
            raise LedgerError("PHASE_SELECTION_RESOURCES_SCOPE_NOT_READY") from exc
        if type(digest) is not str or re.fullmatch(r"[0-9a-f]{64}", digest) is None:
            raise LedgerError("PHASE_SELECTION_RESOURCES_SCOPE_INVALID")
        return digest

    def _prepare_phase_order_context(
        self, *, command_key, snapshot, policy_manifest, instrument_id,
        target_date, phase_id, order_kind, action_kind,
    ):
        """Obtain one transient, same-owner phase context for this submission."""
        from aq_next.data.paper_phase_evidence import (
            PHASE_ORDER_SELECTION_CONTRACT_ID,
            PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
            PhaseOrderSelectionPreparationRequest,
        )

        resolver = self._phase_selection_resolver
        prepare = getattr(resolver, "prepare_phase_order_selection_context", None)
        if not callable(prepare):
            raise LedgerError("PHASE_SELECTION_RESOLVER_NOT_READY")
        source = phase_continuous_source_capability(policy_manifest)
        if source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        policy_digest = hashlib.sha256(canonical(policy_manifest).encode("utf-8")).hexdigest()
        request = PhaseOrderSelectionPreparationRequest(
            schema_id=PHASE_ORDER_SELECTION_PREPARATION_REQUEST_SCHEMA,
            action_kind=action_kind,
            account_id=snapshot["account_id"],
            order_id=self._selection_order_id(command_key),
            expected_ledger_version=snapshot["version"],
            instrument_id=canonical_instrument_identity(instrument_id),
            target_date=target_date,
            candidate_phase_id=phase_id,
            order_kind=order_kind,
            policy_digest=policy_digest,
            phase_manifest_digest=source["phase_manifest_digest"],
            resources_scope_digest=self._phase_resources_scope_digest(),
        )
        try:
            prepared = prepare(request)
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_SUBMISSION_SOURCE_NOT_READY"
            raise LedgerError(code) from exc
        context = getattr(prepared, "context", None)
        if (
            context is None
            or getattr(context, "request_digest", None) != request.request_digest
            or getattr(context, "schema_id", None) != "AQN-PAPER-PHASE-SELECTION-CONTEXT/1"
        ):
            raise LedgerError("PHASE_SELECTION_PREPARATION_BINDING_MISMATCH")
        return request, prepared, context

    def _issue_phase_order_selection(
        self, *, command_key, expected_version, terms, policy_manifest,
        action_kind, risk_admission, prepared_context,
        ledger_action="ACCEPT", replaced_order_id=None, cancellation_resolution=None,
    ):
        """Bind the one prepared sample to final canonical terms and Risk."""
        from aq_next.data.paper_phase_evidence import (
            PHASE_ORDER_SELECTION_CONTRACT_ID,
            PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
            PhaseOrderSelectionRequest,
            PhaseOrderSelectionResolution,
        )
        from aq_next.persistence.ledger import _remaining_sellable_for_phase_selection

        resolver = self._phase_selection_resolver
        issuer = getattr(resolver, "issue_phase_order_selection", None)
        if not callable(issuer):
            raise LedgerError("PHASE_SELECTION_RESOLVER_NOT_READY")
        if type(terms) is not OrderTerms or type(risk_admission) is not RoundQuotaAdmission:
            raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
        owner = self.risk_gate
        binding_reader = getattr(owner, "phase_selection_binding", None)
        if not callable(binding_reader):
            raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY")
        state = self.ledger.snapshot()
        order_id = self._selection_order_id(command_key)
        try:
            risk_binding = binding_reader(
                risk_admission,
                terms=terms.persisted(),
                action=ledger_action,
                command_key=command_key,
                account_id=state.get("account_id"),
                order_id=order_id,
                expected_ledger_version=expected_version,
                **({"replaced_order_id": replaced_order_id,
                    "cancellation_resolution": cancellation_resolution}
                   if ledger_action == "REPLACE" else {}),
            )
        except LedgerError:
            raise
        except Exception as exc:
            raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY") from exc
        if (
            type(risk_binding) is not dict
            or set(risk_binding) != {"action_kind", "acceptance_binding_digest"}
            or risk_binding.get("action_kind") != action_kind
            or type(risk_binding.get("acceptance_binding_digest")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", risk_binding["acceptance_binding_digest"]) is None
        ):
            raise LedgerError("PHASE_SELECTION_RISK_BINDING_INVALID")
        source = phase_continuous_source_capability(policy_manifest)
        if source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        policy_digest = hashlib.sha256(canonical(policy_manifest).encode("utf-8")).hexdigest()
        remaining_sellable = _remaining_sellable_for_phase_selection(
            state, terms, exclude_order_id=replaced_order_id,
        )
        request = PhaseOrderSelectionRequest(
            schema_id=PHASE_ORDER_SELECTION_REQUEST_SCHEMA,
            selection_contract_id=PHASE_ORDER_SELECTION_CONTRACT_ID,
            action_kind=action_kind,
            account_id=state["account_id"],
            order_id=order_id,
            expected_ledger_version=expected_version,
            instrument_id=canonical_instrument_identity(terms.instrument_id),
            target_date=terms.target_date,
            order_kind="CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
            side=terms.side,
            position_effect="INCREASE" if terms.side == "BUY" else "REDUCE",
            quantity=terms.quantity,
            remaining_sellable=remaining_sellable,
            limit_price=format(money(terms.limit_price), "f"),
            candidate_phase_id=terms.phase_id,
            policy_digest=policy_digest,
            phase_manifest_digest=source["phase_manifest_digest"],
            acceptance_binding_digest=risk_binding["acceptance_binding_digest"],
        )
        try:
            resolution = issuer(request, prepared_context=prepared_context)
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_SELECTION_NOT_QUALIFIED"
            raise LedgerError(code) from exc
        if type(resolution) is not PhaseOrderSelectionResolution:
            raise LedgerError("PHASE_SELECTION_RESOLUTION_INVALID")
        if resolution.status != "QUALIFIED":
            raise LedgerError(resolution.code or "PHASE_SELECTION_NOT_QUALIFIED")
        return resolution

    @staticmethod
    def _v2_receipt(receipt, plan):
        """Attach the immutable jobs-plan explanation outside the Ledger receipt."""
        if plan.get("decision_schema_version") != 2:
            return receipt
        if type(receipt) is not dict or "sizing" in receipt or type(plan.get("sizing")) is not dict:
            raise LedgerError("PAPER_WEIGHT_RECEIPT_INVALID")
        try:
            sizing = json.loads(canonical(plan["sizing"]))
        except (TypeError, ValueError, LedgerError) as exc:
            raise LedgerError("PAPER_WEIGHT_RECEIPT_INVALID") from exc
        if plan.get("no_order"):
            if (
                receipt.get("state") != "NO_ORDER"
                or "order_id" in receipt or "version" in receipt
                or receipt.get("orders_created") != 0
            ):
                raise LedgerError("PAPER_WEIGHT_RECEIPT_INVALID")
        elif (
            receipt.get("state") != "ACCEPTED"
            or type(receipt.get("order_id")) is not str
            or type(receipt.get("version")) is not int
        ):
            raise LedgerError("PAPER_WEIGHT_RECEIPT_INVALID")
        # The bound ADD rule belongs to the frozen plan and its guards.
        # The v2 receipt carries the sizing projection used by Runtime and Scheduler.
        sizing.pop("add_rule", None)
        return {**receipt, "sizing": sizing}

    @staticmethod
    def _pending_remaining(order: dict) -> int:
        terms = order.get("terms")
        if type(terms) is not dict or type(terms.get("quantity")) is not int:
            raise LedgerError("PENDING_ORDER_QUANTITY_UNKNOWN")
        total = terms["quantity"]
        progress = order.get("fill_progress")
        if progress is not None:
            if type(progress) is not dict or type(progress.get("remaining_quantity")) is not int:
                raise LedgerError("PENDING_ORDER_QUANTITY_UNKNOWN")
            remaining = progress["remaining_quantity"]
        elif type(order.get("remaining_quantity")) is int:
            remaining = order["remaining_quantity"]
        elif type(order.get("filled_quantity")) is int:
            remaining = total - order["filled_quantity"]
        elif order.get("state") in {"ACCEPTED", "AWAITING_EVIDENCE", "UNRESOLVED", "PARTIALLY_FILLED"}:
            remaining = total
        else:
            raise LedgerError("PENDING_ORDER_QUANTITY_UNKNOWN")
        if type(remaining) is not int or not 0 < remaining <= total:
            raise LedgerError("PENDING_ORDER_QUANTITY_UNKNOWN")
        return remaining

    @staticmethod
    def _require_partial_bar_window(policy, accepted_by, freeze_at) -> None:
        if not isinstance(policy, PaperDefaultPolicy) or policy.partial_fill_policy_id is None:
            return
        try:
            accepted = (
                accepted_by.upper if isinstance(accepted_by, ClockReading)
                else instant(
                    accepted_by.isoformat()
                    if isinstance(accepted_by, datetime) else accepted_by
                )
            ).astimezone(SHANGHAI)
            freeze = instant(
                freeze_at.isoformat() if isinstance(freeze_at, datetime) else freeze_at
            ).astimezone(SHANGHAI)
        except (AttributeError, TypeError, ValueError, LedgerError):
            raise LedgerError("PARTIAL_REFERENCE_WINDOW_INVALID") from None
        manifest = policy.manifest()
        if daily_open_capability(manifest) is not None:
            if accepted >= freeze:
                raise LedgerError("NO_PARTIAL_REFERENCE_OPPORTUNITY")
            return
        source = phase_continuous_source_capability(manifest)
        if source is None:
            source = minute_bar_source_capability(manifest)
        if source is not None:
            continuous_minute_bar_opportunity(
                accepted, freeze, accepted.date().isoformat(),
            )
            return
        next_start = accepted.replace(second=0, microsecond=0) + timedelta(minutes=1)
        next_end = next_start + timedelta(seconds=PAPER_SIMULATION_REFERENCE_SECONDS)
        if not next_start > accepted or not next_end < freeze:
            raise LedgerError("NO_PARTIAL_REFERENCE_OPPORTUNITY")

    @staticmethod
    def _require_current_partial_source(policy) -> None:
        manifest = policy.manifest()
        daily = daily_open_capability(manifest)
        if daily is not None:
            from aq_next.persistence.ledger import _current_daily_fact_adapter_contract_ids
            if not set(daily["source_provider_contract_ids"]) & _current_daily_fact_adapter_contract_ids():
                raise LedgerError("PAPER_DAILY_FACT_ADAPTER_UNAVAILABLE")
            return
        source = phase_continuous_source_capability(manifest)
        if source is None:
            source = minute_bar_source_capability(manifest)
        if source is None:
            return
        try:
            from aq_next.data.paper_market_data import (
                registered_minute_bar_source_provider_contract_ids,
            )
            active = set(registered_minute_bar_source_provider_contract_ids())
        except Exception as exc:
            raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY") from exc
        if not active.intersection(source["provider_contract_ids"]):
            raise LedgerError("PAPER_PARTIAL_SOURCE_NOT_READY")

    @classmethod
    def _validate_sell_lot_quantity(
        cls, state: dict, *, instrument_id: str, quantity: int, target_date: str,
        exclude_order_id: str | None = None, canonical_identity: bool = False,
    ) -> None:
        """Validate one exact user quantity against exchange and pending lots."""
        if type(quantity) is not int or quantity <= 0:
            raise LedgerError("INVALID_ORDER")
        identity = canonical_instrument_identity if canonical_identity else (lambda value: value)
        wanted = identity(instrument_id)
        held = sum(
            lot["quantity"] for lot in state["lots"]
            if identity(lot["instrument_id"]) == wanted
        )
        sellable = sum(
            lot["quantity"] for lot in state["lots"]
            if identity(lot["instrument_id"]) == wanted and lot["sellable_date"] <= target_date
        )
        pending: list[int] = []
        for order_id, order in state["orders"].items():
            if order_id == exclude_order_id or order.get("state") in TERMINAL:
                continue
            terms = order.get("terms", {})
            if identity(terms.get("instrument_id")) == wanted and terms.get("side") == "SELL":
                pending.append(cls._pending_remaining(order))
        available = sellable - sum(pending)
        if quantity > held or quantity > available:
            raise LedgerError("INSUFFICIENT_SELLABLE")
        try:
            board = board_lot_for(instrument_id)
        except LedgerError:
            raise
        code = instrument_id.rsplit(".", 1)[-1]
        if board.board == "BSE":
            if quantity >= board.min_quantity:
                return
            if held > 0 and quantity == held and available >= held and not pending:
                return
            raise LedgerError("SELL_LOT_CONSTRAINT")
        if board.board == "STAR":
            legal = (
                quantity >= 200
                if held >= 200
                else held > 0 and quantity == held and available >= held and not pending
            )
            if not legal:
                raise LedgerError("SELL_LOT_CONSTRAINT")
            return
        if board.board in {"SH_MAIN", "SZ_MAIN", "CHINEXT"}:
            remainder = held % 100
            odd_pending = any(item % 100 for item in pending)
            if quantity % 100 == 0:
                return
            if odd_pending:
                raise LedgerError("PENDING_ODD_LOT_CONFLICT")
            if remainder > 0 and quantity % 100 == remainder and quantity >= remainder:
                return
            raise LedgerError("SELL_LOT_CONSTRAINT")
        raise LedgerError("SELL_LOT_CONSTRAINT")

    def _plan(
        self,
        intent,
        target_date,
        policy_id,
        calendar_id,
        expected_version=None,
        *,
        decision_at=None,
        knowledge_cutoff=None,
        _phase_plan_holder=None,
        replay_clock_contract_id=None,
        wall_valid_until=None,
    ):
        from aq_next.execution.daily_replay_time import is_daily_replay_dual_time
        dual_time = is_daily_replay_dual_time(replay_clock_contract_id)
        if replay_clock_contract_id is not None and not dual_time:
            raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
        if dual_time and (type(wall_valid_until) is not str or not wall_valid_until):
            raise LedgerError("REPLAY_CLOCK_CONTRACT_INVALID")
        snap = self.ledger.snapshot()
        if expected_version is not None and snap["version"] != expected_version:
            raise LedgerError("RESEARCH_VERSION_CONFLICT")
        reading = self.ledger.clock()
        if not snap["new_enabled"] or snap["hard_lock"] or snap.get("timing_pending"):
            raise LedgerError("PLAN_STOPPED_OR_RECOVERY_REQUIRED")
        paper_default = snap["origin"] == "PAPER_DEFAULT"
        if paper_default:
            if intent.data_origin != "OBSERVED_FREE":
                raise LedgerError("PAPER_DEFAULT_DATA_SCOPE")
        elif intent.data_origin != "SYNTHETIC" or snap["origin"] != "SYNTHETIC":
            raise LedgerError("SYNTHETIC_COORDINATOR_SCOPE")
        if reading.upper >= instant(intent.expires_at):
            raise LedgerError("STALE_RESEARCH_INTENT")
        # HOLD creates no order and cannot advance the ledger.  Preserve the
        # expiry check above, but do not require a decision/cutoff causality
        # envelope that can drift by one trusted-clock sample while a remote
        # team response is being committed.  The result and its immutable
        # evidence are still recorded by ApplicationRuntime.accept_intent.
        if intent.action == "HOLD":
            return {"hold": True, "reason": intent.rationale}
        if (decision_at is None) != (knowledge_cutoff is None):
            raise LedgerError("RESEARCH_CAUSALITY_BINDING_INCOMPLETE")
        if decision_at is None:
            # Compatibility for existing controlled coordinator callers.  This
            # path carries no claim that a real snapshot cutoff was supplied.
            decision = cutoff = reading.lower
        else:
            decision = instant(decision_at)
            cutoff = instant(knowledge_cutoff)
            if not cutoff <= decision <= reading.lower:
                raise LedgerError("RESEARCH_CAUSALITY_INVALID")
        policy = self.ledger.policies.get(policy_id)
        if paper_default:
            if not isinstance(policy, PaperDefaultPolicy):
                raise LedgerError("POLICY_UNAVAILABLE")
        elif not isinstance(policy, SyntheticFinitePolicy):
            raise LedgerError("POLICY_UNAVAILABLE")
        policy_manifest = policy.manifest()
        self._require_current_partial_source(policy)
        phase_source = phase_continuous_source_capability(policy_manifest)
        phase_planning = None
        if phase_source is not None:
            from aq_next.data.paper_phase_evidence import plan_auto_phase_order_route
            route = plan_auto_phase_order_route(reading, target_date=target_date)
            if route.status != "ROUTE":
                raise LedgerError(route.code or "PHASE_ROUTE_NOT_ALLOWED_AT_TIME")
            if route.route_id != "CONTINUOUS_V8":
                if getattr(intent, "decision_schema_version", 1) != 2:
                    raise LedgerError("PHASE_AUTOMATIC_V2_INTENT_REQUIRED")
                if type(_phase_plan_holder) is not dict:
                    raise LedgerError("PHASE_SELECTION_PREPARATION_BINDING_MISMATCH")
                key = "intent-" + hashlib.sha256((intent.task_id + ":" + intent.instrument_id).encode()).hexdigest()
                _request, prepared, context = self._prepare_phase_order_context(
                    command_key=key, snapshot=snap, policy_manifest=policy_manifest,
                    instrument_id=intent.instrument_id, target_date=target_date,
                    phase_id=route.route_id, order_kind=route.order_kind,
                    action_kind="AUTOMATIC",
                )
                prepared_route = plan_auto_phase_order_route(context.market_context.clock, target_date=target_date)
                if prepared_route.status != "ROUTE" or prepared_route.route_id != route.route_id:
                    raise LedgerError("PHASE_SELECTION_CONTEXT_BINDING_MISMATCH")
                phase_planning = {"phase_id": route.route_id, "prepared_context": prepared}
                _phase_plan_holder.update(phase_planning)
        timing_capability = execution_timing_capability(policy_manifest)
        timing_policy_id = timing_capability["policy_id"]
        allocation_policy_id = event_allocation_policy_id(policy_manifest)
        closeout = simulation_closeout_capability(policy_manifest)
        closeout_selection = selected_closeout_policy_capability(policy_manifest)
        market_session_start = market_session_end = None
        daily = timing_policy_id == DAILY_NEXT_OPEN_TIMING
        if daily:
            from aq_next.execution.daily_open_policy import daily_order_window
            market_session_start, market_session_end = daily_order_window(
                trading_days=self.ledger.calendars[calendar_id],
                knowledge_cutoff=cutoff.isoformat(), decision_at=decision.isoformat(),
                target_date=target_date,
            )
            if not dual_time and reading.upper >= market_session_end:
                raise LedgerError("TARGET_FROZEN")
            if dual_time and decision >= market_session_end:
                raise LedgerError("TARGET_FROZEN")
        elif timing_policy_id == LEGACY_TARGET_DAY_TIMING:
            if reading.upper >= datetime.combine(date.fromisoformat(target_date), time(9, 15), SHANGHAI):
                raise LedgerError("TARGET_FROZEN")
        elif timing_policy_id == INTRADAY_MARKET_EVENT_TIMING:
            if phase_planning is None:
                market_session_start, market_session_end = intraday_session_bounds(
                    timing_capability, target_date, reading
                )
            else:
                target = date.fromisoformat(target_date)
                start, end = {
                    "OPEN_AUCTION": (time(9, 15), time(9, 25)),
                    "CLOSE_AUCTION": (time(14, 57), time(15, 0)),
                    "FIXED_PRICE_MATCH": (time(15, 5), time(15, 30)),
                }[phase_planning["phase_id"]]
                market_session_start = datetime.combine(target, start, SHANGHAI)
                market_session_end = datetime.combine(target, end, SHANGHAI)
            if instant(intent.expires_at).astimezone(SHANGHAI).date() != date.fromisoformat(target_date):
                raise LedgerError("INTRADAY_WINDOW_INVALID")
            if phase_planning is None and instant(intent.expires_at) > market_session_end:
                raise LedgerError("INTRADAY_WINDOW_INVALID")
        else:
            raise LedgerError("TIMING_POLICY_UNAVAILABLE")
        if paper_default:
            rule = policy.rule_for_instrument(intent.instrument_id)
            quantity_rule = policy.exchange_quantity_rule_for(
                intent.instrument_id, target_date
            )
        else:
            matches = [r for r in policy.rules if r.instrument_id == intent.instrument_id]
            if len(matches) != 1:
                raise LedgerError("INSTRUMENT_NOT_SUPPORTED")
            rule = matches[0]
            quantity_rule = None
        if getattr(intent, "decision_schema_version", 1) == 2:
            return self._weighted_plan(
                intent, target_date, policy_id, calendar_id, snap=snap, reading=reading,
                decision=decision, cutoff=cutoff, policy=policy, rule=rule,
                allocation_policy_id=allocation_policy_id, closeout=closeout,
                market_session_start=market_session_start,
                market_session_end=market_session_end,
                phase_planning=phase_planning,
                replay_clock_contract_id=replay_clock_contract_id,
                dual_time=dual_time,
            )
        canonical_ids = paper_default and policy.partial_fill_policy_id is not None
        identity = canonical_instrument_identity if canonical_ids else (lambda value: value)
        wanted_instrument = identity(intent.instrument_id)
        quantity = sum(
            lot["quantity"] for lot in snap["lots"]
            if identity(lot["instrument_id"]) == wanted_instrument
        )
        if intent.action == "BUY" and quantity:
            raise LedgerError("BUY_REQUIRES_NO_POSITION")
        if intent.action in {"ADD", "REDUCE", "EXIT"} and not quantity:
            raise LedgerError("POSITION_REQUIRED")
        side = "BUY" if intent.action in {"BUY", "ADD"} else "SELL"
        if daily and side == "BUY":
            self._require_daily_listing_age(
                instrument_id=intent.instrument_id,
                target_date=target_date,
                policy=policy,
                reading=reading,
                knowledge_cutoff=cutoff.isoformat(),
                decision_at=decision.isoformat(),
            )
        if paper_default and (daily or self._price_resolver is not None):
            try:
                if daily:
                    if not callable(self._valuation_resolver):
                        raise LedgerError("PAPER_QUOTE_NOT_READY")
                    from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks

                    symbols = (canonical_instrument_identity(intent.instrument_id),)
                    days = self.ledger.calendars[calendar_id]
                    valuation = dict(self._valuation_resolver(
                        symbols, target_date, knowledge_cutoff=cutoff.isoformat(),
                        decision_at=decision.isoformat(), reading=reading, policy=policy,
                        trading_days=days, account_id=snap["account_id"],
                        ledger_version=snap["version"],
                        **({"replay_clock_contract_id": replay_clock_contract_id} if dual_time else {}),
                    ))
                    selected = validate_daily_decision_marks(
                        valuation, account_id=snap["account_id"], ledger_version=snap["version"],
                        instrument_ids=symbols, target_date=target_date, trading_days=days,
                        knowledge_cutoff=cutoff.isoformat(), decision_at=decision.isoformat(),
                        policy=policy, reading=reading,
                        replay_clock_contract_id=replay_clock_contract_id,
                    )
                    quote = money(selected[symbols[0]]["price"])
                else:
                    quote = money(self._price_resolver(intent.instrument_id, target_date, side))
            except LedgerError:
                raise
            except Exception as exc:
                raise LedgerError("PAPER_QUOTE_NOT_READY") from exc
            if quote <= 0:
                raise LedgerError("PAPER_QUOTE_INVALID")
            # The model never supplies a price.  The backend derives a small
            # protective limit from the observed quote so one-share-lot
            # affordability and risk checks use a realistic price domain.
            if side == "BUY":
                limit = format((quote * Decimal("1.005")).quantize(Decimal("0.01"), rounding=ROUND_CEILING), "f")
            else:
                limit = format((quote * Decimal("0.995")).quantize(Decimal("0.01"), rounding=ROUND_FLOOR), "f")
        else:
            limit = rule.upper if side == "BUY" else rule.lower
        if side == "BUY":
            cap = min(Decimal(snap["available_cash"]), Decimal(snap["initial_cash"]) * Decimal(policy.max_cash_fraction))
            step = quantity_rule.buy_step if quantity_rule is not None else rule.buy_step
            minimum = quantity_rule.buy_minimum if quantity_rule is not None else rule.buy_step
            exchange_maximum = quantity_rule.maximum if quantity_rule is not None else rule.max_quantity
            maximum = min(
                rule.max_quantity, exchange_maximum,
                rule.max_position - quantity, int(cap / Decimal(limit)),
            )
            maximum = maximum // step * step
            candidates = range(maximum, minimum - 1, -step)
        else:
            sellable = sum(
                lot["quantity"] for lot in snap["lots"]
                if identity(lot["instrument_id"]) == wanted_instrument
                and lot["sellable_date"] <= target_date
            )
            reserved = sum(
                self._pending_remaining(order) for order in snap["orders"].values()
                if order["state"] not in TERMINAL
                and order["terms"]["side"] == "SELL"
                and identity(order["terms"]["instrument_id"]) == wanted_instrument
            )
            desired = quantity if intent.action == "EXIT" else max(1, quantity // 2)
            if desired > sellable - reserved:
                raise LedgerError("INSUFFICIENT_SELLABLE")
            if quantity_rule is not None or self._strict_sell_lots:
                self._validate_sell_lot_quantity(
                    snap, instrument_id=intent.instrument_id, quantity=desired,
                    target_date=target_date, canonical_identity=canonical_ids,
                )
            candidates = (desired,)
        snap["_read_at"] = reading.upper.isoformat()
        self._require_partial_bar_window(
            policy, reading, market_session_end if daily else intent.expires_at,
        )
        for q in candidates:
            freeze = market_session_end if daily else instant(intent.expires_at)
            terms = OrderTerms(
                instrument_id=intent.instrument_id, side=side, quantity=q,
                target_date=target_date, decision_at=decision.isoformat(),
                knowledge_cutoff=cutoff.isoformat(), policy_id=policy_id,
                calendar_id=calendar_id, strategy_id=intent.strategy_version,
                limit_price=limit, expires_at=freeze.isoformat() if daily else intent.expires_at,
                timing_policy_id=timing_policy_id,
                market_session_start=(
                    market_session_start.isoformat() if market_session_start else None
                ),
                market_session_end=(
                    market_session_end.isoformat() if market_session_end else None
                ),
                event_allocation_policy_id=allocation_policy_id,
                simulation_closeout_policy_id=(
                    closeout["policy_id"] if closeout is not None else None
                ),
                reference_interval_seconds=(
                    PAPER_SIMULATION_REFERENCE_SECONDS if closeout is not None and not daily else None
                ),
                settle_by=(
                    (
                        simulation_closeout_settle_by(policy_manifest, freeze.isoformat()).isoformat()
                        if closeout is not None and not daily else None
                    )
                ),
                fill_policy_id=getattr(policy, "partial_fill_policy_id", None),
                **({"selected_closeout_policy_id": closeout_selection["policy_id"]}
                   if closeout_selection is not None else {}),
                **({"phase_evidence_contract_id": PAPER_PHASE_EVIDENCE_CONTRACT_ID,
                    "phase_manifest_digest": phase_source["phase_manifest_digest"]}
                   if phase_source is not None else {}),
                **({"replay_clock_contract_id": replay_clock_contract_id,
                    "wall_valid_until": wall_valid_until} if dual_time else {}),
            )
            try:
                requirement = policy.resources(terms, snap)
            except LedgerError:
                if side == "SELL": raise
                continue
            if requirement.cash <= Decimal(snap["available_cash"]):
                return {"terms": terms.persisted(), "expected_version": snap["version"]}
        raise LedgerError("NO_AFFORDABLE_QUANTITY")

    def _bound_phase_valuation(self, result, prepared, reading, *, exact_request=None):
        """One source/request fence shared by initial and saved-plan admission."""
        from aq_next.data.paper_phase_valuation import PhaseValuationResult, validate_issued_valuation
        from aq_next.data.paper_phase_evidence import PhaseOrderSelectionPreparedContext
        if (type(result) is not PhaseValuationResult
                or type(prepared) is not PhaseOrderSelectionPreparedContext
                or exact_request is not None and result.request != exact_request
                or result.registry is not prepared._registry):
            raise LedgerError("PHASE_VALUATION_BINDING_MISMATCH")
        selected_request = prepared._preparation_request
        request = result.request
        if (request.account_id != selected_request.account_id
                or request.ledger_version != selected_request.expected_ledger_version
                or request.target_date != selected_request.target_date
                or request.phase_id != selected_request.candidate_phase_id
                or request.policy_digest != selected_request.policy_digest
                or request.phase_manifest_digest != selected_request.phase_manifest_digest
                or request.resources_scope_digest != selected_request.resources_scope_digest
                or selected_request.instrument_id not in request.instrument_ids):
            raise LedgerError("PHASE_VALUATION_BINDING_MISMATCH")
        issued_prepared = result.registry._issued_prepared_contexts.get(id(prepared))
        if not issued_prepared or issued_prepared[0] is not prepared:
            raise LedgerError("PHASE_VALUATION_BINDING_MISMATCH")
        marks = validate_issued_valuation(result, reading)
        source_state = result.registry._issued_phase_valuations[id(result)][3]
        selection_state = prepared._owner_state
        if (source_state.owner_identity is not selection_state.owner_identity
                or source_state.resources_owner_identity is not selection_state.resources_owner_identity
                or source_state.clock_owner_identity is not selection_state.clock_owner_identity
                or source_state.resource_binding_digest != selection_state.resources_scope_digest
                or any(getattr(source_state, name) != getattr(selection_state, name) for name in
                       ("configuration_digest", "source_use_rights_digest", "clock_binding_digest",
                        "source_generation", "owner_generation", "rights_generation", "revocation_generation"))):
            raise LedgerError("PHASE_VALUATION_OWNER_BINDING_MISMATCH")
        target_mark = next(row for row in marks["marks"] if row["instrument_id"] == selected_request.instrument_id)
        reference = (prepared.context.previous_close if request.phase_id == "OPEN_AUCTION"
                     else prepared.context.official_close)
        if (type(reference) is not PriceEvidence or reference.price_basis != "RAW"
                or reference.price != Decimal(target_mark["price"])
                or reference.reference_date != target_mark["reference_date"]
                or (reference.source_quote_time if type(reference.source_quote_time) is datetime
                    else instant(reference.source_quote_time)) != instant(target_mark["event_time"])):
            raise LedgerError("PHASE_VALUATION_SELECTION_REFERENCE_MISMATCH")
        return marks

    @staticmethod
    def _close_auction_valuation_view(resolution, payload):
        from aq_next.data.paper_phase_valuation import CLOSE_AUCTION_SCHEMA

        value = {
            "schema": CLOSE_AUCTION_SCHEMA,
            **payload,
            "evidence_class": resolution.status,
            "marks": [
                {**row, "provider_id": payload["provider_id"], "event_time": row["source_as_of"]}
                for row in payload["marks"]
            ],
        }
        value.pop("schema_id", None)
        unsigned = {key: item for key, item in value.items() if key != "digest"}
        value["digest"] = hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()
        return value

    def _bound_close_auction_valuation(self, resolution, prepared, reading, *, exact_request=None):
        """Bind a distinct CLOSE/1 resolution to the same prepared owner context."""
        from aq_next.data.paper_phase_valuation import (
            CloseAuctionValuationCapability, CloseAuctionValuationRequest,
            CloseAuctionValuationResolution,
            validate_issued_close_auction_valuation,
        )
        from aq_next.data.paper_phase_evidence import PhaseOrderSelectionPreparedContext

        if (
            type(resolution) is not CloseAuctionValuationResolution
            or type(resolution.capability) is not CloseAuctionValuationCapability
            or type(prepared) is not PhaseOrderSelectionPreparedContext
            or type(resolution.capability._registry) is not type(prepared._registry)
            or resolution.capability._registry is not prepared._registry
            or exact_request is not None and resolution.request_digest != exact_request.request_digest
        ):
            raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        request = exact_request
        if request is None:
            issued = prepared._registry._issued_close_auction_valuations.get(id(resolution.capability))
            request = issued[3] if issued and issued[0] is resolution.capability else None
        if type(request) is not CloseAuctionValuationRequest:
            raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        selected_request = prepared._preparation_request
        if (
            request.account_id != selected_request.account_id
            or request.ledger_version != selected_request.expected_ledger_version
            or request.target_date != selected_request.target_date
            or request.phase_id != "CLOSE_AUCTION"
            or selected_request.candidate_phase_id != "CLOSE_AUCTION"
            or request.policy_digest != selected_request.policy_digest
            or request.phase_manifest_digest != selected_request.phase_manifest_digest
            or request.resources_scope_digest != selected_request.resources_scope_digest
            or selected_request.instrument_id not in request.instrument_ids
        ):
            raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        issued_prepared = prepared._registry._issued_prepared_contexts.get(id(prepared))
        if not issued_prepared or issued_prepared[0] is not prepared:
            raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        issued_close = prepared._registry._issued_close_auction_valuations.get(id(resolution.capability))
        if not issued_close or issued_close[0] is not resolution.capability or issued_close[3] != request:
            raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        source_state = issued_close[4]
        selection_state = prepared._owner_state
        if (
            source_state.owner_identity is not selection_state.owner_identity
            or source_state.resources_owner_identity is not selection_state.resources_owner_identity
            or source_state.clock_owner_identity is not selection_state.clock_owner_identity
            or source_state.resource_binding_digest != selection_state.resources_scope_digest
            or source_state.source_context_digest != selection_state.source_context_digest
            or any(
                getattr(source_state, name) != getattr(selection_state, name)
                for name in (
                    "configuration_digest", "source_use_rights_digest", "clock_binding_digest",
                    "source_generation", "owner_generation", "rights_generation", "revocation_generation",
                )
            )
        ):
            raise LedgerError("CLOSE_AUCTION_VALUATION_OWNER_BINDING_MISMATCH")
        payload = validate_issued_close_auction_valuation(resolution, request, reading)
        return self._close_auction_valuation_view(resolution, payload)

    def _weighted_plan(
        self, intent, target_date, policy_id, calendar_id, *, snap, reading,
        decision, cutoff, policy, rule, allocation_policy_id, closeout,
        market_session_start, market_session_end,
        phase_planning=None, replay_clock_contract_id=None, dual_time=False,
    ):
        """Plan one bounded order from the server-issued v2 target-weight intent."""
        if not isinstance(policy, PaperDefaultPolicy) or snap.get("origin") != "PAPER_DEFAULT":
            raise LedgerError("TARGET_WEIGHT_PAPER_DEFAULT_REQUIRED")
        daily = daily_open_capability(policy.manifest()) is not None
        bps = getattr(intent, "target_weight_bps", None)
        if type(bps) is not int or not 0 <= bps <= 10_000:
            raise LedgerError("TARGET_WEIGHT_BPS_INVALID")
        if (intent.action in {"BUY", "ADD"} and bps == 0) or (intent.action == "EXIT" and bps != 0):
            raise LedgerError("TARGET_WEIGHT_ACTION_MISMATCH")
        if intent.action not in {"BUY", "ADD", "REDUCE", "EXIT"}:
            raise LedgerError("TARGET_WEIGHT_ACTION_INVALID")
        if (not callable(self._valuation_resolver)
                and not (phase_planning is not None
                         and phase_planning.get("phase_id") == "CLOSE_AUCTION"
                         and callable(getattr(self._phase_selection_resolver, "phase_valuation_marks", None)))):
            raise LedgerError("PAPER_VALUATION_RESOLVER_UNAVAILABLE")
        canonical_ids = (
            isinstance(policy, PaperDefaultPolicy)
            and policy.partial_fill_policy_id is not None
        )
        identity = canonical_instrument_identity if canonical_ids else (lambda value: value)
        target_identity = identity(intent.instrument_id)
        held_by_symbol: dict[str, int] = {}
        for lot in snap["lots"]:
            symbol, qty = lot["instrument_id"], lot["quantity"]
            if type(symbol) is not str or type(qty) is not int or qty < 0:
                raise LedgerError("PAPER_VALUATION_LEDGER_STATE_INVALID")
            symbol_key = identity(symbol)
            held_by_symbol[symbol_key] = held_by_symbol.get(symbol_key, 0) + qty
        held = held_by_symbol.get(target_identity, 0)
        pending_by_side = {"BUY": 0, "SELL": 0}
        pending_sell_quantities: list[int] = []
        pending_basis: list[dict[str, object]] = []
        for order_id, order in snap["orders"].items():
            if order.get("state") in TERMINAL:
                continue
            terms = order.get("terms", {})
            if identity(terms.get("instrument_id")) != target_identity:
                continue
            side = terms.get("side")
            if side not in pending_by_side:
                raise LedgerError("PAPER_VALUATION_PENDING_STATE_INVALID")
            qty = self._pending_remaining(order)
            pending_by_side[side] += qty
            if type(order_id) is not str or not order_id or len(pending_basis) >= 10000:
                raise LedgerError("PAPER_VALUATION_PENDING_STATE_INVALID")
            pending_basis.append({
                "order_id": order_id,
                "state": order["state"],
                "side": side,
                "remaining_quantity": qty,
            })
            if side == "SELL" and identity(terms.get("instrument_id")) == target_identity:
                pending_sell_quantities.append(qty)
        side = "BUY" if intent.action in {"BUY", "ADD"} else "SELL"
        opposite = "SELL" if side == "BUY" else "BUY"
        pending_same = pending_by_side[side]
        pending_opposite = pending_by_side[opposite]
        base = {
            "target_weight_bps": bps,
            "instrument_id": intent.instrument_id,
            "held_quantity": held,
            "pending_same_side_quantity": pending_same,
            "pending_opposite_side_quantity": pending_opposite,
            "desired_delta": 0,
            "planned_quantity": 0,
            "clipping_reason": None,
        }
        def no_order(reason, *, valuation=None, valid_until=None):
            return {"no_order": True, "state": "NO_ORDER", "reason": reason,
                    "orders_created": 0, "decision_schema_version": 2,
                    "sizing": {**base, "clipping_reason": reason},
                    "valuation": valuation, "valuation_digest": (
                        valuation.get("digest") if isinstance(valuation, dict) else None
                    ), "pending_basis": pending_basis,
                    **({"valid_until": valid_until} if valid_until is not None else {})}

        if pending_opposite:
            return no_order("OPPOSITE_PENDING")
        add_rule = None
        if intent.action == "ADD":
            if pending_same:
                return no_order("ADD_ALREADY_PENDING")
            manifest = policy.manifest()
            if snap.get("policy_bindings", {}).get(policy_id) != canonical(manifest):
                raise LedgerError("ADD_POLICY_BINDING_MISMATCH")
            add_rule = next((row for row in manifest.get("automatic_add_rules", ())
                             if row["account_id"] == snap["account_id"] and row["task_id"] == intent.task_id
                             and row["strategy_id"] == intent.strategy_version and row["target_date"] == target_date
                             and canonical_instrument_identity(row["instrument_id"]) == canonical_instrument_identity(intent.instrument_id)
                             and row["target_weight_bps"] == bps), None)
            if add_rule is None:
                return no_order("ADD_APPROVED_RULE_REQUIRED")
        symbols = tuple(sorted(
            {symbol for symbol, qty in held_by_symbol.items() if qty > 0}
            | {target_identity}
        ))
        try:
            # Isolate provider-side Decimal context changes before any ledger
            # read or downstream arithmetic observes them.
            with localcontext(Context(prec=50)):
                reference_phase = phase_planning is not None and phase_planning["phase_id"] in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}
                close_reference = phase_planning is not None and phase_planning["phase_id"] == "CLOSE_AUCTION"
                phase_valuation = None
                close_valuation = None
                if reference_phase:
                    from aq_next.data.paper_phase_valuation import PhaseValuationRequest, validate_issued_valuation
                    owner = self._phase_selection_resolver
                    resolve = getattr(owner, "phase_valuation_marks", None)
                    if not callable(resolve):
                        raise LedgerError("PHASE_VALUATION_SOURCE_NOT_READY")
                    phase_request = PhaseValuationRequest(
                        snap["account_id"], snap["version"], symbols, target_date,
                        phase_planning["phase_id"], hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
                        phase_continuous_source_capability(policy.manifest())["phase_manifest_digest"],
                        self._phase_resources_scope_digest(), reading,
                    )
                    phase_valuation = resolve(phase_request)
                    marks = self._bound_phase_valuation(
                        phase_valuation, phase_planning["prepared_context"], reading, exact_request=phase_request,
                    )
                    self._phase_valuation_results[marks["digest"]] = phase_valuation
                elif close_reference:
                    from aq_next.data.paper_phase_valuation import CloseAuctionValuationRequest
                    owner = self._phase_selection_resolver
                    resolve = getattr(owner, "phase_valuation_marks", None)
                    if not callable(resolve):
                        raise LedgerError("CLOSE_AUCTION_VALUATION_SOURCE_NOT_READY")
                    close_request = CloseAuctionValuationRequest(
                        snap["account_id"], snap["version"], symbols, target_date,
                        "CLOSE_AUCTION", hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest(),
                        phase_continuous_source_capability(policy.manifest())["phase_manifest_digest"],
                        self._phase_resources_scope_digest(), reading,
                    )
                    close_valuation = resolve(close_request)
                    marks = self._bound_close_auction_valuation(
                        close_valuation, phase_planning["prepared_context"], reading,
                        exact_request=close_request,
                    )
                    self._close_auction_valuation_results[marks["digest"]] = (
                        close_valuation, phase_planning["prepared_context"],
                    )
                elif daily:
                    marks = self._valuation_resolver(
                        symbols, target_date, knowledge_cutoff=cutoff.isoformat(),
                        decision_at=decision.isoformat(), reading=reading, policy=policy,
                        trading_days=self.ledger.calendars[calendar_id],
                        account_id=snap["account_id"], ledger_version=snap["version"],
                        **({"replay_clock_contract_id": replay_clock_contract_id} if dual_time else {}),
                    )
                else:
                    marks = self._valuation_resolver(symbols, target_date)
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(code if type(code) is str else "PAPER_VALUATION_MARKS_UNAVAILABLE") from exc
        if (
            not isinstance(marks, Mapping)
            or marks.get("schema") != (
                "AQN-PAPER-PHASE-VALUATION/1" if reference_phase else
                "AQN-PAPER-CLOSE-AUCTION-VALUATION/1" if close_reference else
                "AQN-PAPER-VALUATION-MARKS/1"
            )
            or marks.get("account_id") != snap.get("account_id")
            or marks.get("ledger_version") != snap.get("version")
            or marks.get("target_date") != target_date
            or marks.get("instrument_ids") != list(symbols)
            or type(marks.get("marks")) is not list
        ):
            raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID")
        mark_rows = marks["marks"]
        unsigned = {key: value for key, value in marks.items() if key != "digest"}
        expected_digest = hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()
        if type(marks.get("digest")) is not str or marks["digest"] != expected_digest:
            raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID")
        final_clock = getattr(self.ledger.clock, "commit_reading", None)
        if not callable(final_clock):
            raise LedgerError("PAPER_TRUSTED_CLOCK_COMMIT_READ_UNAVAILABLE")
        try:
            fresh_reading = final_clock()
            fresh_snapshot = self.ledger.snapshot()
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(code if type(code) is str else "PAPER_TRUSTED_CLOCK_COMMIT_READ_UNAVAILABLE") from exc
        if (
            fresh_snapshot.get("account_id") != snap.get("account_id")
            or fresh_snapshot.get("version") != snap.get("version")
        ):
            raise LedgerError("RESEARCH_VERSION_CONFLICT")
        if (
            fresh_snapshot.get("new_enabled") != snap.get("new_enabled")
            or fresh_snapshot.get("hard_lock") != snap.get("hard_lock")
            or fresh_snapshot.get("timing_pending") != snap.get("timing_pending")
            or fresh_reading.origin != reading.origin
            or fresh_reading.lower < reading.lower
            or fresh_reading.upper < reading.upper
            or marks.get("clock_origin") != fresh_reading.origin
            or not daily and fresh_reading.lower.astimezone(SHANGHAI).date().isoformat() != target_date
            or not daily and fresh_reading.upper.astimezone(SHANGHAI).date().isoformat() != target_date
            or not dual_time and market_session_start is not None and fresh_reading.lower < market_session_start
            or not dual_time and market_session_end is not None and fresh_reading.upper >= market_session_end
            or dual_time and decision >= market_session_end
            or fresh_reading.upper >= instant(intent.expires_at)
        ):
            raise LedgerError("PAPER_VALUATION_CLOCK_WINDOW_INVALID")
        snap = fresh_snapshot
        reading = fresh_reading
        if daily:
            from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks
            validate_daily_decision_marks(
                dict(marks), account_id=snap["account_id"], ledger_version=snap["version"],
                instrument_ids=symbols, target_date=target_date,
                trading_days=self.ledger.calendars[calendar_id],
                knowledge_cutoff=cutoff.isoformat(), decision_at=decision.isoformat(),
                policy=policy, reading=reading,
                replay_clock_contract_id=replay_clock_contract_id,
            )
        if reference_phase:
            validate_issued_valuation(phase_valuation, reading, valuation=dict(marks))
        elif close_reference:
            fresh_marks = self._bound_close_auction_valuation(
                close_valuation, phase_planning["prepared_context"], reading,
                exact_request=close_request,
            )
            if canonical(fresh_marks) != canonical(dict(marks)):
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        by_symbol = {}
        oldest_mark = None
        for mark in mark_rows:
            if not isinstance(mark, dict):
                raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID")
            symbol = mark.get("instrument_id")
            symbol_key = identity(symbol)
            try:
                price = Decimal(mark["price"])
                event_time = instant(mark["event_time"])
            except (KeyError, TypeError, ValueError, ArithmeticError, LedgerError) as exc:
                raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID") from exc
            age = reading.upper - event_time
            if (
                symbol_key not in symbols or symbol_key in by_symbol
                or not price.is_finite() or not 0 < price <= Decimal("10000000")
                or mark.get("price_basis") != "RAW"
                or mark.get("provider_id") != marks.get("provider_id")
                or type(mark.get("raw_row_digest")) is not str
                or len(mark["raw_row_digest"]) != 64
                or event_time > reading.lower
                or not (reference_phase or close_reference or daily) and (
                    age < timedelta(0) or age >= timedelta(seconds=300)
                    or event_time.astimezone(SHANGHAI).date().isoformat() != target_date
                    or market_session_start is not None and event_time < market_session_start
                    or market_session_end is not None and event_time >= market_session_end
                )
                or close_reference and (
                    mark.get("event_time") != mark.get("source_as_of")
                    or mark.get("price_kind") != "CLOSE_AUCTION_INDICATIVE_REFERENCE"
                    or mark.get("source_phase") != "CLOSE_AUCTION"
                    or mark.get("finality_state") != "PRE_FINAL"
                    or marks.get("evidence_class") not in {"CONTROLLED", "SOURCE_QUALIFIED"}
                )
            ):
                raise LedgerError("PAPER_VALUATION_MARK_INVALID")
            by_symbol[symbol_key] = {**mark, "price": price, "event_time": event_time}
            oldest_mark = event_time if oldest_mark is None else min(oldest_mark, event_time)
        if set(by_symbol) != set(symbols) or oldest_mark is None:
            raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID")
        try:
            # The resolver is injected code. Copy through canonical JSON so a
            # provider cannot mutate nested marks after the immutable plan is
            # signed into the jobs event chain.
            valuation = json.loads(canonical(dict(marks)))
        except (TypeError, ValueError, LedgerError) as exc:
            raise LedgerError("PAPER_VALUATION_MARK_SET_INVALID") from exc
        try:
            with localcontext(Context(prec=50)):
                cash = Decimal(snap["cash"])
                equity = cash + sum(
                    Decimal(held_by_symbol.get(symbol, 0)) * by_symbol[symbol]["price"]
                    for symbol in symbols
                )
                if not equity.is_finite() or equity <= 0:
                    raise LedgerError("PAPER_VALUATION_NET_EQUITY_INVALID")
                target_value = equity * Decimal(bps) / Decimal(10_000)
                target_exact_shares = target_value / by_symbol[target_identity]["price"]
                if side == "BUY":
                    target_shares = int(target_exact_shares.to_integral_value(rounding=ROUND_FLOOR))
                    if target_shares < held:
                        raise LedgerError("TARGET_DIRECTION_MISMATCH")
                    desired = max(0, target_shares - held - pending_same)
                else:
                    target_shares = int(target_exact_shares.to_integral_value(rounding=ROUND_CEILING))
                    if target_shares > held:
                        raise LedgerError("TARGET_DIRECTION_MISMATCH")
                    desired = max(0, held - pending_same - target_shares)
        except LedgerError:
            raise
        except (KeyError, TypeError, ValueError, ArithmeticError) as exc:
            raise LedgerError("PAPER_VALUATION_NET_EQUITY_INVALID") from exc
        base.update(
            net_equity=format(equity, "f"), target_value=format(target_value, "f"),
            target_shares=target_shares, desired_delta=desired,
            valuation_digest=marks["digest"],
        )
        if add_rule is not None:
            from aq_next.execution.add_rules import evaluate_add
            lots = [lot for lot in snap["lots"] if identity(lot["instrument_id"]) == target_identity and lot["quantity"] > 0]
            reason = evaluate_add(add_rule, mark=by_symbol[target_identity], cutoff=cutoff, lots=lots)
            base["add_rule"] = dict(add_rule)
            if reason:
                return no_order(reason, valuation=valuation)
        if desired == 0:
            return no_order(
                "PENDING_COVERS_TARGET" if pending_same else "TARGET_ALREADY_MET",
                valuation=valuation,
            )
        try:
            board = board_lot_for(intent.instrument_id)
            quantity_rule = policy.exchange_quantity_rule_for(
                intent.instrument_id, target_date
            )
        except LedgerError:
            raise
        if snap.get("origin") == "PAPER_DEFAULT":
            if close_reference:
                # A pre-final CLOSE indication is a valuation input only. The
                # existing original observed-quote resolver remains the sole
                # protective order-price input.
                if not callable(self._price_resolver):
                    raise LedgerError("PAPER_QUOTE_RESOLVER_UNAVAILABLE")
                with localcontext(Context(prec=50)):
                    quote = money(self._price_resolver(intent.instrument_id, target_date, side))
            else:
                # Existing OPEN/PAF and continuous behavior retains its bound
                # sizing-mark quote semantics.
                with localcontext(Context(prec=50)):
                    quote = money(by_symbol[target_identity]["price"])
            if quote <= 0:
                raise LedgerError("PAPER_QUOTE_INVALID")
            if phase_planning is not None and phase_planning["phase_id"] == "FIXED_PRICE_MATCH":
                selected = phase_planning["prepared_context"].context.official_close
                if type(selected) is not PriceEvidence or selected.price != quote:
                    raise LedgerError("PHASE_VALUATION_OFFICIAL_CLOSE_MISMATCH")
                # AUTO/1 reaches PAF only after 15:05. The closing-price order
                # uses the same exact official RAW mark used for target sizing.
                limit = format(quote, "f")
            elif side == "BUY":
                with localcontext(Context(prec=50)):
                    limit = format((quote * Decimal("1.005")).quantize(
                        Decimal("0.01"), rounding=ROUND_CEILING,
                    ), "f")
            else:
                with localcontext(Context(prec=50)):
                    limit = format((quote * Decimal("0.995")).quantize(
                        Decimal("0.01"), rounding=ROUND_FLOOR,
                    ), "f")
        else:
            limit = rule.upper if side == "BUY" else rule.lower
        if side == "BUY":
            buy_step = (
                quantity_rule.buy_step if quantity_rule is not None
                else math.lcm(board.step, rule.buy_step)
            )
            buy_minimum = (
                quantity_rule.buy_minimum if quantity_rule is not None
                else max(board.min_quantity, rule.buy_step)
            )
            if desired < buy_minimum:
                return no_order("LOT_BELOW_MIN", valuation=valuation)
            legal_desired = desired // buy_step * buy_step
            desired_after_lot = legal_desired
            with localcontext(Context(prec=50)):
                reserved_cap = min(
                    Decimal(snap["available_cash"]),
                    Decimal(snap["initial_cash"]) * Decimal(policy.max_cash_fraction),
                )
                affordable_quantity = int(reserved_cap / Decimal(limit))
            pending_buys = pending_by_side["BUY"]
            position_capacity = max(0, rule.max_position - held - pending_buys)
            exchange_maximum = quantity_rule.maximum if quantity_rule is not None else rule.max_quantity
            maximum = min(
                rule.max_quantity, exchange_maximum, position_capacity,
                affordable_quantity, desired_after_lot,
            )
            maximum = maximum // buy_step * buy_step
            candidates = range(maximum, buy_minimum - 1, -buy_step)
            fee_limited = False
            available_cash_limited = False
        else:
            if rule.max_quantity <= 0:
                raise LedgerError("POLICY_RULE_INVALID")
            sellable = sum(
                lot["quantity"] for lot in snap["lots"]
                if identity(lot["instrument_id"]) == target_identity
                and lot["sellable_date"] <= target_date
            )
            available_sellable = sellable - pending_by_side["SELL"]
            if available_sellable < 0:
                raise LedgerError("PENDING_SELL_RESERVATION_INVALID")
            quantity_cap = min(rule.max_quantity, desired, available_sellable)
            sell_constraint_reasons = []
            if rule.max_quantity < desired:
                sell_constraint_reasons.append("SINGLE_ORDER_QUANTITY_CAP")
            if available_sellable < desired:
                sell_constraint_reasons.append("T1_UNAVAILABLE")
            if board.board in {"SH_MAIN", "SZ_MAIN", "CHINEXT"}:
                legal_quantities = []
                whole_lot = quantity_cap // 100 * 100
                if whole_lot:
                    legal_quantities.append(whole_lot)
                remainder = held % 100
                if remainder and not any(item % 100 for item in pending_sell_quantities):
                    odd_lot = quantity_cap - ((quantity_cap - remainder) % 100)
                    if odd_lot >= remainder:
                        legal_quantities.append(odd_lot)
                maximum = max(legal_quantities, default=0)
                if maximum == 0 and any(item % 100 for item in pending_sell_quantities):
                    return no_order("WAITING_PENDING_ODD_LOT", valuation=valuation)
                if maximum == 0:
                    return no_order("SELL_LOT_CONSTRAINT", valuation=valuation)
                if maximum < quantity_cap:
                    sell_constraint_reasons.append("SELL_LOT_CONSTRAINT")
            elif board.board == "STAR":
                if quantity_cap >= 200:
                    maximum = quantity_cap
                elif (
                    0 < held < 200 and not pending_sell_quantities
                    and available_sellable >= held and desired >= held
                ):
                    maximum = held
                elif pending_sell_quantities:
                    return no_order("WAITING_PENDING_ODD_LOT", valuation=valuation)
                else:
                    return no_order("SELL_LOT_CONSTRAINT", valuation=valuation)
                if maximum < quantity_cap:
                    sell_constraint_reasons.append("STAR_LOT_OR_POLICY_LIMIT")
            else:
                raise LedgerError("INSTRUMENT_BOARD_UNKNOWN")
            if maximum <= 0:
                return no_order("T1_UNAVAILABLE", valuation=valuation)
            candidates = (maximum,)
        if maximum <= 0 or side == "BUY" and maximum < buy_minimum:
            if side == "BUY":
                if rule.max_quantity < desired_after_lot:
                    reason = "SINGLE_ORDER_QUANTITY_CAP"
                elif position_capacity < desired_after_lot:
                    reason = "POSITION_LIMIT"
                elif affordable_quantity < desired_after_lot:
                    reason = "CASH_ALLOWANCE_LIMIT"
                elif maximum < buy_minimum:
                    reason = "QUANTITY_BELOW_EXCHANGE_MINIMUM"
                else:
                    reason = "FEES_OR_CASH_LIMIT"
            else:
                reason = "SELL_LOT_CONSTRAINT"
            return no_order(reason, valuation=valuation)
        snap["_read_at"] = reading.upper.isoformat()
        if phase_planning is None:
            self._require_partial_bar_window(policy, reading, intent.expires_at)
        policy_manifest = policy.manifest()
        closeout_selection = selected_closeout_policy_capability(policy_manifest)
        phase_source = phase_continuous_source_capability(policy_manifest)
        for quantity in candidates:
            try:
                freeze = market_session_end if daily else instant(intent.expires_at)
                if phase_planning is not None:
                    phase_plan = self._phase_order_plan(
                        instrument_id=intent.instrument_id, side=side, quantity=quantity,
                        limit_price=limit, policy_id=policy_id, calendar_id=calendar_id,
                        target_date=target_date, phase_id=phase_planning["phase_id"],
                        prepared_context=phase_planning["prepared_context"], action_kind="AUTOMATIC",
                        strategy_id=intent.strategy_version,
                        decision_at=decision.isoformat(), knowledge_cutoff=cutoff.isoformat(),
                    )
                    if phase_plan["expected_version"] != snap["version"]:
                        raise LedgerError("RESEARCH_VERSION_CONFLICT")
                    terms = OrderTerms(**phase_plan["terms"])
                else:
                    terms = OrderTerms(
                        instrument_id=intent.instrument_id, side=side, quantity=quantity,
                        target_date=target_date, decision_at=decision.isoformat(),
                        knowledge_cutoff=cutoff.isoformat(), policy_id=policy_id,
                        calendar_id=calendar_id, strategy_id=intent.strategy_version,
                        limit_price=limit, expires_at=freeze.isoformat() if daily else intent.expires_at,
                        timing_policy_id=DAILY_NEXT_OPEN_TIMING if daily else INTRADAY_MARKET_EVENT_TIMING,
                        market_session_start=(market_session_start.isoformat() if market_session_start else None),
                        market_session_end=(market_session_end.isoformat() if market_session_end else None),
                        event_allocation_policy_id=allocation_policy_id,
                        simulation_closeout_policy_id=(closeout["policy_id"] if closeout else None),
                        reference_interval_seconds=(PAPER_SIMULATION_REFERENCE_SECONDS if closeout and not daily else None),
                        settle_by=(
                            simulation_closeout_settle_by(policy_manifest, freeze.isoformat()).isoformat()
                            if closeout and not daily else None
                        ),
                        fill_policy_id=policy.partial_fill_policy_id,
                        **({"selected_closeout_policy_id": closeout_selection["policy_id"]}
                           if closeout_selection is not None else {}),
                        **({"replay_clock_contract_id": replay_clock_contract_id,
                            "wall_valid_until": wall_valid_until} if dual_time else {}),
                        **({"phase_evidence_contract_id": PAPER_PHASE_EVIDENCE_CONTRACT_ID,
                            "phase_manifest_digest": phase_source["phase_manifest_digest"]}
                           if phase_source is not None else {}),
                    )
                with localcontext(Context(prec=50)):
                    policy.validate_quantity(
                        instrument_id=terms.instrument_id, side=terms.side,
                        quantity=terms.quantity, target_date=terms.target_date,
                    )
                if side == "SELL" and (quantity_rule is not None or self._strict_sell_lots):
                    self._validate_sell_lot_quantity(
                        snap, instrument_id=intent.instrument_id,
                        quantity=quantity, target_date=target_date,
                        canonical_identity=canonical_ids,
                    )
                requirement = policy.resources(terms, snap)
            except LedgerError as exc:
                if side == "BUY" and exc.code == "ORDER_CASH_RISK_LIMIT":
                    fee_limited = True
                    continue
                if side == "BUY" and phase_planning is not None and exc.code == "INSUFFICIENT_CASH":
                    available_cash_limited = True
                    continue
                raise
            if requirement.cash <= Decimal(snap["available_cash"]):
                if side == "BUY" and requirement.cash > Decimal(limit) * quantity:
                    fee_limited = fee_limited or (
                        quantity >= affordable_quantity
                        and Decimal(limit) * quantity <= reserved_cap
                    )
                planned = quantity
                reasons = []
                if planned < base["desired_delta"]:
                    if side == "BUY":
                        if base["desired_delta"] != desired_after_lot:
                            reasons.append("LOT_STEP_ROUND_DOWN")
                        if rule.max_quantity < desired_after_lot:
                            reasons.append("SINGLE_ORDER_QUANTITY_CAP")
                        if position_capacity < desired_after_lot:
                            reasons.append("POSITION_LIMIT")
                        if affordable_quantity < desired_after_lot:
                            reasons.append("CASH_ALLOWANCE_LIMIT")
                        if fee_limited:
                            reasons.append("FEE_LIMIT")
                        if available_cash_limited:
                            reasons.append("AVAILABLE_CASH_LIMIT")
                    else:
                        reasons.extend(sell_constraint_reasons or ["SELL_CONSTRAINT"])
                base.update(
                    planned_quantity=planned,
                    clipping_reason=("+".join(reasons) if reasons else None),
                )
                mark_expiry = (
                    instant(marks["valid_until"])
                    if reference_phase or close_reference or daily
                    else oldest_mark + timedelta(seconds=300)
                )
                if dual_time:
                    valid_until = instant(wall_valid_until)
                else:
                    valid_until = min(instant(intent.expires_at), mark_expiry)
                    if market_session_end is not None:
                        valid_until = min(valid_until, market_session_end)
                if phase_planning is None:
                    try:
                        self._require_partial_bar_window(
                            policy, reading, valid_until.isoformat(),
                        )
                    except LedgerError as exc:
                        if exc.code == "NO_PARTIAL_REFERENCE_OPPORTUNITY":
                            return no_order(exc.code, valuation=valuation)
                        raise
                if daily and side == "BUY":
                    self._require_daily_listing_age(
                        instrument_id=intent.instrument_id,
                        target_date=target_date,
                        policy=policy,
                        reading=reading,
                        knowledge_cutoff=cutoff.isoformat(),
                        decision_at=decision.isoformat(),
                    )
                return {
                    "terms": terms.persisted(), "expected_version": snap["version"],
                    "decision_schema_version": 2,
                    "sizing": base,
                    "valuation_digest": marks["digest"],
                    "valuation": valuation,
                    "pending_basis": pending_basis,
                    "valid_until": valid_until.isoformat(),
                }
            if side == "BUY" and requirement.cash > Decimal(snap["available_cash"]):
                available_cash_limited = True
        if side == "BUY":
            reason = (
                "FEE_LIMIT" if fee_limited
                else "AVAILABLE_CASH_LIMIT" if available_cash_limited
                else "CASH_ALLOWANCE_LIMIT"
            )
        else:
            reason = "+".join(sell_constraint_reasons or ["SELL_CONSTRAINT"])
        return no_order(reason, valuation=valuation)

    def submit_intent(
        self,
        intent: ResearchIntent,
        *,
        target_date,
        policy_id,
        calendar_id,
        expected_version=None,
        decision_at=None,
        knowledge_cutoff=None,
        replay_clock_contract_id=None,
        wall_valid_until=None,
        commit_context_factory=None,
        automatic_plan_guard=None,
        admission_commit_guard=None,
        preset_activation_binding=None,
        approved_policy_id=None,
        daily_exit_binding_id=None,
        precommit_guard=None,
    ):
        """Persist an exact retry plan before any order write; no backdated replanning."""
        key = "intent-" + hashlib.sha256((intent.task_id + ":" + intent.instrument_id).encode()).hexdigest()
        request = dict(intent=research_intent_payload(intent), target_date=target_date, policy_id=policy_id, calendar_id=calendar_id, research_version=expected_version)
        approved_id = approved_policy_id or policy_id
        if approved_id != policy_id or daily_exit_binding_id is not None:
            request["approved_policy_id"] = approved_id
        if daily_exit_binding_id is not None:
            if (type(daily_exit_binding_id) is not str
                    or re.fullmatch(r"daily-held-exit-binding-[0-9a-f]{64}", daily_exit_binding_id) is None
                    or type(approved_id) is not str or not approved_id or approved_id == policy_id):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
            request["daily_exit_binding_id"] = daily_exit_binding_id
        if preset_activation_binding is not None:
            request["preset_activation_binding"] = _validated_preset_activation_binding(
                preset_activation_binding, task_key=intent.task_id,
            )
        if decision_at is not None or knowledge_cutoff is not None:
            request.update(decision_at=decision_at, knowledge_cutoff=knowledge_cutoff)
        if replay_clock_contract_id is not None:
            request.update(
                replay_clock_contract_id=replay_clock_contract_id,
                wall_valid_until=wall_valid_until,
            )
        replay = self._accept_receipt_first(key, request)
        if replay is not None:
            return replay
        if (intent.action == "ADD" and callable(automatic_plan_guard)
                and intent.decision_schema_version != 2):
            automatic_plan_guard()
            return {"state": "NO_ORDER", "reason": "ADD_APPROVED_RULE_REQUIRED", "orders_created": 0}
        if daily_exit_binding_id is not None:
            from aq_next.execution.daily_held_exit import daily_held_exit_capability

            policy = self.ledger.policies.get(policy_id)
            if type(policy) is not PaperDefaultPolicy or policy.daily_held_exit_json is None:
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
            try:
                exit_block = daily_held_exit_capability(policy.manifest())
            except Exception as exc:
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID") from exc
            if (exit_block.get("risk_policy_id") != approved_id
                    or exit_block.get("calendar_id") != calendar_id):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
        elif (type(self.ledger.policies.get(policy_id)) is PaperDefaultPolicy
                and self.ledger.policies[policy_id].daily_held_exit_json is not None):
            raise LedgerError("DAILY_HELD_EXIT_VERSION_SELECTION_REQUIRED")
        self._assert_emergency_stop_clear()
        phase_plan_holder = {}
        def make_plan():
            plan = self._plan(
                intent,
                target_date,
                policy_id,
                calendar_id,
                expected_version,
                decision_at=decision_at,
                knowledge_cutoff=knowledge_cutoff,
                _phase_plan_holder=phase_plan_holder,
                replay_clock_contract_id=replay_clock_contract_id,
                wall_valid_until=wall_valid_until,
            )
            if daily_exit_binding_id is not None:
                plan = dict(plan)
                plan["automatic_execution_binding"] = {
                    "schema_id": "AQN-PAPER-AUTOMATIC-EXIT-BINDING/1",
                    "approved_policy_id": approved_id,
                    "effective_policy_id": policy_id,
                    "daily_exit_binding_id": daily_exit_binding_id,
                }
            return plan

        plan = self._saved_plan(key, request, make_plan)
        # A v2 valuation/sizing plan may itself involve bounded external data.
        # Recheck the scheduler permit before even returning a no-order plan.
        if callable(automatic_plan_guard):
            automatic_plan_guard()
        if plan.get("hold"):
            return {"state": "HOLD", "reason": plan["reason"], "orders_created": 0}
        if plan.get("no_order"):
            return self._v2_receipt(
                {"state": "NO_ORDER", "reason": plan["reason"], "orders_created": 0},
                plan,
            )
        # A pre-upgrade saved plan without an acceptance receipt must still satisfy today's admission.
        if (intent.action == "ADD" and plan.get("decision_schema_version") == 2
                and not (plan.get("sizing") or {}).get("add_rule")):
            return {"state": "NO_ORDER", "reason": "ADD_APPROVED_RULE_REQUIRED", "orders_created": 0}
        terms = OrderTerms(**plan["terms"])
        if (terms.phase_id in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}
                and (not isinstance(plan.get("valuation"), dict)
                     or plan["valuation"].get("schema") != "AQN-PAPER-PHASE-VALUATION/1")):
            raise LedgerError("PHASE_VALUATION_REFERENCE_REQUIRED")
        if (terms.phase_id == "CLOSE_AUCTION"
                and (not isinstance(plan.get("valuation"), dict)
                     or plan["valuation"].get("schema") != "AQN-PAPER-CLOSE-AUCTION-VALUATION/1")):
            raise LedgerError("CLOSE_AUCTION_VALUATION_REFERENCE_REQUIRED")
        phase_prepared = None
        if _phase_v2_order(terms):
            phase_prepared = phase_plan_holder.get("prepared_context")
            if phase_prepared is None:
                current = self.ledger.snapshot()
                if current.get("version") != plan.get("expected_version"):
                    raise LedgerError("RESEARCH_VERSION_CONFLICT")
                policy = self.ledger.policies.get(policy_id)
                _request, phase_prepared, _context = self._prepare_phase_order_context(
                    command_key=key, snapshot=current, policy_manifest=policy.manifest(),
                    instrument_id=terms.instrument_id, target_date=target_date,
                    phase_id=terms.phase_id,
                    order_kind="CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
                    action_kind="AUTOMATIC",
                )
        if terms.phase_id in {"OPEN_AUCTION", "FIXED_PRICE_MATCH"}:
            reference = self._phase_valuation_results.get(plan["valuation"].get("digest"))
            verified = self._bound_phase_valuation(reference, phase_prepared, self.ledger.clock.commit_reading())
            if canonical(verified) != canonical(plan["valuation"]):
                raise LedgerError("PHASE_VALUATION_BINDING_MISMATCH")
        elif terms.phase_id == "CLOSE_AUCTION":
            bound = self._close_auction_valuation_results.get(plan["valuation"].get("digest"))
            if type(bound) is not tuple or len(bound) != 2 or bound[1] is not phase_prepared:
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
            verified = self._bound_close_auction_valuation(
                bound[0], phase_prepared, self.ledger.clock.commit_reading(),
            )
            if canonical(verified) != canonical(plan["valuation"]):
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
        valuation = self._risk_valuation(key, plan["terms"], plan["expected_version"], plan.get("valuation"))
        plan_scope = (
            self._automatic_weight_plan_scope(key, request, plan)
            if plan.get("decision_schema_version") == 2 else nullcontext()
        )
        # Transfer preparation drains this exact Lease before publishing its
        # durable source fence. Keep the final check and accept in one operation
        # so a migration cannot begin between them. Quotes and receipt replay
        # remain outside; existing-order processing does not enter this guard.
        with self.profile_lease.operation(), plan_scope, self._admission_scope(admission_commit_guard):
            self._assert_emergency_stop_clear()
            if plan.get("decision_schema_version") == 2:
                current = self.ledger.snapshot()
                # Let the ledger replay the exact durable receipt before applying
                # quote expiry checks.  With no such receipt, its version guard
                # rejects a stale plan without repricing or rebasing it.
                if current.get("version") == plan.get("expected_version"):
                    current_reading = getattr(self.ledger.clock, "commit_reading", self.ledger.clock)()
                    if current_reading.upper >= instant(plan["valid_until"]):
                        raise LedgerError("PAPER_WEIGHT_PLAN_EXPIRED")
            if terms.side == "BUY" and terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING:
                commit_reading = getattr(
                    self.ledger.clock, "commit_reading", self.ledger.clock
                )()
                commit_policy_id = getattr(terms, "policy_id", policy_id)
                commit_policy = self.ledger.policies.get(commit_policy_id)
                if commit_policy is None:
                    raise LedgerError("POLICY_UNAVAILABLE")
                self._require_daily_listing_age(
                    instrument_id=terms.instrument_id,
                    target_date=getattr(terms, "target_date", target_date),
                    policy=commit_policy,
                    reading=commit_reading,
                    knowledge_cutoff=terms.knowledge_cutoff,
                    decision_at=terms.decision_at,
                )
            # T07a: gate the durable write only, after the plan has taken shape
            # and before ledger.accept; HOLD/NO_ORDER plans never reach here.
            risk_admission = self._prepare_risk_admission(
                key, plan["expected_version"], plan["terms"], source="AUTO", round_key=intent.task_id,
                valuation=valuation, conclusion_at=decision_at,
            )
            risk_kwargs = {"risk_admission": risk_admission} if risk_admission is not None else {}
            if phase_prepared is not None:
                risk_kwargs["phase_selection"] = self._issue_phase_order_selection(
                    command_key=key, expected_version=plan["expected_version"], terms=terms,
                    policy_manifest=self.ledger.policies[policy_id].manifest(),
                    action_kind="AUTOMATIC", risk_admission=risk_admission,
                    prepared_context=phase_prepared,
                )
            if plan.get("decision_schema_version") == 2:
                # A valuation callback is an external capability.  Run the
                # downstream finite resource validation and ledger command with a
                # fresh local arithmetic context even if that callback changed the
                # caller thread's Decimal settings.
                if callable(precommit_guard):
                    precommit_guard()
                self._assert_emergency_stop_clear()
                self._assert_profile_transfer_acceptance_allowed()
                with localcontext(Context(prec=50)):
                    commit_context = None
                    if callable(commit_context_factory):
                        def commit_context(rollback=None):
                            return commit_context_factory(plan, rollback=rollback)
                    accept_kwargs = {"commit_context": commit_context} if commit_context is not None else {}
                    accept_kwargs.update(risk_kwargs)
                    receipt = self.ledger.accept(
                        key, plan["expected_version"], OrderTerms(**plan["terms"]),
                        **accept_kwargs,
                    )
                return self._v2_receipt(receipt, plan)
            if callable(precommit_guard):
                precommit_guard()
            self._assert_emergency_stop_clear()
            self._assert_profile_transfer_acceptance_allowed()
            return self.ledger.accept(key, plan["expected_version"], OrderTerms(**plan["terms"]), **risk_kwargs)

    def _manual_plan(
        self,
        *,
        instrument_id: str,
        side: str,
        quantity: int,
        limit_price: str | None,
        policy_id: str,
        calendar_id: str,
        target_date: str,
        auto_quote: dict | None = None,
    ) -> dict:
        """Build a user-issued Paper order without creating research authority."""
        snap = self.ledger.snapshot()
        reading = self.ledger.clock()
        if not snap["new_enabled"] or snap["hard_lock"] or snap.get("timing_pending"):
            raise LedgerError("PLAN_STOPPED_OR_RECOVERY_REQUIRED")
        if snap["origin"] != "PAPER_DEFAULT":
            raise LedgerError("PAPER_DEFAULT_DATA_SCOPE")
        if side not in {"BUY", "SELL"} or type(quantity) is not int or quantity <= 0:
            raise LedgerError("INVALID_ORDER")
        if not isinstance(instrument_id, str) or not instrument_id:
            raise LedgerError("INSTRUMENT_NOT_SUPPORTED")
        if not isinstance(target_date, str) or not target_date:
            raise LedgerError("TARGET_DATE_INVALID")
        policy = self.ledger.policies.get(policy_id)
        if not isinstance(policy, PaperDefaultPolicy):
            raise LedgerError("POLICY_UNAVAILABLE")
        if calendar_id not in self.ledger.calendars or target_date not in self.ledger.calendars[calendar_id]:
            raise LedgerError("POLICY_OR_CALENDAR_UNAVAILABLE")
        manifest = policy.manifest()
        self._require_current_partial_source(policy)
        timing_capability = execution_timing_capability(manifest)
        closeout = simulation_closeout_capability(manifest)
        closeout_selection = selected_closeout_policy_capability(manifest)
        phase_source = phase_continuous_source_capability(manifest)
        daily = timing_capability["policy_id"] == DAILY_NEXT_OPEN_TIMING
        if daily:
            from aq_next.execution.daily_open_policy import daily_order_window
            market_session_start, market_session_end = daily_order_window(
                trading_days=self.ledger.calendars[calendar_id],
                knowledge_cutoff=reading.lower.isoformat(), decision_at=reading.lower.isoformat(),
                target_date=target_date,
            )
        elif timing_capability["policy_id"] != INTRADAY_MARKET_EVENT_TIMING:
            raise LedgerError("TIMING_POLICY_UNAVAILABLE")
        else:
            if target_date != reading.lower.astimezone(SHANGHAI).date().isoformat():
                raise LedgerError("MANUAL_ORDER_TARGET_DATE_INVALID")
            market_session_start, market_session_end = intraday_session_bounds(
                timing_capability, target_date, reading,
            )
        if reading.upper >= market_session_end:
            raise LedgerError("INTRADAY_SESSION_CLOSED")
        rule = policy.rule_for_instrument(instrument_id)
        quantity_rule = policy.exchange_quantity_rule_for(instrument_id, target_date)
        policy.validate_quantity(
            instrument_id=instrument_id, side=side, quantity=quantity,
            target_date=target_date,
        )
        if limit_price is None:
            quote_fields = {
                "schema", "quote", "protected_limit", "available_at",
                "clock_lower", "clock_upper", "clock_origin",
                "session_start", "session_end",
            }
            if (
                type(auto_quote) is not dict
                or frozenset(auto_quote) not in {
                    frozenset(quote_fields), frozenset(quote_fields | {"source_reference"}),
                }
                or auto_quote.get("schema") != self._MANUAL_AUTO_QUOTE_SCHEMA
                or not isinstance(auto_quote.get("clock_origin"), str)
                or not auto_quote["clock_origin"]
            ):
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID")
            try:
                with localcontext() as context:
                    context.prec = 50
                    acquired_lower = instant(auto_quote["clock_lower"])
                    acquired_upper = instant(auto_quote["clock_upper"])
                    available_at = instant(auto_quote["available_at"])
                    quote_session_start = instant(auto_quote["session_start"])
                    quote_session_end = instant(auto_quote["session_end"])
                    quote = money(auto_quote["quote"])
                    price = money(auto_quote["protected_limit"])
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID") from None
            if (
                quote_session_start != market_session_start
                or quote_session_end != market_session_end
            ):
                raise LedgerError("PAPER_QUOTE_SESSION_CHANGED")
            if (
                acquired_lower > acquired_upper
                or available_at != acquired_upper
                or reading.origin != auto_quote["clock_origin"]
                or reading.lower < acquired_lower
                or reading.upper < acquired_upper
                or reading.lower < available_at
                or price != self._manual_protective_limit(quote, side)
            ):
                if reading.lower < available_at:
                    raise LedgerError("PAPER_QUOTE_NOT_YET_KNOWN")
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID")
            decision = cutoff = available_at
        else:
            if auto_quote is not None:
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID")
            try:
                price = money(limit_price)
            except LedgerError:
                raise LedgerError("INVALID_PRICE") from None
            decision = cutoff = reading.lower
        if daily and side == "BUY":
            self._require_daily_listing_age(
                instrument_id=instrument_id,
                target_date=target_date,
                policy=policy,
                reading=reading,
                knowledge_cutoff=cutoff.isoformat(),
                decision_at=decision.isoformat(),
            )
        with localcontext() as context:
            context.prec = 50
            if price <= 0 or price < money(rule.lower) or price > money(rule.upper):
                raise LedgerError("PRICE_OUTSIDE_BOUND_RULE_DOMAIN")
        if side == "BUY" and quantity % rule.buy_step != 0:
            raise LedgerError("QUANTITY_STEP_INVALID")
        if quantity > rule.max_quantity:
            raise LedgerError("QUANTITY_LIMIT_INVALID")
        canonical_ids = policy.partial_fill_policy_id is not None
        identity = canonical_instrument_identity if canonical_ids else (lambda value: value)
        wanted_instrument = identity(instrument_id)
        if side == "SELL":
            held = sum(
                lot["quantity"] for lot in snap["lots"]
                if identity(lot["instrument_id"]) == wanted_instrument
            )
            sellable = sum(
                l["quantity"] for l in snap["lots"]
                if identity(l["instrument_id"]) == wanted_instrument
                and l["sellable_date"] <= target_date
            )
            reserved = sum(
                self._pending_remaining(o) for o in snap["orders"].values()
                if o["state"] not in TERMINAL
                and o["terms"]["side"] == "SELL"
                and identity(o["terms"]["instrument_id"]) == wanted_instrument
            )
            if quantity > held or quantity > sellable - reserved:
                raise LedgerError("INSUFFICIENT_SELLABLE")
            if self._strict_sell_lots or quantity_rule is not None:
                self._validate_sell_lot_quantity(
                    snap, instrument_id=instrument_id, quantity=quantity,
                    target_date=target_date, canonical_identity=canonical_ids,
                )
        expires_at = market_session_end if daily else min(
            (
                available_at + timedelta(minutes=5)
                if auto_quote is not None
                else reading.upper + timedelta(minutes=5)
            ),
            market_session_end,
        )
        self._require_partial_bar_window(policy, reading, expires_at)
        if reading.upper >= expires_at:
            raise LedgerError(
                "PAPER_QUOTE_STALE" if auto_quote is not None else "STALE_RESEARCH_INTENT"
            )
        terms = OrderTerms(
            instrument_id=instrument_id,
            side=side,
            quantity=quantity,
            target_date=target_date,
            decision_at=decision.isoformat(),
            knowledge_cutoff=cutoff.isoformat(),
            policy_id=policy_id,
            calendar_id=calendar_id,
            strategy_id="MANUAL_PAPER_ORDER@1",
            limit_price=format(price, "f"),
            expires_at=expires_at.isoformat(),
            timing_policy_id=timing_capability["policy_id"],
            market_session_start=market_session_start.isoformat(),
            market_session_end=market_session_end.isoformat(),
            event_allocation_policy_id=event_allocation_policy_id(manifest),
            simulation_closeout_policy_id=(
                closeout["policy_id"] if closeout is not None else None
            ),
            reference_interval_seconds=(
                PAPER_SIMULATION_REFERENCE_SECONDS if closeout is not None and not daily else None
            ),
            settle_by=(
                simulation_closeout_settle_by(manifest, expires_at.isoformat()).isoformat()
                if closeout is not None and not daily else None
            ),
            fill_policy_id=policy.partial_fill_policy_id,
            **({"selected_closeout_policy_id": closeout_selection["policy_id"]}
               if closeout_selection is not None else {}),
            phase_evidence_contract_id=(
                PAPER_PHASE_EVIDENCE_CONTRACT_ID if phase_source is not None else None
            ),
            phase_manifest_digest=(
                phase_source["phase_manifest_digest"] if phase_source is not None else None
            ),
        )
        snap["_read_at"] = reading.upper.isoformat()
        requirement = policy.resources(terms, snap)
        if requirement.cash > Decimal(snap["available_cash"]):
            raise LedgerError("INSUFFICIENT_CASH")
        plan = {"terms": terms.persisted(), "expected_version": snap["version"]}
        if auto_quote is not None:
            plan["pricing_basis"] = json.loads(canonical(auto_quote))
        return plan

    def _manual_phase_plan(
        self, *, instrument_id, side, quantity, limit_price, policy_id,
        calendar_id, target_date, phase_id, prepared_context,
    ):
        return self._phase_order_plan(
            instrument_id=instrument_id, side=side, quantity=quantity, limit_price=limit_price,
            policy_id=policy_id, calendar_id=calendar_id, target_date=target_date,
            phase_id=phase_id, prepared_context=prepared_context, action_kind="MANUAL",
        )

    def _phase_order_plan(
        self, *, instrument_id, side, quantity, limit_price, policy_id,
        calendar_id, target_date, phase_id, prepared_context, action_kind,
        strategy_id="MANUAL_PAPER_ORDER@1", decision_at=None, knowledge_cutoff=None,
    ):
        """Construct dated `/9` terms from the one prepared source context.

        This intentionally bypasses the `/8` continuous-minute opportunity
        helper: auctions and PAF have different acceptance and match windows.
        The returned plan stores only canonical terms; the one-shot prepared
        source handle stays in memory for the subsequent selection issuer.
        """
        from aq_next.data.paper_phase_evidence import PhaseOrderSelectionPreparedContext
        from aq_next.execution.paper_phase_orders import (
            PAPER_PHASE_ORDER_CONTRACT_ID,
            validate_phase_order_submission,
        )
        from aq_next.persistence.ledger import (
            PAPER_PHASE_EVIDENCE_CONTRACT_ID,
            DECLARED_CAPACITY_EVENT_ALLOCATION,
            PAPER_PHASE_V2_IDS,
            fixed_price_acceptance_windows,
            phase_continuous_source_capability,
            partial_fill_capability,
            simulation_closeout_capability,
        )
        from aq_next.data.paper_phase_evidence import plan_manual_phase_order_route, plan_auto_phase_order_route

        if type(prepared_context) is not PhaseOrderSelectionPreparedContext:
            raise LedgerError("PHASE_SELECTION_PREPARED_CONTEXT_NOT_ISSUED")
        context = prepared_context.context
        market = context.market_context
        if type(market) is not MarketContext or phase_id not in PAPER_PHASE_V2_IDS:
            raise LedgerError("PHASE_SELECTION_CONTEXT_INVALID")
        if (
            canonical_instrument_identity(market.instrument_id)
            != canonical_instrument_identity(instrument_id)
            or market.target_date != target_date
        ):
            raise LedgerError("PHASE_SELECTION_CONTEXT_BINDING_MISMATCH")
        reading = market.clock
        if type(reading) is not ClockReading or reading.lower > reading.upper:
            raise LedgerError("PHASE_SELECTION_CLOCK_INVALID")
        snapshot = self.ledger.snapshot()
        if (
            not snapshot.get("new_enabled") or snapshot.get("hard_lock")
            or snapshot.get("timing_pending") or snapshot.get("pending_changes")
        ):
            raise LedgerError("PLAN_STOPPED_OR_RECOVERY_REQUIRED")
        if snapshot.get("origin") != "PAPER_DEFAULT" or snapshot.get("account_type") == "PAPER_CREDIT":
            raise LedgerError("PAPER_DEFAULT_DATA_SCOPE")
        policy = self.ledger.policies.get(policy_id)
        if not isinstance(policy, PaperDefaultPolicy):
            raise LedgerError("POLICY_UNAVAILABLE")
        if (
            calendar_id not in self.ledger.calendars
            or target_date not in self.ledger.calendars[calendar_id]
            or market.calendar.is_trading_day is not True
        ):
            raise LedgerError("POLICY_OR_CALENDAR_UNAVAILABLE")
        manifest = policy.manifest()
        phase_source = phase_continuous_source_capability(manifest)
        if phase_source is None:
            raise LedgerError("PHASE_MANIFEST_INVALID")
        if phase_id not in {
            row.get("phase_id") for row in manifest.get("phase_execution", {}).get("phases", ())
            if type(row) is dict
        }:
            raise LedgerError("PAPER_PHASE_NOT_REGISTERED")
        phase_row = next(
            row for row in manifest["phase_execution"]["phases"]
            if type(row) is dict and row.get("phase_id") == phase_id
        )
        expected_order_kind = "CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT"
        if phase_row.get("order_kind") != expected_order_kind:
            raise LedgerError("PHASE_MANIFEST_ROW_INVALID")
        try:
            if action_kind == "AUTOMATIC":
                route = plan_auto_phase_order_route(reading, target_date=target_date)
            elif action_kind == "MANUAL":
                route = plan_manual_phase_order_route(
                    reading,
                    target_date=target_date,
                    instrument_id=canonical_instrument_identity(instrument_id),
                    order_kind=expected_order_kind,
                    candidate_phase_id=phase_id,
                )
            else:
                raise LedgerError("PHASE_SELECTION_ACTION_INVALID")
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is not str or re.fullmatch(r"[A-Z0-9_]+", code) is None:
                code = "PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID"
            raise LedgerError(code) from exc
        if route.status != "ROUTE" or route.route_id != phase_id:
            raise LedgerError(route.code or "PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
        if (
            phase_id == "FIXED_PRICE_MATCH"
            and phase_row.get("volume_scope") == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
        ):
            raise LedgerError("PAF_COUNTER_CHAIN_QUALIFICATION_UNAVAILABLE")
        partial = partial_fill_capability(manifest)
        closeout = simulation_closeout_capability(manifest)
        closeout_selection = selected_closeout_policy_capability(manifest)
        if partial is None or closeout is None:
            raise LedgerError("PHASE_PARTIAL_POLICY_NOT_READY")
        if (
            partial.get("policy_id") != policy.partial_fill_policy_id
            or closeout.get("policy_id") != policy.simulation_closeout_policy_id
            or event_allocation_policy_id(manifest) != DECLARED_CAPACITY_EVENT_ALLOCATION
        ):
            raise LedgerError("PHASE_PARTIAL_POLICY_BINDING_INVALID")
        target = date.fromisoformat(target_date)
        lower = reading.lower.astimezone(SHANGHAI)
        upper = reading.upper.astimezone(SHANGHAI)
        if lower.date() != target or upper.date() != target:
            raise LedgerError("PHASE_SELECTION_CLOCK_DATE_MISMATCH")
        if phase_id == "OPEN_AUCTION":
            session_start = datetime.combine(target, time(9, 15), SHANGHAI)
            phase_end = datetime.combine(target, time(9, 25), SHANGHAI)
        elif phase_id == "CLOSE_AUCTION":
            session_start = datetime.combine(target, time(14, 57), SHANGHAI)
            phase_end = datetime.combine(target, time(15, 0), SHANGHAI)
        else:
            active_windows = [
                (start, end)
                for start, end in fixed_price_acceptance_windows(
                    canonical_instrument_identity(instrument_id), target_date,
                )
                if start <= lower and upper < end
            ]
            if len(active_windows) != 1:
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            session_start, _session_end = active_windows[0]
            phase_end = datetime.combine(target, time(15, 30), SHANGHAI)
        session_end = (
            datetime.combine(target, time(15, 30), SHANGHAI)
            if phase_id == "FIXED_PRICE_MATCH"
            else phase_end
        )
        accepted_route = (
            session_start <= lower and upper < session_end
        )
        if not accepted_route:
            raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
        decision = reading.lower if decision_at is None else instant(decision_at)
        cutoff = instant(market.knowledge_cutoff if knowledge_cutoff is None else knowledge_cutoff)
        if not cutoff <= decision <= reading.lower:
            raise LedgerError("PHASE_SELECTION_KNOWLEDGE_CUTOFF_INVALID")

        canonical_ids = policy.partial_fill_policy_id is not None
        identity = canonical_instrument_identity if canonical_ids else (lambda value: value)
        wanted = identity(instrument_id)
        held = sum(
            lot["quantity"] for lot in snapshot.get("lots", ())
            if identity(lot.get("instrument_id")) == wanted
        )
        sellable = sum(
            lot["quantity"] for lot in snapshot.get("lots", ())
            if identity(lot.get("instrument_id")) == wanted
            and lot.get("sellable_date", "") <= target_date
        )
        reserved_sell = sum(
            self._pending_remaining(order)
            for order in snapshot.get("orders", {}).values()
            if order.get("state") not in TERMINAL
            and order.get("terms", {}).get("side") == "SELL"
            and identity(order.get("terms", {}).get("instrument_id")) == wanted
        )
        remaining_sellable = max(0, sellable - reserved_sell)
        if side == "SELL" and quantity > remaining_sellable:
            raise LedgerError("INSUFFICIENT_SELLABLE")
        if side not in {"BUY", "SELL"} or type(quantity) is not int or quantity <= 0:
            raise LedgerError("INVALID_ORDER")
        policy.validate_quantity(
            instrument_id=instrument_id, side=side, quantity=quantity,
            target_date=target_date,
        )
        if side == "SELL" and (self._strict_sell_lots or policy.exchange_quantity_rule_for(instrument_id, target_date)):
            self._validate_sell_lot_quantity(
                snapshot, instrument_id=instrument_id, quantity=quantity,
                target_date=target_date, canonical_identity=canonical_ids,
            )

        current_price = None if limit_price is None else money(limit_price)
        if current_price is None:
            if phase_id == "FIXED_PRICE_MATCH" and lower.time() >= time(15, 5):
                selected = context.official_close
            else:
                selected = context.best_ask if side == "BUY" else context.best_bid
                if selected is None:
                    selected = context.recent_trade or context.previous_close
            if type(selected) is not PriceEvidence:
                raise LedgerError("PHASE_SELECTION_PRICE_NOT_READY")
            raw_price = selected.price
            if type(raw_price) is not Decimal or not raw_price.is_finite() or raw_price <= 0:
                raise LedgerError("PHASE_SELECTION_PRICE_INVALID")
            current_price = (
                raw_price if phase_id == "FIXED_PRICE_MATCH" and lower.time() >= time(15, 5)
                else self._manual_protective_limit(raw_price, side)
            )
        close_status = context.close_status_at_15_00
        qualification = validate_phase_order_submission(
            market,
            phase_id=phase_id,
            order_kind=expected_order_kind,
            side=side,
            effect="INCREASE" if side == "BUY" else "REDUCE",
            quantity=quantity,
            remaining_sellable=remaining_sellable,
            limit_price=current_price,
            previous_close=context.previous_close,
            regime=context.regime,
            best_bid=context.best_bid,
            best_ask=context.best_ask,
            recent_trade=context.recent_trade,
            official_close=context.official_close,
            close_status_at_15_00=close_status,
            minimum_listing_calendar_months=(
                policy.effective_minimum_listing_calendar_months
            ),
        )
        if qualification.qualification != "SOURCE_RULES_ONLY":
            raise LedgerError("PHASE_ORDER_RULES_NOT_READY")

        if phase_id == "FIXED_PRICE_MATCH":
            # `market_session_*` records the current acceptance segment; the
            # independent expiry/opportunity endpoint is 15:30.
            active_windows = [
                (start, end)
                for start, end in fixed_price_acceptance_windows(
                    canonical_instrument_identity(instrument_id), target_date,
                )
                if start <= lower and upper < end
            ]
            if len(active_windows) != 1:
                raise LedgerError("PHASE_ORDER_ACCEPTANCE_WINDOW_INVALID")
            session_start, session_end = active_windows[0]
        settle_by = simulation_closeout_settle_by(manifest, phase_end.isoformat())
        if settle_by is None:
            raise LedgerError("PHASE_PARTIAL_POLICY_NOT_READY")
        terms = OrderTerms(
            instrument_id=instrument_id,
            side=side,
            quantity=quantity,
            target_date=target_date,
            decision_at=decision.isoformat(),
            knowledge_cutoff=cutoff.isoformat(),
            policy_id=policy_id,
            calendar_id=calendar_id,
            strategy_id=strategy_id,
            limit_price=format(current_price, "f"),
            expires_at=phase_end.isoformat(),
            timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
            market_session_start=session_start.isoformat(),
            market_session_end=session_end.isoformat(),
            event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
            simulation_closeout_policy_id=closeout["policy_id"],
            reference_interval_seconds=PAPER_SIMULATION_REFERENCE_SECONDS,
            settle_by=settle_by.isoformat(),
            fill_policy_id=partial["policy_id"],
            **({"selected_closeout_policy_id": closeout_selection["policy_id"]}
               if closeout_selection is not None else {}),
            phase_evidence_contract_id=PAPER_PHASE_EVIDENCE_CONTRACT_ID,
            phase_manifest_digest=phase_source["phase_manifest_digest"],
            phase_order_contract_id=PAPER_PHASE_ORDER_CONTRACT_ID,
            phase_id=phase_id,
        )
        if terms.event_allocation_policy_id != DECLARED_CAPACITY_EVENT_ALLOCATION:
            raise LedgerError("PHASE_CAPACITY_POLICY_BINDING_INVALID")
        snapshot["_read_at"] = reading.upper.isoformat()
        requirement = policy.resources(terms, snapshot)
        if requirement.shares != (quantity if side == "SELL" else 0):
            raise LedgerError("RESOURCE_BINDING_INVALID")
        if requirement.cash > money(snapshot["available_cash"]):
            raise LedgerError("INSUFFICIENT_CASH")
        return {"terms": terms.persisted(), "expected_version": snapshot["version"]}

    @staticmethod
    def _manual_protective_limit(quote: Decimal, side: str) -> Decimal:
        """Derive a finite one-cent protective limit in a private context."""
        if side not in {"BUY", "SELL"} or not quote.is_finite() or quote <= 0:
            raise LedgerError("PAPER_QUOTE_INVALID")
        with localcontext() as context:
            # Never inherit a caller/provider precision small enough to alter
            # the 0.5% multiplication before cent rounding.
            context.prec = 50
            if side == "BUY":
                return (quote * Decimal("1.005")).quantize(
                    Decimal("0.01"), rounding=ROUND_CEILING
                )
            return (quote * Decimal("0.995")).quantize(
                Decimal("0.01"), rounding=ROUND_FLOOR
            )

    def _manual_auto_quote_plan(
        self,
        *,
        instrument_id: str,
        side: str,
        quantity: int,
        policy_id: str,
        calendar_id: str,
        target_date: str,
        include_source_reference: bool = False,
    ) -> dict:
        """Acquire one observed quote and bind its conservative availability."""
        snap = self.ledger.snapshot()
        before = self.ledger.clock()
        if not snap["new_enabled"] or snap["hard_lock"] or snap.get("timing_pending"):
            raise LedgerError("PLAN_STOPPED_OR_RECOVERY_REQUIRED")
        if snap["origin"] != "PAPER_DEFAULT":
            raise LedgerError("PAPER_DEFAULT_DATA_SCOPE")
        if side not in {"BUY", "SELL"} or type(quantity) is not int or quantity <= 0:
            raise LedgerError("INVALID_ORDER")
        if not isinstance(instrument_id, str) or not instrument_id:
            raise LedgerError("INSTRUMENT_NOT_SUPPORTED")
        if not isinstance(target_date, str) or not target_date:
            raise LedgerError("TARGET_DATE_INVALID")
        policy = self.ledger.policies.get(policy_id)
        if not isinstance(policy, PaperDefaultPolicy):
            raise LedgerError("POLICY_UNAVAILABLE")
        if calendar_id not in self.ledger.calendars or target_date not in self.ledger.calendars[calendar_id]:
            raise LedgerError("POLICY_OR_CALENDAR_UNAVAILABLE")
        timing = execution_timing_capability(policy.manifest())
        daily = timing["policy_id"] == DAILY_NEXT_OPEN_TIMING
        if daily:
            from aq_next.execution.daily_open_policy import daily_order_window
            before_session = daily_order_window(
                trading_days=self.ledger.calendars[calendar_id], target_date=target_date,
                knowledge_cutoff=before.lower.isoformat(), decision_at=before.lower.isoformat(),
            )
        elif timing["policy_id"] != INTRADAY_MARKET_EVENT_TIMING:
            raise LedgerError("TIMING_POLICY_UNAVAILABLE")
        else:
            if target_date != before.lower.astimezone(SHANGHAI).date().isoformat():
                raise LedgerError("MANUAL_ORDER_TARGET_DATE_INVALID")
            before_session = intraday_session_bounds(timing, target_date, before)
        policy.rule_for_instrument(instrument_id)
        if not callable(self._price_resolver):
            raise LedgerError("PAPER_QUOTE_NOT_READY")
        source_reference = None
        try:
            with localcontext() as context:
                context.prec = 50
                # A provider must not be able to leak a thread-local Decimal
                # precision change into planning or the ledger caller.
                if include_source_reference:
                    from aq_next.data.paper_market_data import ObservedPaperMarketData
                    quote_owner = getattr(self._price_resolver, "__self__", None)
                    if (type(quote_owner) is not ObservedPaperMarketData
                            or getattr(self._price_resolver, "__func__", None)
                               is not ObservedPaperMarketData.price_for):
                        raise LedgerError("PAPER_QUOTE_SOURCE_NOT_READY")
                    reference_for = getattr(quote_owner, "price_reference_for", None)
                    if not callable(reference_for):
                        raise LedgerError("PAPER_QUOTE_SOURCE_NOT_READY")
                    source_reference = (
                        quote_owner.daily_price_reference_for(instrument_id, target_date, policy=policy)
                        if daily else reference_for(instrument_id, target_date)
                    )
                    raw_quote = source_reference.get("price") if isinstance(source_reference, dict) else None
                else:
                    raw_quote = self._price_resolver(instrument_id, target_date, side)
                context.prec = 50
                quote = money(raw_quote)
                protected = self._manual_protective_limit(quote, side)
        except LedgerError as exc:
            if str(exc) == "PAPER_QUOTE_INVALID":
                raise
            raise LedgerError("PAPER_QUOTE_INVALID") from exc
        except Exception as exc:
            raise LedgerError("PAPER_QUOTE_NOT_READY") from exc
        after = self.ledger.snapshot()
        observed = self.ledger.clock()
        if (
            after["version"] != snap["version"]
            or after["account_id"] != snap["account_id"]
            or after["origin"] != "PAPER_DEFAULT"
            or not after["new_enabled"]
            or after["hard_lock"]
            or after.get("timing_pending")
        ):
            raise LedgerError("PAPER_QUOTE_CONTEXT_CHANGED")
        if (
            observed.origin != before.origin
            or observed.lower < before.lower
            or observed.upper < before.upper
        ):
            raise LedgerError("PAPER_QUOTE_CLOCK_CHANGED")
        if daily:
            observed_session = daily_order_window(
                trading_days=self.ledger.calendars[calendar_id], target_date=target_date,
                knowledge_cutoff=observed.lower.isoformat(), decision_at=observed.lower.isoformat(),
            )
        else:
            if target_date != observed.lower.astimezone(SHANGHAI).date().isoformat():
                raise LedgerError("MANUAL_ORDER_TARGET_DATE_INVALID")
            observed_session = intraday_session_bounds(timing, target_date, observed)
        if observed_session != before_session:
            raise LedgerError("PAPER_QUOTE_SESSION_CHANGED")
        plan = {
            "schema": self._MANUAL_AUTO_QUOTE_SCHEMA,
            "quote": format(quote, "f"),
            "protected_limit": format(protected, "f"),
            "available_at": observed.upper.isoformat(),
            "clock_lower": observed.lower.isoformat(),
            "clock_upper": observed.upper.isoformat(),
            "clock_origin": observed.origin,
            "session_start": observed_session[0].isoformat(),
            "session_end": observed_session[1].isoformat(),
        }
        if include_source_reference:
            if (type(source_reference) is not dict
                    or source_reference.get("schema") != (
                        "AQN-PAPER-DAILY-QUOTE-REFERENCE/1" if daily
                        else "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1"
                    )
                    or source_reference.get("price") != format(quote, "f")
                    or source_reference.get("instrument_id") != instrument_id
                    or source_reference.get("target_date") != target_date
                    or source_reference.get("clock_origin") != observed.origin
                    or instant(source_reference.get("clock_upper")) > observed.upper):
                raise LedgerError("PAPER_QUOTE_SOURCE_BINDING_INVALID")
            plan["source_reference"] = source_reference
        return plan

    def submit_manual_order(
        self,
        *,
        command_key: str,
        instrument_id: str,
        side: str,
        quantity: int,
        limit_price: str | None = None,
        phase_id: str | None = None,
        target_date: str,
        policy_id: str,
        calendar_id: str,
        admission_commit_guard=None,
        _preview_confirmation=None,
    ):
        """Persist one user Paper order using the same ledger/risk checks as automation."""
        if not isinstance(command_key, str) or not command_key:
            raise LedgerError("IDEMPOTENCY_KEY_REQUIRED")
        key = "manual-" + hashlib.sha256(command_key.encode()).hexdigest()
        if limit_price is None or (
            isinstance(limit_price, str) and not limit_price.strip()
        ):
            normalized_price = None
        elif isinstance(limit_price, str):
            normalized_price = limit_price
        else:
            raise LedgerError("INVALID_PRICE")
        request = {
            "command_key": command_key,
            "instrument_id": instrument_id,
            "side": side,
            "quantity": quantity,
            "limit_price": normalized_price,
            "target_date": target_date,
            "policy_id": policy_id,
            "calendar_id": calendar_id,
        }
        if phase_id is not None:
            if phase_id not in {"OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH"}:
                raise LedgerError("PHASE_SELECTION_PHASE_NOT_REGISTERED")
            request["phase_id"] = phase_id
        auto_quote = None
        if normalized_price is None:
            request["pricing_mode"] = self._MANUAL_AUTO_PRICING
        replay = self._accept_receipt_first(key, request)
        if replay is not None:
            return replay
        self._assert_emergency_stop_clear()
        self._require_manual_preview_confirmation(command_key, _preview_confirmation)
        if phase_id is not None:
            snapshot = self.ledger.snapshot()
            policy = self.ledger.policies.get(policy_id)
            if not isinstance(policy, PaperDefaultPolicy):
                raise LedgerError("POLICY_UNAVAILABLE")
            manifest = policy.manifest()
            action_kind = "MANUAL"
            _prep_request, prepared_context, _context = self._prepare_phase_order_context(
                command_key=key,
                snapshot=snapshot,
                policy_manifest=manifest,
                instrument_id=instrument_id,
                target_date=target_date,
                phase_id=phase_id,
                order_kind="CLOSING_PRICE" if phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
                action_kind=action_kind,
            )
            phase_plan = self._manual_phase_plan(
                instrument_id=instrument_id,
                side=side,
                quantity=quantity,
                limit_price=normalized_price,
                policy_id=policy_id,
                calendar_id=calendar_id,
                target_date=target_date,
                phase_id=phase_id,
                prepared_context=prepared_context,
            )
            existing = self._existing_plan(key, request)
            if existing is None:
                plan = self._saved_plan(key, request, lambda: phase_plan)
            else:
                if existing != phase_plan:
                    if existing.get("expected_version") != phase_plan.get("expected_version"):
                        raise LedgerError("VERSION_CONFLICT")
                    raise LedgerError("PHASE_ORDER_PLAN_CHANGED")
                plan = existing
            valuation = self._risk_valuation(
                key, plan["terms"], plan["expected_version"], plan.get("valuation")
            )
            with self._admission_scope(admission_commit_guard):
                self._assert_emergency_stop_clear()
                risk_admission = self._prepare_risk_admission(
                    key, plan["expected_version"], plan["terms"], source="MANUAL",
                    valuation=valuation, conclusion_at=plan["terms"].get("decision_at"),
                )
                if risk_admission is None:
                    raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY")
                resolution = self._issue_phase_order_selection(
                    command_key=key,
                    expected_version=plan["expected_version"],
                    terms=OrderTerms(**plan["terms"]),
                    policy_manifest=manifest,
                    action_kind=action_kind,
                    risk_admission=risk_admission,
                    prepared_context=prepared_context,
                )
                self._assert_emergency_stop_clear()
                return self.ledger.accept(
                    key,
                    plan["expected_version"],
                    OrderTerms(**plan["terms"]),
                    risk_admission=risk_admission,
                    phase_selection=resolution,
                )
        if normalized_price is None:
            quote_key = "manual-price-" + hashlib.sha256(command_key.encode()).hexdigest()
            auto_quote = self._saved_plan(
                quote_key,
                request,
                lambda: self._manual_auto_quote_plan(
                    instrument_id=instrument_id,
                    side=side,
                    quantity=quantity,
                    policy_id=policy_id,
                    calendar_id=calendar_id,
                    target_date=target_date,
                ),
            )
        def build_plan():
            return self._manual_plan(
                instrument_id=instrument_id,
                side=side,
                quantity=quantity,
                limit_price=normalized_price,
                policy_id=policy_id,
                calendar_id=calendar_id,
                target_date=target_date,
                auto_quote=auto_quote,
            )

        if auto_quote is None:
            plan = self._saved_plan(key, request, build_plan)
        else:
            deadline = monotonic_time.monotonic() + self._MANUAL_QUOTE_WAIT_SECONDS
            while True:
                try:
                    plan = self._saved_plan(key, request, build_plan)
                    break
                except LedgerError as exc:
                    if str(exc) != "PAPER_QUOTE_NOT_YET_KNOWN":
                        raise
                    remaining = deadline - monotonic_time.monotonic()
                    if remaining <= 0:
                        raise
                    monotonic_time.sleep(
                        min(self._MANUAL_QUOTE_POLL_SECONDS, remaining)
                    )
            # A complete AUTO plan can survive an interruption immediately
            # before the ledger write.  Distinguish that unsubmitted plan from
            # an exact durable receipt before deciding whether current quote
            # authority must be checked again.
            try:
                proof = self.reconcile_manual_order(command_key)
            except LedgerError as exc:
                if str(exc) != "MANUAL_ORDER_RECEIPT_NOT_FOUND":
                    raise
            else:
                return proof["receipt"]
            validated = build_plan()
            if validated != plan:
                if validated.get("expected_version") != plan.get("expected_version"):
                    raise LedgerError("VERSION_CONFLICT")
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID")
        if self._strict_sell_lots and side == "SELL":
            try:
                proof = self.reconcile_manual_order(command_key)
            except LedgerError as exc:
                if exc.code != "MANUAL_ORDER_RECEIPT_NOT_FOUND":
                    raise
            else:
                return proof["receipt"]
            current = self.ledger.snapshot()
            if current.get("version") != plan.get("expected_version"):
                raise LedgerError("VERSION_CONFLICT")
            self._validate_sell_lot_quantity(
                current, instrument_id=instrument_id, quantity=quantity,
                target_date=target_date,
                canonical_identity=(
                    isinstance(self.ledger.policies.get(policy_id), PaperDefaultPolicy)
                    and self.ledger.policies[policy_id].partial_fill_policy_id is not None
                ),
            )
        valuation = self._risk_valuation(key, plan["terms"], plan["expected_version"], plan.get("valuation"))
        with self._admission_scope(admission_commit_guard):
            _terms_data = plan["terms"]
            if (
                _terms_data.get("side") == "BUY"
                and _terms_data.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING
            ):
                _listing_terms = OrderTerms(**_terms_data)
                _policy = self.ledger.policies.get(
                    getattr(_listing_terms, "policy_id", None)
                )
                if _policy is None:
                    raise LedgerError("POLICY_UNAVAILABLE")
                _commit_reading = getattr(
                    self.ledger.clock, "commit_reading", self.ledger.clock
                )()
                self._require_daily_listing_age(
                    instrument_id=_listing_terms.instrument_id,
                    target_date=getattr(_listing_terms, "target_date", target_date),
                    policy=_policy,
                    reading=_commit_reading,
                    knowledge_cutoff=_listing_terms.knowledge_cutoff,
                    decision_at=_listing_terms.decision_at,
                )
            self._assert_emergency_stop_clear()
            # T07a: gate the durable write after the plan has taken shape.
            risk_admission = self._prepare_risk_admission(
                key, plan["expected_version"], plan["terms"], source="MANUAL",
                valuation=valuation, conclusion_at=plan["terms"].get("decision_at"),
            )
            kwargs = {"risk_admission": risk_admission} if risk_admission is not None else {}
            self._assert_emergency_stop_clear()
            return self.ledger.accept(key, plan["expected_version"], OrderTerms(**plan["terms"]), **kwargs)

    def _manual_preview_request_body(self, request):
        if not isinstance(request, Mapping):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        body = dict(request)
        common = {
            "schema", "command_key", "operation", "account_id",
            "expected_ledger_version",
        }
        operation = body.get("operation")
        fields = {
            "SUBMIT": ({"instrument_id", "side", "quantity"}, {"limit_price", "phase_id"}),
            "CANCEL": ({"order_id"}, set()),
            "REPLACE": ({"order_id", "quantity"}, {"limit_price"}),
        }
        spec = fields.get(operation) if type(operation) is str else None
        if (spec is None or body.get("schema") != self._MANUAL_PREVIEW_REQUEST_SCHEMA
                or not common.issubset(body)):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        required, optional = spec
        if set(body) != common | required | (set(body) & optional):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        key = body.get("command_key")
        account_id = body.get("account_id")
        version = body.get("expected_ledger_version")
        if (type(key) is not str or not 1 <= len(key) <= 256
                or any(ord(character) < 0x20 for character in key)
                or type(account_id) is not str or not 1 <= len(account_id) <= 128
                or any(ord(character) < 0x20 for character in account_id)
                or type(version) is not int or version < 0):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if operation == "SUBMIT":
            if (type(body.get("instrument_id")) is not str or not body["instrument_id"]
                    or type(body.get("side")) is not str or body["side"] not in {"BUY", "SELL"}
                    or type(body.get("quantity")) is not int or body["quantity"] <= 0):
                raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
            if "phase_id" in body and body["phase_id"] is not None:
                phase_id = body["phase_id"]
                if type(phase_id) is not str or phase_id not in {
                    "CONTINUOUS", "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
                }:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if operation in {"CANCEL", "REPLACE"}:
            if (type(body.get("order_id")) is not str
                    or re.fullmatch(r"O-[0-9a-f]{24}", body["order_id"]) is None):
                raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if operation == "REPLACE" and (type(body.get("quantity")) is not int or body["quantity"] <= 0):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if operation in {"SUBMIT", "REPLACE"} and "limit_price" in body:
            value = body["limit_price"]
            if value is not None:
                if type(value) is not str:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
                try:
                    parsed = money(value)
                except LedgerError as exc:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID") from exc
                if parsed <= 0:
                    raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        return body

    def _manual_confirm_request_body(self, request):
        if not isinstance(request, Mapping):
            raise LedgerError("MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID")
        body = dict(request)
        required = {
            "schema", "command_key", "preview_id", "preview_digest",
            "expected_account_id", "expected_ledger_version",
        }
        if set(body) != required or body.get("schema") != self._MANUAL_CONFIRM_REQUEST_SCHEMA:
            raise LedgerError("MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID")
        if (type(body["command_key"]) is not str or not 1 <= len(body["command_key"]) <= 256
                or any(ord(character) < 0x20 for character in body["command_key"])
                or any(type(body[field]) is not str or not body[field]
                       for field in ("preview_id", "preview_digest", "expected_account_id"))
                or type(body["expected_ledger_version"]) is not int
                or body["expected_ledger_version"] < 0):
            raise LedgerError("MANUAL_ORDER_PREVIEW_CONFIRM_REQUEST_INVALID")
        return body

    def _manual_preview_clock(self):
        clock = self.ledger.clock
        owner = getattr(clock, "__self__", None) or clock
        commit_reader = getattr(owner, "commit_reading", None)
        reading = commit_reader() if callable(commit_reader) else clock()
        if (type(reading) is not ClockReading or reading.lower.tzinfo is None
                or reading.upper.tzinfo is None or reading.lower > reading.upper
                or type(reading.origin) is not str or not reading.origin):
            raise LedgerError("TRUSTED_CLOCK_NOT_READY")
        function = getattr(clock, "__func__", None)
        clock_binding = hashlib.sha256(canonical({
            "owner_type": f"{type(owner).__module__}.{type(owner).__qualname__}",
            "reader": (
                f"{function.__module__}.{function.__qualname__}"
                if function is not None else f"{type(clock).__module__}.{type(clock).__qualname__}"
            ),
        }).encode("utf-8")).hexdigest()
        return reading, clock_binding

    def _manual_preview_profile_digest(self):
        try:
            profile_root = str(Path(self.profile_lease.profile_root).resolve())
            ledger_path = str(Path(self.ledger.path).resolve())
            jobs_path = str(Path(self.jobs_path).resolve())
        except Exception as exc:
            raise LedgerError("PROFILE_LEASE_FAILED") from exc
        return hashlib.sha256(canonical({
            "profile_root": profile_root,
            "ledger_path": ledger_path,
            "jobs_path": jobs_path,
        }).encode("utf-8")).hexdigest()

    @staticmethod
    def _manual_preview_callback_digest(callback):
        if callback is None:
            return None
        owner = getattr(callback, "__self__", None)
        function = getattr(callback, "__func__", None)
        provider_id = getattr(owner, "provider_id", None) if owner is not None else None
        return hashlib.sha256(canonical({
            "owner_type": (
                f"{type(owner).__module__}.{type(owner).__qualname__}"
                if owner is not None else None
            ),
            "owner_provider_id": provider_id,
            "callable": (
                f"{function.__module__}.{function.__qualname__}"
                if function is not None else f"{type(callback).__module__}.{type(callback).__qualname__}"
            ),
        }).encode("utf-8")).hexdigest()

    def _daily_listing_preview_digest(self):
        callback = self._daily_listing_resolver
        if callback is None:
            return None
        return hashlib.sha256(canonical({
            "binding_digest": self._manual_preview_callback_digest(callback),
            "owner_identity": id(getattr(callback, "__self__", None)),
            "function_identity": id(getattr(callback, "__func__", None) or callback),
        }).encode("utf-8")).hexdigest()

    def _manual_preview_risk_binding_digest(self):
        owner = self.risk_gate
        if owner is None:
            return None
        version_reader = getattr(owner, "policy_version", None)
        return hashlib.sha256(canonical({
            "owner_type": f"{type(owner).__module__}.{type(owner).__qualname__}",
            "owner_identity": id(owner),
            "evaluate": self._manual_preview_callback_digest(getattr(owner, "evaluate", None)),
            "policy_version_reader": self._manual_preview_callback_digest(version_reader),
        }).encode("utf-8")).hexdigest()

    def _manual_preview_owner_binding(self, cancellation_owner=None):
        if cancellation_owner is None:
            return None
        owner = cancellation_owner
        return hashlib.sha256(canonical({
            "owner_type": f"{type(owner).__module__}.{type(owner).__qualname__}",
            "ledger_bound": getattr(owner, "_ledger", None) is self.ledger,
            "lease_bound": getattr(owner, "_profile_lease", None) is self.profile_lease,
            "runtime_type": (
                f"{type(getattr(owner, '_runtime', None)).__module__}."
                f"{type(getattr(owner, '_runtime', None)).__qualname__}"
            ),
        }).encode("utf-8")).hexdigest()

    def _manual_preview_error(self, operation, code, *, account_id=None, ledger_version=None):
        code = code if type(code) is str and re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) else "MANUAL_ORDER_PREVIEW_OWNER_FAILED"
        if code in {"VERSION_CONFLICT", "PAPER_QUOTE_CONTEXT_CHANGED", "PAPER_QUOTE_CLOCK_CHANGED",
                    "PAPER_ORDER_PREVIEW_LEDGER_CHANGED", "MANUAL_ORDER_PREVIEW_STALE"}:
            status, public_code = "STALE", "MANUAL_ORDER_PREVIEW_STALE"
        elif "EXPIRED" in code or code in {"PAPER_QUOTE_STALE", "INTRADAY_SESSION_CLOSED", "FREEZE_REACHED"}:
            status, public_code = "EXPIRED", "MANUAL_ORDER_PREVIEW_EXPIRED"
        elif "INVALIDATED" in code or "BINDING_CHANGED" in code or "PLAN_CHANGED" in code:
            status, public_code = "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
        elif ("NOT_READY" in code or "UNAVAILABLE" in code or "NOT_IMPLEMENTED" in code
              or code in {
                  "PAPER_DEFAULT_ACCOUNT_REQUIRED", "PAPER_DEFAULT_DATA_SCOPE",
                  "PLAN_STOPPED_OR_RECOVERY_REQUIRED",
              }):
            status, public_code = "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY"
        else:
            status, public_code = "REJECTED", code
        return {
            "schema": self._MANUAL_PREVIEW_SCHEMA,
            "status": status,
            "error_code": public_code,
            "reason": code,
            "preview_id": None,
            "preview_digest": None,
            "account_id": account_id,
            "ledger_version": ledger_version,
            "operation": operation,
            "original_terms": None,
            "proposed_terms": None,
            "impact": {},
            "evidence": {},
            "expires_at": None,
            "confirmable": False,
        }

    def _manual_confirm_refusal(self, preview, status, code, *, account_id=None, ledger_version=None):
        return {
            "schema": self._MANUAL_CONFIRM_SCHEMA,
            "status": status,
            "error_code": code,
            "reason": code,
            "preview_id": preview.get("preview_id"),
            "account_id": account_id if account_id is not None else preview.get("account_id"),
            "ledger_version": ledger_version if ledger_version is not None else preview.get("ledger_version"),
            "operation": preview.get("operation"),
            "operation_receipt": None,
        }

    def _manual_preview_record(self, command_key):
        key = "manual-preview:" + command_key
        with self._read_db() as db:
            db.execute("BEGIN")
            try:
                self._verify(db)
                row = db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone()
                db.commit()
                if row is None:
                    return None
                request = json.loads(row[0])
                record = json.loads(row[1])
            except BaseException:
                db.rollback()
                raise
        if (type(request) is not dict or request.get("command_key") != command_key
                or type(record) is not dict or record.get("schema") != self._MANUAL_PREVIEW_PLAN_SCHEMA
                or type(record.get("response")) is not dict):
            raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
        return request, record

    def _require_manual_preview_confirmation(self, command_key, confirmation):
        saved = self._manual_preview_record(command_key)
        if saved is None:
            if confirmation is not None:
                raise LedgerError("MANUAL_ORDER_PREVIEW_NOT_READY")
            return
        response = saved[1]["response"]
        if response.get("status") != "PREVIEW_READY":
            if confirmation is not None:
                raise LedgerError("MANUAL_ORDER_PREVIEW_NOT_READY")
            return
        if (type(confirmation) is not dict
                or set(confirmation) != {"preview_id", "preview_digest"}
                or confirmation.get("preview_id") != response.get("preview_id")
                or confirmation.get("preview_digest") != response.get("preview_digest")):
            raise LedgerError("MANUAL_ORDER_PREVIEW_CONFIRMATION_REQUIRED")

    @staticmethod
    def _manual_preview_display_terms(raw_terms, execution_phase=None):
        if raw_terms is None:
            return None
        result = dict(raw_terms)
        if raw_terms.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING:
            result["execution_phase"] = "DAILY_OPEN_SIMULATION"
        elif execution_phase is not None:
            result["execution_phase"] = execution_phase
        return result

    def _manual_preview_impact(
        self, *, operation, terms, policy, snapshot, reading, old_order=None,
        old_order_id=None,
    ):
        def reserved_shares(order):
            if not order or order.get("terms", {}).get("side") != "SELL":
                return 0
            return sum(int(row["quantity"]) for row in order.get("lot_allocations", ()))

        def order_quantities(order, *, cancel_remaining=False):
            order_terms = order["terms"]
            total = int(order_terms["quantity"])
            progress = order.get("fill_progress")
            if type(progress) is dict:
                filled = progress.get("filled_quantity")
                remaining = progress.get("remaining_quantity")
                cancelled = progress.get("cancelled_quantity")
                values = (filled, remaining, cancelled)
                if any(type(value) is not int or value < 0 for value in values):
                    raise LedgerError("PAPER_ORDER_PREVIEW_PROGRESS_NOT_READY")
            elif order.get("state") == "ACCEPTED":
                filled, remaining, cancelled = 0, total, 0
            else:
                raise LedgerError("PAPER_ORDER_PREVIEW_PROGRESS_NOT_READY")
            if filled + remaining + cancelled != total:
                raise LedgerError("PAPER_ORDER_PREVIEW_PROGRESS_NOT_READY")
            after_cancel = remaining if cancel_remaining else 0
            before = {
                "total_quantity": total,
                "filled_quantity": filled,
                "remaining_quantity": remaining,
                "cancelled_quantity": cancelled,
            }
            after = {
                "total_quantity": total,
                "filled_quantity": filled,
                "remaining_quantity": remaining - after_cancel,
                "cancelled_quantity": cancelled + after_cancel,
            }
            return {"before_confirm": before, "after_confirm": after,
                    "remaining_quantity_cancelled_on_confirm": after_cancel}

        identity = canonical_instrument_identity
        old_terms = old_order.get("terms") if old_order else None
        instrument_id = terms.instrument_id if terms is not None else (
            old_terms.get("instrument_id") if old_terms else None
        )
        target_date = terms.target_date if terms is not None else (
            old_terms.get("target_date") if old_terms else None
        )
        instrument = identity(instrument_id) if instrument_id else None
        held = sum(
            int(lot["quantity"]) for lot in snapshot["lots"]
            if instrument is not None and identity(lot["instrument_id"]) == instrument
        )
        total_sellable = sum(
            int(lot["quantity"]) for lot in snapshot["lots"]
            if instrument is not None and identity(lot["instrument_id"]) == instrument
            and lot["sellable_date"] <= target_date
        )
        release_cash = money(old_order.get("reserved_cash", "0.00")) if old_order else Decimal(0)
        release_shares = reserved_shares(old_order)
        released_fee_total = money(
            old_order.get("fill_progress", {}).get("cumulative_fees", "0.00")
            if old_order else "0.00"
        )
        released_fee_lines = (
            old_order.get("fill_progress", {}).get("cumulative_fee_lines", {})
            if old_order else {}
        )
        quantities = {}
        if old_order is not None:
            quantities["original_order"] = {
                "order_id": old_order_id,
                **order_quantities(old_order, cancel_remaining=True),
            }

        all_reserved_before = sum(
            reserved_shares(order) for order in snapshot["orders"].values()
            if order["state"] not in TERMINAL
            and order["terms"]["side"] == "SELL"
            and instrument is not None
            and identity(order["terms"]["instrument_id"]) == instrument
        )
        available_to_sell_before = max(0, total_sellable - all_reserved_before)

        if operation == "CANCEL":
            all_reserved_after = max(0, all_reserved_before - release_shares)
            available_to_sell_after = max(0, total_sellable - all_reserved_after)
            return {
                "impact_contract_id": "AQN-PAPER-MANUAL-ORDER-IMPACT/1",
                "estimated_fee_total": "0.00",
                "estimated_fee_lines": [],
                "already_incurred_fees": {
                    "order_id": old_order_id,
                    "total": format(released_fee_total, "f"),
                    "lines": released_fee_lines,
                },
                "cash": {
                    "available_before": snapshot.get("available_cash"),
                    "available_after_reservation_change": (
                        format(money(snapshot["available_cash"]) + release_cash, "f")
                        if snapshot.get("available_cash") is not None else None
                    ),
                },
                "position_quantity_before": held,
                "position_quantity_delta_on_accept": 0,
                "order_quantities": quantities,
                "sellable_quantity": {
                    "total_sellable_shares": total_sellable,
                    "reserved_shares_before": all_reserved_before,
                    "reserved_shares_after_reservation_change": all_reserved_after,
                    "available_to_sell_before": available_to_sell_before,
                    "available_to_sell_after_reservation_change": available_to_sell_after,
                    # Preserve names consumed by the existing preview view.
                    "currently_sellable": available_to_sell_before,
                    "after_reservation_change": available_to_sell_after,
                    "reservation_available_delta": available_to_sell_after - available_to_sell_before,
                },
                "reservation_delta": {
                    "cash": format(-release_cash, "f"),
                    "shares": -release_shares,
                    "cash_released": format(release_cash, "f"),
                    "shares_released": release_shares,
                    "provenance": "CURRENT_LEDGER_RESERVATIONS",
                },
            }
        if not isinstance(policy, PaperDefaultPolicy) or type(terms) is not OrderTerms:
            raise LedgerError("POLICY_UNAVAILABLE")
        resource_state = json.loads(canonical(snapshot))
        resource_state["_read_at"] = reading.upper.isoformat()
        released_cash = Decimal(0)
        released_shares = 0
        if operation == "REPLACE" and old_order is not None:
            released_cash = money(old_order.get("reserved_cash", "0.00"))
            released_shares = reserved_shares(old_order)
            resource_state["orders"][old_order_id] = dict(
                old_order, state="REPLACED", reserved_cash="0.00", lot_allocations=[],
            )
            if resource_state.get("available_cash") is not None:
                resource_state["available_cash"] = format(
                    money(resource_state["available_cash"]) + released_cash, "f",
                )
        requirement = policy.resources(terms, resource_state)
        gross = Decimal(terms.quantity) * money(terms.limit_price)
        try:
            fee_total, fee_lines = policy._fee_breakdown_for_gross_core(
                terms, gross, terms.quantity,
                {"available_at": terms.knowledge_cutoff},
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(code if type(code) is str else "PAPER_DEFAULT_FEE_PREVIEW_NOT_READY") from exc
        existing_reserved = sum(
            reserved_shares(order) for oid, order in snapshot["orders"].items()
            if oid != old_order_id and order["state"] not in TERMINAL
            and order["terms"]["side"] == "SELL"
            and identity(order["terms"]["instrument_id"]) == instrument
        )
        reserved_before = existing_reserved + released_shares
        reserved_after = existing_reserved + int(requirement.shares)
        available_to_sell_after = max(0, total_sellable - reserved_after)
        projected_position_delta = int(terms.quantity) if terms.side == "BUY" else -int(terms.quantity)
        reserved_cash_delta = money(requirement.cash) - released_cash
        reserved_shares_delta = int(requirement.shares) - released_shares
        available_before = snapshot.get("available_cash")
        available_after = (
            format(money(available_before) + released_cash - money(requirement.cash), "f")
            if available_before is not None else None
        )
        if terms is not None:
            quantities["new_order_after_acceptance"] = {
                "total_quantity": int(terms.quantity),
                "filled_quantity": 0,
                "remaining_quantity": int(terms.quantity),
                "cancelled_quantity": 0,
            }
        return {
            "impact_contract_id": "AQN-PAPER-MANUAL-ORDER-IMPACT/1",
            "estimated_fee_total": format(fee_total, "f"),
            "estimated_fee_lines": [{"name": name, "amount": amount} for name, amount in fee_lines],
            "already_incurred_fees": {
                "order_id": old_order_id,
                "total": format(released_fee_total, "f"),
                "lines": released_fee_lines,
            },
            "cash": {
                "available_before": available_before,
                "available_after_reservation_change": available_after,
                "owner_resource_requirement": format(money(requirement.cash), "f"),
            },
            "position_quantity_before": held,
            "position_quantity_delta_on_accept": 0,
            "projected_position_quantity_delta_if_fully_filled": projected_position_delta,
            "order_quantities": quantities,
            "sellable_quantity": {
                "held": held,
                "total_sellable_shares": total_sellable,
                "reserved_shares_before": reserved_before,
                "reserved_shares_after_reservation_change": reserved_after,
                "available_to_sell_before": max(0, total_sellable - reserved_before),
                "available_to_sell_after_reservation_change": available_to_sell_after,
                # Preserve names consumed by the existing preview view.
                "currently_sellable": max(0, total_sellable - reserved_before),
                "already_reserved_excluding_replaced": existing_reserved,
                "after_reservation_change": available_to_sell_after,
                "reservation_available_delta": available_to_sell_after - max(0, total_sellable - reserved_before),
            },
            "reservation_delta": {
                "cash": format(reserved_cash_delta, "f"),
                "shares": reserved_shares_delta,
                "cash_released": format(released_cash, "f"),
                "shares_released": released_shares,
                "provenance": requirement.provenance,
            },
        }

    def _manual_preview_preset_binding(self, value, *, bind_preset):
        if type(bind_preset) is not bool:
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if not bind_preset:
            if value is not None:
                raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
            return None
        fields = {
            "schema", "activation_generation", "activation_binding", "policy_id",
            "policy_manifest_digest", "calendar_id", "calendar_digest",
        }
        if type(value) is not dict or set(value) != fields:
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        if (value.get("schema") != "AQN-PAPER-MANUAL-PRESET-BINDING/1"
                or type(value.get("activation_generation")) is not int
                or value["activation_generation"] < 0
                or type(value.get("policy_id")) is not str or not value["policy_id"]
                or type(value.get("calendar_id")) is not str or not value["calendar_id"]):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        digest_fields = ("policy_manifest_digest", "calendar_digest")
        if not all(
            type(value.get(field)) is str
            and re.fullmatch(r"[0-9a-f]{64}", value[field]) is not None
            for field in digest_fields
        ):
            raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        activation = value.get("activation_binding")
        generation = value["activation_generation"]
        if generation == 0:
            if activation is not None:
                raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
        else:
            activation_base_fields = {
                "schema_id", "activation_command_key", "activation_task_key", "task_key",
                "schedule_id", "manifest_version", "scheduled_for", "preset_ref",
                "preset_digest", "configuration_digest", "qualification_report_digest",
                "request_digest", "activation_generation",
            }
            has_switch = type(activation) is dict and "strategy_switch" in activation
            activation_fields = activation_base_fields | (
                {"strategy_switch"} if has_switch else set()
            )
            expected_schema = (
                "AQN-PAPER-PRESET-TASK-BINDING/2" if has_switch
                else "AQN-PAPER-PRESET-TASK-BINDING/1"
            )
            if (type(activation) is not dict or set(activation) != activation_fields
                    or activation.get("schema_id") != expected_schema
                    or activation.get("activation_generation") != generation
                    or type(activation.get("manifest_version")) is not int
                    or activation["manifest_version"] < 1
                    or any(type(activation.get(field)) is not str or not activation[field]
                           for field in (
                               "activation_command_key", "activation_task_key", "task_key",
                               "schedule_id", "scheduled_for",
                           ))
                    or type(activation.get("preset_ref")) is not dict
                    or set(activation["preset_ref"]) != {"preset_id", "version"}
                    or type(activation["preset_ref"].get("preset_id")) is not str
                    or not activation["preset_ref"]["preset_id"]
                    or type(activation["preset_ref"].get("version")) is not int
                    or activation["preset_ref"]["version"] < 1
                    or not all(
                        type(activation.get(field)) is str
                        and re.fullmatch(r"[0-9a-f]{64}", activation[field]) is not None
                        for field in (
                            "preset_digest", "configuration_digest",
                            "qualification_report_digest", "request_digest",
                        )
                    )):
                raise LedgerError("MANUAL_ORDER_PREVIEW_REQUEST_INVALID")
            if has_switch:
                _validated_approved_strategy_switch(activation["strategy_switch"])
        return json.loads(canonical(value))

    def _manual_preview_save_plan(
        self, key, request, plan, *, preview_recheck=None,
        preview_plan_scope=None, finalize_plan=None,
    ):
        if callable(preview_recheck):
            preview_recheck()
        scope = preview_plan_scope() if callable(preview_plan_scope) else nullcontext()

        def make_plan():
            return finalize_plan(plan) if callable(finalize_plan) else plan

        with scope:
            return self._saved_plan(key, request, make_plan)

    def _manual_preview_issue_failure_record(self, record, code):
        response = self._manual_preview_error(
            record.get("operation"), code,
            account_id=record.get("account_id"),
            ledger_version=record.get("ledger_version"),
        )
        return {
            "schema": self._MANUAL_PREVIEW_PLAN_SCHEMA,
            "command_key": record.get("command_key"),
            "request_digest": record.get("request_digest"),
            "profile_scope_digest": record.get("profile_scope_digest"),
            "operation": record.get("operation"),
            "account_id": record.get("account_id"),
            "ledger_version": record.get("ledger_version"),
            "response": response,
        }

    def _manual_preview_finalize_issuance(self, record):
        """Bind the preview TTL only when its final plan is actually inserted."""
        response = record.get("response") if type(record) is dict else None
        if type(response) is not dict or response.get("status") != "PREVIEW_READY":
            return record
        if record.get("preview_issuance") is not None:
            return self._manual_preview_issue_failure_record(
                record, "MANUAL_ORDER_PREVIEW_INVALIDATED",
            )
        try:
            reading, binding = self._manual_preview_clock()
            decision_lower = instant(record["clock_lower"])
            decision_upper = instant(record["clock_upper"])
            hard_deadline_text = record["preview_hard_expires_at"]
            hard_deadline = (
                instant(hard_deadline_text) if hard_deadline_text is not None else None
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            return self._manual_preview_issue_failure_record(
                record,
                code if type(code) is str else "MANUAL_ORDER_PREVIEW_INVALIDATED",
            )
        if (binding != record.get("clock_binding_digest")
                or reading.origin != record.get("clock_origin")
                or reading.lower < decision_lower
                or reading.upper < decision_upper
                or reading.upper - reading.lower != decision_upper - decision_lower):
            return self._manual_preview_issue_failure_record(
                record, "MANUAL_ORDER_PREVIEW_INVALIDATED",
            )

        expires_at = reading.upper + self._MANUAL_PREVIEW_TTL
        if hard_deadline is not None:
            expires_at = min(expires_at, hard_deadline)
        if reading.upper >= expires_at:
            return self._manual_preview_issue_failure_record(
                record, "MANUAL_ORDER_PREVIEW_EXPIRED",
            )

        issuance = {
            "schema": "AQN-PAPER-MANUAL-PREVIEW-ISSUANCE/1",
            "owner_binding_digest": binding,
            "origin": reading.origin,
            "lower": reading.lower.isoformat(),
            "upper": reading.upper.isoformat(),
        }
        issued_response = dict(response)
        evidence = dict(issued_response.get("evidence", {}))
        evidence["preview_issuance"] = issuance
        issued_response["evidence"] = evidence
        issued_response["expires_at"] = expires_at.isoformat()
        issued_response["preview_digest"] = None

        material = json.loads(canonical(record["preview_digest_material"]))
        material["preview_issuance"] = issuance
        material["preview_hard_expires_at"] = hard_deadline_text
        material["response"] = dict(issued_response)
        digest = hashlib.sha256(canonical(material).encode("utf-8")).hexdigest()
        issued_response["preview_digest"] = digest

        issued_record = dict(record)
        issued_record["preview_issuance"] = issuance
        issued_record["expires_at"] = expires_at.isoformat()
        issued_record["preview_digest_material"] = material
        issued_record["response"] = issued_response
        return issued_record

    def _manual_preview_issuance_current(self, preview, record, reading, binding):
        issuance = record.get("preview_issuance")
        if issuance is None:  # Existing pre-issuance records keep their original checks.
            return True
        try:
            if (type(issuance) is not dict
                    or set(issuance) != {
                        "schema", "owner_binding_digest", "origin", "lower", "upper",
                    }
                    or issuance.get("schema") != "AQN-PAPER-MANUAL-PREVIEW-ISSUANCE/1"
                    or issuance.get("owner_binding_digest") != binding
                    or issuance.get("owner_binding_digest") != record.get("clock_binding_digest")
                    or issuance.get("origin") != reading.origin
                    or issuance.get("origin") != record.get("clock_origin")):
                return False
            decision_lower = instant(record["clock_lower"])
            decision_upper = instant(record["clock_upper"])
            issued_lower = instant(issuance["lower"])
            issued_upper = instant(issuance["upper"])
            if (issued_lower < decision_lower or issued_upper < decision_upper
                    or issued_upper - issued_lower != decision_upper - decision_lower
                    or reading.lower < issued_lower or reading.upper < issued_upper
                    or reading.upper - reading.lower != issued_upper - issued_lower):
                return False

            evidence = preview.get("evidence")
            trusted = evidence.get("trusted_clock") if type(evidence) is dict else None
            material = record.get("preview_digest_material")
            response_for_digest = dict(preview)
            response_for_digest["preview_digest"] = None
            if (type(trusted) is not dict
                    or trusted.get("origin") != record.get("clock_origin")
                    or trusted.get("lower") != record.get("clock_lower")
                    or trusted.get("upper") != record.get("clock_upper")
                    or trusted.get("owner_binding_digest") != record.get("clock_binding_digest")
                    or evidence.get("preview_issuance") != issuance
                    or preview.get("expires_at") != record.get("expires_at")
                    or type(material) is not dict
                    or material.get("preview_issuance") != issuance
                    or material.get("preview_hard_expires_at")
                       != record.get("preview_hard_expires_at")
                    or canonical(material.get("response")) != canonical(response_for_digest)):
                return False

            expected_expiry = issued_upper + self._MANUAL_PREVIEW_TTL
            hard_deadline_text = record.get("preview_hard_expires_at")
            if hard_deadline_text is not None:
                expected_expiry = min(expected_expiry, instant(hard_deadline_text))
            return instant(record["expires_at"]) == expected_expiry
        except (KeyError, TypeError, ValueError, LedgerError):
            return False

    def _manual_preview_build(
        self, *, request, target_date, policy_id, calendar_id, cancellation_owner,
        preset_binding, bind_preset, daily_scope_context=None,
        daily_exit_binding=None, preview_recheck=None,
        preview_plan_scope=None,
    ):
        snapshot = self.ledger.snapshot()
        operation = request["operation"]
        account_id = snapshot.get("account_id")
        version = snapshot.get("version")
        if (request["account_id"] != account_id
                or request["expected_ledger_version"] != version):
            raise LedgerError("PAPER_ORDER_PREVIEW_LEDGER_CHANGED")
        if snapshot.get("origin") != "PAPER_DEFAULT":
            raise LedgerError("PAPER_DEFAULT_ACCOUNT_REQUIRED")
        if (operation != "CANCEL"
                and (not snapshot.get("new_enabled") or snapshot.get("hard_lock")
                     or snapshot.get("timing_pending"))):
            raise LedgerError("PLAN_STOPPED_OR_RECOVERY_REQUIRED")
        reading, clock_binding = self._manual_preview_clock()
        preview_policy = self.ledger.policies.get(policy_id)
        preview_daily = (
            isinstance(preview_policy, PaperDefaultPolicy)
            and daily_open_capability(preview_policy.manifest()) is not None
        )
        if not preview_daily and target_date != reading.lower.astimezone(SHANGHAI).date().isoformat():
            raise LedgerError("MANUAL_ORDER_TARGET_DATE_INVALID")
        scope_digest = self._manual_preview_profile_digest()
        raw_original_terms = None
        old_order = None
        phase_evidence = None
        source_reference = None
        terms = None
        owner_plan = None
        action_call = None
        operation_request = None
        policy = None
        selected_policy_id, selected_calendar_id = policy_id, calendar_id
        normalized_phase = None
        preset_binding = self._manual_preview_preset_binding(
            preset_binding, bind_preset=bind_preset,
        )
        daily_scope_binding = None
        if daily_scope_context is not None and operation != "CANCEL":
            daily_scope_binding = manual_daily_scope_binding(
                daily_scope_context, account_id=account_id,
            )

        if operation == "SUBMIT":
            requested_phase = request.get("phase_id")
            normalized_phase = None if requested_phase in {None, "CONTINUOUS"} else requested_phase
            selected_policy_id, selected_calendar_id = policy_id, calendar_id
            if not selected_policy_id or not selected_calendar_id:
                raise LedgerError("POLICY_OR_CALENDAR_UNAVAILABLE")
            policy = self.ledger.policies.get(selected_policy_id)
            if not isinstance(policy, PaperDefaultPolicy):
                raise LedgerError("POLICY_UNAVAILABLE")
            manual_request = {
                "command_key": request["command_key"],
                "instrument_id": request["instrument_id"],
                "side": request["side"],
                "quantity": request["quantity"],
                "limit_price": request.get("limit_price"),
                "target_date": target_date,
                "policy_id": selected_policy_id,
                "calendar_id": selected_calendar_id,
            }
            if normalized_phase is not None:
                manual_request["phase_id"] = normalized_phase
            if manual_request["limit_price"] is None:
                manual_request["pricing_mode"] = self._MANUAL_AUTO_PRICING
            manual_key = "manual-" + hashlib.sha256(request["command_key"].encode()).hexdigest()
            if normalized_phase is not None:
                manifest = policy.manifest()
                _phase_request, prepared, context = self._prepare_phase_order_context(
                    command_key=manual_key,
                    snapshot=snapshot,
                    policy_manifest=manifest,
                    instrument_id=request["instrument_id"],
                    target_date=target_date,
                    phase_id=normalized_phase,
                    order_kind="CLOSING_PRICE" if normalized_phase == "FIXED_PRICE_MATCH" else "LIMIT",
                    action_kind="MANUAL",
                )
                phase_evidence = {
                    "request_digest": context.request_digest,
                    "phase_id": normalized_phase,
                    "manifest_digest": hashlib.sha256(canonical(manifest).encode()).hexdigest(),
                }
                owner_plan = self._manual_phase_plan(
                    instrument_id=request["instrument_id"], side=request["side"],
                    quantity=request["quantity"], limit_price=request.get("limit_price"),
                    policy_id=selected_policy_id, calendar_id=selected_calendar_id,
                    target_date=target_date, phase_id=normalized_phase,
                    prepared_context=prepared,
                )
            else:
                auto_quote = None
                if manual_request["limit_price"] is None:
                    quote_key = "manual-price-" + hashlib.sha256(request["command_key"].encode()).hexdigest()
                    auto_quote = self._existing_plan(quote_key, manual_request)
                    if auto_quote is None:
                        quote_plan = self._manual_auto_quote_plan(
                            instrument_id=request["instrument_id"], side=request["side"],
                            quantity=request["quantity"], policy_id=selected_policy_id,
                            calendar_id=selected_calendar_id, target_date=target_date,
                            include_source_reference=True,
                        )
                        auto_quote = self._manual_preview_save_plan(
                            quote_key, manual_request, quote_plan,
                            preview_recheck=preview_recheck,
                            preview_plan_scope=preview_plan_scope,
                        )
                    source_reference = auto_quote.get("source_reference") if type(auto_quote) is dict else None
                    if type(source_reference) is not dict:
                        raise LedgerError("PAPER_QUOTE_SOURCE_NOT_READY")
                owner_plan = self._manual_plan(
                    instrument_id=request["instrument_id"], side=request["side"],
                    quantity=request["quantity"], limit_price=manual_request["limit_price"],
                    policy_id=selected_policy_id, calendar_id=selected_calendar_id,
                    target_date=target_date, auto_quote=auto_quote,
                )
            existing_plan = self._existing_plan(manual_key, manual_request)
            if existing_plan is None:
                owner_plan = self._manual_preview_save_plan(
                    manual_key, manual_request, owner_plan,
                    preview_recheck=preview_recheck,
                    preview_plan_scope=preview_plan_scope,
                )
            elif canonical(existing_plan) != canonical(owner_plan):
                raise LedgerError("MANUAL_ORDER_PLAN_CHANGED")
            owner_plan = existing_plan if existing_plan is not None else owner_plan
            terms = OrderTerms(**owner_plan["terms"])
            action_call = {
                "command_key": request["command_key"],
                "instrument_id": request["instrument_id"],
                "side": request["side"],
                "quantity": request["quantity"],
                "limit_price": manual_request["limit_price"],
                "phase_id": normalized_phase,
                "target_date": target_date,
                "policy_id": selected_policy_id,
                "calendar_id": selected_calendar_id,
            }
            operation_request = manual_request
        elif operation in {"CANCEL", "REPLACE"}:
            old_order = snapshot.get("orders", {}).get(request["order_id"])
            if type(old_order) is not dict or old_order.get("state") in TERMINAL:
                raise LedgerError("ORDER_NOT_PENDING")
            try:
                original = OrderTerms(**old_order["terms"])
            except (KeyError, TypeError, ValueError) as exc:
                raise LedgerError("ORDER_TERMS_INVALID") from exc
            raw_original_terms = original.persisted()
            if operation == "CANCEL":
                selected_policy_id, selected_calendar_id = original.policy_id, original.calendar_id
                policy = self.ledger.policies.get(selected_policy_id)
                if _phase_v2_order(original) and cancellation_owner is None:
                    raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
                action_call = {
                    "command_key": request["command_key"],
                    "order_id": request["order_id"],
                }
                operation_request = {"action": "CANCEL", "order_id": request["order_id"]}
            else:
                # A replacement is a new order and therefore receives the
                # currently active policy. The accepted order remains frozen
                # under its original terms and fee policy.
                selected_policy_id, selected_calendar_id = policy_id, calendar_id
                policy = self.ledger.policies.get(selected_policy_id)
                if not isinstance(policy, PaperDefaultPolicy):
                    raise LedgerError("POLICY_UNAVAILABLE")
                quantity = request["quantity"]
                price = request.get("limit_price")
                normalized_price = original.limit_price if price is None else format(money(price), "f")
                manifest = policy.manifest()
                phase_source = phase_continuous_source_capability(manifest)
                if _phase_v2_order(original) and phase_source is None:
                    raise LedgerError("PHASE_MANIFEST_INVALID")
                terms = dataclass_replace(
                    original, quantity=quantity, limit_price=normalized_price,
                    policy_id=selected_policy_id, calendar_id=selected_calendar_id,
                    phase_evidence_contract_id=(
                        PAPER_PHASE_EVIDENCE_CONTRACT_ID if phase_source is not None else None
                    ),
                    phase_manifest_digest=(
                        phase_source["phase_manifest_digest"]
                        if phase_source is not None else None
                    ),
                )
                policy.validate_quantity(
                    instrument_id=terms.instrument_id, side=terms.side,
                    quantity=terms.quantity, target_date=terms.target_date,
                )
                if _phase_v2_order(original):
                    if cancellation_owner is None:
                        raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
                    from aq_next.data.paper_phase_evidence import (
                        AUTO_PHASE_ROUTE_POLICY_ID, MANUAL_PHASE_ROUTE_POLICY_ID,
                    )
                    from aq_next.persistence.ledger import _validate_phase_selection_receipt_projection
                    phase_origin = _validate_phase_selection_receipt_projection(
                        old_order.get("phase_selection_v1")
                    )
                    action_kind = {
                        MANUAL_PHASE_ROUTE_POLICY_ID: "MANUAL",
                        AUTO_PHASE_ROUTE_POLICY_ID: "AUTOMATIC",
                    }.get(phase_origin.get("selection_policy_id"))
                    if action_kind is None:
                        raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
                    _phase_request, prepared, context = self._prepare_phase_order_context(
                        command_key=request["command_key"], snapshot=snapshot,
                        policy_manifest=manifest, instrument_id=terms.instrument_id,
                        target_date=terms.target_date, phase_id=terms.phase_id,
                        order_kind="CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
                        action_kind=action_kind,
                    )
                    phase_evidence = {
                        "request_digest": context.request_digest,
                        "phase_id": terms.phase_id,
                        "manifest_digest": hashlib.sha256(canonical(manifest).encode()).hexdigest(),
                    }
                else:
                    self._require_current_partial_source(policy)
                    self._require_partial_bar_window(policy, reading, terms.expires_at)
                    if terms.side == "SELL":
                        self._validate_sell_lot_quantity(
                            snapshot, instrument_id=terms.instrument_id,
                            quantity=terms.quantity, target_date=terms.target_date,
                            exclude_order_id=request["order_id"],
                            canonical_identity=policy.partial_fill_policy_id is not None,
                        )
                action_call = {
                    "command_key": request["command_key"],
                    "order_id": request["order_id"],
                    "terms": terms.persisted(),
                }
                operation_request = {
                    "action": "REPLACE", "order_id": request["order_id"],
                    "terms": terms.persisted(),
                }

        if operation in {"SUBMIT", "REPLACE"}:
            if not isinstance(policy, PaperDefaultPolicy) or terms is None:
                raise LedgerError("POLICY_UNAVAILABLE")
            impact = self._manual_preview_impact(
                operation=operation, terms=terms, policy=policy,
                snapshot=snapshot, reading=reading, old_order=old_order,
                old_order_id=request.get("order_id"),
            )
        else:
            impact = self._manual_preview_impact(
                operation=operation, terms=None, policy=None,
                snapshot=snapshot, reading=reading, old_order=old_order,
                old_order_id=request.get("order_id"),
            )
        if operation == "CANCEL" and policy is None:
            policy = self.ledger.policies.get(selected_policy_id)
        policy_manifest = policy.manifest() if isinstance(policy, PaperDefaultPolicy) else None
        policy_digest = (
            hashlib.sha256(canonical(policy_manifest).encode("utf-8")).hexdigest()
            if policy_manifest is not None else None
        )
        calendar_rows = list(self.ledger.calendars.get(selected_calendar_id, ())) if selected_calendar_id else []
        calendar_digest = hashlib.sha256(canonical(calendar_rows).encode("utf-8")).hexdigest() if selected_calendar_id else None
        if daily_scope_binding is not None:
            scoped_execution_policy = manual_daily_scope_execution_policy(
                self.ledger, daily_scope_context, policy_id=selected_policy_id,
                calendar_id=selected_calendar_id,
                **({
                    "held_exit_binding": daily_exit_binding,
                    "current_risk_policy": self.ledger.policies.get(
                        preset_binding.get("policy_id")
                        if isinstance(preset_binding, Mapping) else None
                    ),
                } if daily_exit_binding is not None else {}),
            )
            ordinary_policy = (
                self.ledger.policies.get(preset_binding.get("policy_id"))
                if isinstance(preset_binding, Mapping) else None
            )
            ordinary_digest = (
                hashlib.sha256(canonical(ordinary_policy.manifest()).encode("utf-8")).hexdigest()
                if isinstance(ordinary_policy, PaperDefaultPolicy) else None
            )
            if (operation not in {"SUBMIT", "REPLACE"}
                    or not bind_preset or preset_binding is None
                    or scoped_execution_policy is not policy
                    or daily_scope_binding["calendar_id"] != selected_calendar_id
                    or ordinary_digest is None
                    or preset_binding.get("policy_manifest_digest") != ordinary_digest):
                raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
            if daily_exit_binding is None:
                if (preset_binding.get("policy_id") != selected_policy_id
                        or preset_binding.get("policy_manifest_digest") != policy_digest
                        or preset_binding.get("calendar_id") != selected_calendar_id
                        or preset_binding.get("calendar_digest") != calendar_digest):
                    raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
            elif (getattr(daily_exit_binding, "policy", None) is None
                    or canonical(daily_exit_binding.policy.manifest()) != canonical(policy.manifest())
                    or getattr(daily_exit_binding, "binding_id", None) is None
                    or preset_binding.get("policy_id") != ordinary_policy.policy_id
                    or preset_binding.get("calendar_id") != selected_calendar_id
                    or preset_binding.get("calendar_digest") != calendar_digest
                    or getattr(daily_exit_binding, "risk_policy_id", None)
                        != ordinary_policy.policy_id):
                raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
        clock_owner = getattr(self.ledger.clock, "__self__", None) or self.ledger.clock
        execution_binding = None if operation == "CANCEL" else {
            "price_resolver_digest": self._manual_preview_callback_digest(self._price_resolver),
            "phase_resolver_digest": self._manual_preview_callback_digest(self._phase_selection_resolver),
            "risk_gate_binding_digest": self._manual_preview_risk_binding_digest(),
        }
        if (execution_binding is not None and terms is not None
                and terms.side == "BUY" and terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING):
            execution_binding["listing_resolver_digest"] = self._daily_listing_preview_digest()
        evidence = {
            "schema": "AQN-PAPER-MANUAL-ORDER-PREVIEW-EVIDENCE/1",
            "account_binding": {
                "account_id": account_id,
                "origin": snapshot.get("origin"),
                "profile_scope_digest": scope_digest,
            },
            "ledger": {
                "version": version,
                "snapshot_sha256": hashlib.sha256(canonical(snapshot).encode("utf-8")).hexdigest(),
            },
            "trusted_clock": {
                "origin": reading.origin,
                "lower": reading.lower.isoformat(),
                "upper": reading.upper.isoformat(),
                "owner_binding_digest": clock_binding,
                "owner_type": f"{type(clock_owner).__module__}.{type(clock_owner).__qualname__}",
            },
            "policy": {
                "policy_id": selected_policy_id,
                "manifest_digest": policy_digest,
                "calendar_id": selected_calendar_id,
                "calendar_digest": calendar_digest,
            },
            "execution_binding": execution_binding,
            "quote_source": source_reference,
            "phase_eligibility": phase_evidence,
            "cancellation_owner_digest": (
                self._manual_preview_owner_binding(cancellation_owner)
                if operation == "CANCEL" or (operation == "REPLACE" and old_order is not None
                    and _phase_v2_order(OrderTerms(**old_order["terms"]))) else None
            ),
            "risk_policy_version": (
                self.risk_gate.policy_version()
                if callable(getattr(self.risk_gate, "policy_version", None)) else None
            ),
        }
        if daily_scope_binding is not None:
            evidence["daily_scope"] = daily_scope_binding
        if bind_preset:
            activation = preset_binding["activation_binding"]
            evidence["preset_activation"] = {
                "activation_generation": preset_binding["activation_generation"],
                "preset_ref": dict(activation["preset_ref"]) if activation is not None else None,
                "preset_digest": activation["preset_digest"] if activation is not None else None,
                "configuration_digest": (
                    activation["configuration_digest"] if activation is not None else None
                ),
                "policy_id": preset_binding["policy_id"],
                "policy_manifest_digest": preset_binding["policy_manifest_digest"],
            }
        if operation == "SUBMIT":
            phase_display = request.get("phase_id") or "CONTINUOUS"
            proposed_terms = self._manual_preview_display_terms(terms.persisted(), phase_display)
        elif operation == "REPLACE":
            proposed_terms = self._manual_preview_display_terms(
                terms.persisted(), "CONTINUOUS" if terms.phase_id is None else terms.phase_id,
            )
        else:
            proposed_terms = {
                "action": "CANCEL", "order_id": request["order_id"],
                "terms": self._manual_preview_display_terms(
                    raw_original_terms,
                    "CONTINUOUS" if old_order and old_order["terms"].get("phase_id") is None
                    else old_order["terms"].get("phase_id") if old_order else None,
                ),
            }
        hard_expires_candidates = []
        if terms is not None:
            hard_expires_candidates.append(instant(terms.expires_at))
        elif old_order is not None and old_order.get("terms", {}).get("expires_at"):
            hard_expires_candidates.append(instant(old_order["terms"]["expires_at"]))
        if old_order is not None and old_order.get("freeze_at"):
            hard_expires_candidates.append(instant(old_order["freeze_at"]))
        if (type(source_reference) is dict
                and source_reference.get("schema") == "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"):
            valuation = source_reference.get("valuation")
            valid_until = valuation.get("valid_until") if type(valuation) is dict else None
            if type(valid_until) is not str or not valid_until:
                raise LedgerError("PAPER_QUOTE_BINDING_INVALID")
            hard_expires_candidates.append(instant(valid_until))
        hard_expires_at = min(hard_expires_candidates) if hard_expires_candidates else None
        expires_candidates = [reading.upper + self._MANUAL_PREVIEW_TTL]
        if hard_expires_at is not None:
            expires_candidates.append(hard_expires_at)
        expires_at = min(expires_candidates)
        if reading.upper >= expires_at:
            raise LedgerError("MANUAL_ORDER_PREVIEW_EXPIRED")
        response = {
            "schema": self._MANUAL_PREVIEW_SCHEMA,
            "status": "PREVIEW_READY",
            "preview_id": "P-" + secrets.token_urlsafe(24),
            "preview_digest": None,
            "account_id": account_id,
            "ledger_version": version,
            "operation": operation,
            "original_terms": self._manual_preview_display_terms(
                raw_original_terms,
                ("CONTINUOUS" if old_order and old_order["terms"].get("phase_id") is None
                 else old_order["terms"].get("phase_id")) if old_order else None,
            ),
            "proposed_terms": proposed_terms,
            "impact": impact,
            "evidence": evidence,
            "expires_at": expires_at.isoformat(),
            "confirmable": True,
        }
        digest_payload = {
            "request": request,
            "profile_scope_digest": scope_digest,
            "owner_plan": owner_plan,
            "operation_request": operation_request,
            "preset_binding": preset_binding if bind_preset else None,
            "preview_hard_expires_at": (
                hard_expires_at.isoformat() if hard_expires_at is not None else None
            ),
            "response": dict(response),
        }
        if daily_scope_binding is not None:
            digest_payload["daily_scope_binding"] = daily_scope_binding
        daily_exit_binding_id = (
            getattr(daily_exit_binding, "binding_id", None)
            if daily_exit_binding is not None else None
        )
        if daily_exit_binding is not None:
            if (type(daily_exit_binding_id) is not str
                    or not daily_exit_binding_id.startswith("daily-held-exit-binding-")):
                raise LedgerError("MANUAL_ORDER_DAILY_SCOPE_BINDING_INVALID")
            digest_payload["daily_exit_binding_id"] = daily_exit_binding_id
        response["preview_digest"] = hashlib.sha256(canonical(digest_payload).encode("utf-8")).hexdigest()
        record = {
            "schema": self._MANUAL_PREVIEW_PLAN_SCHEMA,
            "command_key": request["command_key"],
            "request_digest": hashlib.sha256(canonical(request).encode("utf-8")).hexdigest(),
            "profile_scope_digest": scope_digest,
            "operation": operation,
            "account_id": account_id,
            "ledger_version": version,
            "target_date": target_date,
            "policy_id": selected_policy_id,
            "calendar_id": selected_calendar_id,
            "clock_binding_digest": clock_binding,
            "clock_origin": reading.origin,
            "clock_lower": reading.lower.isoformat(),
            "clock_upper": reading.upper.isoformat(),
            "expires_at": expires_at.isoformat(),
            "preview_hard_expires_at": (
                hard_expires_at.isoformat() if hard_expires_at is not None else None
            ),
            "operation_call": action_call,
            "operation_request": operation_request,
            "owner_plan": owner_plan,
            "owner_plan_digest": hashlib.sha256(canonical(owner_plan).encode("utf-8")).hexdigest(),
            "preview_digest_material": digest_payload,
            "source_reference": source_reference,
            "original_terms_digest": (
                hashlib.sha256(canonical(raw_original_terms).encode("utf-8")).hexdigest()
                if raw_original_terms is not None else None
            ),
            "policy_manifest_digest": policy_digest,
            "calendar_digest": calendar_digest,
            "phase_evidence": phase_evidence,
            "execution_binding": evidence["execution_binding"],
            "cancellation_owner_digest": evidence["cancellation_owner_digest"],
            "preset_binding_tracked": bind_preset,
            "preset_binding": preset_binding if bind_preset else None,
            "response": response,
        }
        if daily_scope_binding is not None:
            record["daily_scope_binding"] = daily_scope_binding
        if daily_exit_binding_id is not None:
            record["daily_exit_binding_id"] = daily_exit_binding_id
        return record

    def preview_manual_order(
        self, *, request, account_id, expected_ledger_version, target_date,
        policy_id, calendar_id, cancellation_owner=None, preset_binding=None,
        bind_preset=False, daily_scope_context=None, daily_exit_binding=None,
        preview_recheck=None, preview_plan_scope=None,
    ):
        """Freeze one original-owner plan and show its current Paper impact."""
        body = self._manual_preview_request_body(request)
        if (account_id != body["account_id"] or expected_ledger_version != body["expected_ledger_version"]):
            return self._manual_preview_error(
                body["operation"], "PAPER_ORDER_PREVIEW_LEDGER_CHANGED",
                account_id=account_id, ledger_version=expected_ledger_version,
            )
        key = "manual-preview:" + body["command_key"]
        try:
            existing = self._existing_plan(key, body)
        except LedgerError as exc:
            if str(exc) == "INTENT_IDEMPOTENCY_CONFLICT":
                raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
            raise
        if existing is not None:
            expected_exit_id = existing.get("daily_exit_binding_id")
            supplied_exit_id = getattr(daily_exit_binding, "binding_id", None)
            if expected_exit_id != supplied_exit_id:
                return self._manual_preview_error(
                    body["operation"], "MANUAL_ORDER_PREVIEW_INVALIDATED",
                    account_id=account_id, ledger_version=expected_ledger_version,
                )
            if body["operation"] != "CANCEL":
                saved_scope = existing.get("daily_scope_binding")
                if daily_scope_context is not None:
                    try:
                        current_scope = manual_daily_scope_binding(
                            daily_scope_context, account_id=existing.get("account_id"),
                        )
                    except LedgerError:
                        return self._manual_preview_error(
                            body["operation"], "MANUAL_ORDER_PREVIEW_INVALIDATED",
                            account_id=account_id, ledger_version=expected_ledger_version,
                        )
                    status = manual_daily_scope_binding_status(saved_scope, current_scope)
                    if saved_scope is None or status is not None:
                        status, code = status or ("INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED")
                        return self._manual_preview_error(
                            body["operation"], code,
                            account_id=account_id, ledger_version=expected_ledger_version,
                        )
                elif saved_scope is not None:
                    return self._manual_preview_error(
                        body["operation"], "MANUAL_ORDER_PREVIEW_INVALIDATED",
                        account_id=account_id, ledger_version=expected_ledger_version,
                    )
            return dict(existing["response"])
        try:
            record = self._manual_preview_build(
                request=body, target_date=target_date, policy_id=policy_id,
                calendar_id=calendar_id, cancellation_owner=cancellation_owner,
                preset_binding=preset_binding, bind_preset=bind_preset,
                daily_scope_context=daily_scope_context,
                daily_exit_binding=daily_exit_binding,
                preview_recheck=preview_recheck,
                preview_plan_scope=preview_plan_scope,
            )
        except LedgerError as exc:
            # A refusal is a statement about this attempt only. It must never be
            # frozen as a plan, otherwise one transient rejection makes the same
            # command key permanently unusable (the stored plan is replayed
            # verbatim on every retry). The current-state recheck still runs so a
            # refusal can never be issued from a stale Session or a rebinding
            # profile.
            if callable(preview_recheck):
                preview_recheck()
            try:
                snapshot = self.ledger.snapshot()
                current_account, current_version = snapshot.get("account_id"), snapshot.get("version")
            except Exception:
                current_account, current_version = account_id, expected_ledger_version
            return self._manual_preview_error(
                body["operation"], getattr(exc, "code", str(exc)),
                account_id=current_account, ledger_version=current_version,
            )
        try:
            saved = self._manual_preview_save_plan(
                key, body, record,
                preview_recheck=preview_recheck,
                preview_plan_scope=preview_plan_scope,
                finalize_plan=self._manual_preview_finalize_issuance,
            )
        except LedgerError as exc:
            if str(exc) == "INTENT_IDEMPOTENCY_CONFLICT":
                raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
            raise
        return dict(saved["response"])

    def _manual_preview_assert_commit_current(self, record, source_reference):
        try:
            reading, binding = self._manual_preview_clock()
            if (binding != record["clock_binding_digest"]
                    or reading.origin != record["clock_origin"]
                    or reading.lower < instant(record["clock_lower"])
                    or reading.upper < instant(record["clock_upper"])
                    or reading.upper - reading.lower
                       != instant(record["clock_upper"]) - instant(record["clock_lower"])
                    or reading.upper >= instant(record["expires_at"])):
                raise LedgerError("MANUAL_ORDER_PREVIEW_EXPIRED")
            if not self._manual_preview_issuance_current(
                    record.get("response", {}), record, reading, binding):
                raise LedgerError("MANUAL_ORDER_PREVIEW_INVALIDATED")
            if source_reference is not None:
                from aq_next.data.paper_market_data import ObservedPaperMarketData
                owner = getattr(self._price_resolver, "__self__", None)
                if (type(owner) is not ObservedPaperMarketData
                        or getattr(self._price_resolver, "__func__", None)
                           is not ObservedPaperMarketData.price_for):
                    raise LedgerError("PAPER_QUOTE_SOURCE_INVALIDATED")
                owner.assert_quote_reference_commit_current(
                    source_reference, expires_at=record["expires_at"],
                )
        except LedgerError:
            raise
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(code if type(code) is str else "MANUAL_ORDER_PREVIEW_INVALIDATED") from exc

    @contextmanager
    def _manual_preview_commit_guard(
        self, admission_commit_guard, source_reference, record,
    ):
        with (admission_commit_guard() if callable(admission_commit_guard) else nullcontext()):
            commit_scope = nullcontext()
            if source_reference is not None:
                from aq_next.data.paper_market_data import ObservedPaperMarketData
                owner = getattr(self._price_resolver, "__self__", None)
                if (type(owner) is not ObservedPaperMarketData
                        or getattr(self._price_resolver, "__func__", None)
                           is not ObservedPaperMarketData.price_for):
                    raise LedgerError("PAPER_QUOTE_SOURCE_INVALIDATED")
                make_scope = getattr(owner, "quote_reference_commit_scope", None)
                if not callable(make_scope):
                    raise LedgerError("PAPER_QUOTE_SOURCE_INVALIDATED")
                commit_scope = make_scope(source_reference, expires_at=record["expires_at"])
            try:
                with commit_scope:
                    original_fault = self.ledger.fault

                    def fenced_fault(stage):
                        result = original_fault(stage)
                        if stage == "before_commit":
                            self._manual_preview_assert_commit_current(record, source_reference)
                        return result

                    self.ledger.fault = fenced_fault
                    try:
                        yield
                    finally:
                        self.ledger.fault = original_fault
            except LedgerError:
                raise
            except Exception as exc:
                code = getattr(exc, "code", None)
                raise LedgerError(code if type(code) is str else "PAPER_QUOTE_SOURCE_INVALIDATED") from exc

    def _manual_preview_current(
        self, preview, record, cancellation_owner, *, preset_binding=None,
        bind_preset=False, daily_exit_binding=None,
    ):
        try:
            if record.get("daily_exit_binding_id") != getattr(
                    daily_exit_binding, "binding_id", None):
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            reading, clock_binding = self._manual_preview_clock()
            if (clock_binding != record.get("clock_binding_digest")
                    or reading.origin != record.get("clock_origin")
                    or reading.lower < instant(record["clock_lower"])
                    or reading.upper < instant(record["clock_upper"])
                    or reading.upper >= instant(record["expires_at"])):
                return "EXPIRED", "MANUAL_ORDER_PREVIEW_EXPIRED"
            if (reading.upper - reading.lower
                    != instant(record["clock_upper"]) - instant(record["clock_lower"])):
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            if not self._manual_preview_issuance_current(
                    preview, record, reading, clock_binding):
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            if self._manual_preview_profile_digest() != record.get("profile_scope_digest"):
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            snapshot = self.ledger.snapshot()
            if (snapshot.get("account_id") != record.get("account_id")
                    or snapshot.get("version") != record.get("ledger_version")
                    or snapshot.get("origin") != "PAPER_DEFAULT"):
                return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            if record.get("preset_binding_tracked") is True:
                try:
                    current_binding = self._manual_preview_preset_binding(
                        preset_binding, bind_preset=bind_preset,
                    )
                except LedgerError:
                    return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
                if canonical(current_binding) != canonical(record.get("preset_binding")):
                    return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            elif bind_preset:
                return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            if (record.get("operation") != "CANCEL"
                    and (not snapshot.get("new_enabled") or snapshot.get("hard_lock")
                         or snapshot.get("timing_pending"))):
                return "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY"
            preview_policy = self.ledger.policies.get(record.get("policy_id"))
            daily_preview = (
                isinstance(preview_policy, PaperDefaultPolicy)
                and daily_open_capability(preview_policy.manifest()) is not None
            )
            if daily_preview:
                from aq_next.execution.daily_open_policy import daily_order_window

                start, opening = daily_order_window(
                    trading_days=self.ledger.calendars[record["calendar_id"]],
                    target_date=record["target_date"],
                    knowledge_cutoff=record["clock_lower"], decision_at=record["clock_lower"],
                )
                if not start <= reading.lower or reading.upper >= opening:
                    return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            elif reading.lower.astimezone(SHANGHAI).date().isoformat() != record.get("target_date"):
                return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            policy_id = record.get("policy_id")
            if policy_id is not None:
                policy = self.ledger.policies.get(policy_id)
                if not isinstance(policy, PaperDefaultPolicy) and record.get("operation") != "CANCEL":
                    return "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY"
                current_policy_digest = (
                    hashlib.sha256(canonical(policy.manifest()).encode()).hexdigest()
                    if isinstance(policy, PaperDefaultPolicy) else None
                )
                if current_policy_digest != record.get("policy_manifest_digest"):
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            calendar_id = record.get("calendar_id")
            if calendar_id is not None:
                calendar_digest = hashlib.sha256(canonical(list(self.ledger.calendars.get(calendar_id, ()))).encode()).hexdigest()
                if calendar_digest != record.get("calendar_digest"):
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            execution_binding = record.get("execution_binding")
            current_execution_binding = None if record.get("operation") == "CANCEL" else {
                "price_resolver_digest": self._manual_preview_callback_digest(self._price_resolver),
                "phase_resolver_digest": self._manual_preview_callback_digest(self._phase_selection_resolver),
                "risk_gate_binding_digest": self._manual_preview_risk_binding_digest(),
            }
            proposed_terms = preview.get("proposed_terms")
            if (current_execution_binding is not None and type(proposed_terms) is dict
                    and proposed_terms.get("side") == "BUY"
                    and proposed_terms.get("timing_policy_id") == DAILY_NEXT_OPEN_TIMING):
                current_execution_binding["listing_resolver_digest"] = self._daily_listing_preview_digest()
            if current_execution_binding != execution_binding:
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            saved_risk_version = preview.get("evidence", {}).get("risk_policy_version")
            risk_version_reader = getattr(self.risk_gate, "policy_version", None)
            current_risk_version = risk_version_reader() if callable(risk_version_reader) else None
            if current_risk_version != saved_risk_version:
                return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            if record.get("operation") == "SUBMIT":
                owner_plan = self._existing_plan(
                    "manual-" + hashlib.sha256(record["command_key"].encode()).hexdigest(),
                    record.get("operation_request"),
                )
                if (type(owner_plan) is not dict
                        or canonical(owner_plan) != canonical(record.get("owner_plan"))
                        or hashlib.sha256(canonical(owner_plan).encode()).hexdigest()
                           != record.get("owner_plan_digest")):
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            if record.get("cancellation_owner_digest") is not None:
                if self._manual_preview_owner_binding(cancellation_owner) != record["cancellation_owner_digest"]:
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            if record.get("original_terms_digest") is not None:
                current = snapshot.get("orders", {}).get(record["operation_call"].get("order_id"))
                if type(current) is not dict or hashlib.sha256(canonical(current.get("terms")).encode()).hexdigest() != record["original_terms_digest"]:
                    return "STALE", "MANUAL_ORDER_PREVIEW_STALE"
            source_reference = record.get("source_reference")
            if source_reference is not None:
                from aq_next.data.paper_market_data import ObservedPaperMarketData
                owner = getattr(self._price_resolver, "__self__", None)
                if (type(owner) is not ObservedPaperMarketData
                        or getattr(self._price_resolver, "__func__", None)
                           is not ObservedPaperMarketData.price_for):
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
                validate = getattr(owner, "validate_price_reference", None)
                if not callable(validate) or validate(source_reference) is not True:
                    return "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED"
            return None
        except LedgerError as exc:
            code = getattr(exc, "code", str(exc))
            refusal = self._manual_preview_error(
                record.get("operation"), code,
                account_id=record.get("account_id"), ledger_version=record.get("ledger_version"),
            )
            return refusal["status"], refusal["error_code"]
        except Exception as exc:
            code = getattr(exc, "code", None)
            if type(code) is str:
                refusal = self._manual_preview_error(
                    record.get("operation"), code,
                    account_id=record.get("account_id"),
                    ledger_version=record.get("ledger_version"),
                )
                if refusal["status"] != "REJECTED":
                    return refusal["status"], refusal["error_code"]
            return "UNKNOWN", "MANUAL_ORDER_PREVIEW_INVALIDATED"

    def _manual_preview_replay_receipt(self, record):
        command_key = record["command_key"]
        operation = record["operation"]
        ledger_key = (
            "manual-" + hashlib.sha256(command_key.encode()).hexdigest()
            if operation == "SUBMIT" else command_key
        )
        prior = self.ledger.command_receipt(ledger_key)
        if prior.get("status") == "ABSENT":
            return None
        if prior.get("status") != "COMMITTED":
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        proof = (
            self.reconcile_manual_order(command_key)
            if operation == "SUBMIT" else self.reconcile_order_lifecycle(command_key)
        )
        if (canonical(proof.get("request")) != canonical(record.get("operation_request"))
                or canonical(proof.get("receipt")) != canonical(prior.get("result"))):
            raise LedgerError("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
        return dict(proof["receipt"])

    @staticmethod
    def _confirmation_page_event(row, sequence, digest):
        if (row is None or type(row[0]) is not int or row[0] != sequence
                or any(type(value) is not str for value in row[1:])
                or row[5] != digest
                or hashlib.sha256(canonical(list(row[:5])).encode()).hexdigest() != digest
                or (sequence == 1 and row[4] != "GENESIS")):
            raise LedgerError("JOB_INTEGRITY_FAILURE")

    def _confirmation_page_item(self, db, row, account_id):
        sequence, key, encoded_request, encoded_plan, _, _ = row
        close = key.startswith("close-available-confirm:")
        prefix = "close-available-confirm:" if close else "manual-preview-confirm:"
        item = {
            "sequence": sequence, "record_status": "CORRUPT", "status": "UNKNOWN",
            "error_code": "MANUAL_ORDER_CONFIRMATION_RECORD_INVALID", "operation": None,
            "target_date": None, "preview_expires_at": None, "command_key": None,
            "request": None, "read_only": True,
            "summary": {"instrument_id": None, "side": None, "quantity": None, "order_id": None},
        }
        try:
            body = self._manual_confirm_request_body(json.loads(encoded_request))
            if (any(len(body[field]) > 256 for field in ("preview_id", "preview_digest"))
                    or len(body["expected_account_id"]) > 128 or body["command_key"] != key[len(prefix):]):
                raise ValueError("invalid identity")
            # Never expose a different account's locator or operation details.
            if body["expected_account_id"] != account_id:
                return None
            if db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone() != row[2:4]:
                raise ValueError("original plan mirror differs")
            confirmation = json.loads(encoded_plan)
            preview_key = ("close-available-preview:" if close else "manual-preview:") + body["command_key"]
            saved = db.execute("SELECT input,plan FROM jobs WHERE key=?", (preview_key,)).fetchone()
            if saved is None:
                raise ValueError("linked preview missing")
            preview_input, record = json.loads(saved[0]), json.loads(saved[1])
            if (type(record) is not dict or type(confirmation) is not dict
                    or confirmation.get("preview_plan_digest") != hashlib.sha256(canonical(record).encode()).hexdigest()
                    or record.get("command_key") != body["command_key"]
                    or record.get("request_digest") != hashlib.sha256(canonical(preview_input).encode()).hexdigest()):
                raise ValueError("linked preview differs")
            shown = record["response"]
            if (type(shown) is not dict or shown.get("status") != "PREVIEW_READY"
                    or shown.get("preview_id") != body["preview_id"]
                    or shown.get("preview_digest") != body["preview_digest"]
                    or shown.get("account_id") != account_id
                    or shown.get("ledger_version") != body["expected_ledger_version"]):
                raise ValueError("preview identity differs")
            if close:
                from aq_next.execution.close_available_preview import _validate_record
                _validate_record(record)
                expected = {
                    "schema": "AQN-CLOSE-AVAILABLE-CONFIRM-PLAN/1", "command_key": body["command_key"],
                    "preview_plan_digest": hashlib.sha256(canonical(record).encode()).hexdigest(),
                    "preview_id": body["preview_id"], "preview_digest": body["preview_digest"],
                }
                operation, target_date = "CLOSE_AVAILABLE", record["plan"].get("target_date")
            else:
                operation, target_date = record.get("operation"), record.get("target_date")
                material = record.get("preview_digest_material")
                if (record.get("schema") != self._MANUAL_PREVIEW_PLAN_SCHEMA
                        or operation not in {"SUBMIT", "CANCEL", "REPLACE"}
                        or type(material) is not dict
                        or hashlib.sha256(canonical(material).encode()).hexdigest() != body["preview_digest"]):
                    raise ValueError("invalid preview plan")
                expected = {
                    "schema": self._MANUAL_CONFIRM_PLAN_SCHEMA, "command_key": body["command_key"],
                    "request_digest": hashlib.sha256(canonical(body).encode()).hexdigest(),
                    "preview_id": body["preview_id"], "preview_digest": body["preview_digest"],
                    "preview_plan_digest": hashlib.sha256(canonical(record).encode()).hexdigest(),
                    "operation": operation, "account_id": account_id,
                    "ledger_version": body["expected_ledger_version"],
                    "operation_call": record.get("operation_call"), "operation_request": record.get("operation_request"),
                }
                terms = shown.get("original_terms" if operation == "CANCEL" else "proposed_terms")
                if terms is not None:
                    if type(terms) is not dict:
                        raise ValueError("invalid display terms")
                    for field in ("instrument_id", "side", "quantity"):
                        value = terms.get(field)
                        if value is not None and (
                            (field == "quantity" and (type(value) is not int or value <= 0))
                            or (field != "quantity" and (type(value) is not str or len(value) > 128
                                or any(ord(c) < 0x20 for c in value)))
                            or (field == "side" and value not in {"BUY", "SELL"})
                        ):
                            raise ValueError("invalid display term")
                        item["summary"][field] = value
                order_id = preview_input.get("order_id")
                if order_id is not None and (type(order_id) is not str or re.fullmatch(r"O-[0-9a-f]{24}", order_id) is None):
                    raise ValueError("invalid order identity")
                item["summary"]["order_id"] = order_id
            if canonical(confirmation) != canonical(expected) or shown.get("operation") != operation:
                raise ValueError("confirmation differs")
            if target_date is not None and (type(target_date) is not str or date.fromisoformat(target_date).isoformat() != target_date):
                raise ValueError("invalid original date")
            expires = shown.get("expires_at")
            if expires is not None:
                if type(expires) is not str or len(expires) > 64:
                    raise ValueError("invalid original expiry")
                instant(expires)
            item.update(record_status="VALID", error_code="MANUAL_ORDER_CONFIRMATION_NOT_QUERIED",
                        operation=operation, target_date=target_date, preview_expires_at=expires,
                        command_key=body["command_key"], request=body)
        except (ValueError, TypeError, KeyError, LedgerError):
            item["summary"] = {"instrument_id": None, "side": None, "quantity": None, "order_id": None}
        return item

    def _saved_preview_page_item(self, db, row, account_id):
        """Project an original ready preview as an uncertain lookup locator only."""
        sequence, key, encoded_request, encoded_plan, _, _ = row
        close = key.startswith("close-available-preview:")
        prefix = "close-available-preview:" if close else "manual-preview:"
        item = {
            "sequence": sequence, "record_kind": "SAVED_PREVIEW", "record_status": "CORRUPT",
            "status": "UNKNOWN", "error_code": "MANUAL_ORDER_PREVIEW_RECORD_INVALID",
            "operation": None, "target_date": None, "preview_expires_at": None,
            "command_key": None, "request": None, "read_only": True,
            "summary": {"instrument_id": None, "side": None, "quantity": None, "order_id": None},
        }
        try:
            original = json.loads(encoded_request)
            if close:
                from aq_next.execution.close_available_preview import _request, _validate_record
                original = _request(self, original)
            else:
                original = self._manual_preview_request_body(original)
            if original["account_id"] != account_id:
                return None
            if (original["command_key"] != key[len(prefix):]
                    or db.execute("SELECT input,plan FROM jobs WHERE key=?", (key,)).fetchone() != row[2:4]):
                raise ValueError("preview identity or mirror differs")
            record = json.loads(encoded_plan)
            schema = "AQN-CLOSE-AVAILABLE-PREVIEW-PLAN/1" if close else self._MANUAL_PREVIEW_PLAN_SCHEMA
            if (type(record) is not dict or record.get("schema") != schema
                    or record.get("command_key") != original["command_key"]
                    or record.get("request_digest") != hashlib.sha256(canonical(original).encode()).hexdigest()):
                raise ValueError("invalid original preview plan")
            shown = record.get("response")
            if (type(shown) is not dict or shown.get("schema") != self._MANUAL_PREVIEW_SCHEMA
                    or shown.get("operation") != original["operation"]):
                raise ValueError("invalid original preview response")
            if shown.get("status") in {"REJECTED", "STALE", "EXPIRED", "INVALIDATED", "NOT_READY", "UNKNOWN"}:
                # Only an original refusal without an issued token is skipped.
                # A damaged ready record cannot hide merely by changing status.
                if (shown.get("confirmable") is not False or shown.get("preview_id") is not None
                        or shown.get("preview_digest") is not None):
                    raise ValueError("inconsistent refusal token")
                return None
            if (shown.get("status") != "PREVIEW_READY" or shown.get("confirmable") is not True
                    or shown.get("account_id") != account_id
                    or shown.get("ledger_version") != original["expected_ledger_version"]):
                raise ValueError("preview binding differs")
            locator = self._manual_confirm_request_body({
                "schema": self._MANUAL_CONFIRM_REQUEST_SCHEMA, "command_key": original["command_key"],
                "preview_id": shown.get("preview_id"), "preview_digest": shown.get("preview_digest"),
                "expected_account_id": account_id, "expected_ledger_version": original["expected_ledger_version"],
            })
            if (len(locator["preview_id"]) > 256 or re.fullmatch(r"[0-9a-f]{64}", locator["preview_digest"]) is None):
                raise ValueError("invalid preview token")
            if close:
                _validate_record(record)
                if (record["plan"].get("account_id") != account_id
                        or record["initial_snapshot"].get("account_id") != account_id
                        or record["plan"].get("command_key") != original["command_key"]):
                    raise ValueError("aggregate account differs")
                target_date = record["plan"].get("target_date")
            else:
                material = record.get("preview_digest_material")
                if (type(material) is not dict or canonical(material.get("request")) != canonical(original)
                        or canonical(material.get("response")) != canonical({**shown, "preview_digest": None})
                        or hashlib.sha256(canonical(material).encode()).hexdigest() != locator["preview_digest"]
                        or record.get("account_id") != account_id
                        or record.get("ledger_version") != original["expected_ledger_version"]
                        or record.get("operation") != original["operation"]):
                    raise ValueError("preview digest differs")
                target_date = record.get("target_date")
                terms = shown.get("original_terms" if original["operation"] == "CANCEL" else "proposed_terms")
                if terms is not None:
                    if type(terms) is not dict:
                        raise ValueError("invalid original terms")
                    for field in ("instrument_id", "side", "quantity"):
                        value = terms.get(field)
                        if value is not None and (
                            (field == "quantity" and (type(value) is not int or value <= 0))
                            or (field != "quantity" and (type(value) is not str or len(value) > 128
                                or any(ord(c) < 0x20 for c in value)))
                            or (field == "side" and value not in {"BUY", "SELL"})
                        ):
                            raise ValueError("invalid original term")
                        item["summary"][field] = value
                item["summary"]["order_id"] = original.get("order_id")
            if target_date is not None and (type(target_date) is not str or date.fromisoformat(target_date).isoformat() != target_date):
                raise ValueError("invalid original date")
            expires = shown.get("expires_at")
            if expires is not None:
                if type(expires) is not str or len(expires) > 64:
                    raise ValueError("invalid original expiry")
                instant(expires)
            item.update(record_status="VALID", error_code="MANUAL_ORDER_PREVIEW_SAVED_CONFIRMATION_UNKNOWN",
                        operation=original["operation"], target_date=target_date, preview_expires_at=expires,
                        command_key=original["command_key"], request=locator)
        except (ValueError, TypeError, KeyError, LedgerError):
            item["summary"] = {"instrument_id": None, "side": None, "quantity": None, "order_id": None}
        return item

    def list_manual_order_confirmations(self, *, session_metadata, session_head, cursor=None, limit=20, include_saved_previews=False):
        """Bounded original Jobs directory, not a full-history or receipt audit."""
        from aq_next.paper_session import _close_plan_cursor_encode, _close_plan_cursor_decode
        if type(limit) is not int or not 1 <= limit <= 50:
            raise LedgerError("MANUAL_ORDER_CONFIRMATION_PAGE_LIMIT_INVALID")
        if type(include_saved_previews) is not bool:
            raise LedgerError("MANUAL_ORDER_CONFIRMATION_DIRECTORY_REQUEST_INVALID")
        meta = session_metadata
        context = {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-CURSOR/1",
            "account_id": meta["account_id"], "session_id": meta["session_id"],
            "profile_binding": meta["profile_binding"], "metadata_binding_hash": meta["binding_hash"],
        }
        if include_saved_previews:
            context["include_saved_previews"] = True
        scan_limit = 256
        with self._read_db() as db:
            db.execute("BEGIN")
            anchors = db.execute("SELECT id,token,session_seq,session_digest,jobs_count,jobs_digest FROM paper_session_binding LIMIT 2").fetchall()
            if len(anchors) != 1 or anchors[0][:4] != (1, meta["jobs_binding_token"], *session_head):
                raise LedgerError("MANUAL_ORDER_CONFIRMATION_SESSION_MISMATCH")
            anchor = anchors[0]
            anchored = db.execute("SELECT seq,key,input,plan,previous,digest FROM job_events WHERE seq=?", (anchor[4],)).fetchone()
            self._confirmation_page_event(anchored, anchor[4], anchor[5])
            if db.execute("SELECT input,plan FROM jobs WHERE key=?", (anchored[1],)).fetchone() != anchored[2:4]:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            head = db.execute("SELECT seq,key,input,plan,previous,digest FROM job_events ORDER BY seq DESC LIMIT 1").fetchone()
            if head is None or head[0] < anchor[4]:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            self._confirmation_page_event(head, head[0], head[5])
            if cursor is None:
                through = {"sequence": head[0], "digest": head[5]}
                before, expected = head[0] + 1, head[5]
            else:
                try:
                    value = _close_plan_cursor_decode(cursor, meta["jobs_binding_token"])
                    if (set(value) != set(context) | {"through", "before_sequence", "expected_digest"}
                            or any(value.get(key) != item for key, item in context.items())):
                        raise ValueError("cursor binding changed")
                    through, before, expected = value["through"], value["before_sequence"], value["expected_digest"]
                    if (type(through) is not dict or set(through) != {"sequence", "digest"}
                            or type(through["sequence"]) is not int or not 1 <= through["sequence"] <= head[0]
                            or type(before) is not int or not 1 < before <= through["sequence"]
                            or type(expected) is not str or re.fullmatch(r"[0-9a-f]{64}", expected) is None):
                        raise ValueError("invalid cursor bounds")
                    cut = db.execute("SELECT seq,key,input,plan,previous,digest FROM job_events WHERE seq=?", (through["sequence"],)).fetchone()
                    self._confirmation_page_event(cut, through["sequence"], through["digest"])
                except Exception:
                    raise LedgerError("MANUAL_ORDER_CONFIRMATION_CURSOR_INVALID") from None
            rows = db.execute("SELECT seq,key,input,plan,previous,digest FROM job_events WHERE seq>=? AND seq<? ORDER BY seq DESC LIMIT ?",
                              (max(1, before - scan_limit), before, scan_limit)).fetchall()
            items, scanned = [], 0
            for row in rows:
                self._confirmation_page_event(row, before - 1, expected)
                before, expected = row[0], row[4]
                scanned += 1
                if row[1].startswith(("manual-preview-confirm:", "close-available-confirm:")):
                    item = self._confirmation_page_item(db, row, meta["account_id"])
                    if item is not None:
                        if include_saved_previews:
                            item["record_kind"] = "CONFIRMATION_PLAN"
                        items.append(item)
                elif include_saved_previews and row[1].startswith(("manual-preview:", "close-available-preview:")):
                    item = self._saved_preview_page_item(db, row, meta["account_id"])
                    if item is not None:
                        items.append(item)
                elif db.execute("SELECT input,plan FROM jobs WHERE key=?", (row[1],)).fetchone() != row[2:4]:
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                if len(items) == limit:
                    break
            if (before > 1 and scanned == len(rows) and len(rows) < scan_limit) or (before == 1 and expected != "GENESIS"):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            next_cursor = (_close_plan_cursor_encode({**context, "through": through,
                "before_sequence": before, "expected_digest": expected}, meta["jobs_binding_token"]) if before > 1 else None)
        return {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-PAGE/1", "account_id": meta["account_id"],
            "session_id": meta["session_id"], "read_only": True, "order": "SEQUENCE_DESC",
            "through": through, "items": items, "next_cursor": next_cursor, "limit": limit,
            "scanned_count": scanned, "scan_limit": scan_limit,
            "coverage_operations": ["SUBMIT", "CANCEL", "REPLACE", "CLOSE_AVAILABLE"],
            "evidence_scope": ("PERSISTED_CONFIRMATION_AND_PREVIEW_PLANS_ONLY" if include_saved_previews
                               else "PERSISTED_CONFIRMATION_PLANS_ONLY"),
            **({"include_saved_previews": True, "undiscoverable_scope": "REQUEST_WITHOUT_PERSISTED_PREVIEW"}
               if include_saved_previews else {}),
            "integrity_scope": "BOUNDED_REVERSE_JOB_CHAIN_NOT_FULL_HISTORY_AUDIT",
            "record_status_meaning": "VALID_IS_LOCATOR_NOT_EXECUTION_PROOF",
            "absence_meaning": "NO_EVIDENCE_NOT_PROOF_OF_NO_EXECUTION",
        }

    @staticmethod
    def _manual_confirmation_lookup(body, *, result=None, code=None):
        return {
            "schema": "AQN-PAPER-MANUAL-ORDER-CONFIRM-LOOKUP/1",
            "status": "RESOLVED" if result is not None else "UNKNOWN",
            "account_id": body["expected_account_id"],
            "command_key": body["command_key"],
            "preview_id": body["preview_id"],
            "preview_digest": body["preview_digest"],
            "expected_ledger_version": body["expected_ledger_version"],
            "read_only": True, "error_code": code, "result": result,
        }

    def read_manual_order_confirmation(self, *, request):
        """Inspect the exact original confirmation and receipt; never replay it."""
        body = self._manual_confirm_request_body(request)
        if self.ledger.snapshot().get("account_id") != body["expected_account_id"]:
            raise LedgerError("MANUAL_ORDER_CONFIRMATION_ACCOUNT_MISMATCH")
        unknown = lambda code: self._manual_confirmation_lookup(body, code=code)
        try:
            saved = self._manual_preview_record(body["command_key"])
            if saved is None:
                return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
            record = saved[1]
            preview = record["response"]
            if (preview.get("status") != "PREVIEW_READY"
                    or preview.get("preview_id") != body["preview_id"]
                    or preview.get("preview_digest") != body["preview_digest"]
                    or preview.get("account_id") != body["expected_account_id"]
                    or preview.get("ledger_version") != body["expected_ledger_version"]
                    or record.get("command_key") != body["command_key"]
                    or record.get("account_id") != body["expected_account_id"]
                    or record.get("ledger_version") != body["expected_ledger_version"]
                    or record.get("operation") not in {"SUBMIT", "CANCEL", "REPLACE"}):
                return unknown("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
            material = record.get("preview_digest_material")
            if (type(material) is not dict or hashlib.sha256(canonical(material).encode()).hexdigest()
                    != body["preview_digest"]):
                return unknown("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
            confirmation = self._existing_plan("manual-preview-confirm:" + body["command_key"], body)
            if confirmation is None:
                return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
            expected = {
                "schema": self._MANUAL_CONFIRM_PLAN_SCHEMA,
                "command_key": body["command_key"],
                "request_digest": hashlib.sha256(canonical(body).encode()).hexdigest(),
                "preview_id": body["preview_id"], "preview_digest": body["preview_digest"],
                "preview_plan_digest": hashlib.sha256(canonical(record).encode()).hexdigest(),
                "operation": record["operation"], "account_id": record["account_id"],
                "ledger_version": record["ledger_version"],
                "operation_call": record.get("operation_call"),
                "operation_request": record.get("operation_request"),
            }
            if canonical(confirmation) != canonical(expected):
                return unknown("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")
            receipt = self._manual_preview_replay_receipt(confirmation)
            if receipt is None:
                return unknown("MANUAL_ORDER_CONFIRMATION_UNKNOWN")
            result = {
                "schema": self._MANUAL_CONFIRM_SCHEMA,
                "status": {"SUBMIT": "ACCEPTED", "CANCEL": "CANCELLED", "REPLACE": "REPLACED"}[record["operation"]],
                "preview_id": body["preview_id"], "account_id": body["expected_account_id"],
                "ledger_version": receipt["version"], "operation": record["operation"],
                "operation_receipt": receipt,
            }
            return self._manual_confirmation_lookup(body, result=result)
        except LedgerError as exc:
            code = getattr(exc, "code", str(exc))
            if type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,95}", code) is None:
                code = "MANUAL_ORDER_CONFIRMATION_UNKNOWN"
            return unknown(code)

    def confirm_manual_order_preview(
        self, *, request, admission_commit_guard=None, cancellation_owner=None,
        preset_binding=None, bind_preset=False, daily_scope_context=None,
        daily_scope_scope=None, daily_exit_binding=None,
    ):
        """Execute one exact frozen preview through the original owner methods."""
        body = self._manual_confirm_request_body(request)
        command_key = body["command_key"]
        confirm_key = "manual-preview-confirm:" + command_key
        try:
            confirm_record = self._existing_plan(confirm_key, body)
        except LedgerError as exc:
            if str(exc) == "INTENT_IDEMPOTENCY_CONFLICT":
                raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
            raise
        saved = self._manual_preview_record(command_key)
        if saved is None:
            snapshot = self.ledger.snapshot()
            return self._manual_confirm_refusal(
                {"preview_id": body["preview_id"], "operation": None,
                 "account_id": snapshot.get("account_id"), "ledger_version": snapshot.get("version")},
                "NOT_READY", "MANUAL_ORDER_PREVIEW_NOT_READY",
                account_id=snapshot.get("account_id"), ledger_version=snapshot.get("version"),
            )
        _preview_request, preview_record = saved
        preview = preview_record["response"]
        if preview.get("status") != "PREVIEW_READY":
            status = preview.get("status")
            if status not in {"REJECTED", "STALE", "EXPIRED", "INVALIDATED", "NOT_READY", "UNKNOWN"}:
                status = "UNKNOWN"
            snapshot = self.ledger.snapshot()
            return self._manual_confirm_refusal(
                preview, status, preview.get("error_code") or "MANUAL_ORDER_PREVIEW_NOT_READY",
                account_id=snapshot.get("account_id"), ledger_version=snapshot.get("version"),
            )
        if (preview.get("preview_id") != body["preview_id"]
                or preview.get("preview_digest") != body["preview_digest"]
                or preview.get("account_id") != body["expected_account_id"]
                or preview.get("ledger_version") != body["expected_ledger_version"]
                or preview_record.get("command_key") != command_key):
            return self._manual_confirm_refusal(
                preview, "STALE", "MANUAL_ORDER_PREVIEW_STALE",
                account_id=self.ledger.snapshot().get("account_id"),
                ledger_version=self.ledger.snapshot().get("version"),
            )
        material = preview_record.get("preview_digest_material")
        if (type(material) is not dict
                or hashlib.sha256(canonical(material).encode("utf-8")).hexdigest()
                   != preview.get("preview_digest")):
            raise LedgerError("MANUAL_ORDER_PREVIEW_PLAN_INVALID")
        if confirm_record is None:
            confirm_record = {
                "schema": self._MANUAL_CONFIRM_PLAN_SCHEMA,
                "command_key": command_key,
                "request_digest": hashlib.sha256(canonical(body).encode()).hexdigest(),
                "preview_id": preview["preview_id"],
                "preview_digest": preview["preview_digest"],
                "preview_plan_digest": hashlib.sha256(canonical(preview_record).encode()).hexdigest(),
                "operation": preview_record["operation"],
                "account_id": preview_record["account_id"],
                "ledger_version": preview_record["ledger_version"],
                "operation_call": preview_record.get("operation_call"),
                "operation_request": preview_record.get("operation_request"),
            }
            try:
                confirm_record = self._saved_plan(confirm_key, body, lambda: confirm_record)
            except LedgerError as exc:
                if str(exc) == "INTENT_IDEMPOTENCY_CONFLICT":
                    raise LedgerError("MANUAL_ORDER_PREVIEW_REPLAY_CONFLICT") from exc
                raise
        elif (confirm_record.get("schema") != self._MANUAL_CONFIRM_PLAN_SCHEMA
                or confirm_record.get("preview_id") != preview["preview_id"]
                or confirm_record.get("preview_digest") != preview["preview_digest"]
                or confirm_record.get("preview_plan_digest") != hashlib.sha256(canonical(preview_record).encode()).hexdigest()):
            raise LedgerError("MANUAL_ORDER_PREVIEW_RECEIPT_LINK_INVALID")

        # The durable command receipt is inspected before current source,
        # policy, clock, or expiry checks.  It is the sole recovery authority
        # after a process interruption following the original Ledger commit.
        try:
            replay = self._manual_preview_replay_receipt(confirm_record)
        except LedgerError as exc:
            code = getattr(exc, "code", str(exc))
            return self._manual_confirm_refusal(
                preview, "UNKNOWN", code,
                account_id=preview["account_id"], ledger_version=preview["ledger_version"],
            )
        if replay is not None:
            status = {"SUBMIT": "ACCEPTED", "CANCEL": "CANCELLED", "REPLACE": "REPLACED"}[confirm_record["operation"]]
            return {
                "schema": self._MANUAL_CONFIRM_SCHEMA, "status": status,
                "preview_id": preview["preview_id"], "account_id": preview["account_id"],
                "ledger_version": replay["version"], "operation": confirm_record["operation"],
                "operation_receipt": replay,
            }
        if preview_record.get("daily_exit_binding_id") != getattr(
                daily_exit_binding, "binding_id", None):
            return self._manual_confirm_refusal(
                preview, "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED",
                account_id=self.ledger.snapshot().get("account_id"),
                ledger_version=self.ledger.snapshot().get("version"),
            )
        daily_scope_binding = preview_record.get("daily_scope_binding")
        if daily_scope_binding is not None:
            if daily_scope_context is None or not callable(daily_scope_scope):
                return self._manual_confirm_refusal(
                    preview, "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED",
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
            try:
                current_scope = manual_daily_scope_binding(
                    daily_scope_context, account_id=preview_record.get("account_id"),
                )
            except LedgerError:
                return self._manual_confirm_refusal(
                    preview, "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED",
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
            stale_scope = manual_daily_scope_binding_status(
                daily_scope_binding, current_scope,
            )
            if stale_scope is not None:
                status, code = stale_scope
                return self._manual_confirm_refusal(
                    preview, status, code,
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
            try:
                with daily_scope_scope(
                    daily_scope_context, preview_record, confirm_record,
                ) as scope_handle:
                    return self._confirm_manual_order_preview_current(
                        body=body, confirm_record=confirm_record,
                        preview_record=preview_record, preview=preview,
                        admission_commit_guard=admission_commit_guard,
                        cancellation_owner=cancellation_owner,
                        preset_binding=preset_binding, bind_preset=bind_preset,
                        scope_handle=scope_handle, daily_exit_binding=daily_exit_binding,
                    )
            except LedgerError as exc:
                refusal = self._manual_preview_error(
                    confirm_record.get("operation"), getattr(exc, "code", str(exc)),
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
                return self._manual_confirm_refusal(
                    preview, refusal["status"], refusal["error_code"],
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
            except Exception:
                return self._manual_confirm_refusal(
                    preview, "UNKNOWN", "MANUAL_ORDER_PREVIEW_CONFIRM_UNKNOWN",
                    account_id=self.ledger.snapshot().get("account_id"),
                    ledger_version=self.ledger.snapshot().get("version"),
                )
        if daily_scope_context is not None and confirm_record.get("operation") != "CANCEL":
            return self._manual_confirm_refusal(
                preview, "INVALIDATED", "MANUAL_ORDER_PREVIEW_INVALIDATED",
                account_id=self.ledger.snapshot().get("account_id"),
                ledger_version=self.ledger.snapshot().get("version"),
            )
        return self._confirm_manual_order_preview_current(
            body=body, confirm_record=confirm_record,
            preview_record=preview_record, preview=preview,
            admission_commit_guard=admission_commit_guard,
            cancellation_owner=cancellation_owner,
            preset_binding=preset_binding, bind_preset=bind_preset,
            scope_handle=None, daily_exit_binding=daily_exit_binding,
        )

    def _confirm_manual_order_preview_current(
        self, *, body, confirm_record, preview_record, preview,
        admission_commit_guard, cancellation_owner, preset_binding,
        bind_preset, scope_handle, daily_exit_binding=None,
    ):
        stale = self._manual_preview_current(
            preview, preview_record, cancellation_owner,
            preset_binding=preset_binding, bind_preset=bind_preset,
            daily_exit_binding=daily_exit_binding,
        )
        if stale is not None:
            status, code = stale
            snapshot = self.ledger.snapshot()
            return self._manual_confirm_refusal(
                preview, status, code,
                account_id=snapshot.get("account_id"), ledger_version=snapshot.get("version"),
            )
        if scope_handle is not None:
            scope_handle.assert_current()
        call = confirm_record.get("operation_call")
        if type(call) is not dict:
            return self._manual_confirm_refusal(preview, "UNKNOWN", "MANUAL_ORDER_PREVIEW_PLAN_INVALID")
        source_reference = preview_record.get("source_reference")
        commit_guard = lambda: self._manual_preview_commit_guard(
            admission_commit_guard, source_reference, preview_record,
        )
        try:
            if confirm_record["operation"] == "SUBMIT":
                kwargs = dict(call)
                kwargs["admission_commit_guard"] = commit_guard
                kwargs["_preview_confirmation"] = {
                    "preview_id": preview["preview_id"],
                    "preview_digest": preview["preview_digest"],
                }
                receipt = self.submit_manual_order(**kwargs)
            elif confirm_record["operation"] == "CANCEL":
                receipt = self.cancel_order(
                    call["command_key"], call["order_id"],
                    cancellation_owner=cancellation_owner,
                    admission_commit_guard=commit_guard,
                    _preview_confirmation={
                        "preview_id": preview["preview_id"],
                        "preview_digest": preview["preview_digest"],
                    },
                )
            else:
                receipt = self.replace_order(
                    call["command_key"], call["order_id"], OrderTerms(**call["terms"]),
                    admission_commit_guard=commit_guard,
                    cancellation_owner=cancellation_owner,
                    _preview_confirmation={
                        "preview_id": preview["preview_id"],
                        "preview_digest": preview["preview_digest"],
                    },
                )
        except LedgerError as exc:
            refusal = self._manual_preview_error(
                confirm_record["operation"], getattr(exc, "code", str(exc)),
                account_id=preview["account_id"], ledger_version=self.ledger.snapshot().get("version"),
            )
            return self._manual_confirm_refusal(
                preview, refusal["status"], refusal["error_code"],
                account_id=preview["account_id"], ledger_version=self.ledger.snapshot().get("version"),
            )
        except Exception:
            return self._manual_confirm_refusal(
                preview, "UNKNOWN", "MANUAL_ORDER_PREVIEW_CONFIRM_UNKNOWN",
                account_id=preview["account_id"], ledger_version=self.ledger.snapshot().get("version"),
            )
        if type(receipt) is not dict or type(receipt.get("version")) is not int:
            return self._manual_confirm_refusal(
                preview, "UNKNOWN", "MANUAL_ORDER_PREVIEW_RECEIPT_INVALID",
                account_id=preview["account_id"], ledger_version=self.ledger.snapshot().get("version"),
            )
        status = {"SUBMIT": "ACCEPTED", "CANCEL": "CANCELLED", "REPLACE": "REPLACED"}[confirm_record["operation"]]
        return {
            "schema": self._MANUAL_CONFIRM_SCHEMA, "status": status,
            "preview_id": preview["preview_id"], "account_id": preview["account_id"],
            "ledger_version": receipt["version"], "operation": confirm_record["operation"],
            "operation_receipt": receipt,
        }

    def manual_order_plans(self, *, command_key=None):
        """Return integrity-checked standalone/manual acceptance plans."""
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            if command_key is None:
                rows = tuple(db.execute("SELECT key,input,plan FROM jobs ORDER BY rowid"))
            else:
                if type(command_key) is not str or not command_key:
                    raise LedgerError("MANUAL_ORDER_RECEIPT_NOT_FOUND")
                key = "manual-" + hashlib.sha256(command_key.encode()).hexdigest()
                rows = tuple(db.execute("SELECT key,input,plan FROM jobs WHERE key=?", (key,)))
        recovered = []
        explicit_fields = {
            "command_key", "instrument_id", "side", "quantity", "limit_price",
            "target_date", "policy_id", "calendar_id",
        }
        for key, raw_request, raw_plan in rows:
            if (not key.startswith("manual-")
                    or key.startswith((
                        "manual-price-", "manual-preview:", "manual-preview-confirm:",
                    ))):
                continue
            try:
                request, plan = json.loads(raw_request), json.loads(raw_plan)
            except (TypeError, json.JSONDecodeError):
                raise LedgerError("JOB_INTEGRITY_FAILURE") from None
            if type(request) is not dict or type(plan) is not dict:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            phase = "phase_id" in request
            phase_fields = explicit_fields | {"phase_id"}
            if phase and request.get("phase_id") not in {
                "OPEN_AUCTION", "CLOSE_AUCTION", "FIXED_PRICE_MATCH",
            }:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            request_fields = set(request)
            auto = request_fields == explicit_fields | {"pricing_mode"} or request_fields == phase_fields | {"pricing_mode"}
            explicit = request_fields == explicit_fields or request_fields == phase_fields
            if not (auto or explicit):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            command_key = request.get("command_key")
            if (
                not isinstance(command_key, str)
                or not command_key
                or key != "manual-" + hashlib.sha256(command_key.encode()).hexdigest()
                or request.get("side") not in {"BUY", "SELL"}
                or type(request.get("quantity")) is not int
                or request["quantity"] <= 0
                or not isinstance(request.get("instrument_id"), str)
                or not isinstance(request.get("target_date"), str)
                or not isinstance(request.get("policy_id"), str)
                or not isinstance(request.get("calendar_id"), str)
                or type(plan.get("expected_version")) is not int
                or plan["expected_version"] < 0
                or type(plan.get("terms")) is not dict
            ):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            if auto:
                valid_auto_plan = (
                    set(plan) == {"terms", "expected_version"}
                    if phase else (
                        set(plan) == {"terms", "expected_version", "pricing_basis"}
                        and type(plan.get("pricing_basis")) is dict
                    )
                )
                if (
                    request.get("limit_price") is not None
                    or request.get("pricing_mode") != self._MANUAL_AUTO_PRICING
                    or not valid_auto_plan
                ):
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
            elif (
                not isinstance(request.get("limit_price"), str)
                or not request["limit_price"]
                or set(plan) != {"terms", "expected_version"}
            ):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            try:
                terms = OrderTerms(**plan["terms"])
                if terms.persisted() != plan["terms"]:
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                if phase and (
                    terms.phase_id != request["phase_id"]
                    or terms.phase_order_contract_id is None
                ):
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                if (
                    terms.instrument_id != request["instrument_id"]
                    or terms.side != request["side"]
                    or terms.quantity != request["quantity"]
                    or terms.target_date != request["target_date"]
                    or terms.policy_id != request["policy_id"]
                    or terms.calendar_id != request["calendar_id"]
                    or terms.strategy_id != "MANUAL_PAPER_ORDER@1"
                    or terms.timing_policy_id not in {INTRADAY_MARKET_EVENT_TIMING, DAILY_NEXT_OPEN_TIMING}
                    or phase and terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING
                ):
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                if auto:
                    if phase:
                        if terms.phase_id != request["phase_id"] or money(terms.limit_price) <= 0:
                            raise LedgerError("JOB_INTEGRITY_FAILURE")
                    else:
                        basis = plan["pricing_basis"]
                        base_basis_fields = {
                            "schema", "quote", "protected_limit", "available_at",
                            "clock_lower", "clock_upper", "clock_origin",
                            "session_start", "session_end",
                        }
                        source_reference = basis.get("source_reference")
                        reference_valid = source_reference is None or (
                            type(source_reference) is dict
                            and set(source_reference) == {
                                "schema", "instrument_id", "target_date", "price", "event_time",
                                "source", "provider_id", "provider_type", "provider_binding_digest",
                                "raw_payload_sha256", "owner_generation", "source_rights_generation",
                                "clock_origin", "clock_lower", "clock_upper",
                            } | ({"valuation"} if terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING else set())
                            and source_reference.get("schema") == (
                                "AQN-PAPER-DAILY-QUOTE-REFERENCE/1"
                                if terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING
                                else "AQN-PAPER-OBSERVED-QUOTE-REFERENCE/1"
                            )
                            and source_reference.get("instrument_id") == request["instrument_id"]
                            and source_reference.get("target_date") == request["target_date"]
                            and source_reference.get("price") == basis.get("quote")
                            and source_reference.get("clock_origin") == basis.get("clock_origin")
                            and all(
                                type(source_reference.get(field)) is str and source_reference[field]
                                for field in ("provider_id", "provider_type", "clock_origin", "event_time", "clock_lower", "clock_upper")
                            )
                            and all(
                                type(source_reference.get(field)) is str
                                and re.fullmatch(r"[0-9a-f]{64}", source_reference[field]) is not None
                                for field in ("provider_binding_digest", "raw_payload_sha256")
                            )
                            and type(source_reference.get("owner_generation")) is int
                            and type(source_reference.get("source_rights_generation")) is int
                        )
                        if reference_valid and source_reference is not None and terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING:
                            from aq_next.data.paper_daily_price_reference import validate_daily_price_reference

                            validate_daily_price_reference(
                                source_reference, account_id=self.ledger.snapshot()["account_id"],
                                ledger_version=plan["expected_version"],
                                policy=self.ledger.policies[terms.policy_id],
                                trading_days=self.ledger.calendars[terms.calendar_id],
                                reading=ClockReading(
                                    instant(source_reference["clock_lower"]),
                                    instant(source_reference["clock_upper"]), source_reference["clock_origin"],
                                ),
                            )
                        if (
                            frozenset(basis) not in {
                                frozenset(base_basis_fields),
                                frozenset(base_basis_fields | {"source_reference"}),
                            }
                            or not reference_valid
                            or basis.get("schema") != self._MANUAL_AUTO_QUOTE_SCHEMA
                            or not isinstance(basis.get("clock_origin"), str)
                            or not basis["clock_origin"]
                            or terms.limit_price != basis.get("protected_limit")
                            or money(basis["protected_limit"])
                            != self._manual_protective_limit(
                                money(basis["quote"]), request["side"]
                            )
                            or instant(basis["available_at"]) != instant(basis["clock_upper"])
                            or instant(basis["clock_lower"]) > instant(basis["clock_upper"])
                            or not instant(basis["session_start"])
                            <= instant(basis["clock_lower"])
                            <= instant(basis["clock_upper"])
                            < instant(basis["session_end"])
                            or terms.market_session_start != basis["session_start"]
                            or terms.market_session_end != basis["session_end"]
                            or instant(terms.decision_at) != instant(basis["available_at"])
                            or instant(terms.knowledge_cutoff) != instant(basis["available_at"])
                            or instant(terms.expires_at) != (
                                instant(basis["session_end"]) if terms.timing_policy_id == DAILY_NEXT_OPEN_TIMING
                                else min(instant(basis["available_at"]) + timedelta(minutes=5),
                                         instant(basis["session_end"]))
                            )
                        ):
                            raise LedgerError("JOB_INTEGRITY_FAILURE")
                elif money(request["limit_price"]) != money(terms.limit_price):
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
            except (KeyError, TypeError, ValueError, LedgerError):
                raise LedgerError("JOB_INTEGRITY_FAILURE") from None
            recovered.append(
                {
                    "job_key": key,
                    "command_key": command_key,
                    "request": request,
                    "terms": plan["terms"],
                    "expected_version": plan["expected_version"],
                    "pricing_basis": plan.get("pricing_basis"),
                }
            )
        return tuple(recovered)

    def reconcile_manual_order(self, command_key):
        """Read an exact durable manual receipt without first accepting."""
        matches = [
            plan for plan in self.manual_order_plans(command_key=command_key)
            if plan["command_key"] == command_key
        ]
        if len(matches) != 1:
            raise LedgerError("MANUAL_ORDER_RECEIPT_NOT_FOUND")
        plan = matches[0]
        try:
            receipt = self._exact_order_receipt(plan["job_key"], plan["expected_version"], plan["terms"], "MANUAL_ORDER_RECEIPT_NOT_FOUND")
        except LedgerError as exc:
            if str(exc) == "VERSION_CONFLICT":
                raise LedgerError("MANUAL_ORDER_RECEIPT_NOT_FOUND") from None
            if str(exc) == "IDEMPOTENCY_CONFLICT":
                raise LedgerError("MANUAL_ORDER_RECEIPT_CONFLICT") from exc
            raise
        return {
            "receipt": receipt,
            "request": plan["request"],
            "expected_version": plan["expected_version"],
        }

    def reconcile_intent(
        self,
        intent: ResearchIntent,
        *,
        target_date,
        policy_id,
        calendar_id,
        expected_version=None,
        decision_at=None,
        knowledge_cutoff=None,
        replay_clock_contract_id=None,
        wall_valid_until=None,
        require_durable_order_receipt=False,
        preset_activation_binding=None,
        approved_policy_id=None,
    ):
        """Recover only an already committed exact intent result.

        This never creates a plan.  For an order plan it also refuses to call
        ``accept`` while the ledger is still at the plan's pre-commit version,
        so the operation can only replay a durable command receipt or fail.
        """
        key = "intent-" + hashlib.sha256((intent.task_id + ":" + intent.instrument_id).encode()).hexdigest()
        request = dict(intent=research_intent_payload(intent), target_date=target_date, policy_id=policy_id,
                       calendar_id=calendar_id, research_version=expected_version)
        if preset_activation_binding is not None:
            request["preset_activation_binding"] = _validated_preset_activation_binding(
                preset_activation_binding, task_key=intent.task_id,
            )
        if decision_at is not None or knowledge_cutoff is not None:
            request.update(decision_at=decision_at, knowledge_cutoff=knowledge_cutoff)
        if replay_clock_contract_id is not None:
            request.update(
                replay_clock_contract_id=replay_clock_contract_id,
                wall_valid_until=wall_valid_until,
            )
        stored = self._existing_plan_record(key)
        if stored is None:
            raise LedgerError("INTENT_RECEIPT_NOT_FOUND")
        stored_request, plan = stored
        if canonical(stored_request) != canonical(request):
            requested_approved = approved_policy_id or policy_id
            stored_approved = stored_request.get(
                "approved_policy_id", stored_request.get("policy_id"),
            )
            execution_fields = {
                "policy_id", "approved_policy_id", "daily_exit_binding_id",
            }
            stored_identity = {
                key: value for key, value in stored_request.items()
                if key not in execution_fields
            }
            requested_identity = {
                key: value for key, value in request.items()
                if key not in execution_fields
            }
            binding_id = stored_request.get("daily_exit_binding_id")
            if (canonical(stored_identity) != canonical(requested_identity)
                    or stored_approved != requested_approved
                    or type(binding_id) is not str
                    or re.fullmatch(r"daily-held-exit-binding-[0-9a-f]{64}", binding_id) is None
                    or stored_request.get("policy_id") == stored_approved):
                raise LedgerError("INTENT_IDEMPOTENCY_CONFLICT")
        binding_id = stored_request.get("daily_exit_binding_id")
        if binding_id is not None:
            expected_execution_binding = {
                "schema_id": "AQN-PAPER-AUTOMATIC-EXIT-BINDING/1",
                "approved_policy_id": stored_request.get("approved_policy_id"),
                "effective_policy_id": stored_request.get("policy_id"),
                "daily_exit_binding_id": binding_id,
            }
            if (plan.get("automatic_execution_binding") != expected_execution_binding
                    or type(plan.get("terms")) is not dict
                    or plan["terms"].get("policy_id") != stored_request.get("policy_id")
                    or plan["terms"].get("calendar_id") != stored_request.get("calendar_id")):
                raise LedgerError("DAILY_HELD_EXIT_VERSION_BINDING_INVALID")
        elif plan.get("automatic_execution_binding") is not None:
            raise LedgerError("INTENT_IDEMPOTENCY_CONFLICT")
        if plan.get("hold"):
            if require_durable_order_receipt:
                raise LedgerError("INTENT_RECEIPT_NOT_FOUND")
            return {"state": "HOLD", "reason": plan["reason"], "orders_created": 0}
        if plan.get("no_order"):
            if require_durable_order_receipt:
                raise LedgerError("INTENT_RECEIPT_NOT_FOUND")
            return self._v2_receipt(
                {"state": "NO_ORDER", "reason": plan["reason"], "orders_created": 0},
                plan,
            )
        receipt = self._exact_order_receipt(key, plan["expected_version"], plan["terms"], "INTENT_RECEIPT_NOT_FOUND")
        return self._v2_receipt(receipt, plan)

    def resume(self, control_key, *, resume_mutation_guard=None):
        plan = self._saved_plan("control:" + control_key, {"action": "resume"},
                                lambda: {"version": self.ledger.snapshot()["version"]})
        kwargs = ({"resume_mutation_guard": resume_mutation_guard}
                  if resume_mutation_guard is not None else {})
        return self.ledger.control(control_key, plan["version"], "resume", **kwargs)

    def confirm(self, command_key, order_id, event_evidence, *, _require_local_daily_status=False):
        if self.ledger.requires_phase_resolution(order_id):
            raise LedgerError("PHASE_RESOLUTION_REQUIRED")
        evidence = json.loads(canonical(event_evidence))
        # This invocation-only flag requires additional validation. It is
        # not part of the persisted request or the original receipt identity.
        status_check = ({"_require_local_daily_status": _require_local_daily_status}
                        if _require_local_daily_status is not False else {})
        request = {"order_id": order_id, "evidence": evidence}
        def verified(receipt):
            if receipt.get("timing_status") == "UNVERIFIED":
                raise LedgerError("COMMIT_TIME_UNCERTAIN")
            return receipt
        last_conflict = None
        for attempt in range(self._MAX_CONFIRM_REPLANS + 1):
            plan_key = "confirm:" + command_key if attempt == 0 else f"confirm:{command_key}:replan:{attempt}"
            plan = self._existing_plan(plan_key, request)
            if plan is None:
                if attempt == 0:
                    plan = self._saved_plan(
                        plan_key, request, lambda: {"version": self.ledger.snapshot()["version"]}
                    )
                elif last_conflict is not None and str(last_conflict) == "VERSION_CONFLICT":
                    snapshot = self.ledger.snapshot()
                    order = snapshot["orders"].get(order_id)
                    if not snapshot["tail_enabled"]:
                        raise LedgerError("TAIL_REVOKED")
                    if order is None or order["state"] in TERMINAL:
                        raise LedgerError("ORDER_NOT_PENDING")
                    plan = self._saved_plan(plan_key, request, lambda: {"version": snapshot["version"]})
                else:
                    if last_conflict is not None:
                        raise last_conflict
                    raise LedgerError("CONFIRM_PLAN_MISSING")
            try:
                return verified(
                    self.ledger.confirm(command_key, plan["version"], order_id, evidence, **status_check)
                )
            except LedgerError as exc:
                if str(exc) in {"VERSION_CONFLICT", "IDEMPOTENCY_CONFLICT"}:
                    last_conflict = exc
                    continue
                if self.ledger.snapshot()["version"] != plan["version"]:
                    try:
                        return verified(
                            self.ledger.confirm(command_key, plan["version"], order_id, evidence, **status_check)
                        )
                    except Exception:
                        raise exc
                raise
            except Exception as exc:
                if self.ledger.snapshot()["version"] != plan["version"]:
                    try:
                        return verified(
                            self.ledger.confirm(command_key, plan["version"], order_id, evidence, **status_check)
                        )
                    except Exception:
                        raise exc
                raise
        raise LedgerError("CONFIRM_RETRY_EXHAUSTED") from last_conflict

    def confirm_phase(self, command_key, order_id, resolution):
        """Send a typed /8 resolution directly to the original Ledger command.

        This path deliberately avoids the ordinary coordinator's saved-plan
        replanning loop. A retry only asks the Ledger for the same command
        receipt; it never creates another price plan or financial projection.
        """
        def verified(receipt):
            if receipt.get("timing_status") == "UNVERIFIED":
                raise LedgerError("COMMIT_TIME_UNCERTAIN")
            return receipt

        try:
            return verified(self.ledger.confirm_phase(
                command_key, resolution.ledger_version, order_id, resolution,
            ))
        except Exception as original:
            try:
                current_version = self.ledger.snapshot().get("version")
            except Exception:
                raise original
            if current_version != resolution.ledger_version:
                try:
                    return verified(self.ledger.confirm_phase(
                        command_key, resolution.ledger_version, order_id, resolution,
                    ))
                except Exception:
                    raise original
            raise

    def confirm_phase_order_v2(self, command_key, expected_version, order_id, resolution=None):
        """Commit a `/9` phase resolution directly through the original Ledger.

        This deliberately does not enter the ordinary saved-plan replan loop:
        a source event is bound to one exact Ledger version and command key.
        A new command requires its exact typed resolution. A receipt-first retry
        may pass ``None`` after restart or source revocation because the Ledger
        rebuilds the original request from its durable command and audit bytes.
        """
        if type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")

        if resolution is not None:
            from aq_next.data.paper_market_data import PhaseOrderResolutionV2
            from aq_next.data.paper_phase_evidence import (
                PhaseCounterChainObservation,
                QualifiedPhaseCounterChainCapability,
            )

            if (
                type(resolution) is PhaseOrderResolutionV2
                and resolution.evidence_request.required_volume_scope
                    == "FIXED_SESSION_CUMULATIVE_TOTAL_SHARE"
                and (
                    type(resolution.counter_chain_capability)
                        is not QualifiedPhaseCounterChainCapability
                    or type(resolution.counter_chain_observation)
                        is not PhaseCounterChainObservation
                )
            ):
                raise LedgerError("PAF_COUNTER_CHAIN_QUALIFICATION_UNAVAILABLE")

        try:
            receipt = self.ledger.confirm_phase_order_v2(
                command_key, expected_version, order_id, resolution,
            )
            if receipt.get("timing_status") == "UNVERIFIED":
                raise LedgerError("COMMIT_TIME_UNCERTAIN")
            return receipt
        except Exception as original:
            try:
                current_version = self.ledger.snapshot().get("version")
            except Exception:
                raise original
            if current_version != expected_version:
                try:
                    receipt = self.ledger.confirm_phase_order_v2(
                        command_key, expected_version, order_id, resolution,
                    )
                    if receipt.get("timing_status") == "UNVERIFIED":
                        raise LedgerError("COMMIT_TIME_UNCERTAIN")
                    return receipt
                except Exception:
                    raise original
            raise

    def confirm_phase_terminal_order_v2(
        self, command_key, expected_version, order_id, resolution=None,
    ):
        """Commit a cold `/13` terminal proof through the original Ledger CAS.

        The terminal request is independently bound to the already accepted
        order.  This method deliberately does not invoke the matcher/planner;
        it only forwards the exact typed proof or performs receipt-first replay.
        """
        if type(expected_version) is not int or expected_version < 0:
            raise LedgerError("PHASE_LEDGER_VERSION_CHANGED")
        try:
            receipt = self.ledger.confirm_phase_terminal_order_v2(
                command_key, expected_version, order_id, resolution,
            )
            if receipt.get("timing_status") == "UNVERIFIED":
                raise LedgerError("COMMIT_TIME_UNCERTAIN")
            return receipt
        except Exception as original:
            try:
                current_version = self.ledger.snapshot().get("version")
            except Exception:
                raise original
            if current_version != expected_version:
                try:
                    receipt = self.ledger.confirm_phase_terminal_order_v2(
                        command_key, expected_version, order_id, resolution,
                    )
                    if receipt.get("timing_status") == "UNVERIFIED":
                        raise LedgerError("COMMIT_TIME_UNCERTAIN")
                    return receipt
                except Exception:
                    raise original
            raise

    def expire_unfilled(self, command_key, order_id):
        """Submit the independent simulated-deadline terminal command."""
        request = {"action": "EXPIRE_UNFILLED", "order_id": order_id}
        last_conflict = None
        for attempt in range(self._MAX_CONFIRM_REPLANS + 1):
            plan_key = (
                "expire:" + command_key
                if attempt == 0
                else f"expire:{command_key}:replan:{attempt}"
            )
            plan = self._existing_plan(plan_key, request)
            if plan is None:
                # VERSION_CONFLICT means no ledger command exists for this
                # expected version and authorizes a fresh plan.  An
                # IDEMPOTENCY_CONFLICT means the command key *does* exist with
                # different command bytes; only a pre-existing, integrity-
                # checked next lineage entry may identify those bytes.  Never
                # manufacture another plan to make that conflict disappear.
                if attempt == 0 or (
                    last_conflict is not None
                    and str(last_conflict) == "VERSION_CONFLICT"
                ):
                    snapshot = self.ledger.snapshot()
                    order = snapshot["orders"].get(order_id)
                    if not snapshot["tail_enabled"]:
                        raise LedgerError("TAIL_REVOKED")
                    if order is None or order["state"] in TERMINAL:
                        raise LedgerError("ORDER_NOT_PENDING")
                    plan = self._saved_plan(
                        plan_key, request, lambda: {"version": snapshot["version"]}
                    )
                else:
                    if last_conflict is not None:
                        raise last_conflict
                    raise LedgerError("EXPIRY_PLAN_MISSING")
            try:
                return self.ledger.expire_unfilled(
                    command_key, plan["version"], order_id
                )
            except LedgerError as exc:
                if str(exc) in {"VERSION_CONFLICT", "IDEMPOTENCY_CONFLICT"}:
                    last_conflict = exc
                    continue
                raise
        raise LedgerError("EXPIRY_RETRY_EXHAUSTED") from last_conflict

    def expiration_plans(self):
        """Return complete, integrity-checked expiry replan lineages."""
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            rows = {
                key: (raw_request, raw_plan)
                for key, raw_request, raw_plan in db.execute(
                "SELECT key,input,plan FROM jobs ORDER BY rowid"
                )
            }
        expiry_rows = {}
        for key, (raw_request, raw_plan) in rows.items():
            if not key.startswith("expire:"):
                continue
            try:
                request, plan = json.loads(raw_request), json.loads(raw_plan)
            except (TypeError, json.JSONDecodeError):
                raise LedgerError("JOB_INTEGRITY_FAILURE") from None
            if type(request) is not dict or request.get("action") != "EXPIRE_UNFILLED":
                # ``expire:`` is a reserved jobs namespace.  Silently
                # omitting a differently shaped row could hide a broken or
                # substituted lineage from restart recovery.
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            if (
                set(request) != {"action", "order_id"}
                or not isinstance(request.get("order_id"), str)
                or not request["order_id"]
                or type(plan) is not dict
                or set(plan) != {"version"}
                or type(plan.get("version")) is not int
                or plan["version"] < 0
            ):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            expiry_rows[key] = (raw_request, request, plan)

        children: dict[str, list[tuple[int, str]]] = {}
        bases = set(expiry_rows)
        for key in tuple(expiry_rows):
            prefix, marker, raw_attempt = key.rpartition(":replan:")
            if marker and raw_attempt.isdigit() and prefix in expiry_rows:
                children.setdefault(prefix, []).append((int(raw_attempt), key))
                bases.discard(key)

        recovered = []
        assigned = set(bases)
        for base_key in sorted(bases):
            base_raw, request, base_plan = expiry_rows[base_key]
            lineage = [{"attempt": 0, "job_key": base_key, "version": base_plan["version"]}]
            replans = sorted(children.get(base_key, ()))
            if [attempt for attempt, _key in replans] != list(range(1, len(replans) + 1)):
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            if len(replans) > self._MAX_CONFIRM_REPLANS:
                raise LedgerError("JOB_INTEGRITY_FAILURE")
            previous_version = base_plan["version"]
            for attempt, key in replans:
                raw_request, child_request, child_plan = expiry_rows[key]
                if (
                    raw_request != base_raw
                    or child_request != request
                    or child_plan["version"] <= previous_version
                ):
                    raise LedgerError("JOB_INTEGRITY_FAILURE")
                lineage.append(
                    {"attempt": attempt, "job_key": key, "version": child_plan["version"]}
                )
                previous_version = child_plan["version"]
                assigned.add(key)
            recovered.append(
                {
                    "command_key": base_key[len("expire:"):],
                    "order_id": request["order_id"],
                    "version": lineage[-1]["version"],
                    "lineage": tuple(lineage),
                }
            )
        if assigned != set(expiry_rows):
            # A replan without its exact base is not authority to replay a
            # financial command, even though the generic jobs chain is intact.
            raise LedgerError("JOB_INTEGRITY_FAILURE")
        return tuple(recovered)

    def reconcile_expiration(self, command_key, order_id):
        """Replay only the exact durable command identified by its full lineage."""
        matches = [
            item for item in self.expiration_plans()
            if item["command_key"] == command_key and item["order_id"] == order_id
        ]
        if len(matches) != 1:
            raise LedgerError("EXPIRATION_RECEIPT_NOT_FOUND")
        lineage = matches[0]["lineage"]
        current_version = self.ledger.snapshot()["version"]
        saw_idempotency_conflict = False
        for plan in reversed(lineage):
            # Calling with the current version and no prior receipt would
            # create the command during recovery.  Reconciliation is read-only
            # with respect to business state, so never make that call.
            if current_version == plan["version"]:
                continue
            try:
                receipt = self.ledger.expire_unfilled(
                    command_key, plan["version"], order_id
                )
            except LedgerError as exc:
                if str(exc) == "IDEMPOTENCY_CONFLICT":
                    # A durable command exists under this ledger key, but its
                    # canonical input does not match any integrity-checked
                    # expiry plan.  That is an unresolved authority conflict,
                    # never evidence that the expiry was absent.
                    saw_idempotency_conflict = True
                    continue
                if str(exc) == "VERSION_CONFLICT":
                    # No command exists for this key/version.  A saved plan
                    # can legitimately remain after an early deadline check;
                    # later, fully anchored ledger commands then make its
                    # expected version stale without creating an expiry.
                    continue
                raise
            return {
                "receipt": receipt,
                "executed_version": plan["version"],
                "lineage": lineage,
            }
        if saw_idempotency_conflict:
            raise LedgerError("EXPIRATION_LINEAGE_UNRESOLVED")
        raise LedgerError("EXPIRATION_RECEIPT_NOT_FOUND")

    def _enforce_risk_gate(self, source, instrument_id, side, quantity, limit_price, *, round_key=None, context=None):
        """T07a: run the optional pre-trade gate; raise LedgerError on refusal.

        Rejections happen before any durable ledger command, so the ledger is
        left exactly as it was.  ``quantity``/``limit_price`` come from the
        shaped plan (or the stored order for REPLACE/CANCEL) and may be None
        when a caller cannot know them yet; the gate decides how strict to be.
        """
        if self.risk_gate is None:
            if getattr(self, "risk_gate_required", False) and source != "CANCEL":
                raise LedgerError("RISK_GATE_NOT_READY")
            return {"allowed": True}
        decision = self.risk_gate.evaluate({
            "instrument_id": instrument_id,
            "side": side,
            "quantity": quantity,
            "limit_price": limit_price,
            "round_key": round_key,
            "source": source,
        }, context)
        if not decision.get("allowed"):
            error = LedgerError(decision.get("code") or "RISK_REJECTED")
            if isinstance(context, Mapping) and isinstance(context.get("risk_request"), dict):
                error.risk_refusal = dict(decision, phase="INITIAL_ADMISSION")
                error.risk_request = context["risk_request"]
            raise error
        return decision

    def _exact_order_receipt(self, key, version, terms, absent_code):
        proof = self.ledger.command_receipt(key)
        if proof["status"] == "ABSENT":
            raise LedgerError(absent_code)
        payload = dict(proof["request"]["payload"])
        payload.pop("risk_admission", None)
        if payload != {"action": "ACCEPT", "terms": terms} or proof["request"]["expected_version"] != version:
            raise LedgerError("IDEMPOTENCY_CONFLICT")
        if proof["status"] in {"PENDING", "UNVERIFIED"}:
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        return proof["result"]

    def _prepare_risk_admission(self, key, version, terms, *, source, round_key=None,
                                valuation=None, conclusion_at=None, exclude_order_id=None):
        """Exact receipts precede current prechecks; jobs retain immutable replay bytes."""
        action = "REPLACE" if exclude_order_id else "ACCEPT"
        payload = dict(action=action, terms=terms)
        if exclude_order_id:
            payload["order_id"] = exclude_order_id
        proof = self.ledger.command_receipt(key)
        if proof["status"] != "ABSENT":
            stored = proof["request"]
            stored_payload = dict(stored["payload"])
            bound = stored_payload.pop("risk_admission", None)
            if stored_payload != payload or stored["expected_version"] != version:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            if proof["status"] in {"PENDING", "UNVERIFIED"}:
                raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
            return RoundQuotaAdmission.from_payload(bound) if bound is not None else None
        if self.risk_gate is None:
            if getattr(self, "risk_gate_required", False):
                raise LedgerError("RISK_GATE_NOT_READY")
            return None
        risk_request = dict(payload=payload, expected_version=version, source=source, round_key=round_key)
        phase_valuation = None
        risk_valuation = valuation
        if isinstance(valuation, dict) and valuation.get("schema") == "AQN-PAPER-PHASE-VALUATION/1":
            from aq_next.data.paper_phase_valuation import validate_issued_valuation
            phase_valuation = self._phase_valuation_results.get(valuation.get("digest"))
            reading = self.ledger.clock.commit_reading()
            validate_issued_valuation(phase_valuation, reading, valuation=valuation)
        elif isinstance(valuation, dict) and valuation.get("schema") == "AQN-PAPER-CLOSE-AUCTION-VALUATION/1":
            # Resolve the exact capability from this Coordinator's issued map
            # and revalidate it through its original Registry at this reading.
            # A schema-shaped dict alone must never reach the risk projection.
            bound = self._close_auction_valuation_results.get(valuation.get("digest"))
            if type(bound) is not tuple or len(bound) != 2:
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
            resolution, prepared = bound
            reading = self.ledger.clock.commit_reading()
            current_close_valuation = self._bound_close_auction_valuation(
                resolution, prepared, reading,
            )
            if canonical(current_close_valuation) != canonical(valuation):
                raise LedgerError("CLOSE_AUCTION_VALUATION_BINDING_MISMATCH")
            # RiskOrderContext currently consumes the generic display-mark
            # schema, so project only the verified RAW source prices and
            # source event times for its arithmetic. The durable plan retains
            # the original typed CLOSE resolution for final owner revalidation.
            try:
                risk_marks = []
                for row in valuation["marks"]:
                    if type(row) is not dict:
                        raise ValueError
                    risk_marks.append({
                        "instrument_id": row["instrument_id"],
                        "price": row["price"],
                        "price_basis": row["price_basis"],
                        "event_time": row["source_as_of"],
                        "provider_id": valuation["provider_id"],
                        "raw_row_digest": row["raw_row_digest"],
                    })
                risk_valuation = {
                    "schema": "AQN-PAPER-VALUATION-MARKS/1",
                    "account_id": valuation["account_id"],
                    "ledger_version": valuation["ledger_version"],
                    "instrument_ids": list(valuation["instrument_ids"]),
                    "target_date": valuation["target_date"],
                    "clock_origin": valuation["clock_origin"],
                    "provider_id": valuation["provider_id"],
                    "marks": risk_marks,
                }
                risk_valuation["digest"] = hashlib.sha256(
                    canonical(risk_valuation).encode("utf-8")
                ).hexdigest()
            except Exception as exc:
                raise LedgerError("CLOSE_AUCTION_VALUATION_RISK_PROJECTION_INVALID") from exc
        context = dict(terms=terms, expected_version=version, valuation=risk_valuation,
                       phase_valuation=phase_valuation,
                       conclusion_at=conclusion_at, exclude_order_id=exclude_order_id,
                       risk_request=dict(risk_request, command_key=key))
        def evaluate():
            return self._enforce_risk_gate(source, terms["instrument_id"], terms["side"], terms["quantity"],
                                           terms.get("limit_price"), round_key=round_key, context=context)
        plan_key = "risk-admission:" + key + ":" + str(version)
        saved = self._existing_plan(plan_key, risk_request)
        if saved is None:
            saved = self._saved_plan(plan_key, risk_request, evaluate)
        else:
            evaluate()
        bound = saved.get("risk_admission")
        if bound is None:
            if getattr(self, "risk_gate_required", False):
                raise LedgerError("RISK_CHECK_REQUIRED")
            return None
        admission = RoundQuotaAdmission.from_payload(bound)
        version_reader = getattr(self.risk_gate, "policy_version", None)
        if callable(version_reader):
            try:
                current_version = version_reader()
            except Exception as exc:
                raise LedgerError("RISK_GATE_NOT_READY") from exc
            if type(current_version) is not int or current_version < 1:
                raise LedgerError("RISK_GATE_NOT_READY")
            if current_version != admission.risk_policy_version:
                raise LedgerError("RISK_POLICY_VERSION_CONFLICT")
        binder = getattr(self.risk_gate, "bind_admission_inputs", None)
        if callable(binder):
            binder(admission, saved.get("risk_inputs"), source)
        return admission

    def _order_lifecycle(self, command_key, request, apply, *, before_apply=None,
                         prepare_apply=None, admission_commit_guard=None):
        """Run one cancel/replace command with the confirm replan discipline.

        The ledger decides whether the order is still cancellable (pending,
        before freeze, tail enabled).  Only a genuine ``VERSION_CONFLICT`` is
        retried with a fresh plan, so a concurrent acceptance or control cannot
        make a legitimate cancellation fail spuriously.  A reused command key
        with different input is a permanent conflict and is never retried.
        """
        last_conflict = None
        for attempt in range(self._MAX_CONFIRM_REPLANS + 1):
            plan_key = command_key if attempt == 0 else f"{command_key}:replan:{attempt}"
            plan = self._existing_plan(plan_key, request)
            if plan is None:
                if attempt == 0:
                    plan = self._saved_plan(
                        plan_key, request, lambda: {"version": self.ledger.snapshot()["version"]}
                    )
                elif last_conflict is not None:
                    snapshot = self.ledger.snapshot()
                    if not snapshot["tail_enabled"]:
                        raise LedgerError("TAIL_REVOKED")
                    order = snapshot["orders"].get(request["order_id"])
                    if order is None or order["state"] in TERMINAL:
                        raise LedgerError("ORDER_NOT_PENDING")
                    plan = self._saved_plan(plan_key, request, lambda: {"version": snapshot["version"]})
                else:
                    raise LedgerError("ORDER_PLAN_MISSING")
            try:
                valuation = self._risk_valuation(command_key, request["terms"], plan["version"]) if request["action"] == "REPLACE" else None
                with self._admission_scope(admission_commit_guard):
                    if request["action"] == "REPLACE":
                        self._assert_emergency_stop_clear()
                    if before_apply is not None:
                        current = self.ledger.snapshot()
                        # A later version may contain this exact durable receipt.
                        # Let ledger idempotency return it without rechecking the
                        # original quantity against today's changed position.
                        if current.get("version") == plan.get("version"):
                            before_apply(current)
                    if request["action"] == "REPLACE":
                        if prepare_apply is not None:
                            prepare_apply(command_key, plan["version"])
                        state = self.ledger.snapshot()
                        old = state["orders"].get(request["order_id"], {})
                        admission = self._prepare_risk_admission(
                            command_key, plan["version"], request["terms"], source="REPLACE",
                            round_key=(order_round_binding(old) or {}).get("round_key"),
                            valuation=valuation, conclusion_at=request["terms"].get("decision_at"), exclude_order_id=request["order_id"],
                        )
                        if admission is not None:
                            return apply(command_key, plan["version"], risk_admission=admission)
                    elif self.risk_gate is not None:
                        old = self.ledger.snapshot()["orders"].get(request["order_id"])
                        if old:
                            t = old["terms"]
                            try:
                                phase_cancel = _phase_v2_order(OrderTerms(**t))
                            except (TypeError, ValueError):
                                raise LedgerError("ORDER_TERMS_INVALID") from None
                            # `/12` is a bounded local reduction capability.
                            # It is revalidated by the original Ledger CAS and
                            # remains usable after MODEL/DATA readiness changes.
                            if not phase_cancel:
                                self._enforce_risk_gate(
                                    "CANCEL", t["instrument_id"], t["side"],
                                    t["quantity"], t.get("limit_price"),
                                )
                    return apply(command_key, plan["version"])

            except LedgerError as exc:
                if str(exc) == "VERSION_CONFLICT":
                    last_conflict = exc
                    continue
                raise
        raise LedgerError("ORDER_RETRY_EXHAUSTED") from last_conflict

    def order_lifecycle_plans(self):
        """Read original cancel/replace plans without applying a first command."""
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            plans = []
            for key, raw in db.execute("SELECT key,input FROM jobs ORDER BY rowid"):
                request = json.loads(raw)
                if type(request) is dict and request.get("action") in {"CANCEL", "REPLACE"}:
                    plans.append(dict(command_key=key, request=request))
            return tuple(plans)

    def record_round_attribution(self, command_key, expected_version, proof, *, before_state_hash):
        from aq_next.execution.round_attribution import validate_round_proof
        proof = validate_round_proof(proof)
        request = {"action": "RECORD_ROUND_ATTRIBUTION", "proof": proof, "before_state_hash": before_state_hash}
        plan = self._saved_plan("round-attribution:" + command_key, request, lambda: {"version": expected_version})
        if plan != {"version": expected_version}:
            raise LedgerError("ROUND_ATTRIBUTION_PLAN_INVALID")
        return self.ledger.record_round_attribution(command_key, expected_version, proof, before_state_hash=before_state_hash)

    def reconcile_round_attribution(self, command_key):
        """Prove an existing maintenance receipt, never submit or create a plan."""
        from aq_next.execution.round_attribution import validate_round_proof
        proof = self.ledger.command_receipt(command_key)
        if proof["status"] == "ABSENT":
            raise LedgerError("ROUND_ATTRIBUTION_NOT_COMMITTED")
        if proof["status"] != "COMMITTED":
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        payload, expected = proof["request"]["payload"], proof["request"]["expected_version"]
        if (set(payload) != {"action", "proof", "before_state_hash"}
                or payload["action"] != "RECORD_ROUND_ATTRIBUTION" or type(expected) is not int):
            raise LedgerError("ROUND_ATTRIBUTION_RECEIPT_INVALID")
        source = validate_round_proof(payload["proof"])
        plan = self._existing_plan("round-attribution:" + command_key, payload)
        if (plan != {"version": expected} or proof["result"] != self.ledger._attribution_receipt(source, expected + 1)):
            raise LedgerError("ROUND_ATTRIBUTION_RECEIPT_INVALID")
        rows = self.ledger.event_facts(command_key=command_key)["rows"]
        matches = [row for row in rows if row["body"]["action"] == "RECORD_ROUND_ATTRIBUTION"
                   and row["body"]["details"]["command"]["key"] == command_key]
        if len(matches) != 1 or matches[0]["body"]["version"] != expected + 1:
            raise LedgerError("ROUND_ATTRIBUTION_RECEIPT_INVALID")
        return {"proof": source, "expected_version": expected, "receipt": proof["result"],
                "before_state_hash": payload["before_state_hash"], "ledger_state_hash": matches[0]["body"]["state_hash"]}

    def _cancel_one(self, command_key, expected_version, order_id, *, cancellation_owner=None,
                    action_kind="CANCEL", market_cursor=None):
        """Cancel one order; `/12` authority is issued only for a new `/9` command."""
        order = self.ledger.snapshot().get("orders", {}).get(order_id)
        terms = None
        if type(order) is dict and type(order.get("terms")) is dict:
            try:
                terms = OrderTerms(**order["terms"])
            except (TypeError, ValueError):
                raise LedgerError("ORDER_TERMS_INVALID") from None
        cursor = self._replay_cancel_cursor(terms, market_cursor)
        if terms is None or not _phase_v2_order(terms):
            if action_kind != "CANCEL":
                raise LedgerError("PAPER_ORDER_CANCELLATION_ACTION_INVALID")
            return self.ledger.cancel(
                command_key, expected_version, order_id, market_cursor=cursor,
            )
        if cancellation_owner is None:
            return self.ledger.cancel(
                command_key, expected_version, order_id, market_cursor=cursor,
            )
        try:
            resolution = cancellation_owner.issue_paper_order_cancellation(
                command_key=command_key,
                order_id=order_id,
                expected_version=expected_version,
                action_kind=action_kind,
            )
        except Exception as exc:
            code = getattr(exc, "code", None)
            raise LedgerError(
                code if type(code) is str else "PAPER_ORDER_CANCELLATION_NOT_READY"
            ) from exc
        if getattr(resolution, "status", None) != "QUALIFIED":
            raise LedgerError(getattr(resolution, "code", None) or "PAPER_ORDER_CANCELLATION_NOT_READY")
        return self.ledger.cancel(
            command_key,
            expected_version,
            order_id,
            cancellation_owner=cancellation_owner,
            cancellation_resolution=resolution,
        )


    def _replay_cancel_cursor(self, terms, explicit):
        from aq_next.execution.daily_replay_time import cancel_market_cursor
        contract = None if terms is None else getattr(terms, "replay_clock_contract_id", None)
        return cancel_market_cursor(
            contract, explicit=explicit,
            bound=getattr(self, "_daily_replay_market_cursor", None),
        )

    def _control_cancel_plan_lineage(self, command_key, order_id):
        """Read the durable per-order plans used by an ordinary stop retry."""
        base_key = "cancel:" + command_key
        child_prefix = base_key + ":replan:"
        request = canonical({"order_id": order_id})
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            rows = db.execute(
                "SELECT key,input,plan FROM jobs WHERE key=? OR substr(key,1,?)=? ORDER BY rowid",
                (base_key, len(child_prefix), child_prefix),
            ).fetchall()

        plans = {}
        for key, raw_request, raw_plan in rows:
            if key == base_key:
                attempt = 0
            elif key.startswith(child_prefix):
                suffix = key[len(child_prefix):]
                if re.fullmatch(r"[1-9][0-9]*", suffix) is None:
                    raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
                attempt = int(suffix)
            else:
                raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
            try:
                plan = json.loads(raw_plan)
            except (TypeError, json.JSONDecodeError):
                raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID") from None
            if (
                raw_request != request
                or type(plan) is not dict
                or set(plan) != {"version"}
                or type(plan.get("version")) is not int
                or plan["version"] < 0
                or attempt in plans
            ):
                raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
            plans[attempt] = plan["version"]

        if sorted(plans) != list(range(len(plans))):
            raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
        lineage = tuple((attempt, plans[attempt]) for attempt in range(len(plans)))
        if any(
            lineage[index][1] >= lineage[index + 1][1]
            for index in range(len(lineage) - 1)
        ):
            raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
        return lineage

    def _cancel_stopped_order(self, control_key, order_id, *, cancellation_owner=None):
        """Resume one stop cancellation with a fresh durable version plan if needed."""
        command_key = control_key + ":" + order_id
        request = {"order_id": order_id}
        last_conflict = None
        for _attempt in range(self._MAX_CONFIRM_REPLANS + 1):
            prior = self.ledger.command_receipt(command_key)
            if prior.get("status") != "ABSENT":
                stored_request = prior.get("request")
                payload = stored_request.get("payload") if type(stored_request) is dict else None
                expected = stored_request.get("expected_version") if type(stored_request) is dict else None
                result = prior.get("result")
                if prior.get("status") != "COMMITTED":
                    raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
                if (
                    payload != {"action": "CANCEL", "order_id": order_id}
                    or type(expected) is not int
                    or expected < 0
                    or type(result) is not dict
                    or result.get("order_id") != order_id
                    or result.get("state") != "CANCELLED"
                    or result.get("version") != expected + 1
                    or (result.get("must_commit_before")
                        and result.get("timing_status") != "VERIFIED")
                ):
                    raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
                lineage = self._control_cancel_plan_lineage(command_key, order_id)
                if sum(version == expected for _attempt, version in lineage) != 1:
                    raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
                return result

            snapshot = self.ledger.snapshot()
            version = snapshot.get("version")
            if type(version) is not int or version < 0:
                raise LedgerError("LEDGER_STATE_INVALID")
            lineage = self._control_cancel_plan_lineage(command_key, order_id)
            if lineage and lineage[-1][1] > version:
                raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
            planned = next(
                (planned_version for _attempt, planned_version in lineage
                 if planned_version == version),
                None,
            )
            if planned is None:
                attempt = len(lineage)
                plan_key = (
                    "cancel:" + command_key
                    if attempt == 0
                    else f"cancel:{command_key}:replan:{attempt}"
                )
                plan = self._saved_plan(
                    plan_key,
                    request,
                    lambda: {"version": version},
                )
                if (
                    type(plan) is not dict
                    or set(plan) != {"version"}
                    or type(plan.get("version")) is not int
                    or plan["version"] < 0
                ):
                    raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
                planned = plan["version"]

            try:
                return self._cancel_one(
                    command_key,
                    planned,
                    order_id,
                    cancellation_owner=cancellation_owner,
                )
            except LedgerError as exc:
                if str(exc) != "VERSION_CONFLICT":
                    raise
                last_conflict = exc
        raise LedgerError("ORDER_RETRY_EXHAUSTED") from last_conflict

    def reconcile_order_lifecycle(self, command_key):
        """Prove an exact existing lifecycle receipt and its original jobs plan.

        A retry plan is not permission to cancel/replace during recovery. Only
        the already committed Ledger command supplies the executed version.
        """
        proof = self.ledger.command_receipt(command_key)
        if proof["status"] == "ABSENT":
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_NOT_FOUND")
        if proof["status"] != "COMMITTED":
            raise LedgerError("RECOVERY_TIMING_UNVERIFIED")
        payload = dict(proof["request"]["payload"])
        action = payload.get("action")
        admission = payload.pop("risk_admission", None) if action == "REPLACE" else None
        cancellation_projection = payload.pop("paper_order_cancellation_v1", None)
        fields = {"action", "order_id"} | ({"terms"} if action == "REPLACE" else set())
        expected = proof["request"]["expected_version"]
        receipt = proof["result"]
        if (action not in {"CANCEL", "REPLACE"} or set(payload) != fields
                or type(payload.get("order_id")) is not str or not payload["order_id"]
                or type(expected) is not int or expected < 0
                or type(receipt) is not dict or type(receipt.get("version")) is not int
                or receipt["version"] != expected + 1
                or receipt.get("state") != ("CANCELLED" if action == "CANCEL" else "ACCEPTED")
                or receipt.get("must_commit_before") and receipt.get("timing_status") != "VERIFIED"):
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        original_state = self.ledger.snapshot()
        original_order = original_state.get("orders", {}).get(payload["order_id"])
        if type(original_order) is not dict:
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        phase_order = False
        try:
            phase_order = _phase_v2_order(OrderTerms(**original_order["terms"]))
        except (KeyError, TypeError, ValueError):
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID") from None
        result_cancellation = receipt.get("paper_order_cancellation_v1")
        if phase_order:
            if (
                type(cancellation_projection) is not dict
                or set(cancellation_projection) != {"schema_id", "request_digest", "context_digest"}
                or cancellation_projection.get("schema_id") != "AQN-PAPER-ORDER-CANCELLATION-RECEIPT/1"
                or any(type(cancellation_projection.get(key)) is not str
                       or re.fullmatch(r"[0-9a-f]{64}", cancellation_projection[key]) is None
                       for key in ("request_digest", "context_digest"))
                or result_cancellation != cancellation_projection
                or receipt.get("cancellation_semantics") != "LOCAL_PAPER_ONLY"
            ):
                raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        elif cancellation_projection is not None or result_cancellation is not None:
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        keys = [command_key] + [f"{command_key}:replan:{index}"
                                for index in range(1, self._MAX_CONFIRM_REPLANS + 1)]
        with self._read_db() as db:
            db.execute("BEGIN")
            self._verify(db)
            rows = db.execute("SELECT key,input,plan FROM jobs WHERE key IN (" +
                              ",".join("?" for _ in keys) + ")", keys).fetchall()
            matched = 0
            for key, raw, encoded in rows:
                plan = json.loads(encoded)
                if (raw != canonical(payload) or type(plan) is not dict or set(plan) != {"version"}
                        or type(plan["version"]) is not int or plan["version"] < 0):
                    raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
                matched += plan["version"] == expected
            if command_key not in {row[0] for row in rows} or matched != 1:
                raise LedgerError("ORDER_LIFECYCLE_PLAN_INVALID")
        state = self.ledger.snapshot()
        original = state["orders"].get(payload["order_id"])
        if original is None:
            raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        if action == "CANCEL":
            if receipt.get("order_id") != payload["order_id"]:
                raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
        else:
            replacement_id = "O-" + hashlib.sha256(command_key.encode()).hexdigest()[:24]
            replacement = state["orders"].get(replacement_id)
            try:
                terms = OrderTerms(**payload["terms"]).persisted()
                if (receipt.get("order_id") != replacement_id or replacement is None
                        or terms != payload["terms"] or replacement["terms"] != terms
                        or replacement.get("risk_admission") != admission):
                    raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID")
                if admission is not None:
                    RoundQuotaAdmission.from_payload(admission)
            except (TypeError, ValueError) as exc:
                raise LedgerError("ORDER_LIFECYCLE_RECEIPT_INVALID") from exc
        return dict(receipt=receipt, request=payload, expected_version=expected)

    def cancel_order(
        self, command_key, order_id, *, cancellation_owner=None,
        admission_commit_guard=None, _preview_confirmation=None,
        market_cursor=None,
    ):
        prior = self.ledger.command_receipt(command_key)
        if prior.get("status") != "ABSENT":
            proof = self.reconcile_order_lifecycle(command_key)
            if proof.get("request") != {"action": "CANCEL", "order_id": order_id}:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            return proof["receipt"]
        self._require_manual_preview_confirmation(command_key, _preview_confirmation)
        request = {"action": "CANCEL", "order_id": order_id}
        return self._order_lifecycle(
            command_key, request,
            lambda key, version: self._cancel_one(
                key, version, order_id, cancellation_owner=cancellation_owner,
                market_cursor=market_cursor,
            ),
            admission_commit_guard=admission_commit_guard,
        )

    def replace_order(
        self, command_key, order_id, terms, *, admission_commit_guard=None,
        cancellation_owner=None, phase_selection=None, _preview_confirmation=None,
    ):
        if type(terms) is not OrderTerms:
            raise LedgerError("ORDER_TERMS_INVALID")
        request = {"action": "REPLACE", "order_id": order_id, "terms": terms.persisted()}
        prior = self.ledger.command_receipt(command_key)
        if prior.get("status") != "ABSENT":
            proof = self.reconcile_order_lifecycle(command_key)
            if proof.get("request") != request:
                raise LedgerError("IDEMPOTENCY_CONFLICT")
            return proof["receipt"]
        self._assert_emergency_stop_clear()
        self._require_manual_preview_confirmation(command_key, _preview_confirmation)
        prepared_replacements = {}
        def validate_replacement(state):
            policy = self.ledger.policies.get(terms.policy_id)
            quantity_rule = None
            if isinstance(policy, PaperDefaultPolicy):
                self._require_current_partial_source(policy)
                quantity_rule = policy.exchange_quantity_rule_for(
                    terms.instrument_id, terms.target_date
                )
                policy.validate_quantity(
                    instrument_id=terms.instrument_id, side=terms.side,
                    quantity=terms.quantity, target_date=terms.target_date,
                )
            if not _phase_v2_order(terms):
                self._require_partial_bar_window(
                    policy, self.ledger.clock(), terms.expires_at,
                )
            if terms.side == "SELL" and (self._strict_sell_lots or quantity_rule is not None):
                self._validate_sell_lot_quantity(
                    state, instrument_id=terms.instrument_id,
                    quantity=terms.quantity, target_date=terms.target_date,
                    exclude_order_id=order_id,
                    canonical_identity=(
                        isinstance(policy, PaperDefaultPolicy)
                        and policy.partial_fill_policy_id is not None
                    ),
                )
        def prepare_replace(key, version):
            state = self.ledger.snapshot()
            old = state.get("orders", {}).get(order_id)
            old_phase = False
            if type(old) is dict:
                try:
                    old_phase = _phase_v2_order(OrderTerms(**old["terms"]))
                except (KeyError, TypeError, ValueError):
                    raise LedgerError("ORDER_TERMS_INVALID") from None
            cancellation_resolution = None
            if old_phase:
                if cancellation_owner is None:
                    raise LedgerError("PHASE_CANCELLATION_AUTHORITY_NOT_QUALIFIED")
                if not _phase_v2_order(terms):
                    raise LedgerError("PHASE_SELECTION_TERMS_MISMATCH")
                try:
                    cancellation_resolution = cancellation_owner.issue_paper_order_cancellation(
                        command_key=key,
                        order_id=order_id,
                        expected_version=version,
                        action_kind="REPLACE_OLD",
                    )
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    raise LedgerError(
                        code if type(code) is str else "PAPER_ORDER_CANCELLATION_NOT_READY"
                    ) from exc
                if getattr(cancellation_resolution, "status", None) != "QUALIFIED":
                    raise LedgerError(
                        getattr(cancellation_resolution, "code", None)
                        or "PAPER_ORDER_CANCELLATION_NOT_READY"
                    )
                if phase_selection is not None:
                    # The canonical normal entry derives the new selection;
                    # a caller cannot substitute a prepared public DTO.
                    raise LedgerError("PHASE_SELECTION_BINDING_MISMATCH")
                from aq_next.data.paper_phase_evidence import (
                    AUTO_PHASE_ROUTE_POLICY_ID, MANUAL_PHASE_ROUTE_POLICY_ID,
                )
                from aq_next.persistence.ledger import _validate_phase_selection_receipt_projection
                origin = _validate_phase_selection_receipt_projection(old.get("phase_selection_v1"))
                action_kind = {
                    MANUAL_PHASE_ROUTE_POLICY_ID: "MANUAL",
                    AUTO_PHASE_ROUTE_POLICY_ID: "AUTOMATIC",
                }[origin["selection_policy_id"]]
                policy = self.ledger.policies.get(terms.policy_id)
                if policy is None:
                    raise LedgerError("POLICY_UNAVAILABLE")
                manifest = policy.manifest()
                _, prepared, _ = self._prepare_phase_order_context(
                    command_key=key, snapshot=state, policy_manifest=manifest,
                    instrument_id=terms.instrument_id, target_date=terms.target_date,
                    phase_id=terms.phase_id,
                    order_kind="CLOSING_PRICE" if terms.phase_id == "FIXED_PRICE_MATCH" else "LIMIT",
                    action_kind=action_kind,
                )
                prepared_replacements[version] = (cancellation_resolution, prepared, manifest, action_kind)
            elif _phase_v2_order(terms):
                raise LedgerError("PHASE_SELECTION_RISK_BINDING_NOT_READY")

        def apply_replace(key, version, **kwargs):
            prepared = prepared_replacements.pop(version, None)
            if prepared is None:
                return self.ledger.replace(key, version, order_id, terms, **kwargs)
            cancellation_resolution, prepared_context, manifest, action_kind = prepared
            selection = self._issue_phase_order_selection(
                command_key=key, expected_version=version, terms=terms,
                policy_manifest=manifest, action_kind=action_kind,
                risk_admission=kwargs.get("risk_admission"), prepared_context=prepared_context,
                ledger_action="REPLACE", replaced_order_id=order_id,
                cancellation_resolution=cancellation_resolution,
            )
            return self.ledger.replace(
                key, version, order_id, terms,
                cancellation_owner=cancellation_owner,
                cancellation_resolution=cancellation_resolution,
                phase_selection=selection,
                **kwargs,
            )

        return self._order_lifecycle(
            command_key, request,
            apply_replace,
            before_apply=validate_replacement,
            prepare_apply=prepare_replace,
            admission_commit_guard=admission_commit_guard,
        )

    def stop(self, control_key, *, action="stop", cancel_pending=True,
             cancellation_owner=None):
        if action not in {"stop", "pause"}:
            raise LedgerError("INVALID_STOP_ACTION")
        if type(cancel_pending) is not bool:
            raise LedgerError("INVALID_CANCEL_PENDING")
        def make_control():
            snapshot = self.ledger.snapshot()
            return {"version": snapshot["version"], "orders": [key for key, order in snapshot["orders"].items() if order["state"] not in TERMINAL]}
        plan = self._saved_plan("control:" + control_key, {"action": action}, make_control)
        control = self.ledger.control(control_key, plan["version"], action)
        outcomes = []
        # Control success does not imply all old orders were cancelled. Each has
        # its own deadline, current version, tail capability and atomic outcome.
        for order_id in (plan["orders"] if cancel_pending else ()):
            try:
                outcomes.append(self._cancel_stopped_order(
                    control_key,
                    order_id,
                    cancellation_owner=cancellation_owner,
                ))
            except LedgerError as exc:
                outcomes.append({"order_id": order_id, "state": "RETAINED", "reason": str(exc)})
        return {"control": control, "cancellations": outcomes, "new_enabled": self.ledger.snapshot()["new_enabled"]}
