"""Publish future daily scope versions through original account owners.

D023/D024 authorize immutable future calendar/membership versions after the
original paired source pin. This operation appends the original Ledger bind
and Scheduler manifest; it never changes CONFIG/7, existing orders/lots, fees,
source-use rights, model readiness or migration authority. A published version
still needs current source and execution qualification before it can run.
"""
from __future__ import annotations

from datetime import datetime
from decimal import Decimal

from aq_next.daily_scope_lineage import read_daily_scope_lineage
from aq_next.persistence.ledger import ClockReading, SHANGHAI, canonical


class DailyScopeAdoptionError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _assert_clock(application, resources):
    owner = resources._issued_runtime_qualification_owner()
    reading = type(owner).daily_scope_clock_reading(
        owner, resources=resources, application=application,
        profile_lease=application._profile_lease, execution_policy=application._spec.policy,
    )
    # CONFIG/7's original research clock consumes this qualified lower bound.
    # Do not invoke a mutable clock callback before its owner has fenced it.
    now = reading.lower
    if (type(reading) is not ClockReading or type(now) is not datetime
            or now.tzinfo is None or now.utcoffset() is None
            or type(reading.lower) is not datetime or type(reading.upper) is not datetime
            or reading.lower.tzinfo is None or reading.upper.tzinfo is None
            or reading.lower.utcoffset() is None or reading.upper.utcoffset() is None
            or reading.lower > reading.upper or now > reading.lower):
        raise DailyScopeAdoptionError("DAILY_SCOPE_TRUSTED_CLOCK_NOT_READY")
    return reading, now


def _current_parent_policy(application, lineage, verified):
    """Use the last consumed original preset, never a pending UI draft."""
    from aq_next.execution.paper_default_policy import (
        paper_default_policy_from_manifest,
    )
    from aq_next.paper_account_config import _parse_body

    consumed = [task["preset_activation_binding"] for task in verified["tasks"].values()
                if isinstance(task.get("preset_activation_binding"), dict)]
    if not consumed:
        return lineage.current.policy
    binding = max(consumed, key=lambda value: value["activation_generation"])
    from aq_next.paper_scheduler import PaperScheduler

    # Publication runs between rounds, when the consumed task is no longer
    # RUNNING. Retain its original verified binding as the historical risk
    # identity; live result/order acceptance keeps its separate RUNNING fence.
    task = verified["tasks"].get(binding["task_key"])
    if not PaperScheduler._preset_task_binding_valid(binding, task):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    projection = application._resolve_preset_configuration(binding)
    body = _parse_body((canonical(projection["configuration"]) + "\n").encode("utf-8"))
    base = application._spec
    if (body.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or body.get("digest") != binding["configuration_digest"]
            or any(body.get(name) != getattr(base, name) for name in (
                "account_id", "initial_cash", "calendar_id", "model_grant_id",
                "model_grant_version", "model_account_id", "model_name",
                "model_provider_id", "data_binding_id", "clock_binding_id",
            ))
            or tuple(body.get("symbols", ())) != base.symbols
            or tuple(body.get("schedule", {}).get("trading_days", ())) != base.calendar_days):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    approved = paper_default_policy_from_manifest(body["daily_execution_bundle"]["policy_manifest"])
    ledger = application._runtime._ledger
    registered = ledger.policies.get(approved.policy_id)
    if (registered is None or canonical(registered.manifest()) != canonical(approved.manifest())
            or ledger.snapshot()["policy_bindings"].get(approved.policy_id) != canonical(approved.manifest())):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    approved = registered
    return _rebuild_daily_scope_risk_policy(
        lineage.current, approved, root_policy=lineage.root.policy,
    )


def _rebuild_daily_scope_risk_policy(scope, approved, *, root_policy):
    """Rebuild data only; approval must be proved by the original preset owner."""
    from aq_next.daily_scope_lineage import DailyScopeVersion
    from aq_next.execution.daily_scope_policy import _parent_rebuild_config
    from aq_next.execution.paper_default_policy import (
        PaperDefaultPolicy, paper_default_daily_policy_from_config,
        paper_default_policy_from_manifest,
    )
    from aq_next.paper_account_config import _preset_policy_nonrisk_projection
    import hashlib
    import json

    if (type(scope) is not DailyScopeVersion or type(approved) is not PaperDefaultPolicy
            or type(root_policy) is not PaperDefaultPolicy
            or type(scope.policy) is not PaperDefaultPolicy):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    for policy in (scope.policy, approved, root_policy):
        if (policy.manifest().get("implementation") != "paper-default-policy/10"
                or canonical(paper_default_policy_from_manifest(json.loads(canonical(policy.manifest()))).manifest())
                != canonical(policy.manifest())):
            raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    current = scope.policy
    root = root_policy
    if (_preset_policy_nonrisk_projection(approved.manifest())
            != _preset_policy_nonrisk_projection(root.manifest())):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    if (_preset_policy_nonrisk_projection(approved.manifest())
            == _preset_policy_nonrisk_projection(current.manifest())):
        # Risk-only changes on the same scope use the exact already-approved
        # policy identity. The original App owner still has to bind it to this
        # scope's calendar before any consumer can use it.
        return approved
    # Rebuild the already-approved risk envelope on the current instrument set
    # through the same certified daily factory. Every non-risk term is checked
    # against the current scope below; no Source or risk approval is inferred.
    risk = _parent_rebuild_config(approved)
    identity = hashlib.sha256(canonical({
        "scope_id": scope.scope_id,
        "approved_policy": approved.manifest(),
    }).encode("utf-8")).hexdigest()
    policy = paper_default_daily_policy_from_config(
        policy_id="daily-scope-risk-" + identity,
        known_at=approved.known_at,
        instruments=tuple(rule.instrument_id for rule in current.rules),
        lower=risk["lower"], upper=risk["upper"],
        max_position_lots=risk["max_position_lots"],
        max_cash_fraction=approved.max_cash_fraction,
        minimum_listing_calendar_months=approved.minimum_listing_calendar_months,
        participation_rate=approved.participation_rate,
        daily_bar_source_provider_contract_ids=risk["source_provider_contract_ids"],
        max_order_quantity=approved.max_order_quantity,
    )
    if (_preset_policy_nonrisk_projection(policy.manifest())
            != _preset_policy_nonrisk_projection(current.manifest())):
        raise DailyScopeAdoptionError("DAILY_SCOPE_PRESET_PARENT_INVALID")
    return policy


def _register_and_bind(ledger, policy, calendar_id, trading_days, *, command_key, application=None):
    if application is not None:
        from aq_next.paper_application import PaperApplication

        if (type(application) is not PaperApplication
                or application._runtime._ledger is not ledger
                or application._profile_lease is not ledger.profile_lease):
            raise DailyScopeAdoptionError("DAILY_SCOPE_APPLICATION_BINDING_INVALID")
    registered = ledger.policies.get(policy.policy_id)
    encoded = canonical(policy.manifest())
    if registered is not None:
        if canonical(registered.manifest()) != encoded:
            raise DailyScopeAdoptionError("DAILY_SCOPE_POLICY_CONFLICT")
        policy = registered
    days = ledger.calendars.get(calendar_id)
    if days is not None and tuple(days) != trading_days:
        raise DailyScopeAdoptionError("DAILY_SCOPE_CALENDAR_CONFLICT")
    if registered is None:
        ledger.policies[policy.policy_id] = policy
    if days is None:
        ledger.calendars[calendar_id] = trading_days
    if application is not None:
        # The original App also records the bind in its original Session.
        # A raw Ledger bind alone leaves cold Session recovery inconsistent.
        return PaperApplication._bind_execution_policy(
            application, policy=policy, calendar_id=calendar_id,
            calendar_days=trading_days, command_key=command_key,
        )
    before = ledger.snapshot()
    ledger.bind_execution_policy(
        command_key, before["version"], policy=policy,
        calendar_id=calendar_id, calendar_days=trading_days,
    )
    return policy


def publish_daily_scope_from_source(application, *, producer, subject, include_universe=True):
    """Append a future scope while the original issued source pin is held.

    The host supplies the actual independent future age-reference producer.
    This function does not fetch, issue Source-use rights, call a model, start
    research or choose a new account. Failures retain any completed original
    append; a retry reads those bindings, never promises rollback.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.data.trading_calendar import TradingCalendarProducer
    from aq_next.daily_scope_preparation import prepare_daily_scope_task_draft
    from aq_next.execution.daily_data_time import daily_completion_datetime
    from aq_next.execution.daily_open_policy import daily_target_trading_day
    from aq_next.paper_account_config import validate_config6_prospective_subject
    from aq_next.paper_application import PaperApplication
    from aq_next.paper_runtime_resources import PaperRuntimeResources
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.budgeted import BudgetStore

    if type(application) is not PaperApplication or type(include_universe) is not bool:
        raise DailyScopeAdoptionError("DAILY_SCOPE_APPLICATION_OWNER_INVALID")
    lease = application._profile_lease
    resources = application._runtime_qualification_resources
    if (type(lease) is not ProfileLease or type(resources) is not PaperRuntimeResources
            or application._spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or type(producer) is not TradingCalendarProducer
            or producer._profile_lease is not lease
            or resources.snapshot_store is not application._runtime._snapshot_store
            or type(resources.snapshot_store) is not SnapshotStore
            or resources.snapshot_store._profile_lease is not lease):
        raise DailyScopeAdoptionError("DAILY_SCOPE_APPLICATION_OWNER_INVALID")
    scheduler = application._scheduler
    ledger = application._runtime._ledger
    with application._control_serialization_lock, application._lock, lease.operation():
        if (application._closed or application._closing
                or application._active_research_dispatches
                or application._research_dispatch_claimed):
            raise DailyScopeAdoptionError("DAILY_SCOPE_APPLICATION_BUSY")
        lease.assert_owner()
        resources._issued_runtime_qualification_owner().assert_resources(resources)
        checked_subject = validate_config6_prospective_subject(subject)
        budget_owner = BudgetStore.acquire_config6_owner(
            application._profile_dir / "model-budget.sqlite3", profile_lease=lease,
        )
        before = ledger.snapshot()
        if (checked_subject.account_id != before["account_id"]
                or checked_subject.initial_cash_minor != int(Decimal(before["initial_cash"]) * 100)
                or checked_subject.profile_binding_hash
                != budget_owner._profile_binding_hash()
                or before["policy_bindings"].get(application._spec.policy.policy_id)
                != canonical(application._spec.policy.manifest())
                or before["calendar_bindings"].get(application._spec.calendar_id)
                != list(application._spec.calendar_days)):
            raise DailyScopeAdoptionError("DAILY_SCOPE_ACCOUNT_PARENT_MISMATCH")
        with scheduler._lock, scheduler._profile_lock:
            verified = scheduler._read_verified()
            if (verified["state"]["plan_state"] == "STOPPED"
                    or any(task["status"] == "RUNNING" for task in verified["tasks"].values())):
                raise DailyScopeAdoptionError("DAILY_SCOPE_SCHEDULE_BUSY")
            lineage = read_daily_scope_lineage(
                scheduler=scheduler, ledger=ledger, store=resources.snapshot_store,
                root_spec=application._spec,
            )
            head = verified["state"]
            schedule = verified["manifests"][(head["schedule_id"], head["manifest_version"])][0]
            policy = _current_parent_policy(application, lineage, verified)
            reading, now = _assert_clock(application, resources)
            if now < daily_completion_datetime(now.astimezone(SHANGHAI).date(), SHANGHAI):
                raise DailyScopeAdoptionError("DAILY_SCOPE_COMPLETE_DAY_PENDING")
            observation = producer.observe_config6_generation(subject=checked_subject)
            with producer.pin_config6_generation(observation):
                calendar, _digest, error = producer._config6_read_cache_locked()
                if error is not None or calendar is None:
                    raise DailyScopeAdoptionError("DAILY_SCOPE_SOURCE_CALENDAR_NOT_READY")
                target = daily_target_trading_day(
                    trading_days=tuple(calendar.days),
                    knowledge_cutoff=now.isoformat(), decision_at=now.isoformat(),
                )
                with producer.pin_daily_scope_proposals(
                    observation=observation, subject=checked_subject, known_at=now,
                    calendar_base_id=lineage.root.calendar_id,
                    calendar_current_id=lineage.current.calendar_id,
                    current_calendar_days=lineage.current.trading_days,
                    universe_base_id=lineage.root.universe_id,
                    universe_current_id=lineage.current.universe_id,
                    current_symbols=lineage.current.symbols,
                    eligibility_day=target,
                    minimum_listing_calendar_months=policy.effective_minimum_listing_calendar_months,
                    include_universe=include_universe,
                ) as proposals:
                    if proposals.calendar is None and proposals.universe is None:
                        return {"status": "UNCHANGED", "scope_id": lineage.current.scope_id}
                    draft = prepare_daily_scope_task_draft(
                        resources.snapshot_store,
                        account_id=application._spec.account_id,
                        configuration_digest=application._spec.account_configuration_digest,
                        parent_scope_id=lineage.current.scope_id, parent_policy=policy,
                        calendar_id=lineage.current.calendar_id,
                        trading_days=lineage.current.trading_days,
                        universe_id=lineage.current.universe_id,
                        schedule=schedule, proposals=proposals,
                    )
                    from aq_next.daily_scope_archive import archive_daily_scope_task_identity

                    archive_daily_scope_task_identity(resources.snapshot_store, draft.binding_json)
                    # Archive writes do not change the financial state. Recheck
                    # both actual account heads immediately before appending.
                    fresh_reading, fresh_now = _assert_clock(application, resources)
                    if (fresh_reading.origin != reading.origin or fresh_now < now
                            or fresh_reading.lower < reading.lower
                            or fresh_reading.upper < reading.upper
                            or canonical(ledger.snapshot()) != canonical(before)
                            or scheduler._read_verified()["head"] != verified["head"]):
                        raise DailyScopeAdoptionError("DAILY_SCOPE_PARENT_CHANGED")
                    if policy.policy_id != lineage.current.policy.policy_id:
                        _register_and_bind(
                            ledger, policy, lineage.current.calendar_id,
                            lineage.current.trading_days,
                            command_key="daily-scope-parent-" + policy.policy_id,
                            application=application,
                        )
                    from aq_next.daily_scope_binding import parse_daily_scope_task_binding

                    binding = parse_daily_scope_task_binding(draft.binding_json)
                    _register_and_bind(
                        ledger, draft.policy_draft.policy,
                        draft.policy_draft.calendar_id, draft.policy_draft.trading_days,
                        command_key="daily-scope-bind-" + binding["scope_id"],
                        application=application,
                    )
                    scheduler.install_manifest(
                        "daily-scope-install-" + binding["scope_id"], draft.schedule,
                    )
                    after = ledger.snapshot()
                    financial_before = {key: value for key, value in before.items()
                                        if key not in {"version", "policy_bindings", "calendar_bindings"}}
                    financial_after = {key: value for key, value in after.items()
                                       if key not in {"version", "policy_bindings", "calendar_bindings"}}
                    if canonical(financial_before) != canonical(financial_after):
                        raise DailyScopeAdoptionError("DAILY_SCOPE_FINANCIAL_STATE_CHANGED")
                    return {
                        "status": "PUBLISHED_PENDING_EXECUTION_QUALIFICATION",
                        "scope_id": binding["scope_id"],
                        "parent_scope_id": lineage.current.scope_id,
                        "policy_id": draft.policy_draft.policy.policy_id,
                        "calendar_id": draft.policy_draft.calendar_id,
                        "schedule_version": draft.schedule.version,
                        "source_state_digest": proposals.source_state_digest,
                        "source_use_rights_issued": False,
                        "model_called": False,
                        "orders_changed": False,
                    }
