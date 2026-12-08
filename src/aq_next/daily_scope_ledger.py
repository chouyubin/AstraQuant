from __future__ import annotations

import json
from datetime import date

from aq_next.execution.paper_default_policy import (
    PaperDefaultPolicy,
    paper_default_policy_from_manifest,
)
from aq_next.persistence.ledger import PaperLedgerStore, canonical
from aq_next.persistence.profile_lease import ProfileLease


class DailyScopeLedgerError(ValueError):
    """Stable failure for Ledger-bound daily scope rehydration."""

    def __init__(self, code: str, message: str = "") -> None:
        self.code = str(code)
        super().__init__(f"{self.code}: {message}" if message else self.code)


_AUTHORITY_CODE = "DAILY_SCOPE_LEDGER_AUTHORITY_INVALID"
_SNAPSHOT_CODE = "DAILY_SCOPE_LEDGER_SNAPSHOT_INVALID"
_BINDING_CODE = "DAILY_SCOPE_LEDGER_BINDING_INVALID"
_CONFLICT_CODE = "DAILY_SCOPE_LEDGER_BINDING_CONFLICT"
_CHANGED_CODE = "DAILY_SCOPE_LEDGER_SNAPSHOT_CHANGED"


def _error(code: str, message: str = "") -> DailyScopeLedgerError:
    return DailyScopeLedgerError(code, message)


def _validated_id(value: object, *, code: str) -> str:
    if type(value) is not str or not value:
        raise _error(code, "binding id must be a non-empty string")
    return value


def _validated_days(value: object, *, code: str) -> tuple[str, ...]:
    """Validate the original Ledger calendar contract without new limits."""
    if type(value) is not list or not value:
        raise _error(code, "calendar binding must be a non-empty list")
    days: list[str] = []
    for day in value:
        if type(day) is not str:
            raise _error(code, "calendar day must be a canonical ISO date")
        try:
            canonical_day = date.fromisoformat(day).isoformat()
        except (TypeError, ValueError, OverflowError) as exc:
            raise _error(code, "calendar day must be a canonical ISO date") from exc
        if canonical_day != day:
            raise _error(code, "calendar day must be a canonical ISO date")
        days.append(day)
    if tuple(sorted(set(days))) != tuple(days):
        raise _error(code, "calendar days must be sorted and unique")
    return tuple(days)


def _validated_registered_days(value: object, *, code: str) -> tuple[str, ...]:
    if type(value) not in {tuple, list}:
        raise _error(code, "registered calendar is malformed")
    return _validated_days(list(value), code=code)


def _snapshot(ledger: PaperLedgerStore) -> dict:
    try:
        state = ledger.snapshot()
    except Exception as exc:
        raise _error(_SNAPSHOT_CODE, "Ledger snapshot is unavailable") from exc
    if type(state) is not dict:
        raise _error(_SNAPSHOT_CODE, "Ledger snapshot is malformed")
    if state.get("origin") != "PAPER_DEFAULT":
        raise _error(_AUTHORITY_CODE, "PAPER_DEFAULT Ledger required")
    if type(state.get("policy_bindings")) is not dict:
        raise _error(_BINDING_CODE, "policy bindings are malformed")
    if type(state.get("calendar_bindings")) is not dict:
        raise _error(_BINDING_CODE, "calendar bindings are malformed")
    return state


def _policy_plan(
    bindings: dict,
    registered: dict[str, object],
) -> dict[str, PaperDefaultPolicy]:
    plan: dict[str, PaperDefaultPolicy] = {}
    for raw_policy_id, raw_manifest in bindings.items():
        policy_id = _validated_id(raw_policy_id, code=_BINDING_CODE)
        if type(raw_manifest) is not str:
            raise _error(_BINDING_CODE, "policy manifest must be canonical JSON")
        try:
            manifest = json.loads(raw_manifest)
        except (TypeError, ValueError, RecursionError) as exc:
            raise _error(_BINDING_CODE, "policy manifest is malformed") from exc
        if type(manifest) is not dict or manifest.get("origin") != "PAPER_DEFAULT":
            raise _error(_BINDING_CODE, "policy manifest is not PAPER_DEFAULT")
        try:
            policy = paper_default_policy_from_manifest(manifest)
            roundtrip = canonical(policy.manifest())
        except Exception as exc:
            raise _error(_BINDING_CODE, "policy manifest does not parse") from exc
        if (
            type(policy) is not PaperDefaultPolicy
            or policy.policy_id != policy_id
            or roundtrip != raw_manifest
        ):
            raise _error(_BINDING_CODE, "policy manifest does not round trip")

        if policy_id in registered:
            existing = registered[policy_id]
            try:
                existing_roundtrip = (
                    type(existing) is PaperDefaultPolicy
                    and existing.policy_id == policy_id
                    and canonical(existing.manifest()) == raw_manifest
                )
            except Exception as exc:
                raise _error(_CONFLICT_CODE, "registered policy conflicts with Ledger") from exc
            if not existing_roundtrip:
                raise _error(_CONFLICT_CODE, "registered policy conflicts with Ledger")
        else:
            plan[policy_id] = policy
    return plan


def _calendar_plan(
    bindings: dict,
    registered: dict[str, object],
) -> dict[str, tuple[str, ...]]:
    plan: dict[str, tuple[str, ...]] = {}
    for raw_calendar_id, raw_days in bindings.items():
        calendar_id = _validated_id(raw_calendar_id, code=_BINDING_CODE)
        days = _validated_days(raw_days, code=_BINDING_CODE)
        if calendar_id in registered:
            existing_days = _validated_registered_days(
                registered[calendar_id], code=_CONFLICT_CODE
            )
            if existing_days != days:
                raise _error(_CONFLICT_CODE, "registered calendar conflicts with Ledger")
        else:
            plan[calendar_id] = days
    return plan


def rehydrate_paper_execution_bindings(ledger: PaperLedgerStore) -> None:
    """Restore immutable policy/calendar code objects from Ledger history.

    This only fills absent entries in the original Ledger's in-memory
    registries.  It never changes the persisted Ledger, bindings, clock,
    activation, or account state.
    """
    if type(ledger) is not PaperLedgerStore:
        raise _error(_AUTHORITY_CODE, "original PaperLedgerStore required")
    if type(getattr(ledger, "profile_lease", None)) is not ProfileLease:
        raise _error(_AUTHORITY_CODE, "original ProfileLease required")
    try:
        ledger.profile_lease.assert_owner()
    except Exception as exc:
        raise _error(_AUTHORITY_CODE, "ProfileLease is not active") from exc

    with ledger.profile_lease.operation():
        first = _snapshot(ledger)
        policy_bindings = first["policy_bindings"]
        calendar_bindings = first["calendar_bindings"]
        registered_policies = dict(ledger.policies)
        registered_calendars = dict(ledger.calendars)

        policies = _policy_plan(policy_bindings, registered_policies)
        calendars = _calendar_plan(calendar_bindings, registered_calendars)

        if policies or calendars:
            second = _snapshot(ledger)
            if (
                second["policy_bindings"] != policy_bindings
                or second["calendar_bindings"] != calendar_bindings
            ):
                raise _error(_CHANGED_CODE, "Ledger bindings changed during rehydration")
        ledger.profile_lease.assert_owner()
        if (set(ledger.policies) != set(registered_policies)
                or set(ledger.calendars) != set(registered_calendars)
                or any(ledger.policies[key] is not value for key, value in registered_policies.items())
                or any(ledger.calendars[key] is not value for key, value in registered_calendars.items())):
            raise _error(_CHANGED_CODE, "Ledger registries changed during rehydration")

        # The original App invokes this under its recovery serialization. Keep
        # Lease admission through the append, and never ignore a changed plan.
        ledger.policies.update(policies)
        ledger.calendars.update(calendars)


def verify_daily_scope_recovery_bindings(profile, configuration, *, profile_lease):
    """Prove cold daily appends from original history; grant no execution.

    Each persisted policy/calendar must be the saved root, an originally
    consumed preset, a linked scope, or that preset's exact risk projection
    on a linked scope. All temporary registries belong to this read path.
    """
    from pathlib import Path

    from aq_next.data.snapshots import SnapshotStore
    from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy
    from aq_next.daily_scope_lineage import read_daily_scope_lineage
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_application import spec_from_account_configuration
    from aq_next.paper_runtime_resources import _verified_config6_preset_policy_additions
    from aq_next.paper_scheduler import PaperScheduler

    if type(profile_lease) is not ProfileLease:
        raise _error(_AUTHORITY_CODE)
    profile = Path(profile).resolve(strict=True)
    if (profile_lease.profile_root.resolve(strict=True) != profile
            or type(configuration) is not dict
            or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"):
        raise _error(_AUTHORITY_CODE)
    profile_lease.assert_owner()
    with profile_lease.operation():
        saved = inspect_account_configuration(profile)
        if saved.get("status") != "CONFIGURED" or saved.get("configuration") != configuration:
            raise _error(_BINDING_CODE)
        spec = spec_from_account_configuration(
            configuration, **{name: configuration[name] for name in (
                "model_grant_id", "model_grant_version", "model_account_id",
                "model_name", "model_provider_id",
            )},
        )
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", profile_lease=profile_lease,
            policies={spec.policy.policy_id: spec.policy},
            calendars={spec.calendar_id: spec.calendar_days},
        )
        before = ledger.snapshot()
        rehydrate_paper_execution_bindings(ledger)
        scheduler = PaperScheduler(
            profile, profile_lease=profile_lease, runner=lambda _task: None,
        )
        store = SnapshotStore(profile / "imports", profile_lease=profile_lease)
        lineage = read_daily_scope_lineage(
            scheduler=scheduler, ledger=ledger,
            store=store,
            root_spec=spec,
        )
        approved = _verified_config6_preset_policy_additions(
            profile, configuration, profile_lease=profile_lease,
        )
        from aq_next.paper_daily_source_transition import archived_daily_source_policy

        expected_policies = archived_daily_source_policy(
            profile, configuration, profile_lease=profile_lease,
        )
        if set(expected_policies) & set(approved):
            raise _error(_CONFLICT_CODE)
        expected_policies.update(approved)
        expected_calendars = {}
        for version in lineage.versions:
            encoded = canonical(version.policy.manifest())
            prior = expected_policies.setdefault(version.policy.policy_id, encoded)
            if prior != encoded:
                raise _error(_CONFLICT_CODE)
            days = list(version.trading_days)
            prior_days = expected_calendars.setdefault(version.calendar_id, days)
            if prior_days != days:
                raise _error(_CONFLICT_CODE)
            for raw in approved.values():
                risk = paper_default_policy_from_manifest(json.loads(raw))
                projected = _rebuild_daily_scope_risk_policy(
                    version, risk, root_policy=spec.policy,
                )
                # A projection is only a permitted data identity. Do not add
                # an unused policy or mutate the actual recovered registries.
                if projected.policy_id in before["policy_bindings"]:
                    value = canonical(projected.manifest())
                    prior = expected_policies.setdefault(projected.policy_id, value)
                    if prior != value:
                        raise _error(_CONFLICT_CODE)
        for binding in _verified_held_exit_bindings(
            profile, configuration, ledger=ledger, scheduler=scheduler,
            store=store, lineage=lineage, root_spec=spec,
            allowed_policies=expected_policies, allowed_calendars=expected_calendars,
        ):
            encoded = canonical(binding.policy.manifest())
            prior = expected_policies.setdefault(binding.policy.policy_id, encoded)
            if prior != encoded:
                raise _error(_CONFLICT_CODE)
        if (before["policy_bindings"] != expected_policies
                or before["calendar_bindings"] != expected_calendars):
            pending = _verified_pending_scope_bindings(
                profile, configuration, ledger=ledger, scheduler=scheduler,
                store=store, lineage=lineage, allowed_policies=expected_policies,
            )
            for version in pending:
                encoded = canonical(version.policy.manifest())
                prior = expected_policies.setdefault(version.policy.policy_id, encoded)
                prior_days = expected_calendars.setdefault(version.calendar_id, list(version.trading_days))
                if prior != encoded or prior_days != list(version.trading_days):
                    raise _error(_CONFLICT_CODE)
        if (before["policy_bindings"] != expected_policies
                or before["calendar_bindings"] != expected_calendars):
            raise _error(_BINDING_CODE)
        if canonical(ledger.snapshot()) != canonical(before):
            raise _error(_CHANGED_CODE)


def _verified_held_exit_bindings(
    profile, configuration, *, ledger, scheduler, store, lineage, root_spec,
    allowed_policies, allowed_calendars,
):
    """Recognize only original Session-attested, archived /11 code objects.

    Historical filled BUY orders remain the origin proof even after an exit
    sold their lots. This restores data identities, never new-work authority.
    """
    from aq_next.daily_scope_exit_order import (
        _committed_archive_id, _prove_origins, _read_exact_archive, _rebuild_exit_policy,
    )
    from aq_next.daily_scope_spec import _source_ids
    from aq_next.execution.daily_held_exit import daily_held_exit_capability
    from aq_next.paper_session import PaperSessionStore, _digest, _ledger_binding, _profile_binding

    state = ledger.snapshot()
    policies = [policy for policy in ledger.policies.values()
                if type(policy) is PaperDefaultPolicy
                and policy.manifest().get("implementation") == "paper-default-policy/11"]
    if not policies:
        return ()
    session = PaperSessionStore(
        profile, profile_lease=ledger.profile_lease,
        configuration_digest=configuration["digest"],
    )
    meta, rows, _head, _previous_head = session._read_verified()
    if (meta["account_id"] != configuration["account_id"]
            or meta["mode"] != "PAPER" or meta["profile_binding"] != _profile_binding(profile)
            or meta["ledger_binding_hash"] != _ledger_binding(state)
            or meta["broker_capability"] is not False or meta["live_capability"] is not False):
        raise _error(_BINDING_CODE, "held-exit Session does not match the current account")
    controls = {key: (body, binding_hash) for key, kind, body, binding_hash, _seq in rows
                if kind == "CONTROL" and key.startswith("control:BIND_EXECUTION_POLICY:daily-held-exit-bind-")}
    by_scope = {version.scope_id: version for version in lineage.versions}
    root_sources = _source_ids(root_spec.policy, _BINDING_CODE)
    verified = []
    for policy in policies:
        manifest = policy.manifest()
        block = daily_held_exit_capability(manifest)
        scope = by_scope.get(block["scope_id"])
        if (scope is None or block["configuration_id"] != configuration["digest"]
                or scope.calendar_id != block["calendar_id"]
                or allowed_calendars.get(scope.calendar_id) != list(scope.trading_days)
                or allowed_policies.get(scope.policy.policy_id) != canonical(scope.policy.manifest())
                or allowed_policies.get(block["risk_policy_id"])
                    != state["policy_bindings"].get(block["risk_policy_id"])):
            raise _error(_BINDING_CODE, "held-exit scope, calendar or approved risk is unproved")
        # Missing on both sides must not count as an allowed risk identity.
        if block["risk_policy_id"] not in allowed_policies:
            raise _error(_BINDING_CODE, "held-exit risk is outside the approved binding set")
        binding_id = _committed_archive_id(
            ledger=ledger, state=state, policy=policy, manifest=manifest,
            calendar_id=scope.calendar_id, trading_days=scope.trading_days,
        )
        binding = _read_exact_archive(
            snapshot_store=store, binding_id=binding_id, root_spec=root_spec,
            manifest=manifest, calendar_id=scope.calendar_id, trading_days=scope.trading_days,
        )
        command_key = "daily-held-exit-bind-" + binding_id.removeprefix("daily-held-exit-binding-")
        control = controls.get("control:BIND_EXECUTION_POLICY:" + command_key)
        command = ledger.command_receipt(command_key)
        result = command.get("result")
        if control is None:
            raise _error(_BINDING_CODE, "held-exit BIND has no original Session control")
        body, binding_hash = control
        control_binding = body.get("binding") if type(body) is dict else None
        facts = ledger.event_facts(command_key=command_key)
        audit_rows = facts.get("rows") if type(facts) is dict else None
        audit = (audit_rows[0].get("body")
                 if type(audit_rows) is list and len(audit_rows) == 1 and type(audit_rows[0]) is dict else None)
        if (type(body) is not dict or set(body) != {"binding", "receipt"}
                or type(result) is not dict or body["receipt"] != result
                or type(control_binding) is not dict or _digest(control_binding) != binding_hash
                or control_binding.get("account_id") != configuration["account_id"]
                or control_binding.get("mode") != "PAPER"
                or control_binding.get("action") != "BIND_EXECUTION_POLICY"
                or control_binding.get("control_key") != command_key
                or control_binding.get("receipt_hash") != _digest(result)
                or control_binding.get("ledger_version") != result.get("version")
                or type(audit) is not dict
                or control_binding.get("ledger_state_hash") != audit.get("state_hash")):
            raise _error(_BINDING_CODE, "held-exit Session control differs from its original BIND")
        original = _prove_origins(
            ledger=ledger, scheduler=scheduler, snapshot_store=store,
            root_spec=root_spec, state=state, binding=binding,
            scope_policy=scope.policy, root_source_ids=root_sources,
        )
        _rebuild_exit_policy(
            ledger=ledger, state=state, binding=binding,
            original_daily_policy=original, scope=scope, root_spec=root_spec,
            calendar_id=scope.calendar_id, trading_days=scope.trading_days,
        )
        verified.append(binding)
    return tuple(verified)


def _verified_pending_scope_bindings(
    profile, configuration, *, ledger, scheduler, store, lineage, allowed_policies,
):
    """Recognize inert appends recorded before a Scheduler publication failed.

    The original Session command and original Ledger receipt must agree with
    the exact pre-bind identity artifact and proposals. A hash alone is not
    provenance. Nothing here installs a manifest, repairs a journal or grants
    source use; a live retry must acquire the original source pin again.
    """
    from dataclasses import replace

    from aq_next.daily_scope_archive import read_daily_scope_task_identity
    from aq_next.daily_scope_binding import parse_daily_scope_task_binding
    from aq_next.daily_scope_lineage import DailyScopeVersion
    from aq_next.daily_scope_preparation import rehydrate_daily_scope_task_draft
    from aq_next.paper_session import PaperSessionStore, _digest, _ledger_binding, _profile_binding

    session = PaperSessionStore(
        profile, profile_lease=ledger.profile_lease,
        configuration_digest=configuration["digest"],
    )
    meta, rows, _head, _previous_head = session._read_verified()
    state = ledger.snapshot()
    if (meta["account_id"] != configuration["account_id"]
            or meta["mode"] != "PAPER" or meta["profile_binding"] != _profile_binding(profile)
            or meta["ledger_binding_hash"] != _ledger_binding(state)
            or meta["broker_capability"] is not False or meta["live_capability"] is not False):
        raise _error(_BINDING_CODE)
    by_scope = {version.scope_id: version for version in lineage.versions}
    verified = scheduler._read_verified()
    prefix = "control:BIND_EXECUTION_POLICY:daily-scope-bind-"
    pending = []
    for key, kind, body, _handle_hash, _sequence in rows:
        if kind != "CONTROL" or not key.startswith(prefix):
            continue
        scope_id = key[len(prefix):]
        if scope_id in by_scope:
            continue
        encoded = read_daily_scope_task_identity(
            store, scope_id, expected_account_id=configuration["account_id"],
            expected_configuration_digest=configuration["digest"],
        )
        binding = parse_daily_scope_task_binding(encoded)
        parent = by_scope.get(binding["parent_scope_id"])
        parent_policy = ledger.policies.get(binding["parent_policy_id"])
        if (parent is None or parent_policy is None
                or allowed_policies.get(parent_policy.policy_id) != canonical(parent_policy.manifest())):
            raise _error(_BINDING_CODE)
        candidates = [schedule for identity, (schedule, _digest_value) in verified["manifests"].items()
                      if lineage.schedule_versions.get(identity) is parent]
        if not candidates:
            raise _error(_BINDING_CODE)
        prior = max(candidates, key=lambda value: value.version)
        days = tuple(state["calendar_bindings"].get(binding["calendar_id"], ()))
        schedule = replace(
            prior, version=prior.version + 1, calendar_id=binding["calendar_id"],
            trading_days=days, daily_scope_binding_json=encoded,
        )
        draft = rehydrate_daily_scope_task_draft(
            store, schedule=schedule, account_id=configuration["account_id"],
            configuration_digest=configuration["digest"], parent_scope_id=parent.scope_id,
            parent_policy=parent_policy, calendar_id=parent.calendar_id,
            trading_days=parent.trading_days, universe_id=parent.universe_id,
        )
        command_key = "daily-scope-bind-" + scope_id
        command = ledger.command_receipt(command_key)
        payload = command.get("request", {}).get("payload", {})
        control_binding = body.get("binding") if type(body) is dict else None
        if (type(body) is not dict or set(body) != {"binding", "receipt"}
                or type(control_binding) is not dict
                or control_binding.get("account_id") != configuration["account_id"]
                or control_binding.get("mode") != "PAPER"
                or control_binding.get("action") != "BIND_EXECUTION_POLICY"
                or control_binding.get("control_key") != command_key
                or control_binding.get("receipt_hash") != _digest(body["receipt"])
                or command.get("status") != "COMMITTED"
                or command.get("action") != "BIND_EXECUTION_POLICY"
                or command.get("result") != body["receipt"]
                or payload.get("policy_id") != draft.policy_draft.policy.policy_id
                or payload.get("calendar_id") != draft.policy_draft.calendar_id
                or payload.get("calendar_days") != list(draft.policy_draft.trading_days)
                or state["policy_bindings"].get(draft.policy_draft.policy.policy_id)
                != canonical(draft.policy_draft.policy.manifest())):
            raise _error(_BINDING_CODE)
        pending.append(DailyScopeVersion(
            scope_id=scope_id, parent_scope_id=parent.scope_id,
            universe_id=binding["universe_id"], policy=draft.policy_draft.policy,
            calendar_id=schedule.calendar_id, trading_days=schedule.trading_days,
            symbols=(), binding_json=encoded,
        ))
    return tuple(pending)


