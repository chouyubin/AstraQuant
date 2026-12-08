"""Narrow reconciliation of selected interrupted Session BIND records.

The original M3 daily-scope publisher appends the original Ledger
``BIND_EXECUTION_POLICY`` command, then records the original PaperSession
``CONTROL``, then installs the Scheduler manifest.  A fault between the first
two steps leaves a committed Ledger bind whose Session metadata still carries
the pre-bind ledger binding hash, so a cold open fails closed.

This module keeps the two halves strictly separate:

* ``_prepare_daily_scope_session_recovery`` is a pure read-only proof. It
  proves the stale Session hash against the exact pre-bind policy/calendar
  map (the append-only delta of one committed command), the exact COMMITTED
  command/result and audit event, the appropriate original archive and
  lineage proof, and the original Session integrity/Jobs chain. It writes
  nothing and returns ``None`` when the Session is already current.
* ``_commit_daily_scope_session_recovery`` is the explicitly named write.  It
  replays only the original ``PaperSessionStore.record_control`` contract for
  that one command (idempotent when the CONTROL row already exists, so a
  recorded-but-unrefreshed bind is repaired solely through the original
  record/anchor contract).

Neither path installs a Scheduler manifest, approves a policy, refreshes a
Source pin, repairs jobs anchors, creates READY/admissibility, changes
financial or root-configuration state, or rewrites an already recorded
Session CONTROL.  Bootstrap wiring is intentionally left to the owning
integration. The original Bootstrap must admit the account first and perform
this explicit reconciliation before resource construction, whose cold ledger
gate already requires a consistent Session. A later Runtime hook alone cannot
reach this failure. No read-only inspector performs the commit implicitly.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, replace
from decimal import Decimal
import hashlib
import json
import re
from pathlib import Path


class DailyScopeSessionRecoveryError(ValueError):
    """Stable refusal for the narrow pending-bind Session reconciliation."""

    def __init__(self, code: str, message: str = "") -> None:
        self.code = str(code)
        super().__init__(f"{self.code}: {message}" if message else self.code)


_OWNER = "DAILY_SCOPE_SESSION_RECOVERY_OWNER_INVALID"
_CONFIG = "DAILY_SCOPE_SESSION_RECOVERY_CONFIG_MISMATCH"
_SESSION = "DAILY_SCOPE_SESSION_RECOVERY_SESSION_MISMATCH"
_LEDGER = "DAILY_SCOPE_SESSION_RECOVERY_LEDGER_MISMATCH"
_STAGE = "DAILY_SCOPE_SESSION_RECOVERY_STAGE_UNSUPPORTED"
_JOBS_STAGE = "DAILY_SCOPE_SESSION_RECOVERY_JOBS_STAGE_UNSUPPORTED"
_INCOMPLETE = "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_INCOMPLETE"
_MISMATCH = "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_MISMATCH"
_CHANGED = "DAILY_SCOPE_SESSION_RECOVERY_EVIDENCE_CHANGED"
_COMMIT = "DAILY_SCOPE_SESSION_RECOVERY_COMMIT_FAILED"

_COMMAND_PREFIX = "daily-scope-bind-"
_PARENT_COMMAND_PREFIX = "daily-scope-parent-"
_HELD_EXIT_COMMAND_PREFIX = "daily-held-exit-bind-"
_CONTROL_PREFIX = "control:BIND_EXECUTION_POLICY:"
_BIND_ACTION = "BIND_EXECUTION_POLICY"
_MAX_EVENT_PAGES = 10000


def _refusal(code: str, message: str = "") -> DailyScopeSessionRecoveryError:
    return DailyScopeSessionRecoveryError(code, message)


@dataclass(frozen=True)
class _PendingBindSessionRecovery:
    """Exact original-owner evidence for one already committed Ledger bind."""

    profile: Path
    profile_lease: object
    ledger: object
    session: object
    snapshot_store: object
    scheduler: object
    strategy_version: str
    jobs_path: Path
    configuration_digest: str
    scope_id: str
    command_key: str
    receipt: dict
    policy_id: str
    calendar_id: str
    pre_state: dict
    current_state: dict
    session_head: tuple
    control_present: bool


def _bind_command_events(ledger) -> list[tuple[int, str]]:
    """Read the original Ledger audit chain for BIND commands (read-only)."""
    events: list[tuple[int, str]] = []
    seen: set[str] = set()
    cursor = None
    pages = 0
    while True:
        try:
            page = ledger.event_facts(cursor=cursor, limit=200)
        except (ValueError, OSError) as exc:
            raise _refusal(_LEDGER, "Ledger audit events are unavailable") from exc
        pages += 1
        if pages > _MAX_EVENT_PAGES:
            raise _refusal(_LEDGER, "Ledger audit chain exceeds the bounded read")
        if type(page) is not dict or type(page.get("rows")) is not list:
            raise _refusal(_LEDGER, "Ledger audit page is malformed")
        for row in page["rows"]:
            body = row.get("body") if type(row) is dict else None
            if type(body) is not dict or body.get("action") != _BIND_ACTION:
                continue
            details = body.get("details")
            command = details.get("command") if type(details) is dict else None
            key = command.get("key") if type(command) is dict else None
            if type(key) is not str or not key:
                raise _refusal(_MISMATCH, "a BIND audit event has no command key")
            if key in seen:
                raise _refusal(_MISMATCH, "the Ledger repeats a BIND command event")
            seen.add(key)
            events.append((row["seq"], key))
        if not page.get("has_more"):
            break
        cursor = page["cursor"]
    events.sort(key=lambda item: item[0])
    return events


def _prove_consumed_preset_risk_binding(
    *, profile, configuration, profile_lease, ledger, scheduler, lineage, state,
):
    """Return the risk policy proved by the original consumed preset owners."""
    from aq_next.execution.paper_default_policy import (
        PaperDefaultPolicy,
        paper_default_policy_from_manifest,
    )
    from aq_next.paper_account_config import _parse_body
    from aq_next.paper_presets import _validated_record
    from aq_next.paper_runtime_resources import _verified_config6_preset_policy_additions
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.persistence.ledger import canonical
    from aq_next.strategy_workspace import StrategyWorkspaceStore

    try:
        verified = scheduler._read_verified()
        tasks = verified.get("tasks") if type(verified) is dict else None
    except Exception as exc:
        raise _refusal(_INCOMPLETE, "the original consumed preset history is unavailable") from exc
    if type(tasks) is not dict:
        raise _refusal(_INCOMPLETE, "the original Scheduler task journal is malformed")
    consumed = [
        task["preset_activation_binding"]
        for task in tasks.values()
        if type(task) is dict and isinstance(task.get("preset_activation_binding"), dict)
    ]
    if not consumed:
        raise _refusal(_INCOMPLETE, "no consumed original preset proves the parent risk")
    latest = max(consumed, key=lambda value: value.get("activation_generation", -1))
    latest_task = tasks.get(latest.get("task_key")) if type(latest) is dict else None
    if (type(latest) is not dict
            or type(latest.get("activation_generation")) is not int
            or type(latest_task) is not dict
            or not PaperScheduler._preset_task_binding_valid(latest, latest_task)):
        raise _refusal(_MISMATCH, "the latest consumed preset binding is invalid")

    try:
        additions = _verified_config6_preset_policy_additions(
            profile, configuration, profile_lease=profile_lease,
        )
    except Exception as exc:
        raise _refusal(_INCOMPLETE, "the original consumed preset archive cannot be verified") from exc
    if type(additions) is not dict:
        raise _refusal(_INCOMPLETE, "the original consumed preset archive is malformed")

    # Resolve the latest consumed record through the original Workspace owner;
    # the additions proof above remains the authority for the immutable policy
    # manifest itself.
    preset_ref = latest.get("preset_ref")
    preset_digest = latest.get("preset_digest")
    if (type(preset_ref) is not dict
            or set(preset_ref) != {"preset_id", "version"}
            or type(preset_ref.get("preset_id")) is not str
            or type(preset_ref.get("version")) is not int
            or type(preset_digest) is not str):
        raise _refusal(_MISMATCH, "the latest consumed preset reference is malformed")
    try:
        workspace = StrategyWorkspaceStore(profile, profile_lease=profile_lease)
        stored = workspace.get_executable_preset(
            expected_account_id=configuration.get("account_id"),
            preset_id=preset_ref["preset_id"],
            preset_version=preset_ref["version"],
            preset_digest="sha256:" + preset_digest,
        )
        record = _validated_record(stored, account_id=configuration.get("account_id"))
    except Exception as exc:
        raise _refusal(_INCOMPLETE, "the latest consumed preset record is unavailable") from exc
    wrapper = record.get("account_configuration") if type(record) is dict else None
    body = wrapper.get("body") if type(wrapper) is dict else None
    if (type(record) is not dict
            or record.get("preset_id") != preset_ref["preset_id"]
            or record.get("preset_version") != preset_ref["version"]
            or str(record.get("preset_digest", "")).removeprefix("sha256:") != preset_digest
            or type(wrapper) is not dict
            or type(body) is not dict
            or wrapper.get("digest") != latest.get("configuration_digest")
            or body.get("digest") != latest.get("configuration_digest")):
        raise _refusal(_MISMATCH, "the latest consumed preset record differs from its journal binding")
    try:
        parsed_body = _parse_body((canonical(body) + "\n").encode("utf-8"))
    except Exception as exc:
        raise _refusal(_MISMATCH, "the latest consumed preset body is not canonical") from exc
    if parsed_body != body:
        raise _refusal(_MISMATCH, "the latest consumed preset body changed representation")
    base = configuration
    schedule = body.get("schedule")
    if (body.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or any(body.get(name) != base.get(name) for name in (
                "account_id", "initial_cash", "calendar_id", "model_grant_id",
                "model_grant_version", "model_account_id", "model_name",
                "model_provider_id", "data_binding_id", "clock_binding_id",
            ))
            or tuple(body.get("symbols", ())) != tuple(base.get("symbols", ()))
            or type(schedule) is not dict
            or tuple(schedule.get("trading_days", ())) != tuple(lineage.current.trading_days)):
        raise _refusal(_MISMATCH, "the consumed preset changes original account identity")
    bundle = body.get("daily_execution_bundle")
    target_manifest = bundle.get("policy_manifest") if type(bundle) is dict else None
    if type(target_manifest) is not dict:
        raise _refusal(_MISMATCH, "the consumed preset has no original risk manifest")
    try:
        approved_policy = paper_default_policy_from_manifest(target_manifest)
    except Exception as exc:
        raise _refusal(_MISMATCH, "the consumed preset risk manifest is invalid") from exc
    approved_raw = canonical(approved_policy.manifest())
    if (approved_policy.policy_id != body.get("policy_id")
            or additions.get(approved_policy.policy_id) != approved_raw):
        raise _refusal(_MISMATCH, "the latest consumed risk is not in the original additions proof")
    registered_approved = ledger.policies.get(approved_policy.policy_id)
    if (type(state) is not dict
            or type(registered_approved) is not PaperDefaultPolicy
            or canonical(registered_approved.manifest()) != approved_raw
            or state.get("policy_bindings", {}).get(approved_policy.policy_id) != approved_raw):
        raise _refusal(_MISMATCH, "the consumed risk preset is not the original registered/bound root risk")
    return registered_approved


def _prove_parent_risk_binding(
    *, profile, configuration, profile_lease, ledger, scheduler, lineage,
    root_policy, policy_id, manifest, calendar_id, command_days, state,
):
    """Prove one committed parent-risk append from original consumed presets.

    The parent command is intentionally independent of any future target task
    archive. It must equal the deterministic projection of the original
    consumed preset risk onto the existing current scope.
    """
    from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.persistence.ledger import canonical

    registered_approved = _prove_consumed_preset_risk_binding(
        profile=profile, configuration=configuration,
        profile_lease=profile_lease, ledger=ledger, scheduler=scheduler,
        lineage=lineage, state=state,
    )

    try:
        projected = _rebuild_daily_scope_risk_policy(
            lineage.current, registered_approved, root_policy=root_policy,
        )
    except Exception as exc:
        raise _refusal(_MISMATCH, "the consumed risk cannot be projected onto the current scope") from exc
    projected_raw = canonical(projected.manifest())
    registered_parent = ledger.policies.get(policy_id)
    if (projected.policy_id != policy_id
            or projected_raw != manifest
            or type(registered_parent) is not PaperDefaultPolicy
            or canonical(registered_parent.manifest()) != projected_raw
            or state.get("policy_bindings", {}).get(policy_id) != projected_raw
            or state.get("calendar_bindings", {}).get(calendar_id) != list(command_days)
            or tuple(ledger.calendars.get(calendar_id, ())) != tuple(command_days)):
        raise _refusal(_MISMATCH, "the committed parent policy is not the exact consumed-risk projection")
    return projected


def _prove_daily_held_exit_binding(
    *, profile, configuration, profile_lease, ledger, scheduler,
    snapshot_store, root_spec, root_policy, lineage, policy_id, manifest,
    calendar_id, command_days, state, binding_suffix,
):
    """Prove one /11 append from its exact archive, positive lots and risk."""
    from aq_next.daily_scope_adoption import _rebuild_daily_scope_risk_policy
    from aq_next.daily_scope_exit import _held_lots, _lot_context, _originating_order
    from aq_next.daily_scope_exit_archive import read_daily_held_exit_binding
    from aq_next.daily_scope_exit_preparation import build_daily_held_exit_version_drafts_from_lots
    from aq_next.daily_scope_lineage import DailyScopeVersion
    from aq_next.execution.daily_held_exit import daily_held_exit_capability
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_account_config import _preset_policy_risk_terms
    from aq_next.persistence.ledger import canonical

    try:
        binding = read_daily_held_exit_binding(
            snapshot_store,
            "daily-held-exit-binding-" + binding_suffix,
            expected_account_id=configuration["account_id"],
            expected_configuration_digest=configuration["digest"],
        )
    except Exception as exc:
        raise _refusal(_INCOMPLETE, "the exact held-exit archive is unavailable or invalid") from exc

    scope = lineage.current
    if (type(scope) is not DailyScopeVersion
            or binding.scope_id != scope.scope_id
            or binding.calendar_id != scope.calendar_id
            or binding.trading_days != scope.trading_days
            or calendar_id != scope.calendar_id
            or command_days != list(scope.trading_days)
            or binding.configuration_digest != root_spec.account_configuration_digest
            or binding.account_id != root_spec.account_id):
        raise _refusal(_MISMATCH, "the held-exit archive does not name the current frozen scope")

    approved = _prove_consumed_preset_risk_binding(
        profile=profile, configuration=configuration,
        profile_lease=profile_lease, ledger=ledger, scheduler=scheduler,
        lineage=lineage, state=state,
    )
    if (_preset_policy_risk_terms(scope.policy.manifest())
            == _preset_policy_risk_terms(approved.manifest())):
        risk_policy = scope.policy
    else:
        try:
            risk_policy = _rebuild_daily_scope_risk_policy(
                scope, approved, root_policy=root_policy,
            )
        except Exception as exc:
            raise _refusal(_MISMATCH, "the consumed approved risk cannot be projected onto this scope") from exc

    # Resolve every excluded positive lot through the persisted origin order
    # and exact indexed fill. The ordinary order resolver then proves each
    # frozen /10 BUY admission without using a generated clock reading.
    resolved_lots = []
    cached_contexts = {}
    lineage_scope_ids = {version.scope_id for version in lineage.versions}
    try:
        for lot, symbol in _held_lots(state):
            if symbol in scope.symbols:
                continue
            order_id, order, fill_number, fill_quantity = _originating_order(state, lot)
            resolved = _lot_context(
                ledger=ledger, scheduler=scheduler, snapshot_store=snapshot_store,
                root_spec=root_spec, lot=lot, order_id=order_id, order=order,
                fill_number=fill_number, fill_quantity=fill_quantity,
                instrument_id=lot["instrument_id"], cached=cached_contexts,
            )
            if resolved.order_context.scope.scope_id not in lineage_scope_ids:
                raise ValueError("original order scope is outside the verified lineage")
            resolved_lots.append(resolved)
    except Exception as exc:
        raise _refusal(_MISMATCH, "a positive held lot has no exact original BUY/fill proof") from exc

    try:
        versions = build_daily_held_exit_version_drafts_from_lots(
            root_spec=root_spec, scope=scope, lots=tuple(resolved_lots),
            current_risk_policy=risk_policy,
        )
    except Exception as exc:
        raise _refusal(_MISMATCH, "the proved original contracts cannot form consistent exit versions") from exc
    matches = [version for version in versions if version.origin_order_ids == binding.origin_order_ids]
    if len(matches) != 1:
        raise _refusal(_MISMATCH, "the archived origin orders do not match one actual positive-lot group")
    rebuilt = matches[0].policy
    held_instrument_ids = daily_held_exit_capability(rebuilt.manifest())["held_instrument_ids"]
    risk_raw = canonical(risk_policy.manifest())
    registered_risk = ledger.policies.get(risk_policy.policy_id)
    if (type(risk_policy) is not PaperDefaultPolicy
            or type(registered_risk) is not PaperDefaultPolicy
            or canonical(registered_risk.manifest()) != risk_raw
            or state.get("policy_bindings", {}).get(risk_policy.policy_id) != risk_raw):
        raise _refusal(_MISMATCH, "the exact approved risk identity is not registered and bound")

    try:
        manifest_value = json.loads(manifest)
        if canonical(manifest_value) != manifest:
            raise ValueError("noncanonical registered manifest")
        exit_block = daily_held_exit_capability(manifest_value)
    except Exception as exc:
        raise _refusal(_MISMATCH, "the registered policy is not a strict /11 held-exit contract") from exc
    expected_risk_digest = hashlib.sha256(risk_raw.encode("utf-8")).hexdigest()
    if (binding.policy.policy_id != policy_id
            or exit_block["risk_policy_id"] != risk_policy.policy_id
            or exit_block["risk_policy_digest"] != expected_risk_digest
            or exit_block["risk_policy_known_at"] != risk_policy.known_at
            or exit_block["scope_id"] != scope.scope_id
            or exit_block["calendar_id"] != scope.calendar_id
            or exit_block["calendar_digest"] != hashlib.sha256(
                canonical(list(scope.trading_days)).encode("utf-8")
            ).hexdigest()
            or exit_block["configuration_id"] != root_spec.account_configuration_digest
            or exit_block["held_instrument_ids"] != held_instrument_ids):
        raise _refusal(_MISMATCH, "the /11 references differ from the actual risk, calendar, scope or held set")

    if (canonical(rebuilt.manifest()) != manifest
            or canonical(binding.policy.manifest()) != manifest):
        raise _refusal(_MISMATCH, "the exact /11 policy does not rebuild from actual holdings and approval")
    return scope.scope_id


def _prepare_daily_scope_session_recovery(
    *,
    profile,
    configuration,
    profile_lease,
    ledger,
    session,
    scheduler,
    snapshot_store,
    strategy_version,
    jobs_path,
):
    """Read-only proof for one committed-but-unrecorded daily-scope BIND.

    Returns the exact original-owner plan, or ``None`` when the Session
    binding hash is already current (nothing to reconcile).  Every refusal
    happens before any write; this function never mutates durable state or
    in-memory Session caches.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.daily_scope_archive import read_daily_scope_task_identity
    from aq_next.daily_scope_binding import parse_daily_scope_task_binding
    from aq_next.daily_scope_lineage import read_daily_scope_lineage
    from aq_next.daily_scope_preparation import rehydrate_daily_scope_task_draft
    from aq_next.execution.paper_default_policy import PaperDefaultPolicy
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_application import spec_from_account_configuration
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import (
        PaperSessionError,
        PaperSessionStore,
        _digest,
        _ledger_binding,
        _profile_binding,
    )
    from aq_next.persistence.ledger import (
        LedgerError,
        PaperLedgerStore,
        anchor_state,
        canonical,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    # --- exact original owners -------------------------------------------
    try:
        if not isinstance(profile, Path) or type(profile_lease) is not ProfileLease:
            raise _refusal(_OWNER, "the original Path and ProfileLease are required")
        profile = profile.resolve(strict=True)
        profile_lease.assert_owner()
        if profile_lease.profile_root.resolve(strict=True) != profile:
            raise _refusal(_OWNER, "profile and lease root differ")
        if type(ledger) is not PaperLedgerStore or ledger.profile_lease is not profile_lease:
            raise _refusal(_OWNER, "the original Ledger owner differs")
        if type(session) is not PaperSessionStore or session._profile_lease is not profile_lease:
            raise _refusal(_OWNER, "the original Session owner differs")
        if session.profile_dir.resolve(strict=True) != profile:
            raise _refusal(_OWNER, "Session and profile roots differ")
        if type(scheduler) is not PaperScheduler or scheduler._profile_lease is not profile_lease:
            raise _refusal(_OWNER, "the original Scheduler owner differs")
        if scheduler.profile_dir.resolve(strict=True) != profile:
            raise _refusal(_OWNER, "Scheduler and profile roots differ")
        if type(snapshot_store) is not SnapshotStore or snapshot_store._profile_lease is not profile_lease:
            raise _refusal(_OWNER, "the original Snapshot store owner differs")
        if (not isinstance(jobs_path, Path) or type(strategy_version) is not str or not strategy_version):
            raise _refusal(_OWNER, "the original Jobs path and strategy identity are required")
        jobs_path = jobs_path.resolve(strict=True)
        jobs_path.relative_to(profile)
    except DailyScopeSessionRecoveryError:
        raise
    except Exception as exc:
        raise _refusal(_OWNER, "inputs are not the original profile owners") from exc

    # --- saved original CONFIG/7 root -------------------------------------
    if type(configuration) is not dict:
        raise _refusal(_CONFIG, "the saved original configuration is required")
    try:
        saved = inspect_account_configuration(profile)
    except Exception as exc:
        raise _refusal(_CONFIG, "the saved configuration is unavailable") from exc
    if (saved.get("status") != "CONFIGURED" or saved.get("configuration") != configuration
            or configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7"):
        raise _refusal(_CONFIG, "input is not the saved original CONFIG/7 root")
    try:
        spec = spec_from_account_configuration(
            configuration,
            **{name: configuration[name] for name in (
                "model_grant_id", "model_grant_version", "model_account_id",
                "model_name", "model_provider_id",
            )},
        )
    except Exception as exc:
        raise _refusal(_CONFIG, "the saved configuration does not rebuild the original spec") from exc
    if (spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or spec.account_configuration_digest != configuration.get("digest")
            or spec.strategy_version != strategy_version
            or session._configuration_digest != configuration.get("digest")):
        raise _refusal(_CONFIG, "spec, Session and saved configuration identity differ")

    # The lineage reader identity-checks the registry object itself; use the
    # original Ledger-held root policy object instead of a rebuilt duplicate.
    registered_root = ledger.policies.get(spec.policy.policy_id)
    if (type(registered_root) is not PaperDefaultPolicy
            or canonical(registered_root.manifest()) != canonical(spec.policy.manifest())):
        raise _refusal(_CONFIG, "the Ledger registry does not hold the saved root policy")
    spec = replace(spec, policy=registered_root)

    # --- original Session identity ----------------------------------------
    try:
        meta, rows, head, _previous_head = session._read_verified()
    except Exception as exc:
        raise _refusal(_SESSION, "the original Session record is unavailable") from exc
    if (meta.get("schema") != session.SCHEMA
            or meta.get("profile_binding") != _profile_binding(profile)
            or meta.get("account_id") != spec.account_id
            or meta.get("mode") != "PAPER"
            or meta.get("strategy_version") != strategy_version
            or meta.get("configuration_digest") != configuration.get("digest")
            or meta.get("broker_capability") is not False
            or meta.get("live_capability") is not False):
        raise _refusal(_SESSION, "Session identity differs from the original account")

    # --- current Ledger state ---------------------------------------------
    try:
        state = ledger.snapshot()
    except Exception as exc:
        raise _refusal(_LEDGER, "the original Ledger snapshot is unavailable") from exc
    if type(state) is not dict:
        raise _refusal(_LEDGER, "the original Ledger snapshot is malformed")
    try:
        initial_ok = Decimal(str(state.get("initial_cash"))) == Decimal(str(spec.initial_cash))
    except Exception:
        initial_ok = False
    if (state.get("origin") != "PAPER_DEFAULT"
            or state.get("account_id") != spec.account_id
            or not initial_ok):
        raise _refusal(_CONFIG, "account, initial cash or origin differs from the saved root")
    policies = state.get("policy_bindings")
    calendars = state.get("calendar_bindings")
    if type(policies) is not dict or type(calendars) is not dict:
        raise _refusal(_LEDGER, "Ledger binding maps are malformed")
    if (policies.get(spec.policy.policy_id) != canonical(spec.policy.manifest())
            or calendars.get(spec.calendar_id) != list(spec.calendar_days)):
        raise _refusal(_CONFIG, "the original root policy/calendar binding changed")
    if state.get("hard_lock") or state.get("timing_pending") or "pending_changes" in state:
        raise _refusal(_STAGE, "the Ledger is not a settled post-bind state")

    # --- Session-recorded vs Ledger-committed BIND commands ----------------
    recorded: dict[str, tuple] = {}
    for row_key, row_kind, row_body, row_hash, row_seq in rows:
        if row_kind == "CONTROL" and row_key.startswith(_CONTROL_PREFIX):
            recorded[row_key[len(_CONTROL_PREFIX):]] = (row_body, row_hash, row_seq)
    events = _bind_command_events(ledger)
    from aq_next.paper_daily_source_transition import (
        DailySourceTransitionError, daily_source_transition_bind_cut,
    )

    try:
        adopted_through = daily_source_transition_bind_cut(profile, configuration, ledger)
    except DailySourceTransitionError as exc:
        raise _refusal(_MISMATCH, exc.code) from exc
    if adopted_through is not None:
        events = [(seq, key) for seq, key in events if seq > adopted_through]
        if not events and not recorded and meta.get("ledger_binding_hash") == _ledger_binding(state):
            return None
    if not events:
        raise _refusal(_INCOMPLETE, "no committed BIND command exists for the stale Session hash")
    event_keys = [key for _seq, key in events]
    if not set(recorded) <= set(event_keys):
        raise _refusal(_MISMATCH, "a Session BIND control has no matching Ledger command")
    unrecorded = [key for key in event_keys if key not in recorded]

    current_hash = _ledger_binding(state)
    if meta.get("ledger_binding_hash") == current_hash:
        if unrecorded:
            raise _refusal(_MISMATCH, "an unrecorded BIND command contradicts the current Session hash")
        return None

    # --- exact pending fault stage ----------------------------------------
    if len(unrecorded) > 1:
        raise _refusal(_STAGE, "more than one BIND command lacks its Session record")
    if unrecorded:
        target = unrecorded[0]
        control_present = False
        if event_keys[-1] != target:
            raise _refusal(_STAGE, "the unrecorded BIND command is not the latest Ledger append")
    else:
        target = event_keys[-1]
        control_present = True
    parent_bind = False
    held_exit_bind = False
    command_suffix = None
    if target.startswith(_COMMAND_PREFIX):
        scope_id = target[len(_COMMAND_PREFIX):]
    elif target.startswith(_PARENT_COMMAND_PREFIX):
        parent_bind = True
        command_suffix = target[len(_PARENT_COMMAND_PREFIX):]
        if not command_suffix:
            raise _refusal(_STAGE, "the pending parent BIND command has no policy identity")
        scope_id = command_suffix
    elif target.startswith(_HELD_EXIT_COMMAND_PREFIX):
        held_exit_bind = True
        command_suffix = target[len(_HELD_EXIT_COMMAND_PREFIX):]
        if re.fullmatch(r"[0-9a-f]{64}", command_suffix) is None:
            raise _refusal(_STAGE, "the held-exit BIND command does not name one exact archive digest")
        scope_id = None
    else:
        raise _refusal(
            _STAGE,
            "the pending BIND command is not a daily-scope task, parent bind or held-exit bind: " + target[:80],
        )

    # --- exact COMMITTED command/result ------------------------------------
    try:
        receipt = ledger.command_receipt(target)
    except LedgerError as exc:
        raise _refusal(_LEDGER, "the BIND command receipt is unavailable") from exc
    if receipt.get("status") in {"ABSENT", "PENDING", "UNVERIFIED"}:
        raise _refusal(_INCOMPLETE, "the BIND command is not COMMITTED")
    request = receipt.get("request")
    payload = request.get("payload") if type(request) is dict else None
    result = receipt.get("result")
    if (receipt.get("status") != "COMMITTED" or receipt.get("action") != _BIND_ACTION
            or type(request) is not dict or type(payload) is not dict
            or payload.get("action") != _BIND_ACTION
            or type(result) is not dict or result.get("status") != "BOUND"):
        raise _refusal(_MISMATCH, "the committed BIND command/result is malformed")
    policy_id = payload.get("policy_id")
    calendar_id = payload.get("calendar_id")
    command_days = payload.get("calendar_days")
    expected_version = request.get("expected_version")
    if (type(policy_id) is not str or not policy_id
            or type(calendar_id) is not str or not calendar_id
            or type(command_days) is not list or not command_days
            or any(type(day) is not str or not day for day in command_days)
            or type(expected_version) is not int
            or result.get("policy_id") != policy_id
            or result.get("calendar_id") != calendar_id
            or type(result.get("version")) is not int
            or result["version"] != expected_version + 1):
        raise _refusal(_MISMATCH, "the BIND command does not describe the exact pending append")
    if parent_bind and command_suffix != policy_id:
        raise _refusal(_MISMATCH, "the parent BIND suffix differs from the committed policy id")
    if result["version"] != state.get("version"):
        raise _refusal(_STAGE, "the Ledger advanced past the interrupted bind")
    manifest = policies.get(policy_id)
    bound_days = calendars.get(calendar_id)
    if manifest is None or bound_days != command_days:
        raise _refusal(_MISMATCH, "the Ledger does not contain the exact committed binding")
    if payload.get("policy_digest") != hashlib.sha256(manifest.encode("utf-8")).hexdigest():
        raise _refusal(_MISMATCH, "the committed policy digest differs from the bound manifest")

    # --- existing CONTROL row (recorded-but-unrefreshed subcase) -----------
    if control_present:
        body, binding_hash, _row_seq = recorded[target]
        binding = body.get("binding") if type(body) is dict else None
        stored_receipt = body.get("receipt") if type(body) is dict else None
        if (type(body) is not dict or set(body) != {"binding", "receipt"}
                or type(binding) is not dict or stored_receipt != result
                or _digest(binding) != binding_hash):
            raise _refusal(_MISMATCH, "the existing Session CONTROL differs from the committed result")
        jobs_count = binding.get("jobs_anchor_count")
        jobs_digest = binding.get("jobs_anchor_digest")
        if (binding.get("action") != _BIND_ACTION
                or binding.get("control_key") != target
                or binding.get("account_id") != spec.account_id
                or binding.get("mode") != "PAPER"
                or binding.get("ledger_version") != state.get("version")
                or binding.get("new_enabled") != state.get("new_enabled")
                or binding.get("receipt_hash") != _digest(stored_receipt)
                or binding.get("ledger_state_hash") != _digest(anchor_state(state))
                or type(jobs_count) is not int or jobs_count < 0
                or type(jobs_digest) is not str or len(jobs_digest) != 64):
            raise _refusal(_MISMATCH, "the existing Session CONTROL binding is not the original record")

    # --- audit event proves the exact post-bind state ----------------------
    try:
        facts = ledger.event_facts(command_key=target)
    except LedgerError as exc:
        raise _refusal(_INCOMPLETE, "the BIND command has no unique audit event") from exc
    audit_rows = facts.get("rows") if type(facts) is dict else None
    if type(audit_rows) is not list or len(audit_rows) != 1:
        raise _refusal(_INCOMPLETE, "the BIND command audit event is not unique")
    audit = audit_rows[0].get("body") if type(audit_rows[0]) is dict else None
    details = audit.get("details") if type(audit) is dict else None
    audit_command = details.get("command") if type(details) is dict else None
    state_hash = hashlib.sha256(canonical(anchor_state(state)).encode("utf-8")).hexdigest()
    if (type(audit) is not dict or audit.get("action") != _BIND_ACTION
            or audit.get("version") != state.get("version")
            or audit.get("state_hash") != state_hash
            or type(audit_command) is not dict
            or audit_command.get("key") != target
            or canonical(request) != audit_command.get("body")
            or canonical(result) != audit_command.get("result")
            or details.get("payload") != payload):
        raise _refusal(_MISMATCH, "the audit event does not prove this exact post-bind Ledger state")

    # --- exact append-only delta against the old Session hash --------------
    def _pre_state(drop_policy: bool, drop_calendar: bool) -> dict:
        pre_policies = dict(policies)
        pre_calendars = dict(calendars)
        if drop_policy:
            pre_policies.pop(policy_id, None)
        if drop_calendar:
            pre_calendars.pop(calendar_id, None)
        value = dict(state)
        value["policy_bindings"] = pre_policies
        value["calendar_bindings"] = pre_calendars
        value["version"] = expected_version
        return value

    lineage = None
    if parent_bind or held_exit_bind:
        try:
            lineage = read_daily_scope_lineage(
                scheduler=scheduler, ledger=ledger, store=snapshot_store, root_spec=spec,
            )
        except Exception as exc:
            raise _refusal(_MISMATCH, "the original scope lineage is unavailable") from exc
        if (calendar_id != lineage.current.calendar_id
                or command_days != list(lineage.current.trading_days)):
            stage = "parent" if parent_bind else "held-exit"
            raise _refusal(_STAGE, f"the {stage} BIND does not use the existing current scope calendar")

    matches = []
    variants = ((True, False),) if parent_bind or held_exit_bind else (
        (True, True), (True, False), (False, True),
    )
    for drop_policy, drop_calendar in variants:
        candidate = _pre_state(drop_policy, drop_calendar)
        if _ledger_binding(candidate) == meta["ledger_binding_hash"]:
            matches.append(candidate)
    if len(matches) != 1:
        raise _refusal(_MISMATCH, "the old Session hash does not prove one exact append-only delta")
    pre_state = matches[0]

    # --- parent lineage and archived pre-bind identity ---------------------
    if lineage is None:
        try:
            lineage = read_daily_scope_lineage(
                scheduler=scheduler, ledger=ledger, store=snapshot_store, root_spec=spec,
            )
        except Exception as exc:
            raise _refusal(_MISMATCH, "the original scope lineage is unavailable") from exc
    if parent_bind:
        parent = lineage.current
        if policy_id == parent.policy.policy_id:
            raise _refusal(_MISMATCH, "the parent BIND repeats the current scope policy")
        if (calendar_id != parent.calendar_id
                or command_days != list(parent.trading_days)
                or pre_state.get("calendar_bindings", {}).get(calendar_id) != command_days):
            raise _refusal(_MISMATCH, "the parent BIND changes the existing current scope calendar")
        scope_id = parent.scope_id
        _prove_parent_risk_binding(
            profile=profile, configuration=configuration, profile_lease=profile_lease,
            ledger=ledger, scheduler=scheduler, lineage=lineage,
            root_policy=registered_root, policy_id=policy_id, manifest=manifest,
            calendar_id=calendar_id, command_days=command_days, state=state,
        )
    elif held_exit_bind:
        current = lineage.current
        if (calendar_id != current.calendar_id
                or command_days != list(current.trading_days)
                or pre_state.get("calendar_bindings", {}).get(calendar_id) != command_days):
            raise _refusal(_MISMATCH, "the held-exit BIND added or changed its frozen scope calendar")
        scope_id = _prove_daily_held_exit_binding(
            profile=profile, configuration=configuration,
            profile_lease=profile_lease, ledger=ledger, scheduler=scheduler,
            snapshot_store=snapshot_store, root_spec=spec,
            root_policy=registered_root, lineage=lineage,
            policy_id=policy_id, manifest=manifest,
            calendar_id=calendar_id, command_days=command_days,
            state=state, binding_suffix=command_suffix,
        )
    else:
        if any(version.scope_id == scope_id for version in lineage.versions):
            raise _refusal(_MISMATCH, "the pending scope is already published while the Session hash is stale")
        try:
            encoded = read_daily_scope_task_identity(
                snapshot_store, scope_id,
                expected_account_id=spec.account_id,
                expected_configuration_digest=configuration["digest"],
            )
            binding = parse_daily_scope_task_binding(encoded)
        except Exception as exc:
            raise _refusal(_INCOMPLETE, "the archived pre-bind task identity is unavailable") from exc
        if (binding.get("scope_id") != scope_id
                or binding.get("policy_id") != policy_id
                or binding.get("calendar_id") != calendar_id):
            raise _refusal(_MISMATCH, "the archived task identity differs from the committed command")
        if binding.get("parent_scope_id") != lineage.current.scope_id:
            raise _refusal(_MISMATCH, "the archived task does not extend the current parent lineage")
        parent = lineage.current
        parent_policy = ledger.policies.get(binding.get("parent_policy_id"))
        if (type(parent_policy) is not PaperDefaultPolicy
                or parent_policy.policy_id != binding.get("parent_policy_id")):
            raise _refusal(_MISMATCH, "the original parent policy is not registered in the Ledger")
        parent_raw = canonical(parent_policy.manifest())
        if hashlib.sha256(parent_raw.encode("utf-8")).hexdigest() != binding.get("parent_policy_digest"):
            raise _refusal(_MISMATCH, "the archived parent policy digest differs from the registered policy")
        if policies.get(parent_policy.policy_id) != parent_raw:
            raise _refusal(_MISMATCH, "the original parent policy is not bound in the Ledger")
        attested = {version.policy.policy_id for version in lineage.versions}
        for row_key, row_kind, row_body, _row_hash, _row_seq in rows:
            if row_kind == "CONTROL" and row_key.startswith(_CONTROL_PREFIX) and type(row_body) is dict:
                row_receipt = row_body.get("receipt")
                if type(row_receipt) is dict and type(row_receipt.get("policy_id")) is str:
                    attested.add(row_receipt["policy_id"])
        if binding.get("parent_policy_id") not in attested:
            raise _refusal(_MISMATCH, "the parent policy is not Session-attested")

        # --- deterministic scoped policy/calendar from the archived proposals --
        try:
            verified = scheduler._read_verified()
        except Exception as exc:
            raise _refusal(_LEDGER, "the original Scheduler record is unavailable") from exc
        manifests = verified.get("manifests") if type(verified) is dict else None
        if type(manifests) is not dict:
            raise _refusal(_MISMATCH, "the original Scheduler manifests are unavailable")
        try:
            candidates = [
                schedule
                for identity, (schedule, _digest_value) in manifests.items()
                if lineage.schedule_versions.get(identity) is parent
            ]
        except (TypeError, ValueError) as exc:
            raise _refusal(_MISMATCH, "the Scheduler manifest records are malformed") from exc
        if not candidates:
            raise _refusal(_MISMATCH, "the parent schedule is not installed in the Scheduler")
        prior = max(candidates, key=lambda value: value.version)
        schedule = replace(
            prior, version=prior.version + 1, calendar_id=calendar_id,
            trading_days=tuple(command_days), daily_scope_binding_json=encoded,
        )
        try:
            draft = rehydrate_daily_scope_task_draft(
                snapshot_store, schedule=schedule,
                account_id=spec.account_id, configuration_digest=configuration["digest"],
                parent_scope_id=parent.scope_id, parent_policy=parent_policy,
                calendar_id=parent.calendar_id, trading_days=parent.trading_days,
                universe_id=parent.universe_id,
            )
        except Exception as exc:
            raise _refusal(_MISMATCH, "the archived proposals do not rebuild the committed draft") from exc
        draft_policy = draft.policy_draft.policy
        if (type(draft_policy) is not PaperDefaultPolicy
                or draft_policy.policy_id != policy_id
                or canonical(draft_policy.manifest()) != manifest
                or draft.policy_draft.calendar_id != calendar_id
                or list(draft.policy_draft.trading_days) != command_days
                or draft.binding_json != encoded
                or draft.schedule.calendar_id != calendar_id
                or tuple(draft.schedule.trading_days) != tuple(command_days)):
            raise _refusal(_MISMATCH, "the deterministic scoped policy/calendar differs from the command")
    ledger_policy = ledger.policies.get(policy_id)
    if (type(ledger_policy) is not PaperDefaultPolicy
            or canonical(ledger_policy.manifest()) != manifest
            or tuple(ledger.calendars.get(calendar_id, ())) != tuple(command_days)):
        raise _refusal(_MISMATCH, "the Ledger registries do not hold the exact committed objects")

    # --- original Session integrity against the pre-bind state + Jobs chain
    try:
        session.verify_context(
            ledger_state=pre_state, strategy_version=strategy_version, jobs_path=jobs_path,
        )
    except PaperSessionError as exc:
        if str(exc) == "PAPER_SESSION_JOBS_BINDING_MISMATCH":
            raise _refusal(
                _JOBS_STAGE,
                "the interrupted jobs anchor needs the original anchor repair contract",
            ) from exc
        raise _refusal(_SESSION, "the Session/Jobs chain does not verify the pre-bind state") from exc
    except Exception as exc:
        raise _refusal(_SESSION, "the original Session/Jobs chain is unavailable") from exc

    return _PendingBindSessionRecovery(
        profile=profile, profile_lease=profile_lease, ledger=ledger, session=session,
        snapshot_store=snapshot_store, scheduler=scheduler,
        strategy_version=strategy_version, jobs_path=jobs_path,
        configuration_digest=configuration["digest"], scope_id=scope_id,
        command_key=target, receipt=dict(result), policy_id=policy_id,
        calendar_id=calendar_id, pre_state=pre_state, current_state=dict(state),
        session_head=head, control_present=control_present,
    )


def _commit_daily_scope_session_recovery(plan) -> dict:
    """Explicitly complete only the original Session record/refresh step.

    Re-verifies that the prepared evidence is unchanged, then replays the
    original ``PaperSessionStore.record_control`` contract for that single
    command.  An already recorded CONTROL is not duplicated or rewritten: the
    idempotent replay only performs the original ledger-binding refresh.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import PaperSessionStore, _ledger_binding
    from aq_next.persistence.ledger import PaperLedgerStore, canonical
    from aq_next.persistence.profile_lease import ProfileLease

    if type(plan) is not _PendingBindSessionRecovery:
        raise _refusal(_OWNER, "an exact prepared recovery plan is required")
    lease = plan.profile_lease
    try:
        if type(lease) is not ProfileLease:
            raise _refusal(_OWNER, "the original ProfileLease is required")
        lease.assert_owner()
        if (type(plan.ledger) is not PaperLedgerStore or plan.ledger.profile_lease is not lease
                or type(plan.session) is not PaperSessionStore or plan.session._profile_lease is not lease
                or type(plan.scheduler) is not PaperScheduler or plan.scheduler._profile_lease is not lease
                or type(plan.snapshot_store) is not SnapshotStore
                or plan.snapshot_store._profile_lease is not lease
                or plan.session.profile_dir != plan.profile
                or lease.profile_root.resolve(strict=True) != plan.profile):
            raise _refusal(_OWNER, "prepared owners are no longer the original owners")
        state = plan.ledger.snapshot()
        if type(state) is not dict or canonical(state) != canonical(plan.current_state):
            raise _refusal(_CHANGED, "the Ledger changed after the proof")
        meta, rows, head, _previous_head = plan.session._read_verified()
        if head != plan.session_head or meta.get("ledger_binding_hash") != _ledger_binding(plan.pre_state):
            raise _refusal(_CHANGED, "the Session record changed after the proof")
        row_key = _CONTROL_PREFIX + plan.command_key
        present = [row for row in rows if row[0] == row_key]
        if plan.control_present:
            if (len(present) != 1 or type(present[0][2]) is not dict
                    or present[0][2].get("receipt") != plan.receipt):
                raise _refusal(_CHANGED, "the original Session CONTROL changed after the proof")
        elif present:
            raise _refusal(_CHANGED, "a Session CONTROL appeared after the proof")
        # A frozen dataclass can still contain mutable dictionaries, and its
        # constructor is not authority. Re-run the entire original proof so a
        # changed config, archive, Scheduler or caller-edited plan cannot turn
        # this commit into a general Session binding repair.
        saved = inspect_account_configuration(plan.profile)
        fresh = _prepare_daily_scope_session_recovery(
            profile=plan.profile, configuration=saved.get("configuration"),
            profile_lease=lease, ledger=plan.ledger, session=plan.session,
            scheduler=plan.scheduler, snapshot_store=plan.snapshot_store,
            strategy_version=plan.strategy_version, jobs_path=plan.jobs_path,
        )
        if fresh is None or any(
            getattr(fresh, name) != getattr(plan, name) for name in (
                "configuration_digest", "scope_id", "command_key", "receipt",
                "policy_id", "calendar_id", "pre_state", "current_state",
                "session_head", "control_present",
            )
        ):
            raise _refusal(_CHANGED, "the complete original proof differs from the prepared plan")
    except DailyScopeSessionRecoveryError:
        raise
    except Exception as exc:
        raise _refusal(_CHANGED, "original evidence changed after the proof") from exc

    # --- the explicitly named write: original Session record/refresh only --
    try:
        plan.session.bind_runtime_state(plan.pre_state, plan.jobs_path)
        plan.session.record_control(
            action=_BIND_ACTION, control_key=plan.command_key,
            receipt=dict(plan.receipt), ledger_state=plan.current_state,
        )
        persisted = plan.session.load_control_receipt(
            action=_BIND_ACTION, control_key=plan.command_key,
        )
        if persisted != plan.receipt:
            raise _refusal(_COMMIT, "the original BIND control receipt was not recorded exactly")
        _meta_now, _rows_now, head_now, _now_previous = plan.session._read_verified()
        expected_handles = plan.session_head[0] + (0 if plan.control_present else 1)
        if head_now[0] != expected_handles:
            raise _refusal(_COMMIT, "the Session handle chain changed by an unexpected step")
        meta_now = plan.session.verify_context(
            ledger_state=plan.current_state, strategy_version=plan.strategy_version,
            jobs_path=plan.jobs_path,
        )
        if meta_now.get("ledger_binding_hash") != _ledger_binding(plan.current_state):
            raise _refusal(_COMMIT, "the Session binding hash does not match the committed Ledger state")
        if canonical(plan.ledger.snapshot()) != canonical(plan.current_state):
            raise _refusal(_COMMIT, "the Ledger changed during the Session commit")
    except DailyScopeSessionRecoveryError:
        raise
    except Exception as exc:
        raise _refusal(_COMMIT, "the original Session record/refresh contract failed") from exc
    return {
        "status": "SESSION_BINDING_RECONCILED",
        "scope_id": plan.scope_id,
        "command_key": plan.command_key,
        "control_created": not plan.control_present,
        "ledger_version": plan.current_state["version"],
        "ledger_binding_hash": meta_now["ledger_binding_hash"],
        "broker_capability": False,
        "live_capability": False,
    }


@contextmanager
def _cold_recovery_claim(profile):
    from aq_next.paper_application import _claim_application, _release_application

    _claim_application(profile)
    try:
        yield
    finally:
        _release_application(profile)


def _recover_daily_scope_session_before_open(bootstrap, configuration):
    """Explicit cold Bootstrap recovery, before its resource ledger gate.

    Healthy profiles take the existing binding-hash fast path. This function
    creates no missing durable stores and retains original restore/transfer
    admission. Its only commit is the narrow original Session record above.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.daily_scope_ledger import rehydrate_paper_execution_bindings
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_application import _preflight_recovery_database, spec_from_account_configuration
    from aq_next.paper_bootstrap import BootstrapApplication
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import PaperSessionStore, _ledger_binding
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.persistence.path_guard import assert_owned_directory, assert_regular_owned_file
    from aq_next.persistence.profile_lease import ProfileLease

    if (type(bootstrap) is not BootstrapApplication
            or type(bootstrap._profile_lease) is not ProfileLease
            or bootstrap._paper_application is not None):
        raise _refusal(_OWNER, "the unopened original Bootstrap is required")
    BootstrapApplication._require_restore_clear(bootstrap)
    BootstrapApplication._require_transfer_execution(bootstrap)
    BootstrapApplication._assert_profile(bootstrap)
    if configuration.get("schema") != "AQN-PAPER-ACCOUNT-CONFIG/7":
        return None
    profile = bootstrap._profile_dir.resolve(strict=True)
    lease = bootstrap._profile_lease
    with lease.operation(), _cold_recovery_claim(profile):
        saved = inspect_account_configuration(profile)
        if saved.get("status") != "CONFIGURED" or saved.get("configuration") != configuration:
            raise _refusal(_CONFIG, "the Bootstrap input differs from its saved configuration")
        spec = spec_from_account_configuration(
            configuration, **{name: configuration[name] for name in (
                "model_grant_id", "model_grant_version", "model_account_id",
                "model_name", "model_provider_id",
            )},
        )
        ledger_path = lease.assert_store_path(profile / "paper.sqlite3")
        session_path = lease.assert_store_path(profile / PaperSessionStore.FILE_NAME)
        assert_regular_owned_file(ledger_path)
        assert_regular_owned_file(session_path)
        _preflight_recovery_database(
            ledger_path, {"state", "commands", "audit", "account_setup"}, "LEDGER",
        )
        session = PaperSessionStore(
            profile, profile_lease=lease, configuration_digest=configuration["digest"],
        )
        meta, _rows, _head, _previous_head = session._read_verified()
        ledger = PaperLedgerStore(
            ledger_path, profile_lease=lease,
            policies={spec.policy.policy_id: spec.policy},
            calendars={spec.calendar_id: spec.calendar_days},
        )
        if meta.get("ledger_binding_hash") == _ledger_binding(ledger.snapshot()):
            return None
        rehydrate_paper_execution_bindings(ledger)
        scheduler_path = lease.assert_store_path(profile / PaperScheduler.FILE_NAME)
        assert_regular_owned_file(scheduler_path)
        _preflight_recovery_database(
            scheduler_path, {"metadata", "manifests", "events"}, "SCHEDULER",
        )
        jobs_relative = Path(meta["jobs_file"])
        if jobs_relative.is_absolute() or ".." in jobs_relative.parts:
            raise _refusal(_OWNER, "the Session jobs reference leaves its profile")
        jobs_path = lease.assert_store_path(profile / jobs_relative)
        assert_regular_owned_file(jobs_path)
        assert_owned_directory(profile / "imports")
        assert_regular_owned_file(profile / "imports" / SnapshotStore._LOCK_DATABASE)
        scheduler = PaperScheduler(profile, profile_lease=lease, runner=lambda _task: None)
        store = SnapshotStore(profile / "imports", profile_lease=lease)
        try:
            plan = _prepare_daily_scope_session_recovery(
                profile=profile, configuration=configuration, profile_lease=lease,
                ledger=ledger, session=session, scheduler=scheduler, snapshot_store=store,
                strategy_version=meta["strategy_version"], jobs_path=jobs_path,
            )
            return None if plan is None else _commit_daily_scope_session_recovery(plan)
        finally:
            scheduler.close()


__all__ = ["DailyScopeSessionRecoveryError"]
