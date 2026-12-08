"""Read future scope lineage from the original Ledger and Scheduler owners.

This is a cold integrity/read model, not Source, preset or execution authority.
Only the source/adoption owner may publish a successor. Before research the
actual source pin and the original runtime qualifications remain mandatory.
No registry, financial state, current pointer or artifact is written here.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
import hashlib
import re
from types import MappingProxyType

from aq_next.daily_scope_binding import parse_daily_scope_task_binding
from aq_next.execution.paper_default_policy import PaperDefaultPolicy
from aq_next.persistence.ledger import (
    PaperLedgerStore, canonical, canonical_instrument_identity,
)
from aq_next.persistence.profile_lease import ProfileLease


class DailyScopeLineageError(ValueError):
    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class DailyScopeVersion:
    scope_id: str
    parent_scope_id: str | None
    universe_id: str
    policy: PaperDefaultPolicy
    calendar_id: str
    trading_days: tuple[str, ...]
    symbols: tuple[str, ...]
    binding_json: str | None = None

    def record(self):
        return {
            "schema_id": "AQN-PAPER-DAILY-SCOPE-LINEAGE-VERSION/1",
            "scope_id": self.scope_id,
            "parent_scope_id": self.parent_scope_id,
            "universe_id": self.universe_id,
            "policy_id": self.policy.policy_id,
            "calendar_id": self.calendar_id,
            "trading_days": list(self.trading_days),
            "symbols": list(self.symbols),
            "binding_json": self.binding_json,
            "source_authority": False,
            "activation_authority": False,
        }


@dataclass(frozen=True)
class DailyScopeLineage:
    root: DailyScopeVersion
    current: DailyScopeVersion
    versions: tuple[DailyScopeVersion, ...]
    schedule_versions: object


def _policy_rule_symbol_order(policy: PaperDefaultPolicy) -> tuple[str, ...]:
    """Project the bound policy's exact business order, not the DATA read set."""
    symbols = []
    for rule in policy.rules:
        identity = canonical_instrument_identity(rule.instrument_id)
        if re.fullmatch(r"CN\.(?:SH|SZ|BJ)\.[0-9]{6}", identity) is None:
            raise ValueError("invalid policy rule symbol")
        _prefix, exchange, code = identity.split(".")
        symbols.append(f"{code}.{exchange}")
    if not symbols or len(symbols) != len(set(symbols)):
        raise ValueError("invalid policy rule scope")
    return tuple(symbols)


def root_daily_scope_version(spec):
    from aq_next.paper_application import PaperApplicationSpec

    if (type(spec) is not PaperApplicationSpec
            or spec.account_configuration_schema != "AQN-PAPER-ACCOUNT-CONFIG/7"
            or type(spec.policy) is not PaperDefaultPolicy
            or spec.policy.manifest().get("implementation") != "paper-default-policy/10"):
        raise DailyScopeLineageError("DAILY_SCOPE_ROOT_INVALID")
    identity = hashlib.sha256(canonical({
        "account_id": spec.account_id,
        "configuration_digest": spec.account_configuration_digest,
    }).encode("utf-8")).hexdigest()
    return DailyScopeVersion(
        scope_id="daily-scope-root-" + identity,
        parent_scope_id=None,
        universe_id="daily-universe-root-" + identity,
        policy=spec.policy,
        calendar_id=spec.calendar_id,
        trading_days=spec.calendar_days,
        symbols=spec.symbols,
    )


def _consumed_successor(schedule, verified):
    """A cadence change still needs the original consumed preset CAS."""
    from aq_next.paper_scheduler import PaperScheduler

    consumed = {
        binding["activation_generation"]
        for task in verified["tasks"].values()
        if isinstance(binding := task.get("preset_activation_binding"), dict)
    }
    for _key, request, receipt in verified.get("preset_activations", ()):
        if receipt["activation_generation"] not in consumed:
            continue
        raw = request.get("successor_manifest")
        if raw is not None and PaperScheduler._manifest_from_body(raw) == schedule:
            return True
    return False


def read_daily_scope_lineage(*, scheduler, ledger, store, root_spec):
    """Return only original bound history, with every cold proposal checked.

    This does not select an approved risk preset or prove present source use.
    A stored successor may require renewed original Source before execution.
    The caller's root spec must already be bound by the original App owner.
    """
    from aq_next.data.snapshots import SnapshotStore
    from aq_next.daily_scope_preparation import rehydrate_daily_scope_task_draft
    from aq_next.paper_account_config import _preset_policy_nonrisk_projection
    from aq_next.paper_scheduler import PaperScheduler

    if (type(scheduler) is not PaperScheduler or type(ledger) is not PaperLedgerStore
            or type(store) is not SnapshotStore or type(ledger.profile_lease) is not ProfileLease
            or scheduler._profile_lease is not ledger.profile_lease
            or store._profile_lease is not ledger.profile_lease):
        raise DailyScopeLineageError("DAILY_SCOPE_LINEAGE_OWNER_INVALID")
    root = root_daily_scope_version(root_spec)
    lease = ledger.profile_lease
    with lease.operation():
        lease.assert_owner()
        state = ledger.snapshot()
        verified = scheduler._read_verified()
        if (state.get("origin") != "PAPER_DEFAULT"
                or state.get("account_id") != root_spec.account_id
                or ledger.policies.get(root.policy.policy_id) is not root.policy
                or tuple(ledger.calendars.get(root.calendar_id, ())) != root.trading_days):
            raise DailyScopeLineageError("DAILY_SCOPE_LINEAGE_ROOT_MISMATCH")
        try:
            entries = sorted(
                (version, entry[0])
                for (schedule_id, version), entry in verified["manifests"].items()
                if schedule_id == root_spec.schedule.schedule_id
            )
            if (not entries or entries[0] != (root_spec.schedule.version, root_spec.schedule)
                    or [version for version, _ in entries]
                    != list(range(entries[0][0], entries[-1][0] + 1))):
                raise ValueError("initial schedule or version chain differs")
            by_scope = {root.scope_id: root}
            by_schedule = {}
            current = root
            prior_schedule = None
            for _version, schedule in entries:
                encoded = schedule.daily_scope_binding_json
                if encoded is None:
                    if (current is not root or schedule.calendar_id != root.calendar_id
                            or schedule.trading_days != root.trading_days):
                        raise ValueError("a successor dropped its scope reference")
                    if prior_schedule is not None and not _consumed_successor(schedule, verified):
                        raise ValueError("a cadence change has no consumed preset CAS")
                    by_schedule[(schedule.schedule_id, schedule.version)] = root
                    prior_schedule = schedule
                    continue
                binding = parse_daily_scope_task_binding(encoded)
                if (binding["account_id"] != root_spec.account_id
                        or binding["root_configuration_digest"] != root_spec.account_configuration_digest):
                    raise ValueError("account or root configuration differs")
                previous = by_scope.get(binding["scope_id"])
                if previous is not None:
                    if (previous is not current or previous.binding_json != encoded
                            or previous.calendar_id != schedule.calendar_id
                            or previous.trading_days != schedule.trading_days):
                        raise ValueError("scope reference was changed or rolled back")
                    if not _consumed_successor(schedule, verified):
                        raise ValueError("a cadence change has no consumed preset CAS")
                    by_schedule[(schedule.schedule_id, schedule.version)] = previous
                    prior_schedule = schedule
                    continue
                if binding["parent_scope_id"] != current.scope_id:
                    raise ValueError("successor does not extend the current lineage")
                if (prior_schedule is None or replace(
                    schedule, version=prior_schedule.version,
                    calendar_id=prior_schedule.calendar_id, trading_days=prior_schedule.trading_days,
                    daily_scope_binding_json=prior_schedule.daily_scope_binding_json,
                ) != prior_schedule):
                    raise ValueError("a scope successor changed protected schedule terms")
                parent_policy = ledger.policies.get(binding["parent_policy_id"])
                if (type(parent_policy) is not PaperDefaultPolicy
                        or state["policy_bindings"].get(parent_policy.policy_id)
                        != canonical(parent_policy.manifest())
                        or _preset_policy_nonrisk_projection(parent_policy.manifest())
                        != _preset_policy_nonrisk_projection(current.policy.manifest())):
                    raise ValueError("parent is not an already-bound compatible policy")
                draft = rehydrate_daily_scope_task_draft(
                    store,
                    schedule=schedule,
                    account_id=root_spec.account_id,
                    configuration_digest=root_spec.account_configuration_digest,
                    parent_scope_id=current.scope_id,
                    parent_policy=parent_policy,
                    calendar_id=current.calendar_id,
                    trading_days=current.trading_days,
                    universe_id=current.universe_id,
                )
                policy = ledger.policies.get(draft.policy_draft.policy.policy_id)
                if (type(policy) is not PaperDefaultPolicy
                        or canonical(policy.manifest()) != canonical(draft.policy_draft.policy.manifest())
                        or state["policy_bindings"].get(policy.policy_id) != canonical(policy.manifest())
                        or state["calendar_bindings"].get(schedule.calendar_id) != list(schedule.trading_days)
                        or tuple(ledger.calendars.get(schedule.calendar_id, ())) != schedule.trading_days):
                    raise ValueError("successor is not bound in the original ledger")
                # A calendar-only successor inherits the already-bound rule
                # order. A universe successor has its own proposal order.
                symbols = _policy_rule_symbol_order(policy)
                current = DailyScopeVersion(
                    scope_id=binding["scope_id"], parent_scope_id=current.scope_id,
                    universe_id=binding["universe_id"], policy=policy,
                    calendar_id=schedule.calendar_id, trading_days=schedule.trading_days,
                    symbols=symbols, binding_json=encoded,
                )
                by_scope[current.scope_id] = current
                by_schedule[(schedule.schedule_id, schedule.version)] = current
                prior_schedule = schedule
            head = verified["state"]
            if by_schedule.get((head["schedule_id"], head["manifest_version"])) is not current:
                raise ValueError("current scheduler head differs from lineage")
            if canonical(ledger.snapshot()) != canonical(state):
                raise ValueError("ledger changed during the lineage read")
            return DailyScopeLineage(
                root=root, current=current, versions=tuple(by_scope.values()),
                schedule_versions=MappingProxyType(by_schedule),
            )
        except DailyScopeLineageError:
            raise
        except Exception as exc:
            raise DailyScopeLineageError("DAILY_SCOPE_LINEAGE_INVALID") from exc
