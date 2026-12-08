"""Resolve one durable Paper research task to its immutable daily scope.

This is a read-only selection model.  A schedule binding is data only: it
never becomes Source, preset, qualification or execution authority.  The
selector accepts the original App-owned Scheduler/Ledger/SnapshotStore
owners, verifies the exact live ProfileLease, and chooses the scope mapped to
the requested task's own ``(schedule_id, manifest_version)``.  It never
selects the latest scope for an older task and performs no writes.
"""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime

from aq_next.daily_scope_lineage import (
    DailyScopeVersion,
    read_daily_scope_lineage,
)
from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_scheduler import (
    PaperScheduler,
    ScheduleManifest,
    ScheduledPaperResearch,
)
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_lease import ProfileLease


class DailyScopeTaskError(ValueError):
    """Stable public refusal for task-to-scope selection."""

    def __init__(self, code: str, detail: str = "") -> None:
        self.code = code
        self.detail = detail
        super().__init__(f"{code}: {detail}" if detail else code)


@dataclass(frozen=True)
class DailyScopeTaskContext:
    """Immutable selection result; it carries no readiness or authority seal."""

    task_key: str
    schedule: ScheduleManifest
    scope: DailyScopeVersion
    root_configuration_digest: str


def _invalid(code: str, detail: str = "") -> DailyScopeTaskError:
    return DailyScopeTaskError(code, detail)


def _validate_request_shape(task: ScheduledPaperResearch) -> None:
    if type(task.mode) is not str or task.mode != "PAPER_RESEARCH":
        raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", "mode")
    for name in (
        "task_key",
        "schedule_id",
        "manifest_digest",
        "calendar_id",
        "scheduled_for",
        "clock_lower",
        "clock_upper",
        "clock_origin",
    ):
        if type(getattr(task, name)) is not str or not getattr(task, name):
            raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", name)
    if type(task.manifest_version) is not int or task.manifest_version < 1:
        raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", "manifest_version")
    if task.daily_scope_binding_json is not None and (
        type(task.daily_scope_binding_json) is not str
        or not task.daily_scope_binding_json
    ):
        raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", "daily_scope_binding_json")
    if task.preset_activation_binding is not None and type(
        task.preset_activation_binding
    ) is not dict:
        raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", "preset_activation_binding")


def _validate_clock(value: str, name: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(value)
    except (TypeError, ValueError) as exc:
        raise _invalid("DAILY_SCOPE_TASK_CLOCK_INVALID", name) from exc
    if parsed.tzinfo is None:
        raise _invalid("DAILY_SCOPE_TASK_CLOCK_INVALID", name)
    return parsed


def _match_identity(task: ScheduledPaperResearch, actual: Mapping) -> None:
    for name in (
        "task_key",
        "schedule_id",
        "manifest_version",
        "manifest_digest",
        "calendar_id",
        "scheduled_for",
        "clock_lower",
        "clock_upper",
        "clock_origin",
    ):
        expected = getattr(task, name)
        observed = actual.get(name)
        if type(observed) is not type(expected) or observed != expected:
            raise _invalid("DAILY_SCOPE_TASK_IDENTITY_MISMATCH", name)

    lower = _validate_clock(task.clock_lower, "clock_lower")
    upper = _validate_clock(task.clock_upper, "clock_upper")
    if lower > upper:
        raise _invalid("DAILY_SCOPE_TASK_CLOCK_INVALID", "clock_bounds")

    actual_has_binding = "daily_scope_binding_json" in actual
    if actual_has_binding != (task.daily_scope_binding_json is not None):
        raise _invalid("DAILY_SCOPE_TASK_BINDING_MISMATCH", "presence")
    if actual_has_binding and actual["daily_scope_binding_json"] != task.daily_scope_binding_json:
        raise _invalid("DAILY_SCOPE_TASK_BINDING_MISMATCH", "daily_scope_binding_json")

    actual_has_preset = "preset_activation_binding" in actual
    if actual_has_preset != (task.preset_activation_binding is not None):
        raise _invalid("DAILY_SCOPE_TASK_BINDING_MISMATCH", "preset_presence")
    if actual_has_preset:
        observed = actual["preset_activation_binding"]
        if type(observed) is not dict or observed != task.preset_activation_binding:
            raise _invalid("DAILY_SCOPE_TASK_BINDING_MISMATCH", "preset_activation_binding")


def resolve_daily_scope_task_context(
    *,
    scheduler,
    ledger,
    snapshot_store,
    root_spec,
    task,
) -> DailyScopeTaskContext:
    """Return the immutable schedule/scope pair owned by one durable task.

    The call is read-only.  Original Lease/Scheduler/Lineage exceptions keep
    their stable codes; selector-specific refusals expose ``DailyScopeTaskError
    .code``.
    """
    if (
        type(scheduler) is not PaperScheduler
        or type(ledger) is not PaperLedgerStore
        or type(snapshot_store) is not SnapshotStore
        or type(ledger.profile_lease) is not ProfileLease
        or scheduler._profile_lease is not ledger.profile_lease
        or snapshot_store._profile_lease is not ledger.profile_lease
    ):
        raise _invalid("DAILY_SCOPE_TASK_OWNER_INVALID")
    if type(task) is not ScheduledPaperResearch:
        raise _invalid("DAILY_SCOPE_TASK_REQUEST_INVALID", "task type")
    _validate_request_shape(task)

    lease = ledger.profile_lease
    with lease.operation():
        lease.assert_owner()
        lineage = read_daily_scope_lineage(
            scheduler=scheduler,
            ledger=ledger,
            store=snapshot_store,
            root_spec=root_spec,
        )
        verified = scheduler._read_verified()
        actual = verified["tasks"].get(task.task_key)
        if type(actual) is not dict:
            raise _invalid("DAILY_SCOPE_TASK_MISSING", task.task_key)
        _match_identity(task, actual)

        key = (task.schedule_id, task.manifest_version)
        entry = verified["manifests"].get(key)
        if entry is None or type(entry) is not tuple or len(entry) != 2:
            raise _invalid("DAILY_SCOPE_TASK_MANIFEST_MISSING", repr(key))
        manifest, manifest_digest = entry
        if (
            type(manifest) is not ScheduleManifest
            or type(manifest_digest) is not str
            or manifest_digest != task.manifest_digest
            or manifest.schedule_id != task.schedule_id
            or manifest.version != task.manifest_version
            or manifest.calendar_id != task.calendar_id
            or manifest.daily_scope_binding_json != task.daily_scope_binding_json
        ):
            raise _invalid("DAILY_SCOPE_TASK_MANIFEST_MISMATCH")

        selected = lineage.schedule_versions.get(key)
        if selected is None:
            raise _invalid("DAILY_SCOPE_TASK_SCOPE_MISSING", repr(key))
        if manifest.daily_scope_binding_json is None:
            if selected is not lineage.root:
                raise _invalid("DAILY_SCOPE_TASK_SCOPE_MISMATCH", "root branch")
        elif selected.binding_json != manifest.daily_scope_binding_json:
            raise _invalid("DAILY_SCOPE_TASK_SCOPE_MISMATCH", "binding branch")

        return DailyScopeTaskContext(
            task_key=task.task_key,
            schedule=manifest,
            scope=selected,
            root_configuration_digest=root_spec.account_configuration_digest,
        )


__all__ = [
    "DailyScopeTaskContext",
    "DailyScopeTaskError",
    "resolve_daily_scope_task_context",
]
