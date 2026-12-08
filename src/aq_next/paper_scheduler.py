"""Persistent, fail-closed scheduling for Paper research callbacks only.

The scheduler grants no trading authority.  It never imports a ledger, broker,
or live adapter and only invokes the explicitly injected research callback.
Tasks are durably marked RUNNING before user code is called, so an interrupted
task is sealed on recovery and is never replayed.
"""
from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import closing
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import math
import re
import os
from pathlib import Path
import sqlite3
import tempfile
from threading import Lock, RLock, get_ident, local
from typing import Any
from weakref import WeakSet

from aq_next.daily_scope_binding import (
    DailyScopeBindingError,
    canonical_daily_scope_task_binding,
    parse_daily_scope_task_binding,
)
from aq_next.persistence.path_guard import (
    PathGuardError,
    assert_owned_directory,
    assert_regular_owned_file,
    assert_sqlite_owned_paths,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
_ANCHOR_MAGIC = "ASTRAQUANT_NEXT_PAPER_SCHEDULER_ANCHOR_V1"
_MAX_OUTCOME_BYTES = 256 * 1024
_MAX_OUTCOME_DEPTH = 6
_MAX_OUTCOME_ITEMS = 8192
_MAX_OUTCOME_KEYS = 4096
_MAX_OUTCOME_STRING = 4096
_RESEARCH_FOLLOWUP_KINDS = frozenset({"NEWS_FOLLOWUP", "ANALYSIS_ONLY", "SOURCE_REFRESH"})
_RESEARCH_FOLLOWUP_EVENT = "RESEARCH_FOLLOWUP_RECORDED"
_NEWS_FOLLOWUP_STATE_SCHEMA = "AQN-PAPER-NEWS-FOLLOWUP-STATE/1"
_MAX_FOLLOWUP_REPORT_BYTES = 64 * 1024
_MAX_FOLLOWUP_OBSERVATION_BYTES = 2 * 1024 * 1024
_MAX_FOLLOWUP_FINGERPRINTS = 20_000
_MAX_IDENTIFIER_CHARS = 128
_MAX_CLOCK_ORIGIN_CHARS = 256
_SHA256_LOWER = re.compile(r"^[0-9a-f]{64}$")
_ROOT_DAILY_NEXT_OPEN_FIELD = "root_daily_next_open"
_ROOT_DAILY_NEXT_OPEN_SCHEMA = "AQN-PAPER-SCHEDULED-NEXT-OPEN/1"
_MAX_CALENDAR_DAYS = 3660
_MAX_RUN_TIMES = 1440
_MAX_SLOTS = 100_000
_MAX_MANIFEST_BYTES = 256 * 1024
_MAX_OBSERVATION_SEGMENT_EVENTS = 200_000
_PROFILE_BACKUP_SCHEDULER_SUCCESSOR_SEAL = object()
_PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK = RLock()
_PROFILE_BACKUP_SCHEDULER_SUCCESSOR_ROWS = local()
_PROFILE_BACKUP_V8_SCHEDULER_REBIND_FIELD = "metadata.profile_binding"
_PROFILE_BACKUP_V8_SCHEDULER_REBIND_OPERATION = "PaperScheduler.profile_binding_rebind"
_PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA = (
    "AQN-PAPER-SCHEDULER-PROFILE-BINDING-REBIND/1"
)
_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE = (
    "scheduler_owner_path_rebindings"
)
_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_DDL = """
CREATE TABLE scheduler_owner_path_rebindings (
    operation_seq INTEGER NOT NULL PRIMARY KEY,
    record_json TEXT NOT NULL,
    record_sha256 TEXT NOT NULL
)
"""
_MAX_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS = 4096


def _profile_backup_scheduler_successor_rows(
) -> dict[int, tuple[object, dict[str, object]]]:
    rows = getattr(_PROFILE_BACKUP_SCHEDULER_SUCCESSOR_ROWS, "rows", None)
    if type(rows) is not dict:
        rows = {}
        _PROFILE_BACKUP_SCHEDULER_SUCCESSOR_ROWS.rows = rows
    return rows


def _profile_backup_scheduler_successor_head(
    *,
    target_owner_row: Mapping[str, object],
    stable_target_semantic_head: str,
    target_profile_id: str,
    target_account_id: str,
    target_profile_binding: str,
    target_root_identity: Mapping[str, str],
    source_cut_id: str,
    source_cut_receipt_sha256: str,
    source_manifest_sha256: str,
    grant_id: str,
    grant_sha256: str,
    stopped_marker_sha256: str,
    target_lease_generation: int,
    target_profile_lease: ProfileLease,
    target_snapshot_cut: object,
) -> str:
    return _digest({
        "owner_id": "PaperScheduler",
        "target_owner_row": dict(target_owner_row),
        "stable_target_semantic_head": stable_target_semantic_head,
        "target_profile_id": target_profile_id,
        "target_account_id": target_account_id,
        "target_profile_binding": target_profile_binding,
        "target_root_identity": dict(target_root_identity),
        "source_cut_id": source_cut_id,
        "source_cut_receipt_sha256": source_cut_receipt_sha256,
        "source_manifest_sha256": source_manifest_sha256,
        "grant_id": grant_id,
        "grant_sha256": grant_sha256,
        "stopped_marker_sha256": stopped_marker_sha256,
        "target_lease_generation": target_lease_generation,
        "target_profile_lease_id": id(target_profile_lease),
        "target_snapshot_cut_id": id(target_snapshot_cut),
    })


def _register_profile_backup_scheduler_successor_row(
    row: object, facts: dict[str, object],
) -> None:
    registering_thread_id = get_ident()
    registering_lease = getattr(row, "_target_profile_lease", None)
    registering_cut = getattr(row, "_target_snapshot_cut", None)
    rows = _profile_backup_scheduler_successor_rows()
    with _PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK:
        for key, (prior, _prior_facts) in tuple(
            rows.items(),
        ):
            prior_lease = getattr(prior, "_target_profile_lease", None)
            prior_cut = getattr(prior, "_target_snapshot_cut", None)
            # Snapshot cuts are thread-bound capabilities. This registry is
            # thread-local, so cleanup can inspect only this thread's cuts.
            # Keep active proofs until their exact cut expires; never evict one.
            if getattr(prior_cut, "owner_thread_id", None) != registering_thread_id:
                continue
            if prior_lease is registering_lease and prior_cut is registering_cut:
                # The just-validated cut is still active; repeated rows bound
                # to that exact lease/cut need no additional lease walk.
                continue
            try:
                prior_lease.assert_snapshot_cut(prior_cut)
            except Exception:
                rows.pop(key, None)
        rows[id(row)] = (row, facts)


def _profile_backup_scheduler_semantic_payload(
    projection: Mapping[str, object],
) -> dict[str, object]:
    payload = {
        key: value for key, value in projection.items()
        if key not in {
            "account_id", "owner_head_sha256", "owner_row", "path_rebindings",
        }
    }
    if type(payload.get("sqlite_schema")) is list:
        payload["sqlite_schema"] = [
            row for row in payload["sqlite_schema"]
            if type(row) is not dict
            or row.get("name") != _PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE
        ]
    if type(payload.get("sqlite_table_columns")) is dict:
        payload["sqlite_table_columns"].pop(
            _PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE,
            None,
        )
    return payload


def _staged_sqlite_identity(path: Path) -> tuple[int, int, int, int, int, str]:
    """Identity-check a consolidated, immutable backup copy only."""
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    before = path.stat()
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for block in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(block)
    after = path.stat()
    before_identity = (
        before.st_dev, before.st_ino, before.st_size,
        before.st_mtime_ns, before.st_ctime_ns,
    )
    after_identity = (
        after.st_dev, after.st_ino, after.st_size,
        after.st_mtime_ns, after.st_ctime_ns,
    )
    if before_identity != after_identity:
        raise RuntimeError("SQLITE_COLD_COPY_CHANGED")
    for suffix in ("-wal", "-shm", "-journal"):
        sidecar = Path(str(path) + suffix)
        if sidecar.exists() or sidecar.is_symlink():
            raise RuntimeError("SQLITE_COLD_COPY_SIDECAR_PRESENT")
    return (*after_identity, digest.hexdigest())


_SCHEMA_SQL = {
    "metadata": "CREATE TABLE metadata(id INTEGER PRIMARY KEY CHECK(id=1), body TEXT NOT NULL)",
    "manifests": (
        "CREATE TABLE manifests(schedule_id TEXT NOT NULL, version INTEGER NOT NULL, "
        "body TEXT NOT NULL, digest TEXT NOT NULL, PRIMARY KEY(schedule_id,version))"
    ),
    "events": (
        "CREATE TABLE events(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, body TEXT NOT NULL, "
        "previous TEXT NOT NULL, digest TEXT NOT NULL)"
    ),
}
_REGISTRY_GUARD = Lock()
_PROFILE_LOCKS: dict[str, RLock] = {}
_ACTIVE_INSTANCES: dict[str, WeakSet["PaperScheduler"]] = {}

_EMERGENCY_STOP_SCHEMA = "AQN-PAPER-EMERGENCY-STOP/1"
_TEAM_RECOVERY_IDENTITY_SCHEMA = "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1"
_TEAM_RECOVERY_SCHEMA = "AQN-PAPER-TEAM-RECOVERY/1"
_TEAM_RECOVERY_CONTEXT_SCHEMA = "AQN-PAPER-TEAM-RECOVERY-CONTEXT/1"
_TEAM_RECOVERY_BACKOFF_INITIAL_SECONDS = 60
_TEAM_RECOVERY_BACKOFF_MAX_SECONDS = 900


class PaperSchedulerError(RuntimeError):
    def __init__(self, code: str, message: str = ""):
        super().__init__(f"{code}: {message}" if message else code)
        self.code = code


def _canonical(value: Any) -> str:
    try:
        return json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        )
    except (TypeError, ValueError) as exc:
        raise PaperSchedulerError("SCHEDULER_VALUE_NOT_CANONICAL") from exc


def _digest(value: Any) -> str:
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _team_recovery_backoff_seconds(attempt_number: int) -> int:
    if type(attempt_number) is not int or attempt_number < 1:
        raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_INVALID")
    return min(
        _TEAM_RECOVERY_BACKOFF_INITIAL_SECONDS * (2 ** min(attempt_number - 1, 16)),
        _TEAM_RECOVERY_BACKOFF_MAX_SECONDS,
    )


def _team_recovery_time(value: Any) -> datetime:
    if type(value) is not str or not 1 <= len(value) <= 64:
        raise PaperSchedulerError("TEAM_RECOVERY_TIME_INVALID")
    try:
        parsed = _aware(datetime.fromisoformat(value))
    except (TypeError, ValueError) as exc:
        raise PaperSchedulerError("TEAM_RECOVERY_TIME_INVALID") from exc
    if parsed.isoformat() != value:
        raise PaperSchedulerError("TEAM_RECOVERY_TIME_INVALID")
    return parsed


def _team_recovery_projection() -> dict[str, Any]:
    return {
        "schema": _TEAM_RECOVERY_SCHEMA,
        "status": "INACTIVE",
        "subject": None,
        "attempt": None,
        "notification": None,
        "next_attempt_at": None,
    }


def _normal_sql(value: str) -> str:
    return re.sub(r"\s+", " ", value.strip()).casefold()


def _bounded_outcome(value: Mapping[str, Any]) -> dict[str, Any]:
    counters = {"items": 0, "keys": 0}

    def visit(item: Any, depth: int) -> Any:
        if depth > _MAX_OUTCOME_DEPTH:
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        counters["items"] += 1
        if counters["items"] > _MAX_OUTCOME_ITEMS:
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        if item is None or type(item) in {bool, int}:
            return item
        if type(item) is float:
            if not math.isfinite(item):
                raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
            return item
        if type(item) is str:
            if len(item) > _MAX_OUTCOME_STRING:
                raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
            return item
        if isinstance(item, Mapping):
            if len(item) > _MAX_OUTCOME_KEYS:
                raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
            result = {}
            for key, child in item.items():
                if (
                    type(key) is not str
                    or not key
                    or len(key) > 64
                    or any(ord(char) < 32 for char in key)
                ):
                    raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
                counters["keys"] += 1
                if counters["keys"] > _MAX_OUTCOME_KEYS:
                    raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
                result[key] = visit(child, depth + 1)
            return result
        if type(item) in {list, tuple}:
            if len(item) > 128:
                raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
            return [visit(child, depth + 1) for child in item]
        raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")

    normalized = visit(value, 0)
    if len(_canonical(normalized).encode("utf-8")) > _MAX_OUTCOME_BYTES:
        raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
    return normalized


def _validate_failed_team_outcome(outcome: Mapping[str, Any], task: Mapping[str, Any]) -> None:
    """A failed archive reference is distinct from an executable Session result."""
    if (set(outcome) != {
            "status", "code", "runner_reason", "task_id", "team_run_id",
            "team_binding_hash", "snapshot_id", "snapshot_hash", "team_run_status",
        }
            or outcome.get("status") != "FAILED"
            or outcome.get("code") != "TEAM_RUNTIME_RESEARCH_FAILED"
            or outcome.get("team_run_status") not in {"FAILED", "BLOCKED"}
            or type(outcome.get("task_id")) is not str
            or outcome["task_id"] != task.get("task_key")
            or type(outcome.get("runner_reason")) is not str
            or re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", outcome["runner_reason"]) is None
            or type(outcome.get("team_run_id")) is not str
            or not _TEAM_RUN_ID.fullmatch(outcome["team_run_id"])
            or type(outcome.get("team_binding_hash")) is not str
            or not _TEAM_BINDING_HASH.fullmatch(outcome["team_binding_hash"])
            or type(outcome.get("snapshot_hash")) is not str
            or not _TEAM_BINDING_HASH.fullmatch(outcome["snapshot_hash"])
            or type(outcome.get("snapshot_id")) is not str
            or not 1 <= len(outcome["snapshot_id"]) <= _MAX_OUTCOME_STRING
            or any(ord(char) < 32 for char in outcome["snapshot_id"])):
        raise PaperSchedulerError("TEAM_REFERENCE_INVALID")


def _verify_failed_team_outcome(outcome, task, verifier) -> None:
    _validate_failed_team_outcome(outcome, task)
    if not callable(verifier):
        raise PaperSchedulerError("TEAM_FAILED_REFERENCE_UNVERIFIED")
    try:
        if verifier(task, outcome) is not True:
            raise ValueError("failed reference was not verified")
    except Exception as exc:
        code = getattr(exc, "code", None)
        raise PaperSchedulerError(
            code if isinstance(code, str) and re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", code)
            else "TEAM_REFERENCE_MISMATCH"
        ) from exc


# A trusted clock that is only briefly unavailable must not terminate the
# research slot.  The runner reports these stable codes while it re-samples or
# realigns the trusted interval, so the slot is recorded as a waiting skip and
# the next scheduled slot still runs.  Only self-healing clock conditions belong
# here: a rollback or an untrusted frame stays a terminal failure.
_CLOCK_DEFERRAL_CODES = frozenset({
    "PAPER_TRUSTED_CLOCK_STALE",
    "PAPER_TRUSTED_CLOCK_REALIGNING",
    "PAPER_TRUSTED_CLOCK_REFRESHING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REALIGNING",
    "PAPER_RUNTIME_QUALIFICATION_TRUSTED_CLOCK_REFRESHING",
})
# A fresh profile's very first scheduled slot can legitimately arrive before the
# background source-refresh collector has issued the in-memory research-source
# rights the daily resolver needs.  The refusal itself is correct, but it heals
# on the collector's own bounded cycle, so the slot is deferred rather than
# judged dead.  Only a not-yet-issued rights condition belongs here: a revoked or
# otherwise unsupported source code stays a terminal failure.
_SOURCE_RIGHTS_DEFERRAL_CODES = frozenset({
    "PAPER_DAILY_SOURCE_RIGHTS_NOT_READY",
})
# A scheduled daily slot can collide with the background collector while it is
# still inside its own acquisition pass.  The daily slice takes the per-owner
# analysis-snapshot lock with a bounded wait (data/paper_daily_acquisition.py:642,
# _ANALYSIS_LOCK_WAIT_SECONDS = 5.0) while the collector holds that same lock for
# the whole pass (data/paper_market_data.py:5217 refresh_analysis_snapshot, released
# only in its finally around :5292-5293), and one measured pass ran 207 seconds.
# The busy refusal is therefore correct and stays a hard error in the acquisition
# layer, but from the scheduler's vantage point it is self-healing: the collector
# finishes on its own bounded cycle and the very next scheduled slot acquires the
# lock normally.  Judging the slot terminally dead would erase a trading day of
# scheduled research over one racing first pass.  Only this contention code belongs
# here: host, clock, context and range refusals in the same family stay terminal.
_CONCURRENT_COLLECTOR_DEFERRAL_CODES = frozenset({
    "PAPER_DAILY_ACQUISITION_BUSY",
})
# The daily slice needs one complete RAW bar for the research input day: the
# valuation bridge asks snapshots.py:390-394 for raw_bar, which is
# unique-or-LookupError, and a missing or duplicated bar therefore refuses the
# whole slice (data/paper_daily_decision_valuation.py:248).  The profile's own
# background collector acquires that bar on its own bounded cycle, so a
# scheduled slot that fires before the bar has landed -- a non-session research
# day included -- is deferred rather than judged dead for the trading day: the
# next scheduled slot sees the completed bar and runs.  Only this exact code
# belongs here.  Snapshot, host, clock and policy refusals in the same valuation
# family (DAILY_DECISION_SOURCE_EVIDENCE_INVALID, DAILY_DECISION_WINDOW_INVALID,
# DAILY_DECISION_SOURCE_FUTURE and the rest) stay terminal, because waiting does
# not repair them.
_DAILY_BAR_DEFERRAL_CODES = frozenset({
    "DAILY_DECISION_RAW_BAR_UNAVAILABLE",
})
# The scheduler's SKIPPED reason set is closed, so a deferred cycle -- clock,
# source rights, concurrent collector or a not-yet-acquired daily bar -- reuses
# the existing waiting reason and keeps the exact runner code as a diagnostic
# inside the open research-scope mapping.  Each family uses its own diagnostic
# key so an operator can tell them apart.
_CLOCK_DEFERRAL_SKIP_REASON = "WAITING_MARKET_DATA"
_CLOCK_DEFERRAL_FIELD = "clock_deferral_code"
_SOURCE_RIGHTS_DEFERRAL_FIELD = "source_rights_deferral_code"
_CONCURRENT_COLLECTOR_DEFERRAL_FIELD = "collector_deferral_code"
_DAILY_BAR_DEFERRAL_FIELD = "daily_bar_deferral_code"


def _clock_deferral_code(code: Any) -> str | None:
    """Return a self-healing trusted-clock code, or None for any other failure."""
    return code if type(code) is str and code in _CLOCK_DEFERRAL_CODES else None


def _source_rights_deferral_code(code: Any) -> str | None:
    """Return a self-healing source-rights code, or None for any other failure."""
    return code if type(code) is str and code in _SOURCE_RIGHTS_DEFERRAL_CODES else None


def _concurrent_collector_deferral_code(code: Any) -> str | None:
    """Return a self-healing collector-contention code, or None for any other failure."""
    return code if type(code) is str and code in _CONCURRENT_COLLECTOR_DEFERRAL_CODES else None


def _daily_bar_deferral_code(code: Any) -> str | None:
    """Return a self-healing not-yet-acquired daily-bar code, or None for any other failure."""
    return code if type(code) is str and code in _DAILY_BAR_DEFERRAL_CODES else None


def _deferral_family(code: Any) -> tuple[str, str] | None:
    """Return the (diagnostic field, code) of a self-healing deferral, else None."""
    deferred = _clock_deferral_code(code)
    if deferred is not None:
        return _CLOCK_DEFERRAL_FIELD, deferred
    deferred = _source_rights_deferral_code(code)
    if deferred is not None:
        return _SOURCE_RIGHTS_DEFERRAL_FIELD, deferred
    # A daily slot that lost the race for the per-owner analysis-snapshot lock
    # is deferred, not judged dead: the collector's own pass releases the lock
    # on its bounded cycle and the next scheduled slot runs normally.
    deferred = _concurrent_collector_deferral_code(code)
    if deferred is not None:
        return _CONCURRENT_COLLECTOR_DEFERRAL_FIELD, deferred
    # A daily slot whose research-day RAW bar has not been acquired yet is
    # deferred, not judged dead: the profile's own collector fills that bar on
    # its bounded cycle and the next scheduled slot runs normally.
    deferred = _daily_bar_deferral_code(code)
    if deferred is not None:
        return _DAILY_BAR_DEFERRAL_FIELD, deferred
    return None


def _deferred_outcome(
    research_scope: Mapping[str, Any] | None, code: str, *, field: str,
) -> dict[str, Any]:
    """Record a deferred slot without inventing a terminal failure."""
    scope = dict(research_scope) if isinstance(research_scope, Mapping) else {}
    scope["scope_status"] = "WAITING"
    scope["reason_code"] = _CLOCK_DEFERRAL_SKIP_REASON
    scope[field] = code
    return {
        "status": "SKIPPED",
        "skip_reason": _CLOCK_DEFERRAL_SKIP_REASON,
        "research_scope": scope,
    }


def _clock_deferred_outcome(
    research_scope: Mapping[str, Any] | None, code: str,
) -> dict[str, Any]:
    """Record a clock-deferred slot without inventing a terminal failure."""
    return _deferred_outcome(research_scope, code, field=_CLOCK_DEFERRAL_FIELD)


def _has_root_daily_next_open(outcome: Mapping[str, Any]) -> bool:
    binding = outcome.get("acceptance_binding")
    return isinstance(binding, Mapping) and _ROOT_DAILY_NEXT_OPEN_FIELD in binding


def _verify_root_daily_next_open(outcome, task, binding, manifest) -> None:
    """Replay the Scheduler-owned evidence against the exact claimed calendar."""
    from aq_next.execution.daily_data_time import DAILY_COMPLETION_TIME

    witness = binding[_ROOT_DAILY_NEXT_OPEN_FIELD]
    invalid = "PAPER_RESEARCH_OUTCOME_INVALID"
    if (
        type(manifest) is not ScheduleManifest
        or manifest.schedule_id != task["schedule_id"]
        or manifest.version != task["manifest_version"]
        or manifest.calendar_id != task["calendar_id"]
        or type(binding["manifest_version"]) is not int
        or manifest.daily_scope_binding_json is not None
        or task.get("daily_scope_binding_json") is not None
        or task.get("preset_activation_binding") is not None
        or type(witness) is not dict
        or set(witness) != {"schema", "manifest_digest", "policy_digest", "snapshot_cutoff"}
        or witness["schema"] != _ROOT_DAILY_NEXT_OPEN_SCHEMA
        or witness["manifest_digest"] != task["manifest_digest"]
        or type(witness["policy_digest"]) is not str
        or not _SHA256_LOWER.fullmatch(witness["policy_digest"])
        or outcome.get("task_id") != task["task_key"]
        or outcome.get("mode") != "PAPER"
        or outcome.get("acceptable_for_paper") is not True
        or type(outcome.get("result_id")) is not str
        or not _SHA256_LOWER.fullmatch(outcome["result_id"])
        or type(outcome.get("team_run_id")) is not str
        or not _TEAM_RUN_ID.fullmatch(outcome["team_run_id"])
        or type(outcome.get("team_binding_hash")) is not str
        or not _TEAM_BINDING_HASH.fullmatch(outcome["team_binding_hash"])
    ):
        raise PaperSchedulerError(invalid)

    def parse(value):
        requested = datetime.fromisoformat(value)
        if requested.isoformat() != value:
            raise ValueError("noncanonical datetime")
        return _aware(requested)

    try:
        slot = parse(task["scheduled_for"])
        lower, upper = parse(task["clock_lower"]), parse(task["clock_upper"])
        cutoff = parse(witness["snapshot_cutoff"])
        decision = parse(outcome.get("research_completed_at"))
        day = slot.date()
        completed = datetime.combine(day, DAILY_COMPLETION_TIME, SHANGHAI)
        freeze = datetime.combine(day, _parse_local_time(manifest.freeze_time), SHANGHAI)
        if (
            slot.isoformat() != task["scheduled_for"]
            or slot.strftime("%H:%M:%S") not in manifest.run_times
            or task["task_key"] != PaperScheduler._task_key(manifest, slot)
            or day.isoformat() not in manifest.trading_days
            or task["manifest_digest"] != _digest(manifest.body())
            or not completed <= slot <= lower <= upper < freeze
            or not completed <= cutoff <= decision < freeze
            or decision < lower
            or cutoff.date() != day or decision.date() != day
        ):
            raise ValueError("next-open decision is outside the claimed market day")
    except (TypeError, ValueError, PaperSchedulerError) as exc:
        raise PaperSchedulerError(invalid) from exc
    target = next((text for text in manifest.trading_days if text > day.isoformat()), None)
    if target is None or binding["target_date"] != target:
        raise PaperSchedulerError(invalid)


def _automatic_outcome_status(
    outcome: Mapping[str, Any], task: Mapping[str, Any], *, manifest=None,
) -> str:
    """An aggregate label cannot contradict the per-intent durable receipts."""
    root_next_open = _has_root_daily_next_open(outcome)
    if root_next_open and ("automatic_acceptance" not in outcome
            or outcome.get("status") in {"FAILED", "LIMITED_ANALYSIS", "SKIPPED"}):
        raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
    if outcome.get("status") == "FAILED":
        _validate_failed_team_outcome(outcome, task)
        return "FAILED"
    if outcome.get("status") == "LIMITED_ANALYSIS":
        if (set(outcome) != {"status", "limited_run_id", "limitations", "research_scope",
                             "acceptable_for_paper", "orders_created"}
                or type(outcome.get("limited_run_id")) is not str
                or not _TEAM_RUN_ID.fullmatch(outcome["limited_run_id"])
                or type(outcome.get("limitations")) is not list
                or not isinstance(outcome.get("research_scope"), Mapping)
                or outcome.get("acceptable_for_paper") is not False
                or type(outcome.get("orders_created")) is not int or outcome["orders_created"] != 0):
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        return "LIMITED_ANALYSIS"
    if outcome.get("status") == "SKIPPED":
        allowed_reasons = {
            "OUTPUT_BUDGET_TOO_SMALL", "WAITING_MARKET_DATA", "OUTSIDE_SESSION",
            "NO_FRESH_VALID_AUTHORIZED_QUOTES", "ACCOUNT_SCOPE_MISMATCH",
            "NO_RISK_OR_CANDIDATE", "DIRECTORY_INCOMPLETE",
        }
        if (set(outcome) != {"status", "skip_reason", "research_scope"}
                or outcome.get("skip_reason") not in allowed_reasons
                or not isinstance(outcome.get("research_scope"), Mapping)
                or "automatic_acceptance" in outcome):
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        return "SKIPPED"
    if "automatic_acceptance" not in outcome:
        return "SUCCEEDED"
    invalid = "PAPER_RESEARCH_OUTCOME_INVALID"
    rows, actions, binding = (outcome.get("automatic_acceptances"), outcome.get("actions"),
                             outcome.get("acceptance_binding"))
    binding_fields = {"task_key", "schedule_id", "manifest_version", "target_date", "policy_id", "calendar_id"}
    if root_next_open:
        binding_fields.add(_ROOT_DAILY_NEXT_OPEN_FIELD)
    if (type(rows) is not list or not 1 <= len(rows) <= 128
            or type(actions) is not list or len(actions) != len(rows)
            or type(binding) is not dict or set(binding) != binding_fields):
        raise PaperSchedulerError(invalid)
    intent_summaries = outcome.get("intent_summaries")
    if intent_summaries is not None:
        completed_at = outcome.get("research_completed_at")
        if (
            type(intent_summaries) is not list or len(intent_summaries) != len(rows)
            or len(intent_summaries) > 8 or type(completed_at) is not str or not completed_at
        ):
            raise PaperSchedulerError(invalid)
        for summary, action, row in zip(intent_summaries, actions, rows):
            fields = {"instrument_id", "action", "target_weight_bps", "rationale", "expires_at"}
            if (
                type(summary) is not dict
                or frozenset(summary) not in {
                    frozenset(fields), frozenset(fields | {"rationale_truncated"}),
                }
                or summary.get("instrument_id") != row.get("instrument_id")
                or summary.get("action") != action
                or type(summary.get("target_weight_bps")) is not int
                or not 0 <= summary["target_weight_bps"] <= 10_000
                or type(summary.get("rationale")) is not str
                or len(summary["rationale"]) > 1024
                or type(summary.get("expires_at")) is not str or not summary["expires_at"]
                or ("rationale_truncated" in summary and summary["rationale_truncated"] is not True)
            ):
                raise PaperSchedulerError(invalid)
    for name in ("task_key", "schedule_id", "manifest_version", "calendar_id"):
        if binding[name] != task[name]:
            raise PaperSchedulerError(invalid)
    if type(binding["policy_id"]) is not str or not binding["policy_id"]:
        raise PaperSchedulerError(invalid)
    if root_next_open:
        _verify_root_daily_next_open(outcome, task, binding, manifest)
    elif binding["target_date"] != datetime.fromisoformat(task["scheduled_for"]).date().isoformat():
        raise PaperSchedulerError(invalid)
    seen, seen_orders, errors = set(), set(), 0
    for index, (row, action) in enumerate(zip(rows, actions)):
        if (type(row) is not dict or row.get("action") != action
            or type(action) is not str or action not in {"BUY", "ADD", "REDUCE", "SELL", "EXIT", "HOLD"}
                or type(row.get("instrument_id")) is not str or not row["instrument_id"]
                or row["instrument_id"] in seen):
            raise PaperSchedulerError(invalid)
        seen.add(row["instrument_id"])
        status = row.get("status")
        sizing = row.get("sizing")
        if sizing is not None:
            required_sizing = {
                "target_weight_bps", "instrument_id", "held_quantity",
                "pending_same_side_quantity", "pending_opposite_side_quantity",
                "desired_delta", "planned_quantity", "clipping_reason",
            }
            computed_sizing = {"net_equity", "target_value", "target_shares", "valuation_digest"}
            if (
                intent_summaries is None or type(sizing) is not dict
                or frozenset(sizing) not in {
                    frozenset(required_sizing), frozenset(required_sizing | computed_sizing),
                }
                or sizing.get("instrument_id") != row["instrument_id"]
                or sizing.get("target_weight_bps") != intent_summaries[index]["target_weight_bps"]
                or type(sizing.get("target_weight_bps")) is not int
                or any(type(sizing.get(name)) is not int or sizing[name] < 0 for name in (
                    "held_quantity", "pending_same_side_quantity", "pending_opposite_side_quantity",
                    "desired_delta", "planned_quantity",
                ))
                or sizing.get("clipping_reason") is not None
                and (type(sizing.get("clipping_reason")) is not str or not sizing["clipping_reason"])
                or "valuation_digest" in sizing
                and (
                    type(sizing.get("valuation_digest")) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", sizing["valuation_digest"]) is None
                )
                or status == "NO_ORDER" and sizing.get("planned_quantity") != 0
                or status in {"ACCEPTED", "FILLED", "NO_FILL", "NO_EVENT"}
                and sizing.get("planned_quantity", 0) <= 0
            ):
                raise PaperSchedulerError(invalid)
        if status == "ERROR":
            error = row.get("error")
            if ("receipt" in row or type(error) is not dict
                    or type(error.get("code")) is not str or not error["code"]):
                raise PaperSchedulerError(invalid)
            errors += 1
        elif status in {"ACCEPTED", "FILLED", "NO_FILL", "NO_EVENT", "HOLD", "NO_ORDER"}:
            receipt = row.get("receipt")
            if ("error" in row or type(receipt) is not dict or receipt.get("state") != status
                    or (action == "HOLD") != (status == "HOLD")):
                raise PaperSchedulerError(invalid)
            if status == "NO_ORDER" and (
                set(receipt) != {"state", "reason_code", "orders_created"}
                or type(receipt.get("reason_code")) is not str or not receipt["reason_code"]
                or type(receipt.get("orders_created")) is not int
                or receipt["orders_created"] != 0
                or "order_id" in receipt or "version" in receipt
            ):
                raise PaperSchedulerError(invalid)
            if status in {"ACCEPTED", "FILLED", "NO_FILL", "NO_EVENT"}:
                order_id = receipt.get("order_id")
                if (
                    type(order_id) is not str or not order_id
                    or type(receipt.get("version")) is not int or receipt["version"] < 1
                    or root_next_open and order_id in seen_orders
                ):
                    raise PaperSchedulerError(invalid)
                if root_next_open:
                    seen_orders.add(order_id)
        else:
            raise PaperSchedulerError(invalid)
    expected = "COMPLETED" if not errors else "FAILED" if errors == len(rows) else "PARTIAL"
    if outcome["automatic_acceptance"] != expected:
        raise PaperSchedulerError(invalid)
    return "SUCCEEDED" if not errors else "FAILED"


def _parse_local_time(value: str) -> time:
    if type(value) is not str or re.fullmatch(r"\d{2}:\d{2}:\d{2}", value) is None:
        raise PaperSchedulerError("SCHEDULE_TIME_INVALID")
    try:
        parsed = time.fromisoformat(value)
    except ValueError as exc:
        raise PaperSchedulerError("SCHEDULE_TIME_INVALID") from exc
    if parsed.tzinfo is not None or parsed.microsecond:
        raise PaperSchedulerError("SCHEDULE_TIME_INVALID")
    return parsed


def _aware(value: datetime) -> datetime:
    if not isinstance(value, datetime) or value.tzinfo is None or value.utcoffset() is None:
        raise PaperSchedulerError("CLOCK_BOUNDS_INVALID")
    return value.astimezone(SHANGHAI)


@dataclass(frozen=True)
class BoundedClock:
    """One explicit trusted time observation, including its uncertainty bounds."""

    lower: datetime
    upper: datetime
    origin: str
    trusted: bool = True

    def validated(self, maximum_uncertainty_seconds: int) -> tuple[datetime, datetime]:
        lower, upper = _aware(self.lower), _aware(self.upper)
        if type(self.trusted) is not bool or not self.trusted:
            raise PaperSchedulerError("CLOCK_NOT_TRUSTED")
        if (
            type(self.origin) is not str
            or not self.origin
            or len(self.origin) > _MAX_CLOCK_ORIGIN_CHARS
            or any(ord(char) < 32 for char in self.origin)
        ):
            raise PaperSchedulerError("CLOCK_ORIGIN_INVALID")
        if lower > upper:
            raise PaperSchedulerError("CLOCK_BOUNDS_INVALID")
        if (upper - lower).total_seconds() > maximum_uncertainty_seconds:
            raise PaperSchedulerError("CLOCK_UNCERTAINTY_EXCEEDED")
        return lower, upper


@dataclass(frozen=True)
class ScheduleManifest:
    """Immutable schedule definition. A replacement must use the next version."""

    schedule_id: str
    version: int
    calendar_id: str
    trading_days: tuple[str, ...]
    run_times: tuple[str, ...]
    window_start: str
    window_end: str
    freeze_time: str
    max_lateness_seconds: int = 60
    max_clock_uncertainty_seconds: int = 1
    timezone: str = "Asia/Shanghai"
    schema: str = "AQN-PAPER-SCHEDULE/1"
    daily_scope_binding_json: str | None = None

    def validated(self) -> "ScheduleManifest":
        if (
            type(self.schedule_id) is not str
            or not self.schedule_id
            or len(self.schedule_id) > _MAX_IDENTIFIER_CHARS
            or any(ord(char) < 32 for char in self.schedule_id)
            or type(self.calendar_id) is not str
            or not self.calendar_id
            or len(self.calendar_id) > _MAX_IDENTIFIER_CHARS
            or any(ord(char) < 32 for char in self.calendar_id)
            or type(self.version) is not int
            or self.version < 1
            or self.schema != "AQN-PAPER-SCHEDULE/1"
            or self.timezone != "Asia/Shanghai"
        ):
            raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID")
        if type(self.max_lateness_seconds) is not int or not 0 <= self.max_lateness_seconds <= 3600:
            raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID")
        if (
            type(self.max_clock_uncertainty_seconds) is not int
            or not 0 <= self.max_clock_uncertainty_seconds <= 60
        ):
            raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID")
        if (
            type(self.trading_days) is not tuple
            or not self.trading_days
            or len(self.trading_days) > _MAX_CALENDAR_DAYS
        ):
            raise PaperSchedulerError("SCHEDULE_CALENDAR_INVALID")
        if any(type(item) is not str or len(item) != 10 for item in self.trading_days):
            raise PaperSchedulerError("SCHEDULE_CALENDAR_INVALID")
        try:
            days = tuple(date.fromisoformat(item) for item in self.trading_days)
        except (TypeError, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULE_CALENDAR_INVALID") from exc
        if tuple(sorted(set(days))) != days:
            raise PaperSchedulerError("SCHEDULE_CALENDAR_INVALID")
        if (
            type(self.run_times) is not tuple
            or not self.run_times
            or len(self.run_times) > _MAX_RUN_TIMES
            or len(self.trading_days) * len(self.run_times) > _MAX_SLOTS
        ):
            raise PaperSchedulerError("SCHEDULE_RUN_TIMES_INVALID")
        runs = tuple(_parse_local_time(item) for item in self.run_times)
        start, end, freeze = (
            _parse_local_time(self.window_start),
            _parse_local_time(self.window_end),
            _parse_local_time(self.freeze_time),
        )
        if not start < end or tuple(sorted(set(runs))) != runs:
            raise PaperSchedulerError("SCHEDULE_RUN_TIMES_INVALID")
        if any(not start <= item < end or not item < freeze for item in runs):
            raise PaperSchedulerError("SCHEDULE_RUN_OUTSIDE_WINDOW")
        if self.daily_scope_binding_json is not None:
            try:
                binding = parse_daily_scope_task_binding(self.daily_scope_binding_json)
            except DailyScopeBindingError as exc:
                raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID") from exc
            if binding["calendar_id"] != self.calendar_id:
                raise PaperSchedulerError("SCHEDULE_CALENDAR_INVALID")
        size_body = asdict(self)
        size_body.pop("daily_scope_binding_json")
        if self.daily_scope_binding_json is not None:
            size_body["daily_scope_binding"] = binding
        if len(_canonical(size_body).encode("utf-8")) > _MAX_MANIFEST_BYTES:
            raise PaperSchedulerError("SCHEDULE_MANIFEST_TOO_LARGE")
        return self

    def body(self) -> dict[str, Any]:
        self.validated()
        body = asdict(self)
        body["trading_days"] = list(self.trading_days)
        body["run_times"] = list(self.run_times)
        binding_json = body.pop("daily_scope_binding_json", None)
        if binding_json is not None:
            body["daily_scope_binding"] = parse_daily_scope_task_binding(binding_json)
        return body


@dataclass(frozen=True)
class ScheduledPaperResearch:
    task_key: str
    schedule_id: str
    manifest_version: int
    manifest_digest: str
    calendar_id: str
    scheduled_for: str
    clock_lower: str
    clock_upper: str
    clock_origin: str
    mode: str = "PAPER_RESEARCH"
    preset_activation_binding: Mapping[str, Any] | None = None
    daily_scope_binding_json: str | None = None


@dataclass(frozen=True)
class _RootDailyNextOpenOutcome(Mapping[str, Any]):
    """Process-only envelope; ordinary runner JSON cannot carry owner evidence."""

    outcome: Mapping[str, Any]
    scheduler: object
    runner: object
    request: ScheduledPaperResearch
    result_id: str
    research_completed_at: str
    policy_id: str
    policy_digest: str
    snapshot_cutoff: str
    target_date: str

    def __getitem__(self, key):
        return self.outcome[key]

    def __iter__(self):
        return iter(self.outcome)

    def __len__(self):
        return len(self.outcome)


PaperResearchRunner = Callable[[ScheduledPaperResearch], Mapping[str, Any]]
TeamReferenceResolver = Callable[[str], tuple[str, str] | None]
_TEAM_RUN_ID = re.compile(r"^TEAMRUN2-[0-9a-f]{24}$")
_TEAM_BINDING_HASH = re.compile(r"^[0-9a-f]{64}$")


class PaperScheduler:
    SCHEMA = "AQN-PAPER-SCHEDULER/1"
    FILE_NAME = "paper-scheduler.sqlite3"
    ANCHOR_FILE_NAME = "paper-scheduler.anchor"
    _PROFILE_BACKUP_V8_OWNER_ID = "PaperScheduler"
    _PROFILE_BACKUP_V8_OWNER_SCHEMA = "AQN-SQLITE-OWNER-SCHEMA/PAPER-SCHEDULER/1"
    _PROFILE_BACKUP_V8_OWNER_VERSION = 1
    PLAN_STATES = frozenset({"ACTIVE", "PAUSED", "STOPPED"})

    def __init__(
        self,
        profile_dir: Path,
        *,
        profile_lease: ProfileLease,
        runner: PaperResearchRunner,
        team_reference_resolver: TeamReferenceResolver | None = None,
    ):
        if not isinstance(profile_dir, Path) or type(profile_lease) is not ProfileLease:
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        if not callable(runner):
            raise PaperSchedulerError("PAPER_RESEARCH_RUNNER_REQUIRED")
        if team_reference_resolver is not None and not callable(team_reference_resolver):
            raise PaperSchedulerError("TEAM_REFERENCE_RESOLVER_INVALID")
        profile_lease.assert_owner()
        profile = profile_dir.resolve()
        if profile_lease.profile_root.resolve() != profile:
            raise ProfileLeaseError("PROFILE_LEASE_MISMATCH", "scheduler profile does not match lease")
        self.profile_dir = profile
        self.path = profile / self.FILE_NAME
        self.anchor_path = profile / self.ANCHOR_FILE_NAME
        self._profile_lease = profile_lease
        self._runner = runner
        self._root_daily_outcome_runner = None
        self._team_reference_resolver = team_reference_resolver
        self._lock = RLock()
        self._registry_key = os.path.normcase(str(profile))
        with _REGISTRY_GUARD:
            self._profile_lock = _PROFILE_LOCKS.setdefault(self._registry_key, RLock())
        self._process_state = "STARTING"
        self._team_reference_access_blocked = False
        self._callback_thread_id: int | None = None
        # Process-local floor for a newly activated/recovered Stage 1 account.
        # It intentionally stays out of the durable schedule/event schema.
        self._not_before: datetime | None = None

    def _bind_root_daily_outcome_runner(self, runner: PaperResearchRunner) -> None:
        """The App binds its original runner, not an outcome-supplied author."""
        if runner is not self._runner or self._root_daily_outcome_runner is not None:
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_OWNER_INVALID")
        self._root_daily_outcome_runner = runner

    def _project_root_daily_outcome(self, raw, outcome, request) -> None:
        if _has_root_daily_next_open(outcome):
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        if type(raw) is not _RootDailyNextOpenOutcome:
            return
        binding = outcome.get("acceptance_binding")
        if (
            raw.scheduler is not self or raw.runner is not self._root_daily_outcome_runner
            or raw.runner is not self._runner or raw.request is not request
            or type(binding) is not dict or binding.get("target_date") != raw.target_date
            or binding.get("policy_id") != raw.policy_id
            or outcome.get("result_id") != raw.result_id
            or outcome.get("research_completed_at") != raw.research_completed_at
        ):
            raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
        binding[_ROOT_DAILY_NEXT_OPEN_FIELD] = {
            "schema": _ROOT_DAILY_NEXT_OPEN_SCHEMA,
            "manifest_digest": request.manifest_digest,
            "policy_digest": raw.policy_digest,
            "snapshot_cutoff": raw.snapshot_cutoff,
        }

    def _register(self) -> None:
        with _REGISTRY_GUARD:
            _ACTIVE_INSTANCES.setdefault(self._registry_key, WeakSet()).add(self)

    def _unregister(self) -> None:
        with _REGISTRY_GUARD:
            instances = _ACTIVE_INSTANCES.get(self._registry_key)
            if instances is not None:
                instances.discard(self)
                if not instances:
                    _ACTIVE_INSTANCES.pop(self._registry_key, None)

    def _has_active_peer(self) -> bool:
        with _REGISTRY_GUARD:
            return any(
                instance is not self and instance._process_state == "RUNNING"
                for instance in _ACTIVE_INSTANCES.get(self._registry_key, ())
            )

    @classmethod
    def create(
        cls,
        profile_dir: Path,
        *,
        profile_lease: ProfileLease,
        manifest: ScheduleManifest,
        command_key: str,
        runner: PaperResearchRunner,
        team_reference_resolver: TeamReferenceResolver | None = None,
        archive_path: Path | None = None,
        anchor_archive_path: Path | None = None,
    ) -> "PaperScheduler":
        scheduler = cls(profile_dir, profile_lease=profile_lease, runner=runner,
                        team_reference_resolver=team_reference_resolver)
        manifest.validated()
        scheduler._validate_key(command_key)
        assert_owned_directory(scheduler.profile_dir)
        assert_sqlite_owned_paths(scheduler.path, allow_missing=True)
        assert_regular_owned_file(scheduler.anchor_path, allow_missing=True)
        target_exists = scheduler.path.exists()
        anchor_exists = scheduler.anchor_path.exists()
        if archive_path is None and anchor_archive_path is None and (
            target_exists or anchor_exists
        ):
            raise PaperSchedulerError("SCHEDULER_ALREADY_EXISTS")
        if (
            (target_exists != (archive_path is not None))
            or (anchor_exists != (anchor_archive_path is not None))
        ):
            raise PaperSchedulerError("SCHEDULER_ARCHIVE_TARGET_INVALID")
        binding = scheduler._profile_binding()
        metadata = {
            "schema": cls.SCHEMA,
            "profile_binding": binding,
            "database_file": cls.FILE_NAME,
            "anchor_file": cls.ANCHOR_FILE_NAME,
            "mode": "PAPER_RESEARCH",
            "ledger_capability": False,
            "broker_capability": False,
            "live_capability": False,
        }
        metadata["binding_hash"] = _digest(metadata)
        manifest_body = manifest.body()
        manifest_digest = _digest(manifest_body)
        initial_state = {
            "schedule_id": manifest.schedule_id,
            "manifest_version": manifest.version,
            "plan_state": "ACTIVE",
            "last_task_key": None,
            "last_run_at": None,
            "last_outcome": None,
            "next_task_key": scheduler._task_key(manifest, scheduler._all_slots(manifest)[0]),
            "next_run_at": scheduler._all_slots(manifest)[0].isoformat(),
            "clock_lower_watermark": None,
            "clock_upper_watermark": None,
        }
        request = {"action": "CREATE", "manifest": manifest_body}
        result = {"plan_state": "ACTIVE", "manifest_version": manifest.version}
        command = {"key": command_key, "request": request, "result": result}
        body = {"state": initial_state, "command": command, "task": None}
        head = scheduler._event_digest(1, "CREATED", body, "GENESIS")
        try:
            with profile_lease.commit_operation(), profile_lease.sqlite_connection_scope():
                scheduler.path = profile_lease.assert_store_path(scheduler.path)
                create_path = scheduler.path
                staged_path: Path | None = None
                if archive_path is not None:
                    descriptor, staged_name = tempfile.mkstemp(
                        prefix=f".{cls.FILE_NAME}.reassembly-",
                        suffix=".stage",
                        dir=scheduler.profile_dir,
                    )
                    os.close(descriptor)
                    staged_path = Path(staged_name)
                    create_path = staged_path
                with closing(sqlite3.connect(create_path, timeout=5, isolation_level=None)) as db:
                    profile_lease.assert_store_path(scheduler.path)
                    db.execute("PRAGMA synchronous=FULL")
                    db.execute("BEGIN IMMEDIATE")
                    db.executescript(";".join(_SCHEMA_SQL.values()) + ";")
                    db.execute("INSERT INTO metadata VALUES(1,?)", (_canonical(metadata),))
                    db.execute(
                        "INSERT INTO manifests VALUES(?,?,?,?)",
                        (manifest.schedule_id, manifest.version, _canonical(manifest_body), manifest_digest),
                    )
                    db.execute(
                        "INSERT INTO events VALUES(?,?,?,?,?)",
                        (1, "CREATED", _canonical(body), "GENESIS", head),
                    )
                    db.commit()
                if archive_path is not None:
                    with profile_lease.store_path_scope(
                        scheduler.path, allow_leaf_replacement=True
                    ):
                        profile_lease.replace_store_leaf(
                            scheduler.path,
                            staged_path,
                            archive_path=archive_path,
                        )
                scheduler._create_anchor(
                    1, head, archive_path=anchor_archive_path
                )
            scheduler._read_verified()
            scheduler._process_state = "RUNNING"
            scheduler._register()
            return scheduler
        except BaseException:
            # Partial initialization stays visible so a later create cannot
            # silently replace uncertain scheduler history.
            raise

    @classmethod
    def open(
        cls,
        profile_dir: Path,
        *,
        profile_lease: ProfileLease,
        runner: PaperResearchRunner,
        team_reference_resolver: TeamReferenceResolver | None = None,
    ) -> "PaperScheduler":
        scheduler = cls(profile_dir, profile_lease=profile_lease, runner=runner,
                        team_reference_resolver=team_reference_resolver)
        if not scheduler.path.is_file() or not scheduler.anchor_path.is_file():
            raise PaperSchedulerError("SCHEDULER_STATE_MISSING")
        with scheduler._profile_lock:
            verified = scheduler._read_verified()
            if verified.get("unverified_team_references", 0):
                # Keep a structurally sound history readable when this caller
                # has no Team authority, but never register or mutate it as a
                # normal scheduler.  In particular, do not seal RUNNING tasks
                # while their Team outcomes remain unverified.
                scheduler._team_reference_access_blocked = True
                scheduler._process_state = "READ_ONLY_UNVERIFIED"
                return scheduler
            if not scheduler._has_active_peer():
                scheduler._seal_interrupted_tasks()
            scheduler._process_state = "RUNNING"
            scheduler._register()
        return scheduler

    def close(self) -> None:
        with self._lock:
            if self._callback_thread_id is not None:
                raise PaperSchedulerError("SCHEDULER_PROCESS_BUSY")
            self._process_state = "EXITED"
            self._unregister()

    def _require_running_process(self) -> None:
        if self._team_reference_access_blocked:
            raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED")
        if self._process_state != "RUNNING":
            raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
        if self._callback_thread_id == get_ident():
            raise PaperSchedulerError("SCHEDULER_REENTRANT_OPERATION")

    def _require_restore_marker_absent(self) -> None:
        try:
            from aq_next.persistence.profile_restore_stage import verify_restore_pending_marker

            status = verify_restore_pending_marker(self.profile_dir)
        except Exception:
            status = "INVALID"
        if status != "ABSENT":
            raise PaperSchedulerError("SCHEDULER_RESTORE_PENDING", status)

    @staticmethod
    def _validate_key(key: str) -> None:
        if type(key) is not str or not key or len(key) > 256:
            raise PaperSchedulerError("IDEMPOTENCY_KEY_REQUIRED")

    @staticmethod
    def _research_followup_scope(
        kind: str, account_id: str, configuration_digest: str,
    ) -> tuple[str, str, str]:
        if (type(kind) is not str or kind not in _RESEARCH_FOLLOWUP_KINDS
                or type(account_id) is not str or not account_id
                or len(account_id) > _MAX_IDENTIFIER_CHARS
                or account_id != account_id.strip()
                or any(ord(char) < 32 or ord(char) == 127 for char in account_id)
                or type(configuration_digest) is not str
                or re.fullmatch(r"(?:sha256:)?[0-9a-f]{64}", configuration_digest) is None):
            raise PaperSchedulerError("SCHEDULER_RESEARCH_FOLLOWUP_SCOPE_INVALID")
        return kind, account_id, configuration_digest

    @staticmethod
    def _research_followup_checkpoint(
        kind: str, account_id: str, configuration_digest: str, checkpoint: Any,
    ) -> dict[str, Any]:
        invalid = "SCHEDULER_RESEARCH_FOLLOWUP_CHECKPOINT_INVALID"
        if (type(checkpoint) is not dict
                or set(checkpoint) != {"next_run_at", "cursor", "report", "observation_state"}
                or type(checkpoint["next_run_at"]) is not str
                or len(checkpoint["next_run_at"]) > 64
                or type(checkpoint["cursor"]) is not int or checkpoint["cursor"] < 0
                or type(checkpoint["report"]) is not dict):
            raise PaperSchedulerError(invalid)
        try:
            next_run = datetime.fromisoformat(checkpoint["next_run_at"])
            if next_run.tzinfo is None or next_run.utcoffset() is None:
                raise ValueError("aware time required")
            report = _bounded_outcome(checkpoint["report"])
            if len(_canonical(report).encode("utf-8")) > _MAX_FOLLOWUP_REPORT_BYTES:
                raise ValueError("report too large")
        except PaperSchedulerError as exc:
            # Keep the bounded-outcome diagnosis instead of rewriting it as a
            # generic checkpoint-invalid code: "the receipt is shaped wrong"
            # is actionable, while "checkpoint invalid" hides which gate
            # (depth/size/key/type) rejected it. Every other scheduler error
            # from this block is still reported as an invalid checkpoint.
            if exc.code == "PAPER_RESEARCH_OUTCOME_INVALID":
                raise
            raise PaperSchedulerError(invalid) from exc
        except (ValueError, TypeError, OverflowError) as exc:
            raise PaperSchedulerError(invalid) from exc
        observation = checkpoint["observation_state"]
        if observation is not None:
            if (kind != "NEWS_FOLLOWUP" or type(observation) is not dict
                    or set(observation) != {
                        "schema_id", "account_id", "configuration_digest", "fingerprints",
                    }
                    or observation["schema_id"] != _NEWS_FOLLOWUP_STATE_SCHEMA
                    or observation["account_id"] != account_id
                    or observation["configuration_digest"] != configuration_digest
                    or type(observation["fingerprints"]) is not dict
                    or len(observation["fingerprints"]) > _MAX_FOLLOWUP_FINGERPRINTS):
                raise PaperSchedulerError(invalid)
            for symbol, fingerprint in observation["fingerprints"].items():
                if (type(symbol) is not str
                        or re.fullmatch(r"[A-Z0-9][A-Z0-9._:-]{0,31}", symbol) is None
                        or type(fingerprint) is not str
                        or not _SHA256_LOWER.fullmatch(fingerprint)):
                    raise PaperSchedulerError(invalid)
            if len(_canonical(observation).encode("utf-8")) > _MAX_FOLLOWUP_OBSERVATION_BYTES:
                raise PaperSchedulerError(invalid)
        return {
            "next_run_at": next_run.isoformat(), "cursor": checkpoint["cursor"],
            "report": report,
            "observation_state": json.loads(_canonical(observation)),
        }

    @staticmethod
    def _fold_research_followup_event(
        projection: dict[tuple[str, str, str], dict[str, Any]], *,
        kind: str, body: dict[str, Any], previous: str,
        previous_state: dict[str, Any] | None,
    ) -> None:
        command = body["command"]
        request = command.get("request") if isinstance(command, Mapping) else None
        action = request.get("action") if isinstance(request, Mapping) else None
        if kind != _RESEARCH_FOLLOWUP_EVENT and action != _RESEARCH_FOLLOWUP_EVENT:
            return
        invalid = "SCHEDULER_RESEARCH_FOLLOWUP_INTEGRITY_FAILURE"
        if (kind != _RESEARCH_FOLLOWUP_EVENT or type(request) is not dict
                or set(request) != {
                    "action", "kind", "account_id", "configuration_digest", "checkpoint",
                }
                or action != _RESEARCH_FOLLOWUP_EVENT or previous_state is None
                or _canonical(body["state"]) != _canonical(previous_state)
                or body["task"] is not None):
            raise PaperSchedulerError(invalid)
        try:
            scope = PaperScheduler._research_followup_scope(
                request["kind"], request["account_id"], request["configuration_digest"],
            )
            checkpoint = PaperScheduler._research_followup_checkpoint(
                *scope, request["checkpoint"],
            )
        except PaperSchedulerError as exc:
            raise PaperSchedulerError(invalid) from exc
        if (request["checkpoint"] != checkpoint
                or command["key"] != "research-followup-" + _digest({
                    "request": request, "previous": previous,
                })
                or command["result"] != {
                    "status": "RECORDED", "checkpoint_digest": _digest(checkpoint),
                }):
            raise PaperSchedulerError(invalid)
        projection[scope] = checkpoint

    def _profile_binding(self) -> str:
        self._profile_lease.assert_owner()
        root = self.profile_dir.resolve(strict=True)
        if root != self._profile_lease.profile_root.resolve(strict=True):
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        return PaperScheduler.profile_binding_for_lease(self._profile_lease)

    @classmethod
    def profile_binding_for_lease(cls, profile_lease: ProfileLease) -> str:
        """Return this owner's lease-bound binding, distinct from PaperProfile's path hash."""
        if cls is not PaperScheduler or type(profile_lease) is not ProfileLease:
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        profile_lease.assert_owner()
        root = profile_lease.profile_root.resolve(strict=True)
        lock = assert_regular_owned_file(profile_lease.lock_path)
        if lock is None:
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        return _digest({
            "root": os.path.normcase(str(root)),
            "lease_device": lock.st_dev,
            "lease_inode": lock.st_ino,
        })

    @classmethod
    def verify_profile_backup_captured_connection_for_lease(
        cls,
        db: sqlite3.Connection,
        *,
        profile_lease: ProfileLease,
        anchor_bytes: bytes,
    ) -> dict[str, Any]:
        """Validate a captured DB with this owner’s exact live source lease.

        V8 callers must use the active source ProfileLease instead of passing
        PaperProfile's path-only ``profile_binding`` as a Scheduler binding.
        The V8 owner row and cold recomputation separately bind captured bytes
        to the signed source row and its root identity.
        """
        if cls is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        expected_binding = cls.profile_binding_for_lease(profile_lease)
        return verify_profile_backup_captured_connection(
            db,
            expected_profile_binding=expected_binding,
            anchor_bytes=anchor_bytes,
        )

    @classmethod
    def _profile_backup_v8_rebound_semantics_match(
        cls,
        source_projection: Mapping[str, object],
        target_projection: Mapping[str, object],
        *,
        source_binding: str,
        target_binding: str,
        expected_rebinding: object | None = None,
    ) -> bool:
        source_metadata = source_projection.get("metadata")
        target_metadata = target_projection.get("metadata")
        if (
            type(source_metadata) is not dict
            or type(target_metadata) is not dict
            or source_metadata.get("profile_binding") != source_binding
            or target_metadata.get("profile_binding") != target_binding
            or set(source_metadata) != set(target_metadata)
        ):
            return False
        try:
            cls._profile_backup_v8_validate_rebinding_history(
                source_projection=source_projection,
                target_projection=target_projection,
                source_binding=source_binding,
                target_binding=target_binding,
                source_owner_row=source_projection.get("owner_row"),
                expected_rebindings=(
                    None if expected_rebinding is None else (expected_rebinding,)
                ),
            )
        except PaperSchedulerError:
            return False
        if source_binding == target_binding:
            return _canonical(
                _profile_backup_scheduler_semantic_payload(source_projection),
            ) == _canonical(
                _profile_backup_scheduler_semantic_payload(target_projection),
            )

        source_without_binding = {
            key: value for key, value in source_metadata.items()
            if key not in {"profile_binding", "binding_hash"}
        }
        target_without_binding = {
            key: value for key, value in target_metadata.items()
            if key not in {"profile_binding", "binding_hash"}
        }
        if (
            _canonical(source_without_binding) != _canonical(target_without_binding)
            or source_metadata.get("binding_hash")
            != _digest(source_without_binding | {"profile_binding": source_binding})
            or target_metadata.get("binding_hash")
            != _digest(target_without_binding | {"profile_binding": target_binding})
            or source_projection.get("metadata_json") != _canonical(source_metadata)
            or target_projection.get("metadata_json") != _canonical(target_metadata)
        ):
            return False

        try:
            normalized_target = cls._profile_backup_v8_normalized_target_semantics(
                target_projection,
                source_binding=source_binding,
            )
            source_semantics = _profile_backup_scheduler_semantic_payload(
                source_projection,
            )
            return _canonical(source_semantics) == _canonical(normalized_target)
        except (KeyError, TypeError, ValueError):
            return False

    @staticmethod
    def _profile_backup_v8_normalized_target_semantics(
        target_projection: Mapping[str, object],
        *,
        source_binding: str,
    ) -> dict[str, object]:
        normalized_target = json.loads(_canonical(
            _profile_backup_scheduler_semantic_payload(target_projection),
        ))
        normalized_metadata = normalized_target["metadata"]
        normalized_metadata["profile_binding"] = source_binding
        normalized_metadata["binding_hash"] = _digest({
            key: value for key, value in normalized_metadata.items()
            if key != "binding_hash"
        })
        normalized_target["metadata_json"] = _canonical(normalized_metadata)
        return normalized_target

    @classmethod
    def _profile_backup_v8_rebind_connection(
        cls,
        db: sqlite3.Connection,
        *,
        expected_account_id: str,
        source_binding: str,
        target_binding: str,
        anchor_bytes: bytes,
        owner_rebinding: object,
    ) -> None:
        if (
            cls is not PaperScheduler
            or source_binding == target_binding
            or re.fullmatch(r"[0-9a-f]{64}", source_binding) is None
            or re.fullmatch(r"[0-9a-f]{64}", target_binding) is None
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CONTEXT_INVALID",
            )
        rebinding_payload = cls._profile_backup_v8_rebinding_payload(
            owner_rebinding,
        )
        cls._profile_backup_v8_assert_rebinding_current(
            owner_rebinding,
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=str(rebinding_payload["source_proof_sha256"]),
            target_lease_generation=int(
                rebinding_payload["target_lease_generation"],
            ),
        )
        db.row_factory = sqlite3.Row
        rows = list(db.execute("SELECT id,body FROM metadata ORDER BY id"))
        if len(rows) != 1 or rows[0]["id"] != 1:
            raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
        metadata_text = rows[0]["body"]
        try:
            metadata = json.loads(metadata_text)
        except (TypeError, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULER_METADATA_INVALID") from exc
        if (
            type(metadata) is not dict
            or metadata.get("profile_binding") != source_binding
            or metadata.get("binding_hash")
            != _digest({key: value for key, value in metadata.items()
                        if key != "binding_hash"})
            or _canonical(metadata) != metadata_text
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_BINDING_INVALID",
            )
        source_validation = verify_profile_backup_captured_connection(
            db,
            expected_profile_binding=source_binding,
            anchor_bytes=anchor_bytes,
        )
        if source_validation.get("result") != "PASS":
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_INVALID",
            )
        source_history = cls._profile_backup_v8_rebinding_history(db)
        if (
            source_history
            and source_history[-1].target_binding_sha256 != source_binding
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )
        source_owner_row = cls._profile_backup_v8_initialized_row(
            validation=source_validation,
            anchor_facts=verify_profile_backup_anchor_bytes(anchor_bytes),
            expected_account_id=expected_account_id,
            path_rebindings=source_history,
        )
        if _digest(source_owner_row) != owner_rebinding.source_proof_sha256:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_MISMATCH",
            )

        rebound_metadata = dict(metadata)
        rebound_metadata["profile_binding"] = target_binding
        rebound_metadata.pop("binding_hash", None)
        rebound_metadata["binding_hash"] = _digest(rebound_metadata)
        updated = db.execute(
            "UPDATE metadata SET body=? WHERE id=1",
            (_canonical(rebound_metadata),),
        )
        if updated.rowcount != 1:
            raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
        cls._profile_backup_v8_persist_rebinding(db, owner_rebinding)
        target_validation = verify_profile_backup_captured_connection(
            db,
            expected_profile_binding=target_binding,
            anchor_bytes=anchor_bytes,
        )
        source_facts = source_validation.get("facts")
        target_facts = target_validation.get("facts")
        if (
            target_validation.get("result") != "PASS"
            or type(source_facts) is not dict
            or type(target_facts) is not dict
            or {
                key: value for key, value in source_facts.items()
                if key != "profile_binding"
            }
            != {
                key: value for key, value in target_facts.items()
                if key != "profile_binding"
            }
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_STATE_CHANGED",
            )
        target_history = cls._profile_backup_v8_rebinding_history(db)
        target_owner_row = cls._profile_backup_v8_initialized_row(
            validation=target_validation,
            anchor_facts=verify_profile_backup_anchor_bytes(anchor_bytes),
            expected_account_id=expected_account_id,
            path_rebindings=target_history,
        )
        if (
            not target_history
            or target_history[-1] != owner_rebinding
            or target_owner_row["head_sha256"]
            != _digest({
                "schema_id": "AQN-PAPER-SCHEDULER-OWNER-REBINDING-HEAD/1",
                "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
                "base_owner_head_sha256": cls._profile_backup_v8_semantic_head(
                    scheduler_facts=target_validation["facts"],
                    anchor_facts=verify_profile_backup_anchor_bytes(anchor_bytes),
                    expected_account_id=expected_account_id,
                ),
                "path_rebindings": [
                    cls._profile_backup_v8_rebinding_payload(value)
                    for value in target_history
                ],
            })
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_STATE_CHANGED",
            )

    @classmethod
    def _profile_backup_v8_apply_path_rebind(
        cls,
        *,
        target_profile_lease: ProfileLease,
        target_path: Path,
        expected_account_id: str,
        source_binding: str,
        target_binding: str,
        owner_rebinding: object,
    ) -> None:
        if cls is not PaperScheduler or type(target_profile_lease) is not ProfileLease:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CONTEXT_INVALID",
            )
        operation_generation = cls._profile_backup_v8_target_lease_generation(
            target_profile_lease,
        )
        rebinding_payload = cls._profile_backup_v8_rebinding_payload(
            owner_rebinding,
        )
        if rebinding_payload.get("target_lease_generation") != operation_generation:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_GENERATION_STALE",
            )
        target_path = target_profile_lease.assert_store_path(target_path)
        assert_sqlite_owned_paths(target_path, allow_missing=False)
        anchor_path = target_profile_lease.assert_store_path(
            target_path.parent / cls.ANCHOR_FILE_NAME,
        )
        anchor_marker, anchor_bytes, anchor_facts = cls._profile_backup_v8_read_anchor(
            anchor_path,
        )
        if anchor_marker is None or anchor_bytes is None or anchor_facts is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        before_identity = _staged_sqlite_identity(target_path)
        with target_profile_lease.sqlite_connection_scope():
            connection = sqlite3.connect(
                target_path, timeout=10, isolation_level=None,
            )
            try:
                connection.execute("PRAGMA busy_timeout=10000")
                connection.execute("BEGIN IMMEDIATE")
                try:
                    cls._profile_backup_v8_rebind_connection(
                        connection,
                        expected_account_id=expected_account_id,
                        source_binding=source_binding,
                        target_binding=target_binding,
                        anchor_bytes=anchor_bytes,
                        owner_rebinding=owner_rebinding,
                    )
                    connection.commit()
                except BaseException:
                    connection.rollback()
                    raise
                checkpoint = connection.execute(
                    "PRAGMA wal_checkpoint(TRUNCATE)",
                ).fetchone()
                if checkpoint is not None and checkpoint[0] != 0:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CHECKPOINT_BUSY",
                    )
            finally:
                connection.close()
        assert_sqlite_owned_paths(target_path, allow_missing=False)
        after_identity = _staged_sqlite_identity(target_path)
        after_anchor_marker, after_anchor_bytes, after_anchor_facts = (
            cls._profile_backup_v8_read_anchor(anchor_path)
        )
        if (
            before_identity[:2] != after_identity[:2]
            or anchor_marker != after_anchor_marker
            or anchor_bytes != after_anchor_bytes
            or anchor_facts != after_anchor_facts
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_STATE_CHANGED",
            )

    def _connect(self, *, write: bool = False) -> sqlite3.Connection:
        self._profile_lease.assert_owner()
        path = self._profile_lease.assert_store_path(self.path)
        assert_owned_directory(self.profile_dir)
        assert_sqlite_owned_paths(path, allow_missing=write)
        if not write and not path.is_file():
            raise PaperSchedulerError("SCHEDULER_STATE_MISSING")
        if write:
            db = sqlite3.connect(path, timeout=5, isolation_level=None)
        else:
            db = sqlite3.connect(
                path.resolve(strict=True).as_uri() + "?mode=ro", uri=True,
                timeout=5, isolation_level=None,
            )
        try:
            assert_sqlite_owned_paths(path, allow_missing=write)
            if write:
                db.execute("PRAGMA synchronous=FULL")
            else:
                db.execute("PRAGMA query_only=ON")
            db.row_factory = sqlite3.Row
            return db
        except BaseException:
            db.close()
            raise

    @staticmethod
    def _event_digest(seq: int, kind: str, body: dict[str, Any], previous: str) -> str:
        return _digest([seq, kind, body, previous])

    @staticmethod
    def _anchor_digest(seq: int, head: str, previous: str) -> str:
        return _digest([seq, head, previous])

    def _create_anchor(
        self,
        seq: int,
        head: str,
        *,
        archive_path: Path | None = None,
    ) -> None:
        self.anchor_path = self._profile_lease.assert_store_path(self.anchor_path)
        assert_regular_owned_file(self.anchor_path, allow_missing=True)
        record = {"seq": seq, "head": head, "previous": "GENESIS"}
        record["digest"] = self._anchor_digest(seq, head, "GENESIS")
        payload = (_ANCHOR_MAGIC + "\n" + _canonical(record) + "\n").encode("utf-8")
        if archive_path is not None:
            if not self.anchor_path.exists():
                raise PaperSchedulerError("SCHEDULER_ARCHIVE_TARGET_INVALID")
            descriptor, staged_name = tempfile.mkstemp(
                prefix=f".{self.ANCHOR_FILE_NAME}.reassembly-",
                suffix=".stage",
                dir=self.profile_dir,
            )
            staged_path = Path(staged_name)
            with os.fdopen(descriptor, "wb") as staged:
                staged.write(payload)
                staged.flush()
                os.fsync(staged.fileno())
            with self._profile_lease.store_path_scope(
                self.anchor_path, allow_leaf_replacement=True
            ):
                self._profile_lease.replace_store_leaf(
                    self.anchor_path,
                    staged_path,
                    archive_path=archive_path,
                )
            assert_regular_owned_file(self.anchor_path)
            return

        flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(self.anchor_path, flags, 0o600)
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)
        assert_regular_owned_file(self.anchor_path)

    def _read_anchor(self) -> tuple[int, str, str]:
        self.anchor_path = self._profile_lease.assert_store_path(self.anchor_path)
        assert_regular_owned_file(self.anchor_path)
        try:
            lines = self.anchor_path.read_text(encoding="utf-8").splitlines()
            if not lines or lines[0] != _ANCHOR_MAGIC or len(lines) < 2:
                raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
            previous, expected_seq, last_head = "GENESIS", 1, "GENESIS"
            for raw in lines[1:]:
                record = json.loads(raw)
                if set(record) != {"seq", "head", "previous", "digest"}:
                    raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
                if (
                    record["seq"] != expected_seq
                    or record["previous"] != previous
                    or record["digest"]
                    != self._anchor_digest(record["seq"], record["head"], record["previous"])
                ):
                    raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
                previous, last_head = record["digest"], record["head"]
                expected_seq += 1
            return expected_seq - 1, last_head, previous
        except PaperSchedulerError:
            raise
        except (OSError, UnicodeError, ValueError, TypeError, KeyError) as exc:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID") from exc

    def _append_anchor(self, seq: int, head: str) -> None:
        self.anchor_path = self._profile_lease.assert_store_path(self.anchor_path)
        anchor_seq, _anchor_head, previous = self._read_anchor()
        if seq != anchor_seq + 1:
            raise PaperSchedulerError("SCHEDULER_ROLLBACK_OR_FORK")
        record = {"seq": seq, "head": head, "previous": previous}
        record["digest"] = self._anchor_digest(seq, head, previous)
        flags = os.O_WRONLY | os.O_APPEND
        if hasattr(os, "O_BINARY"):
            flags |= os.O_BINARY
        fd = os.open(self.anchor_path, flags)
        try:
            os.write(fd, (_canonical(record) + "\n").encode("utf-8"))
            os.fsync(fd)
        finally:
            os.close(fd)

    @staticmethod
    def _manifest_from_body(body: dict[str, Any]) -> ScheduleManifest:
        value = dict(body)
        if "daily_scope_binding_json" in value:
            raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID")
        if "daily_scope_binding" in value:
            try:
                value["daily_scope_binding_json"] = canonical_daily_scope_task_binding(
                    value.pop("daily_scope_binding")
                )
            except DailyScopeBindingError as exc:
                raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID") from exc
        value["trading_days"] = tuple(value.get("trading_days", ()))
        value["run_times"] = tuple(value.get("run_times", ()))
        try:
            return ScheduleManifest(**value).validated()
        except (TypeError, PaperSchedulerError) as exc:
            raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID") from exc

    def _verify_db(self, db: sqlite3.Connection) -> dict[str, Any]:
        verified = self._verify_db_with_authority(
            db, profile_binding=self._profile_binding(), anchor=self._read_anchor(),
            team_reference_resolver=self._team_reference_resolver,
            failed_team_reference_verifier=getattr(self._runner, "verify_failed_outcome", None),
        )
        limited = [task for task in verified["tasks"].values() if task["status"] == "LIMITED_ANALYSIS"]
        verifier = getattr(self._runner, "verify_limited_outcome", None)
        for task in limited:
            if callable(verifier):
                verifier(task, task["outcome"])
        verified["limited_analysis_validation"] = {
            "status": "VERIFIED" if limited and callable(verifier) else "UNVERIFIED" if limited else "NONE",
            "reference_count": len(limited),
        }
        return verified

    @staticmethod
    def _fold_team_recovery_event(
        projection: dict[str, Any], *, seq: int, kind: str,
        command: Mapping[str, Any] | None, state: Mapping[str, Any],
    ) -> None:
        request = command.get("request") if isinstance(command, Mapping) else None
        receipt = command.get("result") if isinstance(command, Mapping) else None
        action = request.get("action") if isinstance(request, Mapping) else None
        if kind == "CONTROLLED" and action in {"PAUSE", "STOP"}:
            key = command.get("key")
            if (type(key) is not str or not key
                    or state.get("plan_state") != ("PAUSED" if action == "PAUSE" else "STOPPED")):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            subject_id = _digest({"sequence": seq, "command_key": key, "action": action})
            projection.update({
                "status": "PENDING",
                "subject": {
                    "subject_id": subject_id,
                    "requested_action": action,
                    "command_key": key,
                    "sequence": seq,
                },
                "attempt": None,
                "notification": {
                    "subject_id": subject_id,
                    "status": "PENDING",
                    "decision": None,
                    "reason": f"用户当前 {action} 控制已记录，Paper 保持停止并等待独立五角色评估。",
                    "occurred_at": None,
                    "team_run_id": None,
                    "result_id": None,
                },
                "next_attempt_at": None,
            })
            return
        if kind == "CONTROLLED" and action == "ACTIVATE":
            subject = projection.get("subject")
            if isinstance(subject, Mapping):
                notification = projection.get("notification")
                resumed = (
                    isinstance(notification, Mapping)
                    and notification.get("subject_id") == subject.get("subject_id")
                    and notification.get("decision") == "RESUME"
                )
                attempt = projection.get("attempt")
                resumed_commit = (
                    isinstance(attempt, Mapping)
                    and attempt.get("decision") == "RESUME"
                    and command.get("key") == "team-recovery-resume-" + str(attempt.get("attempt_id"))
                )
                resumed = resumed or resumed_commit
                projection["status"] = "RESUMED" if resumed else "CLEARED_BY_OPERATOR"
                if isinstance(notification, dict):
                    notification["status"] = projection["status"]
                    if resumed:
                        notification["decision"] = "RESUME"
                        notification["reason"] = ("原已提交恢复命令的 Scheduler 激活已续接完成。" if resumed_commit else (
                            str(notification.get("reason", ""))[:850]
                            + " 普通 Paper 恢复门槛已通过并提交。"
                        ))[:1024]
                attempt = projection.get("attempt")
                if resumed and isinstance(attempt, dict):
                    attempt["status"] = "RESUMED"
            projection["subject"] = None
            projection["next_attempt_at"] = None
            return
        if kind == "EMERGENCY_STOP_ASSERTED":
            projection.update({
                "status": "EMERGENCY_STOP_BLOCKED",
                "subject": None,
                "attempt": None,
                "notification": None,
                "next_attempt_at": None,
            })
            return
        if kind == "TEAM_RECOVERY_EVALUATION_STARTED":
            request_fields = {
                "action", "subject_id", "attempt_id", "task_id", "attempt_number",
                "started_at", "schedule_id", "manifest_version", "manifest_digest",
                "calendar_id", "clock_lower", "clock_upper", "clock_origin",
            }
            result_fields = {
                "status", "subject_id", "attempt_id", "task_id",
                "attempt_number", "next_attempt_at",
            }
            if (type(request) is not dict or set(request) != request_fields
                    or type(receipt) is not dict or set(receipt) != result_fields
                    or request.get("action") != "TEAM_RECOVERY_EVALUATION_START"
                    or receipt.get("status") != "STARTED"):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            subject = projection.get("subject")
            prior_attempt = projection.get("attempt")
            started = _team_recovery_time(request.get("started_at"))
            lower = _team_recovery_time(request.get("clock_lower"))
            upper = _team_recovery_time(request.get("clock_upper"))
            attempt_number = request.get("attempt_number")
            attempt_id, task_id = request.get("attempt_id"), request.get("task_id")
            if (not isinstance(subject, Mapping)
                    or subject.get("subject_id") != request.get("subject_id")
                    or type(attempt_id) is not str or re.fullmatch(r"[0-9a-f]{32}", attempt_id) is None
                    or type(task_id) is not str
                    or task_id != f"paper-recovery-{subject.get('subject_id', '')[:16]}-{attempt_id}"
                    or type(request.get("schedule_id")) is not str or not request["schedule_id"]
                    or type(request.get("manifest_version")) is not int or request["manifest_version"] < 1
                    or type(request.get("manifest_digest")) is not str
                    or _SHA256_LOWER.fullmatch(request["manifest_digest"]) is None
                    or type(request.get("calendar_id")) is not str or not request["calendar_id"]
                    or type(request.get("clock_origin")) is not str
                    or not 1 <= len(request["clock_origin"]) <= _MAX_CLOCK_ORIGIN_CHARS
                    or lower > upper or started != upper
                    or type(attempt_number) is not int
                    or attempt_number != (prior_attempt.get("attempt_number", 0) + 1
                                          if isinstance(prior_attempt, Mapping) else 1)
                    or type(command.get("key")) is not str
                    or command["key"] != "team-recovery-start-" + attempt_id):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            previous_due = projection.get("next_attempt_at")
            if previous_due is not None and started < _team_recovery_time(previous_due):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            backoff = _team_recovery_backoff_seconds(attempt_number)
            expected_next = (started + timedelta(seconds=backoff)).isoformat()
            expected_result = {
                "status": "STARTED", "subject_id": subject["subject_id"],
                "attempt_id": attempt_id, "task_id": task_id,
                "attempt_number": attempt_number, "next_attempt_at": expected_next,
            }
            if receipt != expected_result:
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            projection.update({
                "status": "EVALUATING",
                "attempt": {
                    "attempt_id": attempt_id, "task_id": task_id,
                    "attempt_number": attempt_number, "started_at": started.isoformat(),
                    "status": "EVALUATING", "result_id": None, "team_run_id": None,
                },
                "notification": {
                    "subject_id": subject["subject_id"], "status": "EVALUATING",
                    "decision": None,
                    "reason": "独立五角色评估正在进行；Paper 仍保持停止。",
                    "occurred_at": started.isoformat(), "team_run_id": None,
                    "result_id": None,
                },
                "next_attempt_at": expected_next,
            })
            return
        if kind == "TEAM_RECOVERY_EVALUATION_COMPLETED":
            request_fields = {
                "action", "subject_id", "attempt_id", "task_id", "result_id",
                "decision", "identity", "reason", "decided_at",
            }
            result_fields = {
                "status", "subject_id", "attempt_id", "task_id", "result_id",
                "decision", "next_attempt_at",
            }
            if (type(request) is not dict or set(request) != request_fields
                    or type(receipt) is not dict or set(receipt) != result_fields
                    or request.get("action") != "TEAM_RECOVERY_EVALUATION_RESULT"
                    or receipt.get("status") != "RECORDED"):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            subject = projection.get("subject")
            attempt = projection.get("attempt")
            decided = _team_recovery_time(request.get("decided_at"))
            reason = request.get("reason")
            try:
                identity = PaperScheduler._validated_team_recovery_identity(request.get("identity"))
            except PaperSchedulerError as exc:
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID") from exc
            decision = request.get("decision")
            if (not isinstance(subject, Mapping) or not isinstance(attempt, Mapping)
                    or attempt.get("status") != "EVALUATING"
                    or request.get("subject_id") != subject.get("subject_id")
                    or request.get("attempt_id") != attempt.get("attempt_id")
                    or request.get("task_id") != attempt.get("task_id")
                    or identity.get("task_id") != request.get("task_id")
                    or type(request.get("result_id")) is not str
                    or _SHA256_LOWER.fullmatch(request["result_id"]) is None
                    or decision not in {"RESUME", "STAY_STOPPED"}
                    or type(reason) is not str or not 1 <= len(reason) <= 1024
                    or any(ord(char) < 0x20 for char in reason)
                    or command.get("key") != "team-recovery-result-" + attempt["attempt_id"]):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            next_attempt = (
                decided + timedelta(seconds=_team_recovery_backoff_seconds(
                    attempt["attempt_number"]
                ))
            ).isoformat()
            expected_result = {
                "status": "RECORDED", "subject_id": subject["subject_id"],
                "attempt_id": attempt["attempt_id"], "task_id": attempt["task_id"],
                "result_id": request["result_id"], "decision": decision,
                "next_attempt_at": next_attempt,
            }
            if receipt != expected_result:
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            attempt.update({
                "status": "RESUME_RECOMMENDED" if decision == "RESUME" else "STAY_STOPPED",
                "result_id": request["result_id"], "team_run_id": identity["run_id"],
                "completed_at": decided.isoformat(),
                "decision": decision,
            })
            projection.update({
                "status": "RESUME_RECOMMENDED" if decision == "RESUME" else "WAITING",
                "notification": {
                    "subject_id": subject["subject_id"],
                    "status": "RESUME_RECOMMENDED" if decision == "RESUME" else "STAY_STOPPED",
                    "decision": decision, "reason": reason,
                    "occurred_at": decided.isoformat(),
                    "team_run_id": identity["run_id"], "result_id": request["result_id"],
                },
                "next_attempt_at": next_attempt,
            })
            return
        if kind == "TEAM_RECOVERY_EVALUATION_FAILED":
            request_fields = {
                "action", "subject_id", "attempt_id", "task_id", "reason_code", "failed_at",
            }
            result_fields = {
                "status", "subject_id", "attempt_id", "task_id", "reason_code",
                "next_attempt_at",
            }
            if (type(request) is not dict or set(request) != request_fields
                    or type(receipt) is not dict or set(receipt) != result_fields
                    or request.get("action") != "TEAM_RECOVERY_EVALUATION_FAILURE"
                    or receipt.get("status") != "FAILED"):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            subject = projection.get("subject")
            attempt = projection.get("attempt")
            failed_at = _team_recovery_time(request.get("failed_at"))
            code = request.get("reason_code")
            if (not isinstance(subject, Mapping) or not isinstance(attempt, Mapping)
                    or attempt.get("status") not in {"EVALUATING", "RESUME_RECOMMENDED"}
                    or request.get("subject_id") != subject.get("subject_id")
                    or request.get("attempt_id") != attempt.get("attempt_id")
                    or request.get("task_id") != attempt.get("task_id")
                    or type(code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{1,95}", code) is None
                    or command.get("key") != "team-recovery-failure-" + attempt["attempt_id"]):
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            next_attempt = (
                failed_at + timedelta(seconds=_team_recovery_backoff_seconds(
                    attempt["attempt_number"]
                ))
            ).isoformat()
            expected_result = {
                "status": "FAILED", "subject_id": subject["subject_id"],
                "attempt_id": attempt["attempt_id"], "task_id": attempt["task_id"],
                "reason_code": code, "next_attempt_at": next_attempt,
            }
            if receipt != expected_result:
                raise PaperSchedulerError("TEAM_RECOVERY_EVENT_INVALID")
            attempt.update({"status": "FAILED", "failed_at": failed_at.isoformat()})
            projection.update({
                "status": "WAITING",
                "notification": {
                    "subject_id": subject["subject_id"], "status": "STAY_STOPPED",
                    "decision": "STAY_STOPPED",
                    "reason": f"本次独立评估未完成（{code}），Paper 继续保持停止。",
                    "occurred_at": failed_at.isoformat(),
                    "team_run_id": attempt.get("team_run_id"),
                    "result_id": attempt.get("result_id"),
                },
                "next_attempt_at": next_attempt,
            })

    @staticmethod
    def _verify_db_with_authority(
        db: sqlite3.Connection, *, profile_binding: str,
        anchor: tuple[int, str, str], team_reference_resolver=None,
        failed_team_reference_verifier=None,
    ) -> dict[str, Any]:
        if db.execute("PRAGMA quick_check").fetchone()[0] != "ok":
            raise PaperSchedulerError("SCHEDULER_INTEGRITY_FAILURE")
        schema_rows = list(db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ))
        actual_schema = {
            row["name"]: (row["type"], row["tbl_name"], _normal_sql(row["sql"] or ""))
            for row in schema_rows
        }
        expected_schema = {
            name: ("table", name, _normal_sql(sql)) for name, sql in _SCHEMA_SQL.items()
        }
        expected_columns = {
            "metadata": [
                (0, "id", "INTEGER", 0, None, 1),
                (1, "body", "TEXT", 1, None, 0),
            ],
            "manifests": [
                (0, "schedule_id", "TEXT", 1, None, 1),
                (1, "version", "INTEGER", 1, None, 2),
                (2, "body", "TEXT", 1, None, 0),
                (3, "digest", "TEXT", 1, None, 0),
            ],
            "events": [
                (0, "seq", "INTEGER", 0, None, 1),
                (1, "kind", "TEXT", 1, None, 0),
                (2, "body", "TEXT", 1, None, 0),
                (3, "previous", "TEXT", 1, None, 0),
                (4, "digest", "TEXT", 1, None, 0),
            ],
        }
        if _PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE in actual_schema:
            expected_schema[_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE] = (
                "table",
                _PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE,
                _normal_sql(_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_DDL),
            )
            expected_columns[_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE] = [
                (0, "operation_seq", "INTEGER", 1, None, 1),
                (1, "record_json", "TEXT", 1, None, 0),
                (2, "record_sha256", "TEXT", 1, None, 0),
            ]
        if actual_schema != expected_schema or any(
            [tuple(row) for row in db.execute(f"PRAGMA table_info({name})")] != columns
            for name, columns in expected_columns.items()
        ):
            raise PaperSchedulerError("SCHEDULER_SCHEMA_INVALID")
        PaperScheduler._profile_backup_v8_rebinding_history(db)
        manifest_indexes = list(db.execute("PRAGMA index_list(manifests)"))
        if (
            len(manifest_indexes) != 1
            or manifest_indexes[0][2] != 1
            or manifest_indexes[0][3] != "pk"
            or [row[2] for row in db.execute(
                f"PRAGMA index_info({manifest_indexes[0][1]})"
            )] != ["schedule_id", "version"]
        ):
            raise PaperSchedulerError("SCHEDULER_SCHEMA_INVALID")
        rows = db.execute("SELECT body FROM metadata").fetchall()
        if len(rows) != 1:
            raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
        metadata = json.loads(rows[0][0])
        binding_hash = metadata.pop("binding_hash", None) if type(metadata) is dict else None
        if (
            set(metadata)
            != {
                "schema", "profile_binding", "database_file", "anchor_file", "mode",
                "ledger_capability", "broker_capability", "live_capability",
            }
            or metadata["schema"] != PaperScheduler.SCHEMA
            or metadata["database_file"] != PaperScheduler.FILE_NAME
            or metadata["anchor_file"] != PaperScheduler.ANCHOR_FILE_NAME
            or metadata["mode"] != "PAPER_RESEARCH"
            or any(metadata[name] is not False for name in (
                "ledger_capability", "broker_capability", "live_capability"
            ))
            or binding_hash != _digest(metadata)
            or metadata["profile_binding"] != profile_binding
        ):
            raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")

        manifests: dict[tuple[str, int], tuple[ScheduleManifest, str]] = {}
        for schedule_id, version, raw, stored_digest in db.execute(
            "SELECT schedule_id,version,body,digest FROM manifests"
        ):
            body = json.loads(raw)
            manifest = PaperScheduler._manifest_from_body(body)
            if (
                manifest.schedule_id != schedule_id
                or manifest.version != version
                or _canonical(manifest.body()) != raw
                or _digest(body) != stored_digest
            ):
                raise PaperSchedulerError("SCHEDULE_MANIFEST_INTEGRITY_FAILURE")
            manifests[(schedule_id, version)] = (manifest, stored_digest)
        if not manifests:
            raise PaperSchedulerError("SCHEDULE_MANIFEST_MISSING")

        previous, event_count = "GENESIS", 0
        unverified_team_references = 0
        team_reference_count = 0
        team_recovery = _team_recovery_projection()
        activation_recorded = False
        research_followups: dict[tuple[str, str, str], dict[str, Any]] = {}
        expected_commands: dict[str, tuple[str, str]] = {}
        expected_tasks: dict[str, str] = {}
        preset_activations: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
        consumed_preset_generations: set[int] = set()
        expected_state = None
        for seq, kind, raw, prior, event_hash in db.execute(
            "SELECT seq,kind,body,previous,digest FROM events ORDER BY seq"
        ):
            body = json.loads(raw)
            event_count += 1
            if (
                seq != event_count
                or prior != previous
                or _canonical(body) != raw
                or event_hash != PaperScheduler._event_digest(seq, kind, body, prior)
                or type(body) is not dict
                or set(body) != {"state", "command", "task"}
            ):
                raise PaperSchedulerError("SCHEDULER_EVENT_INTEGRITY_FAILURE")
            state = body["state"]
            PaperScheduler._validate_state(state, manifests)
            command = body["command"]
            if command is not None:
                if type(command) is not dict or set(command) != {"key", "request", "result"}:
                    raise PaperSchedulerError("SCHEDULER_COMMAND_INTEGRITY_FAILURE")
                key = command["key"]
                if key in expected_commands:
                    raise PaperSchedulerError("SCHEDULER_COMMAND_INTEGRITY_FAILURE")
                if (isinstance(command.get("request"), Mapping)
                        and command["request"].get("action") == "RESERVE_NEXT_UNCLAIMED_TASK"):
                    request, receipt = command["request"], command["result"]
                    if (kind != "PRESET_ACTIVATION_RESERVED"
                            or not PaperScheduler._preset_activation_request_valid(request)
                            or not PaperScheduler._preset_activation_result_valid(receipt, request)
                            or request["expected_head"] != {
                                "sequence": seq - 1, "digest": prior,
                            }
                            or receipt.get("activation_generation") != len(preset_activations) + 1):
                        raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
                    manifest_entry = manifests.get((
                        receipt.get("schedule_id"), receipt.get("manifest_version"),
                    ))
                    if manifest_entry is None or receipt.get("manifest_digest") != manifest_entry[1]:
                        raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
                    try:
                        scheduled_for = _aware(datetime.fromisoformat(receipt["scheduled_for"]))
                    except (TypeError, ValueError) as exc:
                        raise PaperSchedulerError(
                            "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                        ) from exc
                    if (scheduled_for.isoformat() != receipt["scheduled_for"]
                            or receipt["task_key"] != PaperScheduler._task_key(
                                manifest_entry[0], scheduled_for
                            )):
                        raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
                    successor_body = request.get("successor_manifest")
                    if successor_body is not None:
                        if expected_state is None:
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            )
                        current_manifest = manifests.get((
                            expected_state["schedule_id"],
                            expected_state["manifest_version"],
                        ))
                        try:
                            successor = PaperScheduler._manifest_from_body(successor_body)
                        except PaperSchedulerError as exc:
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            ) from exc
                        successor_row = manifests.get((
                            successor.schedule_id, successor.version,
                        ))
                        if (current_manifest is None
                                or not PaperScheduler._successor_manifest_valid(
                                    current_manifest[0], successor,
                                )
                                or (successor_row is not None
                                    and successor_row[0] != successor)):
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            )
                    preset_activations.append((key, dict(request), dict(receipt)))
                expected_commands[key] = (_canonical(command["request"]), _canonical(command["result"]))
            PaperScheduler._fold_research_followup_event(
                research_followups, kind=kind, body=body, previous=prior,
                previous_state=expected_state,
            )
            task = body["task"]
            if task is not None:
                outcome = task.get("outcome") if isinstance(task, Mapping) else None
                if isinstance(outcome, Mapping) and _has_root_daily_next_open(outcome):
                    prior_task = json.loads(expected_tasks.get(task.get("task_key"), "null"))
                    if (
                        kind != "TASK_FINISHED" or type(prior_task) is not dict
                        or prior_task.get("status") != "RUNNING" or prior_task.get("outcome") is not None
                        or {**prior_task, "status": task.get("status"), "outcome": outcome} != task
                        or state["last_task_key"] != task.get("task_key")
                        or state["last_outcome"] != {
                            "task_key": task.get("task_key"), "status": task.get("status"),
                            "outcome_digest": _digest(outcome),
                        }
                    ):
                        raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")
                if isinstance(outcome, Mapping) and (
                    "team_run_id" in outcome or "team_binding_hash" in outcome
                ):
                    team_reference_count += 1
                try:
                    PaperScheduler._validate_task(
                        task, manifests, team_reference_resolver=team_reference_resolver,
                        failed_team_reference_verifier=failed_team_reference_verifier,
                    )
                except PaperSchedulerError as exc:
                    unavailable = (
                        exc.code == "TEAM_REFERENCE_UNVERIFIED" and team_reference_resolver is None
                        or exc.code == "TEAM_FAILED_REFERENCE_UNVERIFIED"
                        and not callable(failed_team_reference_verifier)
                    )
                    if not unavailable:
                        raise
                    unverified_team_references += 1
                activation = task.get("preset_activation_binding")
                if activation is not None:
                    PaperScheduler._validate_task_activation_history(
                        activation, task, preset_activations, consumed_preset_generations,
                    )
                    consumed_preset_generations.add(activation["activation_generation"])
                    reservation = next((item for item in preset_activations
                                        if item[2].get("activation_generation")
                                        == activation["activation_generation"]), None)
                    if reservation is None:
                        raise PaperSchedulerError(
                            "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                        )
                    _activation_key, activation_request, activation_receipt = reservation
                    if task.get("task_key") == activation_receipt.get("task_key"):
                        effective_body = activation_request.get("successor_manifest")
                        if effective_body is None:
                            effective_manifest = manifests.get((
                                activation_receipt["schedule_id"],
                                activation_receipt["manifest_version"],
                            ))
                        else:
                            try:
                                effective_manifest = PaperScheduler._manifest_from_body(
                                    effective_body
                                )
                            except PaperSchedulerError as exc:
                                raise PaperSchedulerError(
                                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                                ) from exc
                            effective_manifest = manifests.get((
                                effective_manifest.schedule_id, effective_manifest.version,
                            ))
                    else:
                        effective_body = activation_request.get("successor_manifest")
                        if effective_body is None:
                            effective_manifest = manifests.get((
                                activation_receipt["schedule_id"],
                                activation_receipt["manifest_version"],
                            ))
                        else:
                            try:
                                effective_manifest = PaperScheduler._manifest_from_body(
                                    effective_body
                                )
                            except PaperSchedulerError as exc:
                                raise PaperSchedulerError(
                                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                                ) from exc
                            effective_manifest = manifests.get((
                                effective_manifest.schedule_id, effective_manifest.version,
                            ))
                        if (effective_manifest is None
                                or task.get("schedule_id") != effective_manifest[0].schedule_id
                                or task.get("manifest_version") != effective_manifest[0].version
                                or task.get("manifest_digest") != effective_manifest[1]):
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            )
                    if (effective_manifest is None
                            or state.get("schedule_id") != effective_manifest[0].schedule_id
                            or state.get("manifest_version") != effective_manifest[0].version):
                        raise PaperSchedulerError(
                            "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                        )
                expected_tasks[task["task_key"]] = _canonical(task)
            if expected_state is not None and (
                state.get("schedule_id"), state.get("manifest_version"),
            ) != (
                expected_state.get("schedule_id"), expected_state.get("manifest_version"),
            ):
                transition_allowed = kind == "MANIFEST_INSTALLED"
                activation = task.get("preset_activation_binding") if isinstance(task, Mapping) else None
                if kind == "TASK_STARTED" and isinstance(activation, Mapping):
                    reservation = next((item for item in preset_activations
                                        if item[2].get("activation_generation")
                                        == activation.get("activation_generation")), None)
                    if reservation is not None:
                        _activation_key, activation_request, activation_receipt = reservation
                        successor_body = activation_request.get("successor_manifest")
                        if successor_body is not None:
                            try:
                                successor = PaperScheduler._manifest_from_body(successor_body)
                            except PaperSchedulerError as exc:
                                raise PaperSchedulerError(
                                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                                ) from exc
                            transition_allowed = bool(
                                task.get("task_key") == activation_receipt.get("task_key")
                                and state.get("schedule_id") == successor.schedule_id
                                and state.get("manifest_version") == successor.version
                            )
                if not transition_allowed:
                    raise PaperSchedulerError(
                        "SCHEDULER_EVENT_STATE_TRANSITION_INVALID"
                    )
            PaperScheduler._fold_team_recovery_event(
                team_recovery, seq=seq, kind=kind, command=command, state=state,
            )
            # Initial manifests can say ACTIVE and host initialization can PAUSE.
            # Neither establishes a completed control activation. Project only
            # a verified journal event; do not persist new lifecycle authority.
            if (not activation_recorded and kind == "CONTROLLED"
                    and isinstance(command, dict) and command["request"] == {"action": "ACTIVATE"}
                    and state["plan_state"] == "ACTIVE"
                    and command["result"] == {"plan_state": "ACTIVE", "manifest_version": state["manifest_version"]}):
                activation_recorded = True
            expected_state, previous = state, event_hash
        if event_count == 0 or expected_state is None:
            raise PaperSchedulerError("SCHEDULER_EVENT_INTEGRITY_FAILURE")
        anchor_seq, anchor_head, _ = anchor
        if anchor_seq != event_count or anchor_head != previous:
            raise PaperSchedulerError("SCHEDULER_ROLLBACK_OR_FORK")
        return {
            "state": expected_state,
            "manifests": manifests,
            "commands": expected_commands,
            "tasks": {key: json.loads(raw) for key, raw in expected_tasks.items()},
            "preset_activations": preset_activations,
            "head": (event_count, previous),
            "unverified_team_references": unverified_team_references,
            "team_reference_count": team_reference_count,
            "team_recovery": team_recovery,
            "activation_recorded": activation_recorded,
            "research_followups": research_followups,
        }

    @classmethod
    def inspect_cold_copy(
        cls,
        path: str | Path,
        *,
        expected_profile_binding: str,
        anchor_bytes: bytes,
        expected_account_id: str | None = None,
        expected_profile_id: str | None = None,
        session_copy_path: str | Path | None = None,
        team_copy_path: str | Path | None = None,
    ) -> dict[str, Any]:
        """Validate one staged scheduler copy without a Store or profile Lease."""
        if (
            type(expected_profile_binding) is not str
            or len(expected_profile_binding) != 64
            or any(char not in "0123456789abcdef" for char in expected_profile_binding)
            or type(anchor_bytes) is not bytes
        ):
            raise PaperSchedulerError("SCHEDULER_COLD_BINDING_INVALID")
        if (session_copy_path is None) != (team_copy_path is None):
            raise PaperSchedulerError("SCHEDULER_TEAM_REFERENCE_COLD_INPUT_INCOMPLETE")
        team_reference_resolver = None
        cold_reference_facts: dict[str, Any] = {}
        if session_copy_path is not None:
            if (
                type(expected_account_id) is not str
                or not expected_account_id
                or type(expected_profile_id) is not str
                or not expected_profile_id
            ):
                raise PaperSchedulerError("SCHEDULER_TEAM_REFERENCE_COLD_BINDING_INVALID")
            from aq_next.paper_session import PaperSessionStore
            from aq_next.research.team_records import TeamRecordStore

            try:
                session_inspection = PaperSessionStore.inspect_cold_copy(
                    session_copy_path,
                    expected_account_id=expected_account_id,
                    expected_profile_binding=expected_profile_binding,
                )
                team_inspection = TeamRecordStore.inspect_cold_copy(
                    team_copy_path,
                    expected_account_id=expected_account_id,
                    expected_profile_id=expected_profile_id,
                )
            except Exception as exc:
                raise PaperSchedulerError(
                    "SCHEDULER_TEAM_REFERENCE_COLD_INVALID"
                ) from exc
            if (
                not PaperSessionStore.owns_cold_inspection(session_inspection)
                or not TeamRecordStore.owns_cold_inspection(team_inspection)
            ):
                raise PaperSchedulerError("SCHEDULER_TEAM_REFERENCE_COLD_INVALID")
            cold_reference_facts = {
                "session_copy_sha256": session_inspection.copy_sha256,
                "team_copy_sha256": team_inspection.copy_sha256,
                "session_copy_result": session_inspection.result,
                "team_copy_result": team_inspection.result,
            }
            if (
                session_inspection.result == "PASS"
                and team_inspection.result == "PASS"
                and session_inspection.account_id_digest
                == hashlib.sha256(expected_account_id.encode("utf-8")).hexdigest()
                and session_inspection.profile_binding == expected_profile_binding
                and team_inspection.account_id_digest
                == hashlib.sha256(expected_account_id.encode("utf-8")).hexdigest()
                and team_inspection.profile_id_digest
                == hashlib.sha256(expected_profile_id.encode("utf-8")).hexdigest()
            ):
                result_bindings = {
                    result_id: (team_run_id, binding_hash)
                    for result_id, team_run_id, binding_hash
                    in session_inspection.team_result_bindings
                }
                team_bindings = dict(team_inspection.team_run_bindings)

                def resolve_cold_team_reference(result_id: str):
                    reference = result_bindings.get(result_id)
                    if reference is None or team_bindings.get(reference[0]) != reference[1]:
                        return None
                    return reference

                team_reference_resolver = resolve_cold_team_reference
        candidate = Path(path)
        if candidate.is_symlink() or not candidate.is_file():
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_INVALID")
        try:
            resolved = candidate.resolve(strict=True)
            before = _staged_sqlite_identity(resolved)
            db = sqlite3.connect(
                resolved.as_uri() + "?mode=ro&immutable=1", uri=True,
                timeout=5, isolation_level=None,
            )
            db.row_factory = sqlite3.Row
        except RuntimeError as exc:
            code = (
                "SCHEDULER_COLD_COPY_SIDECAR_PRESENT"
                if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
                else "SCHEDULER_COLD_COPY_CHANGED"
                if str(exc) == "SQLITE_COLD_COPY_CHANGED"
                else "SCHEDULER_COLD_COPY_UNREADABLE"
            )
            raise PaperSchedulerError(code) from exc
        except (OSError, sqlite3.Error, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_UNREADABLE") from exc
        result = None
        try:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            anchor = verify_profile_backup_anchor_bytes(anchor_bytes)
            verified = cls._verify_db_with_authority(
                db,
                profile_binding=expected_profile_binding,
                anchor=(anchor["sequence"], anchor["head"], anchor["digest"]),
                team_reference_resolver=team_reference_resolver,
            )
            state = verified["state"]
            task_counts: dict[str, int] = {}
            for task in verified["tasks"].values():
                status = task.get("status") if type(task) is dict else None
                if type(status) is str:
                    task_counts[status] = task_counts.get(status, 0) + 1
            unverified = verified.get("unverified_team_references", 0)
            result = {
                "validator_id": "PaperScheduler._verify_db_with_authority+anchor/1",
                "result": "UNVERIFIED" if unverified else "PASS",
                "detail_code": (
                    "SCHEDULER_TEAM_REFERENCES_UNVERIFIED" if unverified else None
                ),
                "facts": {
                    "profile_binding": expected_profile_binding,
                    "schedule_id": state["schedule_id"],
                    "plan_state": state["plan_state"],
                    "manifest_count": len(verified["manifests"]),
                    "command_count": len(verified["commands"]),
                    "task_count": len(verified["tasks"]),
                    "task_status_counts": dict(sorted(task_counts.items())),
                    "unverified_team_reference_count": unverified,
                    "head": {
                        "sequence": verified["head"][0],
                        "digest": verified["head"][1],
                    },
                    "anchor_digest": hashlib.sha256(anchor_bytes).hexdigest(),
                    **cold_reference_facts,
                },
            }
        except PaperSchedulerError:
            raise
        except (sqlite3.Error, OSError, ValueError, TypeError, KeyError) as exc:
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_INVALID") from exc
        finally:
            db.close()
        try:
            after = _staged_sqlite_identity(resolved)
        except RuntimeError as exc:
            code = (
                "SCHEDULER_COLD_COPY_SIDECAR_PRESENT"
                if str(exc) == "SQLITE_COLD_COPY_SIDECAR_PRESENT"
                else "SCHEDULER_COLD_COPY_CHANGED"
            )
            raise PaperSchedulerError(code) from exc
        except (OSError, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_CHANGED") from exc
        if before != after:
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_CHANGED")
        return result

    @staticmethod
    def _validate_state(
        state: dict[str, Any], manifests: dict[tuple[str, int], tuple[ScheduleManifest, str]]
    ) -> None:
        if (
            type(state) is not dict
            or set(state) - {"clock_upper_watermark", "emergency_stop"}
            != {
                "schedule_id", "manifest_version", "plan_state", "last_task_key",
                "last_run_at", "last_outcome", "next_task_key", "next_run_at",
                "clock_lower_watermark",
            }
            or state["plan_state"] not in PaperScheduler.PLAN_STATES
            or (state["schedule_id"], state["manifest_version"]) not in manifests
            or (state["next_task_key"] is None) != (state["next_run_at"] is None)
        ):
            raise PaperSchedulerError("SCHEDULER_STATE_INVALID")
        lower_mark = state["clock_lower_watermark"]
        upper_mark = state.get("clock_upper_watermark")
        try:
            if upper_mark is not None and (
                lower_mark is None
                or _aware(datetime.fromisoformat(upper_mark)) < _aware(datetime.fromisoformat(lower_mark))
            ):
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULER_STATE_INVALID") from exc
        emergency = state.get("emergency_stop")
        if emergency is not None and (
            type(emergency) is not dict
            or set(emergency) != {"schema", "command_key", "reason"}
            or emergency.get("schema") != _EMERGENCY_STOP_SCHEMA
            or type(emergency.get("command_key")) is not str
            or not emergency["command_key"]
            or len(emergency["command_key"]) > 256
            or any(ord(char) < 0x20 for char in emergency["command_key"])
            or type(emergency.get("reason")) is not str
            or not emergency["reason"].strip()
            or len(emergency["reason"]) > 1024
            or any(ord(char) < 0x20 for char in emergency["reason"])
            or state["plan_state"] != "STOPPED"
            or state["next_task_key"] is not None
            or state["next_run_at"] is not None
        ):
            raise PaperSchedulerError("SCHEDULER_STATE_INVALID")

    def _verify_team_reference(
        self, outcome: Mapping[str, Any], *, attach_missing: bool, task=None,
    ) -> dict[str, Any]:
        """Validate the conditional @2 pair against the local Session journal."""
        if outcome.get("status") == "FAILED":
            _verify_failed_team_outcome(
                outcome, task or {}, getattr(self._runner, "verify_failed_outcome", None),
            )
            return dict(outcome)
        has_run = "team_run_id" in outcome
        has_binding = "team_binding_hash" in outcome
        if has_run != has_binding:
            raise PaperSchedulerError("TEAM_REFERENCE_INVALID")
        result = dict(outcome)
        if not has_run:
            if not attach_missing or self._team_reference_resolver is None:
                return result
            result_id = result.get("result_id")
            if not isinstance(result_id, str) or re.fullmatch(r"[0-9a-f]{64}", result_id) is None:
                return result
            try:
                resolved = self._team_reference_resolver(result_id)
            except Exception as exc:
                raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED") from exc
            if resolved is None:
                return result
            if (not isinstance(resolved, tuple) or len(resolved) != 2
                    or not isinstance(resolved[0], str) or not _TEAM_RUN_ID.fullmatch(resolved[0])
                    or not isinstance(resolved[1], str) or not _TEAM_BINDING_HASH.fullmatch(resolved[1])):
                raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED")
            result["team_run_id"], result["team_binding_hash"] = resolved
            return result

        result_id = result.get("result_id")
        run_id, binding_hash = result.get("team_run_id"), result.get("team_binding_hash")
        if (not isinstance(result_id, str) or re.fullmatch(r"[0-9a-f]{64}", result_id) is None
                or not isinstance(run_id, str) or not _TEAM_RUN_ID.fullmatch(run_id)
                or not isinstance(binding_hash, str) or not _TEAM_BINDING_HASH.fullmatch(binding_hash)
                or self._team_reference_resolver is None):
            raise PaperSchedulerError("TEAM_REFERENCE_INVALID")
        try:
            resolved = self._team_reference_resolver(result_id)
        except Exception as exc:
            raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED") from exc
        if resolved != (run_id, binding_hash):
            raise PaperSchedulerError("TEAM_REFERENCE_MISMATCH")
        return result

    @staticmethod
    def _validate_task(
        task: dict[str, Any], manifests: dict[tuple[str, int], tuple[ScheduleManifest, str]],
        *, team_reference_resolver=None, failed_team_reference_verifier=None,
    ) -> None:
        required = {
            "task_key", "schedule_id", "manifest_version", "manifest_digest", "calendar_id",
            "scheduled_for", "started_at", "finished_at", "clock_lower", "clock_upper",
            "clock_origin", "status", "outcome",
        }
        allowed = {
            frozenset(required | extra)
            for extra in (
                frozenset(),
                frozenset({"daily_scope_binding_json"}),
                frozenset({"preset_activation_binding"}),
                frozenset({"preset_activation_binding", "daily_scope_binding_json"}),
                frozenset({"preset_activation_binding", "strategy_switch_application"}),
                frozenset({
                    "preset_activation_binding", "strategy_switch_application",
                    "daily_scope_binding_json",
                }),
            )
        }
        if type(task) is not dict or frozenset(task) not in allowed:
            raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")

        binding = manifests.get((task["schedule_id"], task["manifest_version"]))
        if (
            binding is None
            or task["manifest_digest"] != binding[1]
            or task["calendar_id"] != binding[0].calendar_id
            or ("daily_scope_binding_json" in task) != (
                binding[0].daily_scope_binding_json is not None
            )
            or task.get("daily_scope_binding_json") != binding[0].daily_scope_binding_json
            or task["status"] not in {"RUNNING", "SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS"}
            or (task["status"] == "RUNNING" and task["finished_at"] is not None)
        ):
            raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")

        try:
            slot = _aware(datetime.fromisoformat(task["scheduled_for"]))
            manifest = binding[0]
            if (slot.isoformat() != task["scheduled_for"]
                    or slot.date().isoformat() not in manifest.trading_days
                    or slot.strftime("%H:%M:%S") not in manifest.run_times
                    or task["task_key"] != PaperScheduler._task_key(manifest, slot)):
                raise ValueError("task identity does not match its persisted schedule")
        except (TypeError, ValueError) as exc:
            raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE") from exc

        outcome = task["outcome"]
        root_next_open = isinstance(outcome, Mapping) and _has_root_daily_next_open(outcome)
        # Cold copies without a Team resolver are still checked for impossible
        # dates and receipts before their Team reference is marked unverified.
        if root_next_open and _automatic_outcome_status(outcome, task, manifest=manifest) != task["status"]:
            raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")
        failed_team_outcome = isinstance(outcome, Mapping) and outcome.get("status") == "FAILED"
        if failed_team_outcome:
            _validate_failed_team_outcome(outcome, task)
            if task["status"] != "FAILED":
                raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")
        elif isinstance(outcome, Mapping) and (
            "team_run_id" in outcome or "team_binding_hash" in outcome
        ):
            if (
                not {"result_id", "team_run_id", "team_binding_hash"} <= set(outcome)
                or not isinstance(outcome.get("result_id"), str)
                or re.fullmatch(r"[0-9a-f]{64}", outcome.get("result_id", "")) is None
                or not isinstance(outcome.get("team_run_id"), str)
                or not _TEAM_RUN_ID.fullmatch(outcome.get("team_run_id", ""))
                or not isinstance(outcome.get("team_binding_hash"), str)
                or not _TEAM_BINDING_HASH.fullmatch(outcome.get("team_binding_hash", ""))
            ):
                raise PaperSchedulerError("TEAM_REFERENCE_INVALID")
            if team_reference_resolver is None:
                raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED")
            try:
                resolved = team_reference_resolver(outcome["result_id"])
            except Exception as exc:
                raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED") from exc
            if resolved != (outcome["team_run_id"], outcome["team_binding_hash"]):
                raise PaperSchedulerError("TEAM_REFERENCE_MISMATCH")
        if not root_next_open and isinstance(outcome, Mapping) and (
            "automatic_acceptance" in outcome or outcome.get("status") == "LIMITED_ANALYSIS"
        ):
            if _automatic_outcome_status(outcome, task) != task["status"]:
                raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")

        if "preset_activation_binding" in task and not PaperScheduler._preset_task_binding_valid(
            task["preset_activation_binding"], task,
        ):
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
        if "strategy_switch_application" in task:
            PaperScheduler._validate_strategy_switch_application(task, task["strategy_switch_application"])
        if failed_team_outcome:
            _verify_failed_team_outcome(outcome, task, failed_team_reference_verifier)

    @staticmethod
    def _validate_strategy_switch_application(task, receipt):
        activation = task.get("preset_activation_binding") or {}
        switch = activation.get("strategy_switch") or {}
        fields = {"status", "task_key", "strategy_version", "strategy_digest",
                  "activation_generation", "ledger_version", "old_order_disposition"}
        if (type(receipt) is not dict or set(receipt) - {"old_order_outcomes"} != fields
                or receipt.get("status") != "APPLIED" or receipt.get("task_key") != task["task_key"]
                or receipt.get("strategy_version") != switch.get("strategy_version")
                or receipt.get("strategy_digest") != switch.get("strategy_digest")
                or receipt.get("old_order_disposition") != switch.get("old_order_disposition")
                or receipt.get("activation_generation") != activation.get("activation_generation")
                or type(receipt.get("ledger_version")) is not int or receipt["ledger_version"] < 0):
            raise PaperSchedulerError("PAPER_STRATEGY_SWITCH_RECEIPT_INVALID")
        rows = receipt.get("old_order_outcomes", [])
        if type(rows) is not list or len(rows) > 128:
            raise PaperSchedulerError("PAPER_STRATEGY_SWITCH_RECEIPT_INVALID")
        seen = set()
        for row in rows:
            if (type(row) is not dict or set(row) != {"order_id", "status", "reason"}
                    or type(row.get("order_id")) is not str or not row["order_id"]
                    or row["order_id"] in seen or row.get("status") not in {"CANCELLED", "TERMINAL", "RETAINED"}
                    or row.get("reason") is not None and (
                        type(row["reason"]) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{0,119}", row["reason"]) is None)):
                raise PaperSchedulerError("PAPER_STRATEGY_SWITCH_RECEIPT_INVALID")
            seen.add(row["order_id"])

    def record_strategy_switch_application(self, task_key, receipt):
        """Journal the original Runtime receipt even if later research fails."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            # This is the one receipt-only callback operation. Ordinary
            # scheduler controls remain forbidden from its runner thread.
            if self._process_state != "RUNNING" or self._team_reference_access_blocked:
                raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
            self._require_restore_marker_absent()
            if self._callback_thread_id != get_ident():
                raise PaperSchedulerError("PAPER_STRATEGY_SWITCH_RUNNER_REQUIRED")
            verified = self._read_verified()
            original = verified["tasks"].get(task_key)
            if original is None or original.get("status") != "RUNNING":
                raise PaperSchedulerError("SCHEDULER_TASK_FINALIZATION_CONFLICT")
            self._validate_strategy_switch_application(original, receipt)
            prior = original.get("strategy_switch_application")
            if prior is not None:
                identity = {"task_key", "strategy_version", "strategy_digest", "activation_generation", "old_order_disposition"}
                if any(prior.get(key) != receipt.get(key) for key in identity):
                    raise PaperSchedulerError("PAPER_STRATEGY_SWITCH_RECEIPT_INVALID")
                return json.loads(_canonical(prior))
            task = json.loads(_canonical(original))
            task["strategy_switch_application"] = json.loads(_canonical(receipt))
            self._append_event("STRATEGY_SWITCH_APPLIED", verified["state"], task=task,
                               expected_head=verified["head"], commit_guard=self._require_restore_marker_absent)
            return json.loads(_canonical(receipt))

    @staticmethod
    def _validate_task_activation_history(
        activation: Mapping[str, Any], task: Mapping[str, Any],
        reservations: list[tuple[str, dict[str, Any], dict[str, Any]]],
        consumed_generations: set[int],
    ) -> None:
        if not PaperScheduler._preset_task_binding_valid(activation, task):
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
        match = next((item for item in reservations
                      if item[2].get("activation_generation") == activation.get("activation_generation")), None)
        if match is None:
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
        command_key, request, receipt = match
        if (activation.get("activation_command_key") != command_key
                or activation.get("activation_task_key") != receipt.get("task_key")
                or activation.get("preset_ref") != receipt.get("preset_ref")
                or activation.get("strategy_switch") != receipt.get("strategy_switch")
                or any(activation.get(name) != receipt.get(name) for name in (
                    "preset_digest", "configuration_digest",
                    "qualification_report_digest", "request_digest",
                ))):
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
        if (task.get("task_key") == receipt.get("task_key")
                and activation.get("activation_generation") != receipt.get("activation_generation")):
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
        if (task.get("task_key") != receipt.get("task_key")
                and activation.get("activation_generation") not in consumed_generations):
            raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")

    @staticmethod
    def _preset_binding_for_task(
        verified: Mapping[str, Any], task: Mapping[str, Any],
    ) -> dict[str, Any] | None:
        current_key = task["task_key"]
        reservations = verified.get("preset_activations", ())
        reserved = next((item for item in reservations if item[2].get("task_key") == current_key), None)
        if reserved is not None:
            command_key, _request, receipt = reserved
            source_task_key = receipt["task_key"]
        else:
            consumed = []
            for prior_task in verified["tasks"].values():
                binding = prior_task.get("preset_activation_binding")
                if isinstance(binding, Mapping):
                    consumed.append(binding)
            if not consumed:
                return None
            latest = max(consumed, key=lambda item: item["activation_generation"])
            reserved = next((item for item in reservations
                             if item[2].get("activation_generation")
                             == latest["activation_generation"]), None)
            if reserved is None:
                raise PaperSchedulerError("SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE")
            command_key, _request, receipt = reserved
            source_task_key = receipt["task_key"]
        binding = {
            "schema_id": (
                "AQN-PAPER-PRESET-TASK-BINDING/2"
                if "strategy_switch" in receipt
                else "AQN-PAPER-PRESET-TASK-BINDING/1"
            ),
            "activation_command_key": command_key,
            "activation_task_key": source_task_key,
            "task_key": current_key,
            "schedule_id": task["schedule_id"],
            "manifest_version": task["manifest_version"],
            "scheduled_for": task["scheduled_for"],
            "preset_ref": dict(receipt["preset_ref"]),
            "preset_digest": receipt["preset_digest"],
            "configuration_digest": receipt["configuration_digest"],
            "qualification_report_digest": receipt["qualification_report_digest"],
            "request_digest": receipt["request_digest"],
            "activation_generation": receipt["activation_generation"],
        }
        if "strategy_switch" in receipt:
            binding["strategy_switch"] = dict(receipt["strategy_switch"])
        return binding

    def _read_verified(self) -> dict[str, Any]:
        with self._profile_lock, self._profile_lease.operation(), self._profile_lease.sqlite_connection_scope():
            return self._read_verified_scoped()

    def _read_verified_scoped(self) -> dict[str, Any]:
        """Verify the store; the caller already holds this Lease's scopes.

        Only the Lease scopes are required here: they already serialize every
        scheduler instance that shares this profile, in this process and
        across processes. Callers that also want the in-process mutexes take
        them outside this call, so a caller that is nested inside another
        store's Lease scope can read the latch without taking a mutex that a
        concurrent reader is holding while it waits for that same store.
        """
        self._profile_lease.assert_owner()
        try:
            with closing(self._connect()) as db:
                db.execute("BEGIN")
                result = self._verify_db(db)
                db.commit()
                return result
        except (PaperSchedulerError, ProfileLeaseError):
            raise
        except (OSError, sqlite3.Error, ValueError, TypeError, KeyError, PathGuardError) as exc:
            raise PaperSchedulerError("SCHEDULER_STATE_UNAVAILABLE") from exc

    def _append_event(
        self,
        kind: str,
        state: dict[str, Any],
        *,
        command: dict[str, Any] | None = None,
        task: dict[str, Any] | None = None,
        manifest: ScheduleManifest | None = None,
        expected_head: tuple[int, str],
        commit_guard=None,
    ) -> None:
        with self._profile_lock, self._profile_lease.commit_operation(), self._profile_lease.sqlite_connection_scope():
            verified = self._read_verified()
            if verified["head"] != expected_head:
                raise PaperSchedulerError("SCHEDULER_CONCURRENT_MUTATION")
            seq, previous = expected_head
            body = {"state": state, "command": command, "task": task}
            event_hash = self._event_digest(seq + 1, kind, body, previous)
            with closing(self._connect(write=True)) as db:
                db.execute("BEGIN IMMEDIATE")
                actual = db.execute("SELECT seq,digest FROM events ORDER BY seq DESC LIMIT 1").fetchone()
                if actual is None or (actual[0], actual[1]) != expected_head:
                    raise PaperSchedulerError("SCHEDULER_CONCURRENT_MUTATION")
                if manifest is not None:
                    raw = _canonical(manifest.body())
                    prior_manifest = db.execute(
                        "SELECT body,digest FROM manifests WHERE schedule_id=? AND version=?",
                        (manifest.schedule_id, manifest.version),
                    ).fetchone()
                    manifest_digest = _digest(json.loads(raw))
                    if prior_manifest is None:
                        db.execute(
                            "INSERT INTO manifests VALUES(?,?,?,?)",
                            (manifest.schedule_id, manifest.version, raw, manifest_digest),
                        )
                    elif prior_manifest != (raw, manifest_digest):
                        raise PaperSchedulerError("SCHEDULE_MANIFEST_VERSION_CONFLICT")
                db.execute(
                    "INSERT INTO events VALUES(?,?,?,?,?)",
                    (seq + 1, kind, _canonical(body), previous, event_hash),
                )
                if commit_guard is not None:
                    commit_guard()
                db.commit()
            # The append-only head makes a copied older database fail closed.
            # If power is lost between commits, the mismatch also fails closed.
            self._append_anchor(seq + 1, event_hash)

    @staticmethod
    def _all_slots(manifest: ScheduleManifest) -> list[datetime]:
        manifest.validated()
        return [
            datetime.combine(date.fromisoformat(day), _parse_local_time(run), SHANGHAI)
            for day in manifest.trading_days
            for run in manifest.run_times
        ]

    @staticmethod
    def _task_key(manifest: ScheduleManifest, slot: datetime) -> str:
        return "paper-task-" + _digest(
            [manifest.schedule_id, manifest.version, _digest(manifest.body()), slot.isoformat()]
        )[:32]

    @staticmethod
    def _approved_strategy_switch_valid(value: Any) -> bool:
        fields = {
            "schema_id", "strategy_version", "strategy_digest",
            "expected_ledger_version", "old_order_snapshot_digest",
            "old_order_disposition",
        }
        if (type(value) is not dict or set(value) != fields
                or value.get("schema_id") != "AQN-PAPER-APPROVED-STRATEGY-SWITCH/1"
                or type(value.get("strategy_version")) is not str
                or not value["strategy_version"]
                or len(value["strategy_version"]) > 128
                or any(ord(char) < 0x20 for char in value["strategy_version"])
                or type(value.get("expected_ledger_version")) is not int
                or value["expected_ledger_version"] < 0
                or type(value.get("old_order_disposition")) is not str
                or value.get("old_order_disposition") not in {
                    "KEEP_OLD_ORDERS", "CANCEL_PENDING_OLD_ORDERS",
                }):
            return False
        return all(
            type(value.get(name)) is str and _SHA256_LOWER.fullmatch(value[name])
            for name in ("strategy_digest", "old_order_snapshot_digest")
        )

    @staticmethod
    def _preset_activation_request_valid(request: Any) -> bool:
        base_fields = {
            "action", "expected_head", "expected_task_key", "preset_ref",
            "preset_digest", "configuration_digest", "qualification_report_digest",
            "request_digest",
        }
        optional_fields = {"successor_manifest", "strategy_switch"}
        if (type(request) is not dict
                or not base_fields.issubset(request)
                or set(request) - base_fields - optional_fields
                or request.get("action") != "RESERVE_NEXT_UNCLAIMED_TASK"):
            return False
        head = request.get("expected_head")
        preset_ref = request.get("preset_ref")
        if (type(head) is not dict or set(head) != {"sequence", "digest"}
                or type(head.get("sequence")) is not int or head["sequence"] < 0
                or not _SHA256_LOWER.fullmatch(head.get("digest", ""))
                or type(preset_ref) is not dict or set(preset_ref) != {"preset_id", "version"}
                or type(preset_ref.get("preset_id")) is not str
                or not preset_ref["preset_id"] or len(preset_ref["preset_id"]) > 128
                or type(preset_ref.get("version")) is not int or preset_ref["version"] < 1
                or type(request.get("expected_task_key")) is not str
                or not request["expected_task_key"] or len(request["expected_task_key"]) > 256):
            return False
        digests_valid = all(
            type(request.get(name)) is str and _SHA256_LOWER.fullmatch(request[name])
            for name in (
                "preset_digest", "configuration_digest",
                "qualification_report_digest", "request_digest",
            )
        )
        if not digests_valid:
            return False
        if ("strategy_switch" in request
                and not PaperScheduler._approved_strategy_switch_valid(
                    request["strategy_switch"]
                )):
            return False
        if "successor_manifest" not in request:
            return True
        body = request.get("successor_manifest")
        if body is None:
            return True
        if type(body) is not dict:
            return False
        try:
            manifest = PaperScheduler._manifest_from_body(body)
        except PaperSchedulerError:
            return False
        return _canonical(manifest.body()) == _canonical(body)

    @staticmethod
    def _successor_manifest_valid(
        current: ScheduleManifest, successor: ScheduleManifest,
    ) -> bool:
        try:
            current.validated()
            successor.validated()
        except PaperSchedulerError:
            return False
        prior_body, successor_body = current.body(), successor.body()
        for body in (prior_body, successor_body):
            body.pop("version", None)
            body.pop("run_times", None)
        return bool(
            successor.schedule_id == current.schedule_id
            and successor.version == current.version + 1
            and prior_body == successor_body
        )

    @staticmethod
    def _preset_activation_result_valid(result: Any, request: Mapping[str, Any]) -> bool:
        base_fields = {
            "schema_id", "task_key", "scheduled_for", "schedule_id",
            "manifest_version", "manifest_digest", "activation_generation",
            "preset_ref", "preset_digest", "configuration_digest",
            "qualification_report_digest", "request_digest",
        }
        has_switch = "strategy_switch" in request
        expected_fields = base_fields | ({"strategy_switch"} if has_switch else set())
        if (type(result) is not dict or set(result) != expected_fields
                or result.get("schema_id") != (
                    "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/2" if has_switch
                    else "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1"
                )):
            return False
        return bool(
            result.get("task_key") == request.get("expected_task_key")
            and result.get("preset_ref") == request.get("preset_ref")
            and all(result.get(name) == request.get(name) for name in (
                "preset_digest", "configuration_digest",
                "qualification_report_digest", "request_digest",
            ))
            and (not has_switch or (
                result.get("strategy_switch") == request.get("strategy_switch")
                and PaperScheduler._approved_strategy_switch_valid(
                    result.get("strategy_switch")
                )
            ))
            and type(result.get("scheduled_for")) is str
            and type(result.get("schedule_id")) is str and result["schedule_id"]
            and type(result.get("manifest_version")) is int and result["manifest_version"] >= 1
            and type(result.get("manifest_digest")) is str
            and _SHA256_LOWER.fullmatch(result["manifest_digest"])
            and type(result.get("activation_generation")) is int
            and result["activation_generation"] >= 1
        )

    @staticmethod
    def _preset_task_binding_valid(value: Any, task: Mapping[str, Any]) -> bool:
        base_fields = {
            "schema_id", "activation_command_key", "activation_task_key", "task_key",
            "schedule_id", "manifest_version", "scheduled_for", "preset_ref",
            "preset_digest", "configuration_digest", "qualification_report_digest",
            "request_digest", "activation_generation",
        }
        has_switch = type(value) is dict and "strategy_switch" in value
        fields = base_fields | ({"strategy_switch"} if has_switch else set())
        if type(value) is not dict or set(value) != fields:
            return False
        if (value.get("schema_id") != (
                    "AQN-PAPER-PRESET-TASK-BINDING/2" if has_switch
                    else "AQN-PAPER-PRESET-TASK-BINDING/1"
                )
                or value.get("task_key") != task.get("task_key")
                or value.get("schedule_id") != task.get("schedule_id")
                or value.get("manifest_version") != task.get("manifest_version")
                or value.get("scheduled_for") != task.get("scheduled_for")
                or type(value.get("activation_command_key")) is not str
                or not value["activation_command_key"]
                or type(value.get("activation_task_key")) is not str
                or not value["activation_task_key"]
                or type(value.get("activation_generation")) is not int
                or value["activation_generation"] < 1
                or type(value.get("preset_ref")) is not dict
                or set(value["preset_ref"]) != {"preset_id", "version"}
                or type(value["preset_ref"].get("preset_id")) is not str
                or type(value["preset_ref"].get("version")) is not int
                or value["preset_ref"]["version"] < 1):
            return False
        if not all(
            type(value.get(name)) is str and _SHA256_LOWER.fullmatch(value[name])
            for name in (
                "preset_digest", "configuration_digest",
                "qualification_report_digest", "request_digest",
            )
        ):
            return False
        if has_switch and not PaperScheduler._approved_strategy_switch_valid(
            value.get("strategy_switch")
        ):
            return False
        return True

    def _preset_activation_target_from_verified(
        self, verified: Mapping[str, Any], clock: BoundedClock,
    ) -> dict[str, Any]:
        if type(clock) is not BoundedClock:
            raise PaperSchedulerError("PAPER_APPLICATION_CLOCK_TYPE_INVALID")
        state = verified["state"]
        if state["plan_state"] != "ACTIVE":
            raise PaperSchedulerError(
                "SCHEDULE_STOPPED_TERMINAL" if state["plan_state"] == "STOPPED"
                else "SCHEDULE_PAUSED"
            )
        if any(task.get("status") == "RUNNING" for task in verified["tasks"].values()):
            raise PaperSchedulerError("PRESET_ACTIVATION_TASK_RUNNING")
        manifest = verified["manifests"][(state["schedule_id"], state["manifest_version"])][0]
        lower, upper = clock.validated(manifest.max_clock_uncertainty_seconds)
        watermark = state.get("clock_lower_watermark")
        if watermark is not None and lower < _aware(datetime.fromisoformat(watermark)):
            raise PaperSchedulerError("CLOCK_REGRESSION")
        upper_watermark = state.get("clock_upper_watermark")
        if upper_watermark is None and watermark is not None:
            upper_watermark = (
                _aware(datetime.fromisoformat(watermark)) + timedelta(seconds=60)
            ).isoformat()
        if upper_watermark is not None and upper < _aware(datetime.fromisoformat(upper_watermark)):
            raise PaperSchedulerError("CLOCK_REGRESSION")
        if lower.date() != upper.date():
            raise PaperSchedulerError("SKIPPED_CLOCK_CROSSES_DATE")
        if lower.date().isoformat() not in manifest.trading_days:
            raise PaperSchedulerError("SKIPPED_NON_TRADING_DAY")
        start = datetime.combine(lower.date(), _parse_local_time(manifest.window_start), SHANGHAI)
        end = datetime.combine(lower.date(), _parse_local_time(manifest.window_end), SHANGHAI)
        freeze = datetime.combine(lower.date(), _parse_local_time(manifest.freeze_time), SHANGHAI)
        if upper >= freeze:
            raise PaperSchedulerError("SKIPPED_FREEZE_REACHED")
        if lower < start or upper >= end:
            raise PaperSchedulerError("SKIPPED_OUTSIDE_WINDOW")
        not_before = self._not_before
        dynamic = self._dynamic_research_plan(manifest, verified["tasks"])
        if dynamic["not_before"] is not None:
            dynamic_due = datetime.fromisoformat(dynamic["not_before"])
            not_before = max(not_before, dynamic_due) if not_before else dynamic_due
        for slot in self._all_slots(manifest):
            key = self._task_key(manifest, slot)
            deadline = min(slot + timedelta(seconds=manifest.max_lateness_seconds), end, freeze)
            if (slot.date() == lower.date() and key not in verified["tasks"]
                    and slot <= lower and (not_before is None or slot >= not_before)
                    and upper < deadline):
                return {
                    "expected_head": {
                        "sequence": verified["head"][0],
                        "digest": verified["head"][1],
                    },
                    "task_key": key,
                    "scheduled_for": slot.isoformat(),
                    "schedule_id": manifest.schedule_id,
                    "manifest_version": manifest.version,
                    "manifest_digest": verified["manifests"][(manifest.schedule_id, manifest.version)][1],
                }
        raise PaperSchedulerError("PRESET_ACTIVATION_NO_DUE_TASK")

    def next_unclaimed_task(self, clock: BoundedClock) -> dict[str, Any]:
        """Read the exact currently eligible Scheduler slot without claiming it."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            self._require_restore_marker_absent()
            verified = self._read_verified()
            return self._preset_activation_target_from_verified(verified, clock)

    def reserve_next_unclaimed_task(
        self, *, command_key: str, expected_head: Mapping[str, Any],
        expected_task_key: str, preset_ref: Mapping[str, Any], preset_digest: str,
        configuration_digest: str, qualification_report_digest: str,
        request_digest: str, clock: BoundedClock, activation_guard=None,
        successor_manifest: ScheduleManifest | None = None,
        strategy_switch: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """CAS-bind one qualified preset to the exact eligible next Scheduler task."""
        self._validate_key(command_key)
        if (type(expected_head) is not dict or set(expected_head) != {"sequence", "digest"}
                or type(expected_head.get("sequence")) is not int
                or type(expected_head.get("digest")) is not str):
            raise PaperSchedulerError("PRESET_ACTIVATION_EXPECTATION_INVALID")
        request = {
            "action": "RESERVE_NEXT_UNCLAIMED_TASK",
            "expected_head": dict(expected_head),
            "expected_task_key": expected_task_key,
            "preset_ref": dict(preset_ref) if isinstance(preset_ref, Mapping) else preset_ref,
            "preset_digest": preset_digest,
            "configuration_digest": configuration_digest,
            "qualification_report_digest": qualification_report_digest,
            "request_digest": request_digest,
        }
        if strategy_switch is not None:
            request["strategy_switch"] = (
                dict(strategy_switch) if isinstance(strategy_switch, Mapping)
                else strategy_switch
            )
        if successor_manifest is not None:
            if type(successor_manifest) is not ScheduleManifest:
                raise PaperSchedulerError("SCHEDULE_MANIFEST_INVALID")
            request["successor_manifest"] = successor_manifest.body()
        if not self._preset_activation_request_valid(request):
            raise PaperSchedulerError("PRESET_ACTIVATION_REQUEST_INVALID")
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            if expected_head != {
                "sequence": verified["head"][0], "digest": verified["head"][1],
            }:
                raise PaperSchedulerError("PRESET_ACTIVATION_STALE_HEAD")
            target = self._preset_activation_target_from_verified(verified, clock)
            if target["task_key"] != expected_task_key:
                raise PaperSchedulerError("PRESET_ACTIVATION_STALE_TASK")
            if successor_manifest is not None:
                current = verified["manifests"][(
                    verified["state"]["schedule_id"],
                    verified["state"]["manifest_version"],
                )][0]
                if not self._successor_manifest_valid(current, successor_manifest):
                    raise PaperSchedulerError("PRESET_ACTIVATION_SUCCESSOR_SCHEDULE_INVALID")
                prior_row = verified["manifests"].get((
                    successor_manifest.schedule_id, successor_manifest.version,
                ))
                if prior_row is not None and prior_row[0] != successor_manifest:
                    raise PaperSchedulerError("SCHEDULE_MANIFEST_VERSION_CONFLICT")
            for _activation_key, raw_request, raw_result in verified.get("preset_activations", ()):
                if (raw_result.get("task_key") == expected_task_key
                        and not any(
                            task.get("preset_activation_binding", {}).get("activation_generation")
                            == raw_result.get("activation_generation")
                            for task in verified["tasks"].values()
                        )):
                    raise PaperSchedulerError("PRESET_ACTIVATION_ALREADY_RESERVED")
            generation = 1 + max(
                (result["activation_generation"]
                 for _activation_key, _request, result
                 in verified.get("preset_activations", ())),
                default=0,
            )
            receipt = {
                "schema_id": (
                    "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/2"
                    if "strategy_switch" in request
                    else "AQN-PAPER-PRESET-ACTIVATION-RECEIPT/1"
                ),
                "task_key": target["task_key"],
                "scheduled_for": target["scheduled_for"],
                "schedule_id": target["schedule_id"],
                "manifest_version": target["manifest_version"],
                "manifest_digest": target["manifest_digest"],
                "activation_generation": generation,
                "preset_ref": request["preset_ref"],
                "preset_digest": preset_digest,
                "configuration_digest": configuration_digest,
                "qualification_report_digest": qualification_report_digest,
                "request_digest": request_digest,
            }
            if "strategy_switch" in request:
                receipt["strategy_switch"] = dict(request["strategy_switch"])
            command = {"key": command_key, "request": request, "result": receipt}
            self._append_event(
                "PRESET_ACTIVATION_RESERVED", verified["state"], command=command,
                expected_head=verified["head"], commit_guard=(
                    lambda: (activation_guard() if activation_guard is not None else None)
                ),
            )
            return receipt

    def preset_activation_receipt(self, command_key: str) -> dict[str, Any] | None:
        """Return the durable reservation and whether its exact slot consumed it."""
        self._validate_key(command_key)
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is None:
                return None
            request, receipt = json.loads(prior[0]), json.loads(prior[1])
            if request.get("action") != "RESERVE_NEXT_UNCLAIMED_TASK":
                raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
            consumed = next((
                task for task in verified["tasks"].values()
                if task.get("preset_activation_binding", {}).get("activation_generation")
                == receipt.get("activation_generation")
            ), None)
            if consumed is not None:
                receipt["state"] = "ACTIVE"
                receipt["consumed_task_key"] = consumed["task_key"]
            else:
                current_manifest = verified["manifests"].get((
                    verified["state"]["schedule_id"], verified["state"]["manifest_version"],
                ))
                receipt["state"] = (
                    "EXPIRED" if current_manifest is None
                    or current_manifest[0].version != receipt.get("manifest_version")
                    else "PENDING"
                )
            return receipt

    def assert_preset_activation_current(self, binding: Mapping[str, Any]) -> None:
        """Reject results unless they still belong to the current RUNNING task."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            if self._callback_thread_id == get_ident():
                # Runtime acceptance runs inside the Scheduler's research
                # callback. Permit this one read-only fence to reenter so it
                # can verify the persisted RUNNING task before commit; every
                # other Scheduler operation remains blocked in callbacks.
                if self._team_reference_access_blocked:
                    raise PaperSchedulerError("TEAM_REFERENCE_UNVERIFIED")
                if self._process_state != "RUNNING":
                    raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
            else:
                self._require_running_process()
            self._require_restore_marker_absent()
            verified = self._read_verified()
            if verified["state"]["plan_state"] != "ACTIVE":
                raise PaperSchedulerError(
                    "SCHEDULE_STOPPED_TERMINAL"
                    if verified["state"]["plan_state"] == "STOPPED"
                    else "PRESET_ACTIVATION_PAUSED"
                )
            task_key = binding.get("task_key") if isinstance(binding, Mapping) else None
            task = verified["tasks"].get(task_key)
            if (task is None or task.get("status") != "RUNNING"
                    or task.get("preset_activation_binding") != dict(binding)
                    or not self._preset_task_binding_valid(binding, task)):
                raise PaperSchedulerError("PRESET_ACTIVATION_STALE_RESULT")

    def schedule_manifest_for_task(
        self, *, task_key: str, schedule_id: str, manifest_version: int,
        manifest_digest: str, scheduled_for: str,
    ) -> ScheduleManifest:
        """Return the verified immutable manifest that owns one persisted task."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            if self._callback_thread_id == get_ident():
                if self._team_reference_access_blocked or self._process_state != "RUNNING":
                    raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
            else:
                self._require_running_process()
            verified = self._read_verified()
            task = verified["tasks"].get(task_key)
            if (task is None or task.get("schedule_id") != schedule_id
                    or task.get("manifest_version") != manifest_version
                    or task.get("manifest_digest") != manifest_digest
                    or task.get("scheduled_for") != scheduled_for):
                raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")
            entry = verified["manifests"].get((schedule_id, manifest_version))
            if entry is None or entry[1] != manifest_digest:
                raise PaperSchedulerError("SCHEDULER_TASK_INTEGRITY_FAILURE")
            return entry[0]

    def preset_activation_effective_schedule(
        self, binding: Mapping[str, Any],
    ) -> ScheduleManifest:
        """Return the schedule promised by the consumed preset reservation."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            if self._callback_thread_id == get_ident():
                if self._team_reference_access_blocked or self._process_state != "RUNNING":
                    raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
            else:
                self._require_running_process()
            self._require_restore_marker_absent()
            verified = self._read_verified()
            task_key = binding.get("task_key") if isinstance(binding, Mapping) else None
            task = verified["tasks"].get(task_key)
            if (task is None or task.get("status") != "RUNNING"
                    or task.get("preset_activation_binding") != dict(binding)
                    or not self._preset_task_binding_valid(binding, task)):
                raise PaperSchedulerError("PRESET_ACTIVATION_STALE_RESULT")
            reservation = next((item for item in verified.get("preset_activations", ())
                                if item[2].get("activation_generation")
                                == binding.get("activation_generation")), None)
            if reservation is None:
                raise PaperSchedulerError(
                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                )
            command_key, request, receipt = reservation
            if (binding.get("activation_command_key") != command_key
                    or binding.get("activation_task_key") != receipt.get("task_key")):
                raise PaperSchedulerError(
                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                )
            body = request.get("successor_manifest")
            if body is None:
                entry = verified["manifests"].get((
                    receipt["schedule_id"], receipt["manifest_version"],
                ))
                if entry is None or entry[1] != receipt["manifest_digest"]:
                    raise PaperSchedulerError(
                        "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                    )
                effective = entry[0]
            else:
                try:
                    parsed = self._manifest_from_body(body)
                except PaperSchedulerError as exc:
                    raise PaperSchedulerError(
                        "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                    ) from exc
                entry = verified["manifests"].get((parsed.schedule_id, parsed.version))
                if entry is None or entry[0] != parsed:
                    raise PaperSchedulerError(
                        "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                    )
                effective = entry[0]
            current = verified["manifests"].get((
                verified["state"]["schedule_id"],
                verified["state"]["manifest_version"],
            ))
            if current is None or current[0] != effective:
                raise PaperSchedulerError(
                    "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                )
            return effective

    def preset_activation_snapshot(self, clock: BoundedClock | None = None) -> dict[str, Any]:
        """Project the latest active and pending preset refs from Scheduler history."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            consumed: dict[int, Mapping[str, Any]] = {}
            for task in verified["tasks"].values():
                binding = task.get("preset_activation_binding")
                if isinstance(binding, Mapping):
                    consumed[binding["activation_generation"]] = binding
            active_generation = max(consumed, default=None)
            active = None
            if active_generation is not None:
                active_binding = consumed[active_generation]
                active = {
                    "command_key": active_binding["activation_command_key"],
                    "preset_ref": dict(active_binding["preset_ref"]),
                    "preset_digest": active_binding["preset_digest"],
                    "configuration_digest": active_binding["configuration_digest"],
                    "activation_generation": active_generation,
                    "activation_task_key": active_binding["activation_task_key"],
                }
                strategy_switch = active_binding.get("strategy_switch")
                if isinstance(strategy_switch, Mapping):
                    # This is part of the consumed, verified task binding.
                    active["strategy_switch"] = dict(strategy_switch)
            pending = None
            for command_key, _request, receipt in reversed(verified.get("preset_activations", ())):
                generation = receipt["activation_generation"]
                if generation in consumed:
                    continue
                state = "PENDING"
                if (verified["state"]["schedule_id"] != receipt["schedule_id"]
                        or verified["state"]["manifest_version"] != receipt["manifest_version"]):
                    state = "EXPIRED"
                elif clock is not None:
                    manifest = verified["manifests"][(receipt["schedule_id"], receipt["manifest_version"])][0]
                    _lower, upper = clock.validated(manifest.max_clock_uncertainty_seconds)
                    slot = _aware(datetime.fromisoformat(receipt["scheduled_for"]))
                    deadline = min(
                        slot + timedelta(seconds=manifest.max_lateness_seconds),
                        datetime.combine(slot.date(), _parse_local_time(manifest.window_end), SHANGHAI),
                        datetime.combine(slot.date(), _parse_local_time(manifest.freeze_time), SHANGHAI),
                    )
                    if upper >= deadline:
                        state = "EXPIRED"
                pending = {
                    "command_key": command_key,
                    "task_key": receipt["task_key"],
                    "preset_ref": dict(receipt["preset_ref"]),
                    "preset_digest": receipt["preset_digest"],
                    "configuration_digest": receipt["configuration_digest"],
                    "activation_generation": generation,
                    "state": state,
                }
                break
            return {
                "schema": "AQN-PAPER-PRESET-SCHEDULER-PROJECTION/1",
                "plan_state": verified["state"]["plan_state"],
                "event_head": {
                    "sequence": verified["head"][0],
                    "digest": verified["head"][1],
                },
                "active_reference": active,
                "pending_reference": pending,
            }

    def _next_fields(
        self, manifest: ScheduleManifest, after: datetime, tasks: Mapping[str, dict[str, Any]]
    ) -> tuple[str | None, str | None]:
        plan = self._dynamic_research_plan(manifest, tasks)
        if plan["not_before"] is not None:
            after = max(after, datetime.fromisoformat(plan["not_before"]))
        for slot in self._all_slots(manifest):
            key = self._task_key(manifest, slot)
            if slot >= after and (self._not_before is None or slot >= self._not_before) and key not in tasks:
                return key, slot.isoformat()
        return None, None

    @staticmethod
    def _dynamic_research_plan(manifest, tasks):
        """Replay a team's timing advice without changing its approved schedule.

        The manifest remains the frequency/session boundary. Advice can defer
        a round to a later admitted slot; it cannot invent a trading window.
        Nothing is stored separately from the original durable task outcome.
        """
        times = [_parse_local_time(value) for value in manifest.run_times]
        seconds = [value.hour * 3600 + value.minute * 60 + value.second for value in times]
        minimum = max(60, min((b - a for a, b in zip(seconds, seconds[1:])), default=60))
        result = {
            "schema": "AQN-PAPER-DYNAMIC-RESEARCH/1", "source": "SCHEDULE",
            "minimum_delay_seconds": minimum, "maximum_delay_seconds": 86400,
            "source_task_key": None, "requested_delay_seconds": None,
            "effective_delay_seconds": None, "not_before": None, "reason": None,
        }
        completed = [task for task in tasks.values()
                     if task.get("schedule_id") == manifest.schedule_id
                     and task.get("manifest_version") == manifest.version
                     and task.get("status") in {"SUCCEEDED", "FAILED", "SKIPPED", "INTERRUPTED", "LIMITED_ANALYSIS"}]
        if not completed:
            return result
        latest = max(completed, key=lambda task: task["scheduled_for"])
        outcome = latest.get("outcome")
        advice = outcome.get("next_research") if isinstance(outcome, Mapping) else None
        if latest.get("status") != "SUCCEEDED" or not isinstance(advice, Mapping):
            return result
        delay, reason = advice.get("next_research_delay_seconds"), advice.get("reason")
        if (set(advice) != {"next_research_delay_seconds", "reason"}
                or type(delay) is not int or not 60 <= delay <= 86400
                or type(reason) is not str or not reason.strip() or len(reason) > 1000
                or any(ord(char) < 32 for char in reason)):
            return result
        effective = max(minimum, min(86400, delay))
        base = _aware(datetime.fromisoformat(latest["clock_upper"]))
        # Use completion time only when it is a bounded, forward observation.
        completed_at = outcome.get("research_completed_at")
        if type(completed_at) is str:
            try:
                observed = _aware(datetime.fromisoformat(completed_at))
                if base <= observed <= base + timedelta(days=1):
                    base = observed
            except (ValueError, PaperSchedulerError):
                pass
        result.update(source="TEAM", source_task_key=latest["task_key"],
                      requested_delay_seconds=delay, effective_delay_seconds=effective,
                      not_before=(base + timedelta(seconds=effective)).isoformat(), reason=reason)
        return result

    def research_window_state(self, clock: BoundedClock) -> dict[str, Any]:
        """Classify research timing for the worker's non-trading NEWS path."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            verified = self._read_verified()
            state = verified["state"]
            manifest = verified["manifests"][(state["schedule_id"], state["manifest_version"])][0]
            lower, upper = clock.validated(manifest.max_clock_uncertainty_seconds)
            same_date = lower.date() == upper.date()
            trading_day = same_date and lower.date().isoformat() in manifest.trading_days
            start = datetime.combine(lower.date(), _parse_local_time(manifest.window_start), SHANGHAI)
            end = datetime.combine(lower.date(), min(_parse_local_time(manifest.window_end),
                                                   _parse_local_time(manifest.freeze_time)), SHANGHAI)
            return {
                "active": state["plan_state"] == "ACTIVE" and state.get("emergency_stop") is None,
                "outside_research_window": same_date and not (trading_day and lower >= start and upper < end),
                "trading_day": trading_day,
            }

    def arm_recovered_not_before(self, instant: datetime) -> None:
        """Skip pre-open schedule slots once after this process recovers ACTIVE."""
        if not isinstance(instant, datetime) or instant.tzinfo is None:
            raise PaperSchedulerError("SCHEDULER_NOT_BEFORE_INVALID")
        with self._lock:
            if self._not_before is None:
                self._not_before = _aware(instant)

    def record_research_followup(
        self, kind: str, account_id: str, configuration_digest: str,
        checkpoint: dict[str, Any],
    ) -> dict[str, Any]:
        """Checkpoint non-trading research without advancing or creating a task.

        Only a bounded display summary and optional NEWS fingerprints are stored.
        This grants no execution authority and never restores an in-flight lock.
        """
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            self._require_restore_marker_absent()
            scope = self._research_followup_scope(kind, account_id, configuration_digest)
            normalized = self._research_followup_checkpoint(*scope, checkpoint)
            verified = self._read_verified()
            if verified["research_followups"].get(scope) == normalized:
                return json.loads(_canonical(normalized))
            request = {
                "action": _RESEARCH_FOLLOWUP_EVENT, "kind": kind,
                "account_id": account_id, "configuration_digest": configuration_digest,
                "checkpoint": normalized,
            }
            self._append_event(
                _RESEARCH_FOLLOWUP_EVENT, json.loads(_canonical(verified["state"])),
                command={
                    "key": "research-followup-" + _digest({
                        "request": request, "previous": verified["head"][1],
                    }),
                    "request": request,
                    "result": {"status": "RECORDED", "checkpoint_digest": _digest(normalized)},
                },
                expected_head=verified["head"],
                commit_guard=self._require_restore_marker_absent,
            )
            return json.loads(_canonical(normalized))

    def read_research_followup(
        self, kind: str, account_id: str, configuration_digest: str,
    ) -> dict[str, Any] | None:
        """Cold-verify the existing chain and return only the exact scoped checkpoint."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            scope = self._research_followup_scope(kind, account_id, configuration_digest)
            checkpoint = self._read_verified()["research_followups"].get(scope)
            return json.loads(_canonical(checkpoint)) if checkpoint is not None else None

    def read_research_followup_checkpoints(
        self, account_id: str, configuration_digest: str,
    ) -> dict[str, dict[str, Any] | None]:
        """Project the scoped follow-up checkpoints of a process that never started.

        The Workbench answers /api/workbench before a PaperApplication exists, so
        the persisted research decision of the previous run has to be readable
        without claiming the Scheduler. This is the same cold verification and
        the same canonical checkpoint bodies as read_research_followup, minus the
        running-process requirement. Nothing is advanced here: no task, receipt,
        due time, follow-up permit, journal append or process intent.
        """
        with self._lock, self._profile_lock, self._profile_lease.operation():
            scopes = {
                kind: self._research_followup_scope(kind, account_id, configuration_digest)
                for kind in ("ANALYSIS_ONLY", "SOURCE_REFRESH")
            }
            persisted = self._read_verified()["research_followups"]
            return {
                kind: (
                    json.loads(_canonical(persisted[scope]))
                    if scope in persisted else None
                )
                for kind, scope in scopes.items()
            }

    def read_saved_daily_source_snapshot(
        self, account_id: str, configuration_digest: str, instrument_id: str,
    ) -> dict[str, str] | None:
        """Find the latest successful daily archive locator for this exact scope."""
        scope = self._research_followup_scope("SOURCE_REFRESH", account_id, configuration_digest)
        with self._lock, self._profile_lock, self._profile_lease.operation():
            commands = self._read_verified()["commands"]
            for key, (request_json, _) in reversed(commands.items()):
                if not key.startswith("research-followup-"):
                    continue
                request = json.loads(request_json)
                if (request.get("action") != _RESEARCH_FOLLOWUP_EVENT
                        or (request["kind"], request["account_id"], request["configuration_digest"]) != scope):
                    continue
                report = request["checkpoint"]["report"]
                research_scope = report.get("research_scope")
                if (report.get("status") != "SAVED" or report.get("source_kind") != "DAILY_MARKET_SNAPSHOT"
                        or not isinstance(research_scope, dict)
                        or not isinstance(research_scope.get("selected_symbols"), list)
                        or instrument_id not in research_scope["selected_symbols"]):
                    continue
                fields = ("snapshot_id", "snapshot_content_hash", "knowledge_cutoff", "market_input_day")
                if all(isinstance(report.get(field), str) and report[field] for field in fields):
                    return {field: report[field] for field in fields}
        return None

    def read_research_followup_notifications(
        self, account_id: str, configuration_digest: str,
    ) -> dict[str, Any]:
        """Project notification inputs from one verification of the original journal.

        An absent checkpoint is distinct from a failed read. No task, receipt,
        follow-up due time or process intent is advanced by this projection.
        """
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            scopes = {
                kind: self._research_followup_scope(kind, account_id, configuration_digest)
                for kind in ("SOURCE_REFRESH", "ANALYSIS_ONLY")
            }
            verified = self._read_verified()
            state = verified["state"]
            return json.loads(_canonical({
                "schema_id": "AQN-RESEARCH-FOLLOWUP-NOTIFICATION-SNAPSHOT/1",
                "account_id": account_id,
                "configuration_digest": configuration_digest,
                "plan_state": state["plan_state"],
                "emergency_stop": type(state.get("emergency_stop")) is dict,
                "checkpoints": {
                    kind: verified["research_followups"].get(scope)
                    for kind, scope in scopes.items()
                },
            }))

    def status(self) -> dict[str, Any]:
        with self._lock, self._profile_lock, self._profile_lease.operation():
            verified = self._read_verified()
            result = json.loads(_canonical(verified["state"]))
            result.setdefault("emergency_stop", None)
            result["activation_recorded"] = verified["activation_recorded"]
            result["team_recovery"] = json.loads(_canonical(verified["team_recovery"]))
            task_key = result["last_task_key"]
            result["last_task"] = (
                json.loads(_canonical(verified["tasks"][task_key]))
                if task_key in verified["tasks"] else None
            )
            result["process_state"] = self._process_state
            manifest = verified["manifests"][(result["schedule_id"], result["manifest_version"])][0]
            result["dynamic_research"] = self._dynamic_research_plan(manifest, verified["tasks"])
            result["limited_analysis_validation"] = verified["limited_analysis_validation"]
            reference_count = verified.get("team_reference_count", 0)
            unverified_count = verified.get("unverified_team_references", 0)
            result["team_reference_validation"] = {
                "status": (
                    "UNVERIFIED" if unverified_count else
                    "VERIFIED" if reference_count else "NONE"
                ),
                "reference_count": reference_count,
                "unverified_count": unverified_count,
                "code": "TEAM_REFERENCE_UNVERIFIED" if unverified_count else None,
            }
            return result

    def team_recovery_status(self) -> dict[str, Any]:
        """Return the hash-chain-replayed ordinary PAUSE/STOP recovery projection."""
        with self._lock, self._profile_lock, self._profile_lease.operation():
            return json.loads(_canonical(self._read_verified()["team_recovery"]))

    def emergency_stop_status(self) -> dict[str, Any]:
        """Return the durable emergency latch without changing scheduler intent.

        The latch is also read from inside a Ledger commit, which already holds
        this Lease's SQLite scope for the same profile. Taking the scheduler
        mutexes there would invert the lock order: the concurrent reader holds
        self._lock and waits for the very scope the committing thread owns, so
        neither could proceed. A thread that already holds a Lease scope is
        excluded from every other writer anyway, so that nested read keeps only
        the re-entrant Lease scopes and never blocks behind its own caller.
        """
        lease = self._profile_lease

        def latch(verified: dict[str, Any]) -> dict[str, Any]:
            record = verified["state"].get("emergency_stop")
            return {
                "active": type(record) is dict,
                "record": json.loads(_canonical(record)) if type(record) is dict else None,
                "plan_state": verified["state"]["plan_state"],
            }

        if lease.holds_scope():
            with lease.operation(), lease.sqlite_connection_scope():
                return latch(self._read_verified_scoped())
        with self._lock, self._profile_lock, lease.operation(), lease.sqlite_connection_scope():
            return latch(self._read_verified_scoped())

    def assert_emergency_stop(self, command_key: str, reason: str) -> dict[str, Any]:
        """Persist an independent fail-closed stop before cancellation begins."""
        self._validate_key(command_key)
        if (type(reason) is not str or not reason.strip() or len(reason) > 1024
                or any(ord(char) < 0x20 for char in reason)):
            raise PaperSchedulerError("PAPER_EMERGENCY_STOP_REASON_INVALID")
        request = {"action": "EMERGENCY_STOP", "reason": reason.strip()}
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            state = json.loads(_canonical(verified["state"]))
            state["plan_state"] = "STOPPED"
            state["next_task_key"] = state["next_run_at"] = None
            state["emergency_stop"] = {
                "schema": _EMERGENCY_STOP_SCHEMA,
                "command_key": command_key,
                "reason": reason.strip(),
            }
            result = {
                "active": True,
                "plan_state": "STOPPED",
                "command_key": command_key,
            }
            self._append_event(
                "EMERGENCY_STOP_ASSERTED", state,
                command={"key": command_key, "request": request, "result": result},
                expected_head=verified["head"],
            )
            return result

    def record_team_recovery_decision(
        self, application: object, command_key: str, *,
        team_run_id: str, reason: str,
    ) -> dict[str, Any]:
        """Journal only a live App's persisted TeamStore decision before RESUME."""
        try:
            from aq_next.paper_application import require_issued_paper_application
            issued = require_issued_paper_application(application)
            if (getattr(issued, "_scheduler", None) is not self
                    or getattr(issued, "_profile_lease", None) is not self._profile_lease):
                raise ValueError("PAPER_APPLICATION_OWNER_MISMATCH")
            runtime = getattr(issued, "_runtime", None)
            spec = getattr(issued, "_spec", None)
            identity_reader = getattr(runtime, "team_recovery_identity", None)
            if not callable(identity_reader) or spec is None:
                raise ValueError("TEAM_RECOVERY_RUNTIME_UNAVAILABLE")
            identity = identity_reader(
                team_run_id,
                account_id=getattr(spec, "account_id", None),
                profile_id=issued._safe15_identity()["profile_id"],
            )
        except Exception as exc:
            raise PaperSchedulerError("TEAM_RECOVERY_SOURCE_INVALID") from exc
        self._validate_key(command_key)
        if (type(reason) is not str or not reason.strip() or len(reason) > 1024
                or any(ord(char) < 0x20 for char in reason)):
            raise PaperSchedulerError("TEAM_RECOVERY_REASON_INVALID")
        identity = self._validated_team_recovery_identity(identity)
        request = {
            "action": "TEAM_RECOVERY_DECISION",
            "reason": reason.strip(),
            "decision_identity": identity,
        }
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            state = json.loads(_canonical(verified["state"]))
            if type(state.get("emergency_stop")) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            if state["plan_state"] not in {"PAUSED", "STOPPED"}:
                raise PaperSchedulerError("TEAM_RECOVERY_NOT_REQUIRED")
            result = {
                "status": "RECORDED",
                "decision_id": _digest({"reason": reason.strip(), "identity": identity}),
                "requested_action": "RESUME",
            }
            self._append_event(
                "TEAM_RECOVERY_DECIDED", state,
                command={"key": command_key, "request": request, "result": result},
                expected_head=verified["head"],
            )
            return result

    @staticmethod
    def _issued_recovery_application(application: object, scheduler: "PaperScheduler"):
        try:
            from aq_next.paper_application import require_issued_paper_application
            issued = require_issued_paper_application(application)
            if (getattr(issued, "_scheduler", None) is not scheduler
                    or getattr(issued, "_profile_lease", None) is not scheduler._profile_lease):
                raise ValueError("PAPER_APPLICATION_OWNER_MISMATCH")
            return issued
        except Exception as exc:
            raise PaperSchedulerError("TEAM_RECOVERY_APPLICATION_INVALID") from exc

    @staticmethod
    def _assert_recovery_gate(issued, *, subject_id: str, attempt_id: str, task_id: str):
        gate = getattr(issued, "_intervention_gate", None)
        reader = getattr(gate, "current_team_recovery_permit", None)
        verifier = getattr(gate, "assert_team_recovery_permit", None)
        permit = reader() if callable(reader) else None
        if not callable(verifier):
            raise PaperSchedulerError("TEAM_RECOVERY_PERMIT_INVALID")
        try:
            verifier(
                permit, subject_id=subject_id, attempt_id=attempt_id, task_id=task_id,
            )
        except Exception as exc:
            raise PaperSchedulerError("TEAM_RECOVERY_PERMIT_INVALID") from exc
        return permit

    def assert_committed_team_recovery_resume(
        self, application: object, *, subject_id: str, attempt_id: str, task_id: str,
    ) -> dict[str, Any]:
        """Prove an interrupted original RESUME has no newer Ledger/control state.

        This reads existing owner receipts only; it neither issues a new decision
        nor upgrades a failed assessment. Any intervening Ledger mutation blocks
        continuation, including a later operator control not yet in this journal.
        """
        issued = self._issued_recovery_application(application, self)
        self._assert_recovery_gate(
            issued, subject_id=subject_id, attempt_id=attempt_id, task_id=task_id,
        )
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            self._require_restore_marker_absent()
            verified = self._read_verified()
            state = verified["state"]
            if type(state.get("emergency_stop")) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            projection = verified["team_recovery"]
            subject, attempt = projection.get("subject"), projection.get("attempt")
            if (state.get("plan_state") not in {"PAUSED", "STOPPED"}
                    or not isinstance(subject, Mapping) or subject.get("subject_id") != subject_id
                    or not isinstance(attempt, Mapping) or attempt.get("attempt_id") != attempt_id
                    or attempt.get("task_id") != task_id or attempt.get("decision") != "RESUME"):
                raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_SUPERSEDED")
            prior = verified["commands"].get("team-recovery-result-" + attempt_id)
            if prior is None:
                raise PaperSchedulerError("TEAM_RECOVERY_RESUME_RECEIPT_INVALID")
            request, result = json.loads(prior[0]), json.loads(prior[1])
            identity = self._validated_team_recovery_identity(request.get("identity"))
            account_id = issued._spec.account_id
            if (request.get("action") != "TEAM_RECOVERY_EVALUATION_RESULT"
                    or request.get("decision") != "RESUME" or result.get("status") != "RECORDED"
                    or any(request.get(key) != value or result.get(key) != value for key, value in {
                        "subject_id": subject_id, "attempt_id": attempt_id, "task_id": task_id,
                        "result_id": attempt.get("result_id"), "decision": "RESUME",
                    }.items())
                    or identity.get("task_id") != task_id
                    or identity.get("run_id") != attempt.get("team_run_id")
                    or identity.get("account_id") != account_id
                    or identity.get("profile_id") != issued._safe15_identity()["profile_id"]):
                raise PaperSchedulerError("TEAM_RECOVERY_RESUME_RECEIPT_INVALID")
            key = "team-recovery-resume-" + attempt_id
            ledger = issued._runtime._ledger
            receipt, snapshot = ledger.command_receipt(key), ledger.snapshot()
            committed = receipt.get("result", {})
            version = committed.get("version")
            if (receipt.get("status") != "COMMITTED" or receipt.get("action") != "resume"
                    or receipt.get("request", {}).get("payload") != {"action": "resume"}
                    or committed.get("action") != "resume" or committed.get("new_enabled") is not True
                    or type(version) is not int or version != receipt.get("ledger_version")
                    or version != snapshot.get("version") or snapshot.get("new_enabled") is not True
                    or snapshot.get("account_id") != account_id):
                raise PaperSchedulerError("TEAM_RECOVERY_RESUME_RECEIPT_STALE")
            return {"command_key": key, "subject_id": subject_id, "attempt_id": attempt_id,
                    "task_id": task_id, "ledger_version": version,
                    "request_digest": receipt["request_digest"]}

    def begin_team_recovery_evaluation(
        self, application: object, *, subject_id: str, attempt_id: str, task_id: str,
        clock: BoundedClock,
    ) -> dict[str, Any]:
        """Journal and authorize one new attempt for the current stopped generation."""
        issued = self._issued_recovery_application(application, self)
        if (type(subject_id) is not str or not _SHA256_LOWER.fullmatch(subject_id)
                or type(attempt_id) is not str or re.fullmatch(r"[0-9a-f]{32}", attempt_id) is None
                or task_id != f"paper-recovery-{subject_id[:16]}-{attempt_id}"
                or type(clock) is not BoundedClock or clock.trusted is not True):
            raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_INVALID")
        runtime = getattr(issued, "_runtime", None)
        ledger = getattr(runtime, "_ledger", None)
        snapshot = getattr(ledger, "snapshot", None)
        if not callable(snapshot):
            raise PaperSchedulerError("TEAM_RECOVERY_LEDGER_UNAVAILABLE")
        ledger_state = snapshot()
        if (not isinstance(ledger_state, Mapping)
                or ledger_state.get("new_enabled") is not False):
            raise PaperSchedulerError("TEAM_RECOVERY_LEDGER_NOT_PAUSED")
        self._assert_recovery_gate(
            issued, subject_id=subject_id, attempt_id=attempt_id, task_id=task_id,
        )
        self._validate_key("team-recovery-start-" + attempt_id)
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            state = verified["state"]
            projection = verified["team_recovery"]
            subject = projection.get("subject")
            if type(state.get("emergency_stop")) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            if state.get("plan_state") not in {"PAUSED", "STOPPED"}:
                raise PaperSchedulerError("TEAM_RECOVERY_NOT_REQUIRED")
            if projection.get("status") not in {
                "PENDING", "WAITING", "EVALUATING", "RESUME_RECOMMENDED",
            }:
                raise PaperSchedulerError("TEAM_RECOVERY_NOT_DUE")
            if (not isinstance(subject, Mapping)
                    or subject.get("subject_id") != subject_id
                    or subject.get("requested_action") not in {"PAUSE", "STOP"}):
                raise PaperSchedulerError("TEAM_RECOVERY_SUBJECT_SUPERSEDED")
            lower, upper = clock.validated(
                verified["manifests"][(state["schedule_id"], state["manifest_version"])][0]
                .max_clock_uncertainty_seconds
            )
            next_attempt_at = projection.get("next_attempt_at")
            if next_attempt_at is not None and upper < _team_recovery_time(next_attempt_at):
                raise PaperSchedulerError("TEAM_RECOVERY_NOT_DUE")
            prior_attempt = projection.get("attempt")
            attempt_number = (
                prior_attempt.get("attempt_number", 0) + 1
                if isinstance(prior_attempt, Mapping) else 1
            )
            if attempt_number > 1_000_000:
                raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_INVALID")
            started_at = upper.isoformat()
            manifest, manifest_digest = verified["manifests"][(
                state["schedule_id"], state["manifest_version"],
            )]
            backoff = _team_recovery_backoff_seconds(attempt_number)
            request = {
                "action": "TEAM_RECOVERY_EVALUATION_START",
                "subject_id": subject_id,
                "attempt_id": attempt_id,
                "task_id": task_id,
                "attempt_number": attempt_number,
                "started_at": started_at,
                "schedule_id": manifest.schedule_id,
                "manifest_version": manifest.version,
                "manifest_digest": manifest_digest,
                "calendar_id": manifest.calendar_id,
                "clock_lower": lower.isoformat(),
                "clock_upper": upper.isoformat(),
                "clock_origin": clock.origin,
            }
            preset_binding = self._preset_binding_for_task(
                verified,
                {
                    "task_key": task_id,
                    "schedule_id": manifest.schedule_id,
                    "manifest_version": manifest.version,
                    "scheduled_for": lower.isoformat(),
                },
            )
            result = {
                "status": "STARTED",
                "subject_id": subject_id,
                "attempt_id": attempt_id,
                "task_id": task_id,
                "attempt_number": attempt_number,
                "next_attempt_at": (upper + timedelta(seconds=backoff)).isoformat(),
            }
            self._append_event(
                "TEAM_RECOVERY_EVALUATION_STARTED", json.loads(_canonical(state)),
                command={
                    "key": "team-recovery-start-" + attempt_id,
                    "request": request, "result": result,
                },
                expected_head=verified["head"],
            )
            return {
                **result,
                "task_binding": {
                    "schedule_id": manifest.schedule_id,
                    "manifest_version": manifest.version,
                    "manifest_digest": manifest_digest,
                    "calendar_id": manifest.calendar_id,
                },
                "clock_lower": lower.isoformat(),
                "clock_upper": upper.isoformat(),
                "clock_origin": clock.origin,
                "requested_action": subject["requested_action"],
                "preset_activation_binding": preset_binding,
            }

    def record_team_recovery_evaluation(
        self, application: object, *, subject_id: str, attempt_id: str,
        task_id: str, result_id: str, team_run_id: str, decision: str, reason: str,
        decided_at: str,
    ) -> dict[str, Any]:
        """Record only a freshly completed run bound to this exact attempt/result."""
        issued = self._issued_recovery_application(application, self)
        self._assert_recovery_gate(
            issued, subject_id=subject_id, attempt_id=attempt_id, task_id=task_id,
        )
        if (type(result_id) is not str or _SHA256_LOWER.fullmatch(result_id) is None
                or type(team_run_id) is not str or not team_run_id
                or decision not in {"RESUME", "STAY_STOPPED"}
                or type(reason) is not str or not 1 <= len(reason) <= 1024
                or any(ord(char) < 0x20 for char in reason)):
            raise PaperSchedulerError("TEAM_RECOVERY_RESULT_INVALID")
        runtime = getattr(issued, "_runtime", None)
        reader = getattr(runtime, "team_recovery_identity", None)
        spec = getattr(issued, "_spec", None)
        if not callable(reader) or spec is None:
            raise PaperSchedulerError("TEAM_RECOVERY_RUNTIME_UNAVAILABLE")
        try:
            identity = reader(
                team_run_id,
                account_id=getattr(spec, "account_id", None),
                profile_id=issued._safe15_identity()["profile_id"],
                expected_task_id=task_id,
                expected_result_id=result_id,
            )
        except Exception as exc:
            raise PaperSchedulerError("TEAM_RECOVERY_SOURCE_INVALID") from exc
        identity = self._validated_team_recovery_identity(identity)
        decided = _team_recovery_time(decided_at)
        command_key = "team-recovery-result-" + attempt_id
        request = {
            "action": "TEAM_RECOVERY_EVALUATION_RESULT",
            "subject_id": subject_id, "attempt_id": attempt_id,
            "task_id": task_id, "result_id": result_id,
            "decision": decision, "identity": identity,
            "reason": reason, "decided_at": decided.isoformat(),
        }
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            state = verified["state"]
            if type(state.get("emergency_stop")) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            if state.get("plan_state") not in {"PAUSED", "STOPPED"}:
                raise PaperSchedulerError("TEAM_RECOVERY_SUBJECT_SUPERSEDED")
            projection = verified["team_recovery"]
            subject, attempt = projection.get("subject"), projection.get("attempt")
            if (not isinstance(subject, Mapping) or subject.get("subject_id") != subject_id
                    or not isinstance(attempt, Mapping)
                    or attempt.get("status") != "EVALUATING"
                    or attempt.get("attempt_id") != attempt_id
                    or attempt.get("task_id") != task_id):
                raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_SUPERSEDED")
            next_attempt = (
                decided + timedelta(seconds=_team_recovery_backoff_seconds(
                    attempt["attempt_number"]
                ))
            ).isoformat()
            result = {
                "status": "RECORDED", "subject_id": subject_id,
                "attempt_id": attempt_id, "task_id": task_id,
                "result_id": result_id, "decision": decision,
                "next_attempt_at": next_attempt,
            }
            self._append_event(
                "TEAM_RECOVERY_EVALUATION_COMPLETED", json.loads(_canonical(state)),
                command={"key": command_key, "request": request, "result": result},
                expected_head=verified["head"],
            )
            return result

    def fail_team_recovery_evaluation(
        self, application: object, *, subject_id: str, attempt_id: str,
        task_id: str, reason_code: str, failed_at: str,
    ) -> dict[str, Any]:
        issued = self._issued_recovery_application(application, self)
        self._assert_recovery_gate(
            issued, subject_id=subject_id, attempt_id=attempt_id, task_id=task_id,
        )
        if type(reason_code) is not str or re.fullmatch(r"[A-Z][A-Z0-9_]{1,95}", reason_code) is None:
            raise PaperSchedulerError("TEAM_RECOVERY_RESULT_INVALID")
        failed = _team_recovery_time(failed_at)
        command_key = "team-recovery-failure-" + attempt_id
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            state = verified["state"]
            if type(state.get("emergency_stop")) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            projection = verified["team_recovery"]
            subject, attempt = projection.get("subject"), projection.get("attempt")
            if (state.get("plan_state") not in {"PAUSED", "STOPPED"}
                    or not isinstance(subject, Mapping) or subject.get("subject_id") != subject_id
                    or not isinstance(attempt, Mapping)
                    or attempt.get("status") not in {"EVALUATING", "RESUME_RECOMMENDED"}
                    or attempt.get("attempt_id") != attempt_id
                    or attempt.get("task_id") != task_id):
                raise PaperSchedulerError("TEAM_RECOVERY_ATTEMPT_SUPERSEDED")
            next_attempt = (
                failed + timedelta(seconds=_team_recovery_backoff_seconds(
                    attempt["attempt_number"]
                ))
            ).isoformat()
            request = {
                "action": "TEAM_RECOVERY_EVALUATION_FAILURE",
                "subject_id": subject_id, "attempt_id": attempt_id,
                "task_id": task_id, "reason_code": reason_code,
                "failed_at": failed.isoformat(),
            }
            result = {
                "status": "FAILED", "subject_id": subject_id,
                "attempt_id": attempt_id, "task_id": task_id,
                "reason_code": reason_code, "next_attempt_at": next_attempt,
            }
            self._append_event(
                "TEAM_RECOVERY_EVALUATION_FAILED", json.loads(_canonical(state)),
                command={"key": command_key, "request": request, "result": result},
                expected_head=verified["head"],
            )
            return result

    @staticmethod
    def _validated_team_recovery_identity(value: Mapping[str, Any]) -> dict[str, Any]:
        fields = {
            "schema", "run_id", "task_id", "team_binding_hash", "account_id",
            "profile_id", "role_record_ids",
        }
        if type(value) is not dict or set(value) != fields or value.get("schema") != _TEAM_RECOVERY_IDENTITY_SCHEMA:
            raise PaperSchedulerError("TEAM_RECOVERY_IDENTITY_INVALID")
        for name in ("run_id", "task_id", "account_id", "profile_id"):
            item = value.get(name)
            if type(item) is not str or not item.strip() or len(item) > 512 or any(ord(char) < 0x20 for char in item):
                raise PaperSchedulerError("TEAM_RECOVERY_IDENTITY_INVALID")
        if (type(value.get("team_binding_hash")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", value["team_binding_hash"]) is None):
            raise PaperSchedulerError("TEAM_RECOVERY_IDENTITY_INVALID")
        role_ids = value.get("role_record_ids")
        if (type(role_ids) is not list or len(role_ids) != 5
                or any(type(item) is not str or not item or len(item) > 512 for item in role_ids)
                or len(set(role_ids)) != 5 or role_ids != sorted(role_ids)):
            raise PaperSchedulerError("TEAM_RECOVERY_IDENTITY_INVALID")
        return json.loads(_canonical(value))

    def _release_emergency_stop_from_bootstrap(
        self, bootstrap_application: object, command_key: str,
    ) -> dict[str, Any]:
        """Only an issued Bootstrap user-control object can clear the latch."""
        try:
            from aq_next.paper_bootstrap import require_issued_bootstrap_application
            issued = require_issued_bootstrap_application(bootstrap_application)
        except Exception as exc:
            raise PaperSchedulerError("PAPER_EMERGENCY_STOP_RELEASE_NOT_USER_CONTROL") from exc
        paper_application = getattr(issued, "_paper_application", None)
        if (getattr(issued, "_profile_lease", None) is not self._profile_lease
                or getattr(paper_application, "_scheduler", None) is not self):
            raise PaperSchedulerError("PAPER_EMERGENCY_STOP_RELEASE_NOT_USER_CONTROL")
        self._validate_key(command_key)
        request = {"action": "RELEASE_EMERGENCY_STOP", "actor": "BOOTSTRAP_USER_ACTION"}
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            state = json.loads(_canonical(verified["state"]))
            if type(state.get("emergency_stop")) is not dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_NOT_ACTIVE")
            state["emergency_stop"] = None
            # Clearing a latch never restores ordinary run intent.
            state["plan_state"] = "STOPPED"
            state["next_task_key"] = state["next_run_at"] = None
            result = {"active": False, "plan_state": "STOPPED"}
            self._append_event(
                "EMERGENCY_STOP_RELEASED", state,
                command={"key": command_key, "request": request, "result": result},
                expected_head=verified["head"],
            )
            return result

    def event_facts(self, *, cursor=None, limit=100, references=None):
        """Verified local audit projection; never claims or executes a task."""
        from aq_next.persistence.event_facts import source_page
        with self._lock, self._profile_lock, self._profile_lease.operation(), self._profile_lease.sqlite_connection_scope(), closing(self._connect()) as db:
            db.execute("BEGIN")
            self._verify_db(db)
            return source_page(db, "SELECT seq,digest,body,kind FROM events", cursor=cursor, limit=limit, references=references,
                decode=lambda row: dict(seq=row[0], digest=row[1], body=json.loads(row[2]), kind=row[3]))

    def observation_facts(self, *, cursor=None, limit=128):
        """Return one bounded verified Scheduler page for Paper observations."""
        from aq_next.persistence.event_facts import source_page

        if type(limit) is not int or not 1 <= limit <= 128:
            raise PaperSchedulerError("SCHEDULER_OBSERVATION_LIMIT_INVALID")
        if cursor is not None and (
            type(cursor) is not dict or set(cursor) != {"seq", "digest"}
            or type(cursor.get("seq")) is not int or cursor["seq"] < 0
            or (cursor["seq"] == 0 and cursor.get("digest") != "GENESIS")
            or (cursor["seq"] > 0 and (
                type(cursor.get("digest")) is not str
                or re.fullmatch(r"[0-9a-f]{64}", cursor["digest"]) is None
            ))
        ):
            raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")

        with (
            self._lock,
            self._profile_lock,
            self._profile_lease.operation(),
            self._profile_lease.sqlite_connection_scope(),
            closing(self._connect()) as db,
        ):
            db.execute("BEGIN")
            verified = self._verify_db(db)
            current_head = {
                "seq": verified["head"][0], "digest": verified["head"][1],
            }
            if cursor is None:
                cursor_before = dict(current_head)
            else:
                cursor_before = dict(cursor)
            db_cursor = {
                "seq": cursor_before["seq"],
                "digest": (
                    None if cursor_before["seq"] == 0 else cursor_before["digest"]
                ),
            }
            try:
                page = source_page(
                    db, "SELECT seq,digest,body,kind FROM events",
                    cursor=db_cursor, limit=limit,
                    decode=lambda row: dict(
                        seq=row[0], digest=row[1], body=json.loads(row[2]), kind=row[3],
                    ),
                )
            except (TypeError, ValueError, KeyError) as exc:
                raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID") from exc

            state = verified["state"]
            manifest = verified["manifests"][(
                state["schedule_id"], state["manifest_version"],
            )][0]
            projected_events = []
            clock_event_count = 0
            for row in page["rows"]:
                body = row["body"]
                event_state = body.get("state", {})
                task = body.get("task")
                command = body.get("command")
                request = command.get("request") if isinstance(command, Mapping) else None
                action = request.get("action") if isinstance(request, Mapping) else None
                if row["kind"] == "CLOCK_OBSERVED":
                    clock_event_count += 1
                projected_events.append({
                    "seq": row["seq"],
                    "digest": row["digest"],
                    "kind": row["kind"],
                    "plan_state": event_state.get("plan_state"),
                    "emergency_stop": type(event_state.get("emergency_stop")) is dict,
                    "schedule_id": event_state.get("schedule_id"),
                    "manifest_version": event_state.get("manifest_version"),
                    "clock_lower": event_state.get("clock_lower_watermark"),
                    "clock_upper": event_state.get("clock_upper_watermark"),
                    "control_action": action if row["kind"] == "CONTROLLED" else None,
                    "task_key": task.get("task_key") if isinstance(task, Mapping) else None,
                    "scheduled_for": task.get("scheduled_for") if isinstance(task, Mapping) else None,
                    "task_status": task.get("status") if isinstance(task, Mapping) else None,
                    "task_clock_lower": task.get("clock_lower") if isinstance(task, Mapping) else None,
                    "task_clock_upper": task.get("clock_upper") if isinstance(task, Mapping) else None,
                    "task_clock_origin": task.get("clock_origin") if isinstance(task, Mapping) else None,
                    "finished_at": task.get("finished_at") if isinstance(task, Mapping) else None,
                })
            after = page["cursor"]
            cursor_after = {
                "seq": after["seq"],
                "digest": "GENESIS" if after["seq"] == 0 else after["digest"],
            }
            running_tasks = []
            for task in verified["tasks"].values():
                if task.get("status") != "RUNNING":
                    continue
                running_tasks.append({
                    "task_key": task["task_key"],
                    "scheduled_for": task["scheduled_for"],
                    "status": task["status"],
                    "clock_lower": task["clock_lower"],
                    "clock_upper": task["clock_upper"],
                    "clock_origin": task["clock_origin"],
                    "finished_at": task["finished_at"],
                })
            if len(running_tasks) > 32:
                raise PaperSchedulerError("SCHEDULER_OBSERVATION_TASK_LIMIT_EXCEEDED")
            return {
                "schema": "AQN-PAPER-SCHEDULER-OBSERVATION-FACTS/1",
                "cursor_before": cursor_before,
                "cursor_after": cursor_after,
                "has_more": page["has_more"],
                "evidence_truncated": page["has_more"],
                "plan_state": state["plan_state"],
                "emergency_stop": type(state.get("emergency_stop")) is dict,
                "schedule_id": state["schedule_id"],
                "manifest_version": state["manifest_version"],
                "schedule": manifest.body(),
                "clock_event_count": clock_event_count,
                "running_tasks": running_tasks,
                "events": projected_events,
            }

    def observation_segment(self, *, cursor_start):
        """Summarize one verified Scheduler interval without replaying it per pump."""
        if (
            type(cursor_start) is not dict or set(cursor_start) != {"seq", "digest"}
            or type(cursor_start.get("seq")) is not int or cursor_start["seq"] < 0
            or (cursor_start["seq"] == 0 and cursor_start.get("digest") != "GENESIS")
            or (cursor_start["seq"] > 0 and (
                type(cursor_start.get("digest")) is not str
                or not _SHA256_LOWER.fullmatch(cursor_start["digest"])
            ))
        ):
            raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")

        with (
            self._lock,
            self._profile_lock,
            self._profile_lease.operation(),
            self._profile_lease.sqlite_connection_scope(),
            closing(self._connect()) as db,
        ):
            db.execute("BEGIN")
            verified = self._verify_db(db)
            head = {"seq": verified["head"][0], "digest": verified["head"][1]}
            start_seq = cursor_start["seq"]
            if start_seq > head["seq"]:
                raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")
            if start_seq == 0:
                if cursor_start["digest"] != "GENESIS":
                    raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")
            else:
                start_row = db.execute(
                    "SELECT digest FROM events WHERE seq=?", (start_seq,),
                ).fetchone()
                if start_row is None or start_row[0] != cursor_start["digest"]:
                    raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")

            event_count = 0
            range_digest = hashlib.sha256()
            clock_event_count = 0
            clock_max_gap_seconds = 0.0
            clock_regression = False
            previous_clock = None
            controls = []
            task_events = []
            schedule_versions = set()
            plan_states = set()
            emergency_stop_seen = False
            strategy_switch_seen = False
            last_digest = cursor_start["digest"]
            for seq, kind, body_text, previous_digest, event_digest in db.execute(
                "SELECT seq,kind,body,previous,digest FROM events WHERE seq>? ORDER BY seq",
                (start_seq,),
            ):
                if event_count >= _MAX_OBSERVATION_SEGMENT_EVENTS:
                    raise PaperSchedulerError("SCHEDULER_OBSERVATION_SEGMENT_LIMIT_EXCEEDED")
                if previous_digest != last_digest or seq != start_seq + event_count + 1:
                    raise PaperSchedulerError("SCHEDULER_EVENT_INTEGRITY_FAILURE")
                event_count += 1
                last_digest = event_digest
                range_digest.update(_canonical([seq, kind, body_text, previous_digest, event_digest]).encode("utf-8"))
                body = json.loads(body_text)
                state = body.get("state", {})
                strategy_switch_seen = strategy_switch_seen or kind == "STRATEGY_SWITCH_APPLIED"
                schedule_id = state.get("schedule_id")
                manifest_version = state.get("manifest_version")
                if type(schedule_id) is str and type(manifest_version) is int:
                    schedule_versions.add((schedule_id, manifest_version))
                if state.get("plan_state") in {"ACTIVE", "PAUSED", "STOPPED"}:
                    plan_states.add(state["plan_state"])
                emergency_stop_seen = emergency_stop_seen or type(state.get("emergency_stop")) is dict
                if kind == "CLOCK_OBSERVED":
                    clock_event_count += 1
                    try:
                        lower = _aware(datetime.fromisoformat(state["clock_lower_watermark"]))
                        upper = _aware(datetime.fromisoformat(state["clock_upper_watermark"]))
                        if lower > upper:
                            raise ValueError
                    except (KeyError, TypeError, ValueError, PaperSchedulerError) as exc:
                        raise PaperSchedulerError("SCHEDULER_OBSERVATION_CLOCK_INVALID") from exc
                    if previous_clock is not None:
                        prior_lower, prior_upper = previous_clock
                        if lower < prior_lower or upper < prior_upper:
                            clock_regression = True
                        else:
                            clock_max_gap_seconds = max(
                                clock_max_gap_seconds,
                                max(0.0, (upper - prior_lower).total_seconds()),
                            )
                    previous_clock = (lower, upper)
                command = body.get("command")
                request = command.get("request") if isinstance(command, Mapping) else None
                action = request.get("action") if isinstance(request, Mapping) else None
                if kind == "CONTROLLED" and action in {"ACTIVATE", "PAUSE", "STOP"}:
                    if len(controls) < 64:
                        controls.append({
                            "seq": seq,
                            "action": action,
                            "clock_lower": state.get("clock_lower_watermark"),
                            "clock_upper": state.get("clock_upper_watermark"),
                        })
                    else:
                        raise PaperSchedulerError("SCHEDULER_OBSERVATION_CONTROL_LIMIT_EXCEEDED")
                task = body.get("task")
                if isinstance(task, Mapping):
                    if len(task_events) >= 32:
                        raise PaperSchedulerError("SCHEDULER_OBSERVATION_TASK_LIMIT_EXCEEDED")
                    task_events.append({
                        "seq": seq,
                        "kind": kind,
                        "task_key": task.get("task_key"),
                        "scheduled_for": task.get("scheduled_for"),
                        "status": task.get("status"),
                        "clock_lower": task.get("clock_lower"),
                        "clock_upper": task.get("clock_upper"),
                        "clock_origin": task.get("clock_origin"),
                        "finished_at": task.get("finished_at"),
                    })
            if last_digest != head["digest"]:
                raise PaperSchedulerError("SCHEDULER_OBSERVATION_CURSOR_INVALID")
            running_tasks = [
                {
                    "task_key": task["task_key"],
                    "scheduled_for": task["scheduled_for"],
                    "status": task["status"],
                    "clock_lower": task["clock_lower"],
                    "clock_upper": task["clock_upper"],
                    "clock_origin": task["clock_origin"],
                    "finished_at": task["finished_at"],
                }
                for task in verified["tasks"].values()
                if task.get("status") == "RUNNING"
            ]
            if len(running_tasks) > 32:
                raise PaperSchedulerError("SCHEDULER_OBSERVATION_TASK_LIMIT_EXCEEDED")
            manifest = verified["manifests"][(
                verified["state"]["schedule_id"], verified["state"]["manifest_version"],
            )][0]
            current_schedule = manifest.body()
            return {
                "schema": "AQN-PAPER-SCHEDULER-OBSERVATION-SEGMENT/1",
                "cursor_start": dict(cursor_start),
                "cursor_end": head,
                "event_count": event_count,
                "range_digest": range_digest.hexdigest(),
                "clock_event_count": clock_event_count,
                "clock_max_gap_seconds": clock_max_gap_seconds,
                "clock_regression": clock_regression,
                "controls": controls,
                "task_events": task_events,
                "schedule_versions": [
                    {"schedule_id": schedule_id, "manifest_version": version}
                    for schedule_id, version in sorted(schedule_versions)
                ],
                "plan_states": sorted(plan_states),
                "emergency_stop_seen": emergency_stop_seen,
                "strategy_switch_seen": strategy_switch_seen,
                "running_tasks": running_tasks,
                "current_plan_state": verified["state"]["plan_state"],
                "current_emergency_stop": type(verified["state"].get("emergency_stop")) is dict,
                "current_schedule": {
                    key: current_schedule[key] for key in (
                        "schedule_id", "version", "calendar_id", "trading_days",
                        "run_times", "max_lateness_seconds",
                    )
                },
            }

    def current_round_key(self, reading) -> str | None:
        """One persisted trading round, until the next slot or daily freeze.

        Research completion retains its round's quota; a failed/interrupted
        task, paused plan, new manifest, next slot or day cannot reuse that key.
        This is a read projection of the existing scheduler, not a new task.
        """
        with self._lock, self._profile_lock, self._profile_lease.operation():
            verified = self._read_verified()
            if self._team_reference_access_blocked or verified.get("unverified_team_references", 0):
                return None
            state = verified["state"]
            task = verified["tasks"].get(state["last_task_key"])
            if (state["plan_state"] != "ACTIVE" or task is None
                    or task["status"] not in {"RUNNING", "SUCCEEDED"}
                    or task["manifest_version"] != state["manifest_version"]):
                return None
            manifest = verified["manifests"][(task["schedule_id"], task["manifest_version"])][0]
            lower, upper = _aware(reading.lower), _aware(reading.upper)
            start = _aware(datetime.fromisoformat(task["scheduled_for"]))
            end = datetime.combine(start.date(), _parse_local_time(manifest.freeze_time), SHANGHAI)
            if state["next_run_at"]:
                end = min(end, _aware(datetime.fromisoformat(state["next_run_at"])))
            if lower > upper or lower.date() != start.date() or upper.date() != start.date() or lower < start or upper >= end:
                return None
            return task["task_key"]

    def ad_hoc_round_key(self, reading) -> str | None:
        """A day-scoped round for an intent that did not come from a slot.

        Approved by the owner on 2026-12-02 (option 2 of the delivery review):
        a manual or self-reviewed intent may reach the risk gate at any time,
        paper only. This never creates a task, never advances ``next_run_at``
        and never admits a scheduled round. The bucket is the whole trading
        day, so retrying an intent cannot reset a per-round quota.
        """
        with self._lock, self._profile_lock, self._profile_lease.operation():
            verified = self._read_verified()
            if self._team_reference_access_blocked or verified.get("unverified_team_references", 0):
                return None
            state = verified["state"]
            if state["plan_state"] != "ACTIVE":
                return None
            lower, upper = _aware(reading.lower), _aware(reading.upper)
            if lower > upper or lower.date() != upper.date():
                return None
            return "ADHOC-%s-%s" % (state["schedule_id"], lower.date().isoformat())

    def control_receipt(self, command_key: str, action: str) -> dict[str, Any] | None:
        """Read an exact original control receipt without changing run intent."""
        self._validate_key(command_key)
        if action not in {"ACTIVATE", "PAUSE", "STOP"}:
            raise PaperSchedulerError("SCHEDULE_CONTROL_INVALID")
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            prior = self._read_verified()["commands"].get(command_key)
            if prior is None:
                return None
            if prior[0] != _canonical({"action": action}):
                raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
            return json.loads(prior[1])

    def control(
        self, command_key: str, action: str, *, not_before: datetime | None = None,
        activation_guard=None,
    ) -> dict[str, Any]:
        self._validate_key(command_key)
        if action not in {"ACTIVATE", "PAUSE", "STOP"}:
            raise PaperSchedulerError("SCHEDULE_CONTROL_INVALID")
        if not_before is not None and (
            action != "ACTIVATE" or not isinstance(not_before, datetime)
            or not_before.tzinfo is None
        ):
            raise PaperSchedulerError("SCHEDULER_NOT_BEFORE_INVALID")
        request = {"action": action}
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            if action == "ACTIVATE" and type(
                verified["state"].get("emergency_stop")
            ) is dict:
                raise PaperSchedulerError("PAPER_EMERGENCY_STOP_ACTIVE")
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            if action == "ACTIVATE":
                self._require_restore_marker_absent()
            state = json.loads(_canonical(verified["state"]))
            state["plan_state"] = {"ACTIVATE": "ACTIVE", "PAUSE": "PAUSED", "STOP": "STOPPED"}[action]
            previous_not_before = self._not_before
            if action == "ACTIVATE" and not_before is not None:
                self._not_before = _aware(not_before)
            if state["plan_state"] == "ACTIVE":
                manifest = verified["manifests"][(state["schedule_id"], state["manifest_version"])][0]
                after = (
                    _aware(datetime.fromisoformat(state["clock_lower_watermark"]))
                    if state["clock_lower_watermark"] is not None
                    else self._all_slots(manifest)[0]
                )
                state["next_task_key"], state["next_run_at"] = self._next_fields(
                    manifest, after, verified["tasks"]
                )
            else:
                state["next_task_key"] = state["next_run_at"] = None
            result = {"plan_state": state["plan_state"], "manifest_version": state["manifest_version"]}
            command = {"key": command_key, "request": request, "result": result}
            commit_guard = None
            if action == "ACTIVATE":
                def commit_guard():
                    if activation_guard is not None:
                        activation_guard()
                    self._require_restore_marker_absent()
            try:
                self._append_event(
                    "CONTROLLED", state, command=command, expected_head=verified["head"],
                    **({"commit_guard": commit_guard} if commit_guard is not None else {}),
                )
            except BaseException:
                self._not_before = previous_not_before
                raise
            return result

    def install_manifest(self, command_key: str, manifest: ScheduleManifest) -> dict[str, Any]:
        self._validate_key(command_key)
        manifest.validated()
        request = {"action": "INSTALL_MANIFEST", "manifest": manifest.body()}
        with self._lock, self._profile_lock, self._profile_lease.operation():
            self._require_running_process()
            verified = self._read_verified()
            prior = verified["commands"].get(command_key)
            if prior is not None:
                if prior[0] != _canonical(request):
                    raise PaperSchedulerError("IDEMPOTENCY_CONFLICT")
                return json.loads(prior[1])
            state = json.loads(_canonical(verified["state"]))
            if state["plan_state"] == "STOPPED":
                raise PaperSchedulerError("SCHEDULE_STOPPED_TERMINAL")
            if manifest.schedule_id != state["schedule_id"]:
                raise PaperSchedulerError("SCHEDULE_ID_MISMATCH")
            if manifest.version != state["manifest_version"] + 1:
                raise PaperSchedulerError("SCHEDULE_VERSION_CONFLICT")
            state["manifest_version"] = manifest.version
            if state["plan_state"] == "ACTIVE":
                after = (
                    _aware(datetime.fromisoformat(state["clock_lower_watermark"]))
                    if state["clock_lower_watermark"] is not None
                    else self._all_slots(manifest)[0]
                )
                state["next_task_key"], state["next_run_at"] = self._next_fields(
                    manifest, after, verified["tasks"]
                )
            result = {"plan_state": state["plan_state"], "manifest_version": manifest.version}
            command = {"key": command_key, "request": request, "result": result}
            self._append_event(
                "MANIFEST_INSTALLED", state, command=command, manifest=manifest,
                expected_head=verified["head"],
            )
            return result

    def tick(self, clock: BoundedClock) -> dict[str, Any]:
        """Evaluate one instant and invoke at most one current Paper research task."""
        with self._profile_lease.operation():
            with self._lock, self._profile_lock:
                self._require_running_process()
                self._require_restore_marker_absent()
                verified = self._read_verified()
                state = json.loads(_canonical(verified["state"]))
                if type(state.get("emergency_stop")) is dict:
                    return {"status": "SKIPPED_EMERGENCY_STOP", "task_key": None}
                manifest = verified["manifests"][(state["schedule_id"], state["manifest_version"])][0]
                lower, upper = clock.validated(manifest.max_clock_uncertainty_seconds)
                watermark = state["clock_lower_watermark"]
                if watermark is not None and lower < _aware(datetime.fromisoformat(watermark)):
                    raise PaperSchedulerError("CLOCK_REGRESSION")
                upper_watermark = state.get("clock_upper_watermark")
                if upper_watermark is None and watermark is not None:
                    # Old records omitted upper. All accepted old manifests cap
                    # uncertainty at 60s; use that conservative envelope, never
                    # reinterpret old observations as exact timestamps.
                    upper_watermark = (_aware(datetime.fromisoformat(watermark)) + timedelta(seconds=60)).isoformat()
                if upper_watermark is not None and upper < _aware(datetime.fromisoformat(upper_watermark)):
                    raise PaperSchedulerError("CLOCK_REGRESSION")
                clock_changed = watermark != lower.isoformat() or upper_watermark != upper.isoformat()
                state["clock_lower_watermark"] = lower.isoformat()
                state["clock_upper_watermark"] = upper.isoformat()

                def observed(result: dict[str, Any], *, after: datetime | None = None) -> dict[str, Any]:
                    prior_next = (verified["state"]["next_task_key"], verified["state"]["next_run_at"])
                    if after is not None:
                        state["next_task_key"], state["next_run_at"] = self._next_fields(
                            manifest, after, verified["tasks"]
                        )
                    current_next = (state["next_task_key"], state["next_run_at"])
                    if clock_changed or current_next != prior_next:
                        self._append_event(
                            "CLOCK_OBSERVED", state, expected_head=verified["head"],
                            commit_guard=self._require_restore_marker_absent,
                        )
                    return result

                if state["plan_state"] != "ACTIVE":
                    return observed({
                        "status": "SKIPPED_PLAN_" + state["plan_state"], "task_key": None,
                    })
                running = next(
                    (task for task in verified["tasks"].values() if task["status"] == "RUNNING"), None
                )
                if running is not None:
                    return observed({"status": "TASK_ALREADY_RUNNING", "task_key": running["task_key"]})
                if lower.date() != upper.date():
                    return observed({"status": "SKIPPED_CLOCK_CROSSES_DATE", "task_key": None})
                if lower.date().isoformat() not in manifest.trading_days:
                    return observed(
                        {"status": "SKIPPED_NON_TRADING_DAY", "task_key": None}, after=upper
                    )
                start = datetime.combine(lower.date(), _parse_local_time(manifest.window_start), SHANGHAI)
                end = datetime.combine(lower.date(), _parse_local_time(manifest.window_end), SHANGHAI)
                freeze = datetime.combine(lower.date(), _parse_local_time(manifest.freeze_time), SHANGHAI)
                if upper >= freeze:
                    return observed(
                        {"status": "SKIPPED_FREEZE_REACHED", "task_key": None}, after=upper
                    )
                if lower < start or upper >= end:
                    return observed(
                        {"status": "SKIPPED_OUTSIDE_WINDOW", "task_key": None}, after=upper
                    )

                due = None
                not_before = self._not_before
                dynamic = self._dynamic_research_plan(manifest, verified["tasks"])
                if dynamic["not_before"] is not None:
                    dynamic_due = datetime.fromisoformat(dynamic["not_before"])
                    not_before = max(not_before, dynamic_due) if not_before else dynamic_due
                for slot in self._all_slots(manifest):
                    key = self._task_key(manifest, slot)
                    deadline = min(slot + timedelta(seconds=manifest.max_lateness_seconds), end, freeze)
                    if (
                        slot.date() == lower.date()
                        and key not in verified["tasks"]
                        and slot <= lower
                        and (not_before is None or slot >= not_before)
                        and upper < deadline
                    ):
                        due = (slot, key)
                        break
                if due is None:
                    return observed(
                        {"status": "NO_DUE_TASK", "task_key": None}, after=upper
                    )

                slot, task_key = due
                manifest_digest = verified["manifests"][(manifest.schedule_id, manifest.version)][1]
                reserved_activation = next((item for item in verified.get("preset_activations", ())
                                            if item[2].get("task_key") == task_key), None)
                successor_manifest = None
                if reserved_activation is not None:
                    successor_body = reserved_activation[1].get("successor_manifest")
                    if successor_body is not None:
                        try:
                            successor_manifest = self._manifest_from_body(successor_body)
                        except PaperSchedulerError as exc:
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            ) from exc
                        if not self._successor_manifest_valid(manifest, successor_manifest):
                            raise PaperSchedulerError(
                                "SCHEDULER_PRESET_ACTIVATION_INTEGRITY_FAILURE"
                            )
                task = {
                    "task_key": task_key,
                    "schedule_id": manifest.schedule_id,
                    "manifest_version": manifest.version,
                    "manifest_digest": manifest_digest,
                    "calendar_id": manifest.calendar_id,
                    "scheduled_for": slot.isoformat(),
                    "started_at": upper.isoformat(),
                    "finished_at": None,
                    "clock_lower": lower.isoformat(),
                    "clock_upper": upper.isoformat(),
                    "clock_origin": clock.origin,
                    "status": "RUNNING",
                    "outcome": None,
                }
                preset_activation_binding = self._preset_binding_for_task(verified, task)
                if preset_activation_binding is not None:
                    task["preset_activation_binding"] = preset_activation_binding
                if manifest.daily_scope_binding_json is not None:
                    task["daily_scope_binding_json"] = manifest.daily_scope_binding_json
                tasks_with_current = {**verified["tasks"], task_key: task}
                next_manifest = successor_manifest or manifest
                if successor_manifest is not None:
                    state["schedule_id"] = successor_manifest.schedule_id
                    state["manifest_version"] = successor_manifest.version
                next_key, next_run = self._next_fields(
                    next_manifest, slot + timedelta(microseconds=1), tasks_with_current
                )
                state.update(
                    last_task_key=task_key,
                    last_run_at=upper.isoformat(),
                    last_outcome={"status": "RUNNING", "task_key": task_key},
                    next_task_key=next_key,
                    next_run_at=next_run,
                )
                self._append_event(
                    "TASK_STARTED", state, task=task, manifest=successor_manifest,
                    expected_head=verified["head"],
                    commit_guard=self._require_restore_marker_absent,
                )
                request = ScheduledPaperResearch(
                    task_key=task_key,
                    schedule_id=manifest.schedule_id,
                    manifest_version=manifest.version,
                    manifest_digest=manifest_digest,
                    calendar_id=manifest.calendar_id,
                    scheduled_for=slot.isoformat(),
                    clock_lower=lower.isoformat(),
                    clock_upper=upper.isoformat(),
                    clock_origin=clock.origin,
                    preset_activation_binding=(
                        dict(preset_activation_binding)
                        if preset_activation_binding is not None else None
                    ),
                    daily_scope_binding_json=manifest.daily_scope_binding_json,
                )
                self._callback_thread_id = get_ident()

            try:
                self._require_restore_marker_absent()
                try:
                    raw_outcome = self._runner(request)
                    if not isinstance(raw_outcome, Mapping):
                        raise PaperSchedulerError("PAPER_RESEARCH_OUTCOME_INVALID")
                    outcome = _bounded_outcome(raw_outcome)
                    self._project_root_daily_outcome(raw_outcome, outcome, request)
                    if (outcome.get("status") == "SKIPPED"
                            and outcome.get("skip_reason") == "WAITING_CLOCK"):
                        # The runner's own waiting vocabulary can say
                        # WAITING_CLOCK, but the scheduler's closed SKIPPED
                        # reason set cannot.  A self-healing clock gap defers
                        # the slot instead of failing the whole cycle.
                        outcome = _clock_deferred_outcome(
                            outcome.get("research_scope"), "WAITING_CLOCK",
                        )
                        # Re-apply the closed SKIPPED contract here instead of
                        # asserting by convention, so a deferred cycle can never
                        # widen the scheduler's reason set.
                        status = _automatic_outcome_status(outcome, asdict(request))
                    else:
                        outcome = self._verify_team_reference(
                            outcome, attach_missing=True, task=asdict(request),
                        )
                        status = _automatic_outcome_status(outcome, asdict(request), manifest=manifest)
                except PaperSchedulerError as exc:
                    code = getattr(exc, "code", None)
                    deferral = _deferral_family(code)
                    if deferral is not None:
                        # A runner-restored PaperSchedulerError can still carry
                        # a self-healing clock or not-yet-issued source-rights
                        # code; defer instead of failing.
                        field, deferred = deferral
                        outcome = _deferred_outcome(None, deferred, field=field)
                        status = _automatic_outcome_status(outcome, asdict(request))
                    else:
                        status = "FAILED"
                        # Persist only a stable code or the exception type
                        # name, matching the sibling branch below: a future
                        # PaperSchedulerError message must never leak provider
                        # or endpoint material into the append-only anchor
                        # record.
                        outcome = {
                            "code": "PAPER_RESEARCH_OUTCOME_INVALID",
                            "runner_reason": code or type(exc).__name__,
                        }
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    deferral = _deferral_family(code)
                    if deferral is not None:
                        # The trusted clock is only briefly unavailable and the
                        # source rights are issued by the background collector on
                        # its own bounded cycle, so the slot keeps its durable
                        # record but is not judged dead: the next scheduled slot
                        # still runs.
                        field, deferred = deferral
                        outcome = _deferred_outcome(None, deferred, field=field)
                        status = _automatic_outcome_status(outcome, asdict(request))
                    else:
                        status = "FAILED"
                        # Preserve the runner's own stable code so an operator
                        # can tell PAPER_APPLICATION_NOT_READY from a genuine
                        # crash.  Only a stable code or the exception type name
                        # is persisted: the message text can carry endpoint or
                        # provider material and must never enter the record.
                        outcome = {
                            "code": "PAPER_RESEARCH_RUNNER_FAILED",
                            "runner_reason": code if isinstance(code, str) and code else type(exc).__name__,
                        }

                with self._lock, self._profile_lock:
                    if self._process_state != "RUNNING":
                        raise PaperSchedulerError("SCHEDULER_PROCESS_NOT_RUNNING")
                    current = self._read_verified()
                    current_task = current["tasks"].get(task_key)
                    if current_task is None or current_task["status"] != "RUNNING":
                        raise PaperSchedulerError("SCHEDULER_TASK_FINALIZATION_CONFLICT")
                    state = json.loads(_canonical(current["state"]))
                    task = json.loads(_canonical(current_task))
                    task["status"], task["outcome"] = status, outcome
                    state["last_task_key"] = task_key
                    state["last_outcome"] = {
                        "status": status,
                        "task_key": task_key,
                        "outcome_digest": _digest(outcome),
                    }
                    active_manifest = current["manifests"][(state["schedule_id"], state["manifest_version"])][0]
                    state["next_task_key"], state["next_run_at"] = self._next_fields(
                        active_manifest, upper + timedelta(microseconds=1),
                        {**current["tasks"], task_key: task},
                    )
                    self._append_event(
                        "TASK_FINISHED", state, task=task, expected_head=current["head"]
                    )
                    return {"status": status, "task_key": task_key, "outcome": outcome}
            finally:
                with self._lock:
                    self._callback_thread_id = None

    def _seal_interrupted_tasks(self) -> None:
        with self._lock, self._profile_lock, self._profile_lease.operation():
            while True:
                verified = self._read_verified()
                running = next(
                    (task for task in verified["tasks"].values() if task["status"] == "RUNNING"), None
                )
                if running is None:
                    return
                task = json.loads(_canonical(running))
                task["status"] = "INTERRUPTED"
                # Recovery has no trusted clock input, so it must not invent a
                # completion timestamp for the interrupted process.
                task["finished_at"] = None
                task["outcome"] = {"code": "PROCESS_INTERRUPTED_NO_REPLAY"}
                state = json.loads(_canonical(verified["state"]))
                state["last_task_key"] = task["task_key"]
                state["last_run_at"] = task["started_at"]
                state["last_outcome"] = {
                    "status": "INTERRUPTED",
                    "task_key": task["task_key"],
                    "outcome_digest": _digest(task["outcome"]),
                }
                self._append_event(
                    "TASK_INTERRUPTED", state, task=task, expected_head=verified["head"]
                )

    @staticmethod
    def _profile_backup_v8_file_marker(value: os.stat_result | None):
        if value is None:
            return None
        return (
            value.st_dev, value.st_ino, value.st_nlink, value.st_size,
            value.st_mtime_ns, value.st_ctime_ns,
        )

    @classmethod
    def _profile_backup_v8_read_anchor(cls, path: Path):
        """Read the companion anchor without following links or accepting races."""
        before = assert_regular_owned_file(path, allow_missing=True)
        if before is None:
            return None, None, None
        if before.st_size > 4 * 1024 * 1024:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        try:
            raw = path.read_bytes()
        except OSError as exc:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID") from exc
        after = assert_regular_owned_file(path, allow_missing=True)
        if cls._profile_backup_v8_file_marker(before) != cls._profile_backup_v8_file_marker(after):
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        if after is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        facts = verify_profile_backup_anchor_bytes(raw)
        return cls._profile_backup_v8_file_marker(after), raw, facts

    @classmethod
    def _profile_backup_v8_semantic_head(
        cls, *, scheduler_facts: Mapping[str, Any], anchor_facts: Mapping[str, Any],
        expected_account_id: str,
    ) -> str:
        from aq_next.persistence.profile_backup import _canonical

        record = {
            "schema": "AQN-PAPER-SCHEDULER-OWNER-SEMANTIC-HEAD/1",
            "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "account_id": expected_account_id,
            "scheduler_facts": {
                "profile_binding": scheduler_facts["profile_binding"],
                "schedule_id": scheduler_facts["schedule_id"],
                "plan_state": scheduler_facts["plan_state"],
                "manifest_count": scheduler_facts["manifest_count"],
                "command_count": scheduler_facts["command_count"],
                "task_count": scheduler_facts["task_count"],
                "unverified_team_reference_count": scheduler_facts[
                    "unverified_team_reference_count"
                ],
                "head": {
                    "sequence": scheduler_facts["head"]["sequence"],
                    "digest": scheduler_facts["head"]["digest"],
                },
            },
            "anchor": {
                "sequence": anchor_facts["sequence"],
                "head": anchor_facts["head"],
                "digest": anchor_facts["digest"],
            },
        }
        return hashlib.sha256(_canonical(record)).hexdigest()

    @classmethod
    def _profile_backup_v8_initialized_row(
        cls, *, validation: Mapping[str, Any], anchor_facts: Mapping[str, Any],
        expected_account_id: str,
        path_rebindings: tuple[object, ...] = (),
    ) -> dict[str, object]:
        expected_facts = {
            "profile_binding", "schedule_id", "plan_state", "manifest_count",
            "command_count", "task_count", "unverified_team_reference_count", "head",
        }
        facts = validation.get("facts") if isinstance(validation, Mapping) else None
        head = facts.get("head") if isinstance(facts, Mapping) else None
        counts = ("manifest_count", "command_count", "task_count", "unverified_team_reference_count")
        if (
            type(validation) is not dict
            or set(validation) != {"validator_id", "result", "detail_code", "facts"}
            or validation.get("validator_id") != "PaperScheduler._verify_db+anchor/1"
            or validation.get("result") != "PASS"
            or validation.get("detail_code") is not None
            or type(facts) is not dict or set(facts) != expected_facts
            or type(facts.get("profile_binding")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", facts["profile_binding"]) is None
            or type(facts.get("schedule_id")) is not str or not facts["schedule_id"]
            or facts.get("plan_state") not in cls.PLAN_STATES
            or any(type(facts.get(name)) is not int or facts[name] < 0 for name in counts)
            or facts["unverified_team_reference_count"] != 0
            or type(head) is not dict or set(head) != {"sequence", "digest"}
            or type(head.get("sequence")) is not int or head["sequence"] < 1
            or type(head.get("digest")) is not str
            or re.fullmatch(r"[0-9a-f]{64}", head["digest"]) is None
            or anchor_facts.get("sequence") != head["sequence"]
            or anchor_facts.get("head") != head["digest"]
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_VALIDATION_UNVERIFIED")
        owner_head = cls._profile_backup_v8_semantic_head(
            scheduler_facts=facts,
            anchor_facts=anchor_facts,
            expected_account_id=expected_account_id,
        )
        if path_rebindings:
            owner_head = _digest({
                "schema_id": "AQN-PAPER-SCHEDULER-OWNER-REBINDING-HEAD/1",
                "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
                "base_owner_head_sha256": owner_head,
                "path_rebindings": [
                    cls._profile_backup_v8_rebinding_payload(value)
                    for value in path_rebindings
                ],
            })
        return {
            "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
            "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
            "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
            "owned_paths": [cls.FILE_NAME],
            "disposition": "INITIALIZED",
            "head_sha256": owner_head,
            "validation_result": "PASS",
        }

    @staticmethod
    def _profile_backup_v8_rebinding_seal(fields: Mapping[str, object]) -> str:
        return _digest({
            "schema": _PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA,
            "owner_id": "PaperScheduler",
            **dict(fields),
        })

    @classmethod
    def _profile_backup_v8_make_rebinding(
        cls,
        *,
        source_binding: str,
        target_binding: str,
        source_proof_sha256: str,
        target_lease_generation: int,
    ):
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        fields: dict[str, object] = {
            "field_path": _PROFILE_BACKUP_V8_SCHEDULER_REBIND_FIELD,
            "relative_path": cls.FILE_NAME,
            "source_binding_sha256": source_binding,
            "target_binding_sha256": target_binding,
            "owner_operation_id": _PROFILE_BACKUP_V8_SCHEDULER_REBIND_OPERATION,
            "owner_operation_schema_id": _PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA,
            "source_proof_sha256": source_proof_sha256,
            "target_lease_generation": target_lease_generation,
        }
        return OwnerPathRebinding(
            schema_id=_PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA,
            owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
            field_path=str(fields["field_path"]),
            relative_path=str(fields["relative_path"]),
            source_binding_sha256=source_binding,
            target_binding_sha256=target_binding,
            owner_operation_id=_PROFILE_BACKUP_V8_SCHEDULER_REBIND_OPERATION,
            owner_operation_schema_id=_PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA,
            source_proof_sha256=source_proof_sha256,
            target_lease_generation=target_lease_generation,
            owner_seal=cls._profile_backup_v8_rebinding_seal(fields),
        )

    @classmethod
    def _profile_backup_v8_assert_rebinding_current(
        cls,
        value: object,
        *,
        source_binding: str,
        target_binding: str,
        source_proof_sha256: str,
        target_lease_generation: int,
    ) -> None:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        expected = cls._profile_backup_v8_make_rebinding(
            source_binding=source_binding,
            target_binding=target_binding,
            source_proof_sha256=source_proof_sha256,
            target_lease_generation=target_lease_generation,
        )
        if type(value) is not OwnerPathRebinding or value != expected:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_INVALID",
            )

    @classmethod
    def _profile_backup_v8_rebinding_payload(
        cls, value: object,
    ) -> dict[str, object]:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        if type(value) is not OwnerPathRebinding:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_INVALID",
            )
        return {
            "schema_id": value.schema_id,
            "owner_id": value.owner_id,
            "field_path": value.field_path,
            "relative_path": value.relative_path,
            "source_binding_sha256": value.source_binding_sha256,
            "target_binding_sha256": value.target_binding_sha256,
            "owner_operation_id": value.owner_operation_id,
            "owner_operation_schema_id": value.owner_operation_schema_id,
            "source_proof_sha256": value.source_proof_sha256,
            "target_lease_generation": value.target_lease_generation,
            "owner_seal": value.owner_seal,
        }

    @classmethod
    def _profile_backup_v8_rebinding_history(
        cls, db: sqlite3.Connection,
    ) -> tuple[object, ...]:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        if cls is not PaperScheduler:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED",
            )
        previous_factory = db.row_factory
        try:
            db.row_factory = sqlite3.Row
            table = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE,),
            ).fetchone()
            if table is None:
                return ()
            rows = db.execute(
                "SELECT operation_seq,record_json,record_sha256 "
                "FROM scheduler_owner_path_rebindings ORDER BY operation_seq",
            ).fetchall()
            if len(rows) > _MAX_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                )
            result: list[object] = []
            previous_target: str | None = None
            expected_fields = {
                "schema_id", "owner_id", "field_path", "relative_path",
                "source_binding_sha256", "target_binding_sha256",
                "owner_operation_id", "owner_operation_schema_id",
                "source_proof_sha256", "target_lease_generation", "owner_seal",
            }
            for expected_seq, row in enumerate(rows, 1):
                raw = row["record_json"]
                if (
                    type(row["operation_seq"]) is not int
                    or row["operation_seq"] != expected_seq
                    or type(raw) is not str
                    or len(raw) > 16_384
                    or type(row["record_sha256"]) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", row["record_sha256"]) is None
                    or hashlib.sha256(raw.encode("utf-8")).hexdigest()
                    != row["record_sha256"]
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                    )
                try:
                    payload = json.loads(raw)
                    if type(payload) is not dict or set(payload) != expected_fields:
                        raise ValueError("field set")
                    record = OwnerPathRebinding(**payload)
                    canonical = _canonical(
                        cls._profile_backup_v8_rebinding_payload(record),
                    )
                    cls._profile_backup_v8_assert_rebinding_current(
                        record,
                        source_binding=record.source_binding_sha256,
                        target_binding=record.target_binding_sha256,
                        source_proof_sha256=record.source_proof_sha256,
                        target_lease_generation=record.target_lease_generation,
                    )
                except PaperSchedulerError:
                    raise
                except Exception as exc:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                    ) from exc
                if (
                    canonical != raw
                    or record.owner_id != cls._PROFILE_BACKUP_V8_OWNER_ID
                    or record.field_path != _PROFILE_BACKUP_V8_SCHEDULER_REBIND_FIELD
                    or record.relative_path != cls.FILE_NAME
                    or record.owner_operation_id
                    != _PROFILE_BACKUP_V8_SCHEDULER_REBIND_OPERATION
                    or record.owner_operation_schema_id
                    != _PROFILE_BACKUP_V8_SCHEDULER_REBIND_SCHEMA
                    or (
                        previous_target is not None
                        and record.source_binding_sha256 != previous_target
                    )
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                    )
                result.append(record)
                previous_target = record.target_binding_sha256
            return tuple(result)
        except PaperSchedulerError:
            raise
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_UNVERIFIED",
            ) from exc
        finally:
            db.row_factory = previous_factory

    @staticmethod
    def _profile_backup_v8_target_lease_generation(
        target_profile_lease: ProfileLease,
    ) -> int:
        if type(target_profile_lease) is not ProfileLease:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CONTEXT_INVALID",
            )
        try:
            target_profile_lease.assert_owner()
            caller = get_ident()
            with target_profile_lease._operation_changed:
                generation = target_profile_lease._snapshot_generation
                if (
                    type(generation) is not int
                    or generation < 1
                    or target_profile_lease._active_snapshot_cut is not None
                    or target_profile_lease._commit_operations.get(caller, 0) <= 0
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_GENERATION_UNAVAILABLE",
                    )
            return generation
        except PaperSchedulerError:
            raise
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_GENERATION_UNAVAILABLE",
            ) from exc

    @classmethod
    def _profile_backup_v8_persist_rebinding(
        cls, db: sqlite3.Connection, value: object,
    ) -> None:
        payload = cls._profile_backup_v8_rebinding_payload(value)
        history = cls._profile_backup_v8_rebinding_history(db)
        if len(history) >= _MAX_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )
        if (
            history
            and history[-1].target_binding_sha256 != value.source_binding_sha256
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )
        table = db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
            (_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_TABLE,),
        ).fetchone()
        if table is None:
            db.execute(_PROFILE_BACKUP_V8_SCHEDULER_REBINDINGS_DDL)
        raw = _canonical(payload)
        db.execute(
            "INSERT INTO scheduler_owner_path_rebindings "
            "(operation_seq,record_json,record_sha256) VALUES (?,?,?)",
            (
                len(history) + 1,
                raw,
                hashlib.sha256(raw.encode("utf-8")).hexdigest(),
            ),
        )
        persisted = cls._profile_backup_v8_rebinding_history(db)
        if not persisted or persisted[-1] != value:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )

    @classmethod
    def _profile_backup_v8_validate_rebinding_history(
        cls,
        *,
        source_projection: Mapping[str, object],
        target_projection: Mapping[str, object],
        source_binding: str,
        target_binding: str,
        source_owner_row: Mapping[str, object],
        expected_rebindings: tuple[object, ...] | None = None,
    ) -> tuple[object, ...]:
        from aq_next.persistence.profile_backup import OwnerPathRebinding

        source_history = source_projection.get("path_rebindings")
        target_history = target_projection.get("path_rebindings")
        if (
            type(source_history) is not tuple
            or type(target_history) is not tuple
            or any(type(value) is not OwnerPathRebinding for value in source_history)
            or any(type(value) is not OwnerPathRebinding for value in target_history)
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )
        if (
            source_history and source_history[-1].target_binding_sha256 != source_binding
        ) or (
            target_history and target_history[-1].target_binding_sha256 != target_binding
        ):
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
            )
        if source_binding == target_binding:
            if source_history != target_history:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                )
            rebindings: tuple[object, ...] = ()
        else:
            if (
                len(target_history) != len(source_history) + 1
                or target_history[:-1] != source_history
                or type(source_owner_row) is not dict
                or source_owner_row.get("owner_id") != cls._PROFILE_BACKUP_V8_OWNER_ID
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                )
            rebinding = target_history[-1]
            cls._profile_backup_v8_assert_rebinding_current(
                rebinding,
                source_binding=source_binding,
                target_binding=target_binding,
                source_proof_sha256=_digest(dict(source_owner_row)),
                target_lease_generation=rebinding.target_lease_generation,
            )
            rebindings = (rebinding,)
        if expected_rebindings is not None and expected_rebindings != rebindings:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_STALE",
            )
        return rebindings

    @classmethod
    def read_profile_backup_v8_successor_semantic_projection(
        cls,
        *,
        owned_path: str | Path,
        expected_account_id: str,
        expected_profile_binding: str | None = None,
        target_profile_lease: ProfileLease | None = None,
        target_snapshot_cut: object | None = None,
    ) -> dict[str, object]:
        """Read Scheduler's complete durable source/target semantics.

        This is an original-owner data projection only. It does not issue an
        owner-successor row or adoption capability. A target read must use the
        exact live lease and snapshot token supplied by the composite; a cold
        source read is immutable and is separately bound by the Authority cut.
        """
        from aq_next.persistence.profile_backup import (
            ProfileBackupError,
            _v8_open_readonly_database,
            _v8_sqlite_path_state,
        )

        if cls is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if (
            type(expected_account_id) is not str
            or not expected_account_id
            or (
                expected_profile_binding is not None
                and (
                    type(expected_profile_binding) is not str
                    or re.fullmatch(r"[0-9a-f]{64}", expected_profile_binding) is None
                )
            )
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_CONTEXT_INVALID")
        path = Path(owned_path).expanduser().absolute()
        if path.name != cls.FILE_NAME:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID")
        assert_owned_directory(path.parent, allow_missing=False)

        lease = target_profile_lease
        if lease is None:
            if target_snapshot_cut is not None:
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_TARGET_CUT_INVALID")
            immutable = True
        else:
            if (
                type(lease) is not ProfileLease
                or target_snapshot_cut is None
                or type(expected_profile_binding) is not str
            ):
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_TARGET_CUT_INVALID")
            lease.assert_snapshot_cut(target_snapshot_cut)
            root = Path(lease.profile_root).resolve(strict=True)
            expected_path = Path(lease.assert_store_path(root / cls.FILE_NAME)).resolve(
                strict=False,
            )
            if path.resolve(strict=False) != expected_path:
                raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID")
            lock = assert_regular_owned_file(lease.lock_path)
            target_binding = _digest({
                "root": os.path.normcase(str(root)),
                "lease_device": lock.st_dev,
                "lease_inode": lock.st_ino,
            })
            if expected_profile_binding != target_binding:
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_TARGET_BINDING_MISMATCH")
            immutable = False

        main_before, sidecars_before = _v8_sqlite_path_state(path)
        anchor_path = path.parent / cls.ANCHOR_FILE_NAME
        anchor_marker, anchor_bytes, anchor_facts = cls._profile_backup_v8_read_anchor(
            anchor_path,
        )
        if main_before is None:
            if sidecars_before or anchor_marker is not None:
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_PARTIAL_STORE")
            if lease is not None:
                lease.assert_snapshot_cut(target_snapshot_cut)
            main_after, sidecars_after = _v8_sqlite_path_state(path)
            after_marker, after_bytes, after_facts = cls._profile_backup_v8_read_anchor(
                anchor_path,
            )
            if (
                main_after is not None
                or sidecars_after
                or anchor_marker != after_marker
                or anchor_bytes != after_bytes
                or anchor_facts != after_facts
            ):
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_SOURCE_CHANGED")
            if lease is not None:
                lease.assert_snapshot_cut(target_snapshot_cut)
            absent_projection: dict[str, object] = {
                "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
                "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
                "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
                "disposition": "NOT_INITIALIZED",
                "absence_kind": "FILE_ABSENT",
            }
            if lease is not None:
                from aq_next.persistence.profile_backup import (
                    _v8_make_absent_owner_row,
                    _v8_source_root_identity,
                )

                absent_projection["owner_row"] = _v8_make_absent_owner_row(
                    owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
                    schema_id=cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
                    schema_version=cls._PROFILE_BACKUP_V8_OWNER_VERSION,
                    owned_path=cls.FILE_NAME,
                    expected_account_id=expected_account_id,
                    absence_kind="FILE_ABSENT",
                    source_root_identity=_v8_source_root_identity(lease),
                    profile_lease_generation=target_snapshot_cut.generation,
                )
            return absent_projection
        if sidecars_before:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        if anchor_bytes is None or anchor_facts is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")

        database_identity = _staged_sqlite_identity(path)
        anchor = (
            anchor_facts["sequence"],
            anchor_facts["head"],
            anchor_facts["digest"],
        )
        db = _v8_open_readonly_database(path, immutable=immutable)
        try:
            db.row_factory = sqlite3.Row
            metadata_rows = list(db.execute("SELECT id,body FROM metadata ORDER BY id"))
            if len(metadata_rows) != 1 or metadata_rows[0]["id"] != 1:
                raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
            metadata_text = metadata_rows[0]["body"]
            metadata = json.loads(metadata_text)
            stored_binding = (
                metadata.get("profile_binding") if type(metadata) is dict else None
            )
            if expected_profile_binding is None:
                if lease is not None:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_TARGET_BINDING_MISMATCH",
                    )
                expected_profile_binding = stored_binding
            if (
                type(expected_profile_binding) is not str
                or re.fullmatch(r"[0-9a-f]{64}", expected_profile_binding) is None
                or stored_binding != expected_profile_binding
            ):
                raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
            verified = cls._verify_db_with_authority(
                db,
                profile_binding=expected_profile_binding,
                anchor=anchor,
            )
            if verified["unverified_team_references"] != 0:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_SUCCESSOR_TEAM_REFERENCE_UNVERIFIED",
                )
            path_rebindings = cls._profile_backup_v8_rebinding_history(db)

            manifest_rows = [
                {
                    "schedule_id": row["schedule_id"],
                    "version": row["version"],
                    "body_json": row["body"],
                    "body": json.loads(row["body"]),
                    "digest": row["digest"],
                }
                for row in db.execute(
                    "SELECT schedule_id,version,body,digest FROM manifests "
                    "ORDER BY schedule_id,version",
                )
            ]
            event_rows = [
                {
                    "sequence": row["seq"],
                    "kind": row["kind"],
                    "body_json": row["body"],
                    "body": json.loads(row["body"]),
                    "previous": row["previous"],
                    "digest": row["digest"],
                }
                for row in db.execute(
                    "SELECT seq,kind,body,previous,digest FROM events ORDER BY seq",
                )
            ]
            schema_rows = [
                {
                    "type": row["type"],
                    "name": row["name"],
                    "table": row["tbl_name"],
                    "sql": row["sql"],
                }
                for row in db.execute(
                    "SELECT type,name,tbl_name,sql FROM sqlite_master "
                    "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name",
                )
            ]
            table_columns = {
                name: [
                    {
                        "cid": row["cid"],
                        "name": row["name"],
                        "type": row["type"],
                        "notnull": row["notnull"],
                        "default": row["dflt_value"],
                        "primary_key_order": row["pk"],
                    }
                    for row in db.execute(f"PRAGMA table_info({name})")
                ]
                for name in sorted(_SCHEMA_SQL)
            }
            manifest_indexes = []
            for row in db.execute("PRAGMA index_list(manifests)"):
                index_name = row["name"]
                manifest_indexes.append({
                    "name": index_name,
                    "unique": row["unique"],
                    "origin": row["origin"],
                    "partial": row["partial"],
                    "columns": [
                        column["name"]
                        for column in db.execute(f"PRAGMA index_info({index_name})")
                    ],
                })
            current_state = verified["state"]
            current_commands = verified["commands"]
            current_tasks = verified["tasks"]
            head_sequence, head_digest = verified["head"]
            scheduler_facts = {
                "profile_binding": expected_profile_binding,
                "schedule_id": current_state["schedule_id"],
                "plan_state": current_state["plan_state"],
                "manifest_count": len(manifest_rows),
                "command_count": len(current_commands),
                "task_count": len(current_tasks),
                "unverified_team_reference_count": 0,
                "head": {"sequence": head_sequence, "digest": head_digest},
            }
            owner_row = cls._profile_backup_v8_initialized_row(
                validation={
                    "validator_id": "PaperScheduler._verify_db+anchor/1",
                    "result": "PASS",
                    "detail_code": None,
                    "facts": scheduler_facts,
                },
                anchor_facts=anchor_facts,
                expected_account_id=expected_account_id,
                path_rebindings=path_rebindings,
            )
            anchor_lines = anchor_bytes.decode("utf-8").splitlines()
            anchor_records = [json.loads(line) for line in anchor_lines[1:]]
            projection = {
                "owner_id": cls._PROFILE_BACKUP_V8_OWNER_ID,
                "schema_id": cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
                "schema_version": cls._PROFILE_BACKUP_V8_OWNER_VERSION,
                "disposition": "INITIALIZED",
                "absence_kind": None,
                "path_rebindings": path_rebindings,
                "metadata_json": metadata_text,
                "metadata": metadata,
                "sqlite_schema": schema_rows,
                "sqlite_table_columns": table_columns,
                "manifest_indexes": manifest_indexes,
                "manifests": manifest_rows,
                "events": event_rows,
                "current_state": current_state,
                "commands": [
                    {"key": key, "value": current_commands[key]}
                    for key in sorted(current_commands)
                ],
                "tasks": [
                    {"task_key": key, "value": current_tasks[key]}
                    for key in sorted(current_tasks)
                ],
                "owner_head_sha256": owner_row["head_sha256"],
                "owner_row": owner_row,
                "anchor": {
                    "magic": _ANCHOR_MAGIC,
                    "records": anchor_records,
                    "facts": anchor_facts,
                },
            }
        except (sqlite3.Error, TypeError, ValueError, KeyError, IndexError) as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_SUCCESSOR_PROJECTION_UNVERIFIED",
            ) from exc
        finally:
            db.close()

        if lease is not None:
            lease.assert_snapshot_cut(target_snapshot_cut)
        main_after, sidecars_after = _v8_sqlite_path_state(path)
        after_marker, after_bytes, after_facts = cls._profile_backup_v8_read_anchor(
            anchor_path,
        )
        if (
            cls._profile_backup_v8_file_marker(main_before)
            != cls._profile_backup_v8_file_marker(main_after)
            or sidecars_after
            or database_identity != _staged_sqlite_identity(path)
            or anchor_marker != after_marker
            or anchor_bytes != after_bytes
            or anchor_facts != after_facts
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_SOURCE_CHANGED")
        if lease is not None:
            lease.assert_snapshot_cut(target_snapshot_cut)
        return projection

    def capture_profile_backup_v8_cut_owner_row(
        self, *, snapshot_cut: object, expected_account_id: str,
    ) -> dict[str, object]:
        """Capture the Scheduler's original semantic history inside its lease cut."""
        from aq_next.persistence.profile_backup import (
            ProfileBackupError,
            _v8_make_absent_owner_row,
            _v8_open_readonly_database,
            _v8_sqlite_path_state,
            _v8_source_root_identity,
        )

        if type(self) is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if type(expected_account_id) is not str or not expected_account_id:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_CONTEXT_INVALID")
        lease = self._profile_lease
        lease.assert_snapshot_cut(snapshot_cut)
        root = Path(lease.profile_root).resolve(strict=True)
        if (
            Path(self.profile_dir).resolve(strict=True) != root
            or os.path.normcase(os.path.normpath(str(Path(self.path).absolute())))
            != os.path.normcase(os.path.normpath(str(root / self.FILE_NAME)))
            or os.path.normcase(os.path.normpath(str(Path(self.anchor_path).absolute())))
            != os.path.normcase(os.path.normpath(str(root / self.ANCHOR_FILE_NAME)))
        ):
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        database_path = lease.assert_store_path(self.path)
        anchor_path = lease.assert_store_path(self.anchor_path)
        if (
            database_path.relative_to(root).as_posix() != self.FILE_NAME
            or anchor_path.relative_to(root).as_posix() != self.ANCHOR_FILE_NAME
        ):
            raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
        database_stat, sidecars = _v8_sqlite_path_state(database_path)
        if database_stat is None and sidecars:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        if database_stat is None:
            if assert_regular_owned_file(anchor_path, allow_missing=True) is not None:
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_PARTIAL_STORE")
            anchor_marker, anchor_bytes, anchor_facts = None, None, None
        else:
            anchor_marker, anchor_bytes, anchor_facts = self._profile_backup_v8_read_anchor(anchor_path)
        identity = _v8_source_root_identity(lease)
        generation = getattr(snapshot_cut, "generation", None)
        if database_stat is None:
            row = _v8_make_absent_owner_row(
                owner_id=self._PROFILE_BACKUP_V8_OWNER_ID,
                schema_id=self._PROFILE_BACKUP_V8_OWNER_SCHEMA,
                schema_version=self._PROFILE_BACKUP_V8_OWNER_VERSION,
                owned_path=self.FILE_NAME,
                expected_account_id=expected_account_id,
                absence_kind="FILE_ABSENT",
                source_root_identity=identity,
                profile_lease_generation=generation,
            )
            lease.assert_snapshot_cut(snapshot_cut)
            database_after, sidecars_after = _v8_sqlite_path_state(database_path)
            after_marker, after_bytes, after_facts = self._profile_backup_v8_read_anchor(anchor_path)
            if (
                database_after is not None or sidecars_after
                or anchor_marker != after_marker or anchor_bytes != after_bytes
                or anchor_facts != after_facts
            ):
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_SOURCE_CHANGED")
            lease.assert_snapshot_cut(snapshot_cut)
            return row
        if anchor_bytes is None or anchor_facts is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")

        try:
            db = _v8_open_readonly_database(database_path, immutable=False)
        except ProfileBackupError:
            raise
        path_rebindings: tuple[object, ...] = ()
        try:
            previous_factory = db.row_factory
            try:
                db.row_factory = sqlite3.Row
                validation = verify_profile_backup_connection(
                    db, profile_root=root, profile_lease=lease,
                )
                path_rebindings = self._profile_backup_v8_rebinding_history(db)
            finally:
                db.row_factory = previous_factory
        finally:
            db.close()
        row = self._profile_backup_v8_initialized_row(
            validation=validation,
            anchor_facts=anchor_facts,
            expected_account_id=expected_account_id,
            path_rebindings=path_rebindings,
        )
        lease.assert_snapshot_cut(snapshot_cut)
        database_after, _sidecars_after = _v8_sqlite_path_state(database_path)
        after_marker, after_bytes, after_facts = self._profile_backup_v8_read_anchor(anchor_path)
        if (
            self._profile_backup_v8_file_marker(database_stat)
            != self._profile_backup_v8_file_marker(database_after)
            or anchor_marker != after_marker
            or anchor_bytes != after_bytes
            or anchor_facts != after_facts
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_SOURCE_CHANGED")
        lease.assert_snapshot_cut(snapshot_cut)
        return row

    @classmethod
    def recompute_profile_backup_v8_cut_owner_row(
        cls, *, cold_owned_path: str | Path, expected_account_id: str,
        source_root_identity: Mapping[str, str], profile_lease_generation: int,
    ) -> dict[str, object]:
        """Recompute one Scheduler row from its immutable staged database and anchor."""
        from aq_next.persistence.profile_backup import (
            ProfileBackupError,
            _v8_make_absent_owner_row,
            _v8_open_readonly_database,
            _v8_sqlite_path_state,
            _v8_validate_cold_identity,
        )

        if cls is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if type(expected_account_id) is not str or not expected_account_id:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_CONTEXT_INVALID")
        path = Path(cold_owned_path).expanduser().absolute()
        if path.name != cls.FILE_NAME:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_PATH_INVALID")
        assert_owned_directory(path.parent, allow_missing=False)
        identity = _v8_validate_cold_identity(source_root_identity, profile_lease_generation)
        main, sidecars = _v8_sqlite_path_state(path)
        anchor_path = path.parent / cls.ANCHOR_FILE_NAME
        if main is None and sidecars:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        if main is None:
            if assert_regular_owned_file(anchor_path, allow_missing=True) is not None:
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_PARTIAL_STORE")
            anchor_marker, anchor_bytes, anchor_facts = None, None, None
        else:
            anchor_marker, anchor_bytes, anchor_facts = cls._profile_backup_v8_read_anchor(anchor_path)
        if main is not None and anchor_marker is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        if main is None:
            row = _v8_make_absent_owner_row(
                owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
                schema_id=cls._PROFILE_BACKUP_V8_OWNER_SCHEMA,
                schema_version=cls._PROFILE_BACKUP_V8_OWNER_VERSION,
                owned_path=cls.FILE_NAME,
                expected_account_id=expected_account_id,
                absence_kind="FILE_ABSENT",
                source_root_identity=identity,
                profile_lease_generation=profile_lease_generation,
            )
            main_after, sidecars_after = _v8_sqlite_path_state(path)
            after_marker, after_bytes, after_facts = cls._profile_backup_v8_read_anchor(anchor_path)
            if (
                main_after is not None or sidecars_after
                or anchor_marker != after_marker or anchor_bytes != after_bytes
                or anchor_facts != after_facts
            ):
                raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_COLD_COPY_CHANGED")
            return row
        if sidecars:
            raise ProfileBackupError("PROFILE_BACKUP_OWNER_CUT_PARTIAL_STORE")
        if anchor_bytes is None or anchor_facts is None:
            raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
        database_identity = _staged_sqlite_identity(path)
        db = _v8_open_readonly_database(path, immutable=True)
        path_rebindings: tuple[object, ...] = ()
        try:
            try:
                metadata_row = db.execute("SELECT body FROM metadata WHERE id=1").fetchone()
                metadata = json.loads(metadata_row[0]) if metadata_row is not None else None
            except (sqlite3.Error, TypeError, ValueError, IndexError):
                raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
            binding = metadata.get("profile_binding") if type(metadata) is dict else None
            if (
                type(binding) is not str or len(binding) != 64
                or re.fullmatch(r"[0-9a-f]{64}", binding) is None
            ):
                raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
            previous_factory = db.row_factory
            try:
                db.row_factory = sqlite3.Row
                validation = verify_profile_backup_captured_connection(
                    db,
                    expected_profile_binding=binding,
                    anchor_bytes=anchor_bytes,
                )
                path_rebindings = cls._profile_backup_v8_rebinding_history(db)
            finally:
                db.row_factory = previous_factory
        finally:
            db.close()
        row = cls._profile_backup_v8_initialized_row(
            validation=validation,
            anchor_facts=anchor_facts,
            expected_account_id=expected_account_id,
            path_rebindings=path_rebindings,
        )
        if database_identity != _staged_sqlite_identity(path):
            raise PaperSchedulerError("SCHEDULER_COLD_COPY_CHANGED")
        after_marker, after_bytes, after_facts = cls._profile_backup_v8_read_anchor(anchor_path)
        if (
            anchor_marker != after_marker
            or anchor_bytes != after_bytes
            or anchor_facts != after_facts
        ):
            raise PaperSchedulerError("SCHEDULER_COLD_ANCHOR_CHANGED")
        return row

    @classmethod
    def rebind_profile_backup_v8_owner_path(
        cls,
        *,
        field_path: str,
        authority_verified_cut_evidence,
        authority_verified_owner_row,
        restore_target_grant,
        bundle_dir: str | Path,
        target_profile_lease: ProfileLease,
        authority_fence,
    ):
        """Rebind only Scheduler metadata under the original Authority fence."""
        if cls is not PaperScheduler:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED",
            )
        if field_path != _PROFILE_BACKUP_V8_SCHEDULER_REBIND_FIELD:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_FIELD_INVALID",
            )
        try:
            from aq_next.persistence.profile_backup import (
                MANIFEST_SCHEMA_V8,
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupRootIdentity,
                _canonical as backup_canonical,
                _sha256_bytes,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_backup_owner_successor import (
                owner_evidence_payload,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutAuthorityFence,
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_authority_fence_current,
                _assert_profile_cut_revalidation_issued,
            )

            if (
                type(authority_verified_cut_evidence) is not ProfileCutRevalidation
                or type(restore_target_grant) is not ProfileRestoreTargetGrant
                or type(target_profile_lease) is not ProfileLease
                or type(authority_fence) is not ProfileCutAuthorityFence
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CONTEXT_INVALID",
                )
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            receipt = revalidation.receipt
            source_owner_payload = owner_evidence_payload(
                authority_verified_owner_row,
                owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
                error_cls=PaperSchedulerError,
            )
            source_rows = [
                row for row in evidence.owners
                if row.owner_id == cls._PROFILE_BACKUP_V8_OWNER_ID
            ]
            target_profile_lease.assert_owner()
            target_root_record = _v8_source_root_identity(target_profile_lease)
            target_root_identity = ProfileBackupRootIdentity(**target_root_record)
            bundle_root = Path(bundle_dir).expanduser().absolute()
            _assert_profile_cut_authority_fence_current(
                authority_fence._authority,
                authority_fence,
                authority_verified_cut_evidence=revalidation,
                restore_target_grant=restore_target_grant,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=None,
            )

            receipt_sha256 = _sha256_bytes(backup_canonical(asdict(receipt)))
            if (
                type(evidence) is not ProfileBackupCutEvidence
                or type(authority_verified_owner_row) is not ProfileBackupOwnerEvidence
                or evidence.manifest_schema != MANIFEST_SCHEMA_V8
                or len(source_rows) != 1
                or owner_evidence_payload(
                    source_rows[0],
                    owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
                    error_cls=PaperSchedulerError,
                ) != source_owner_payload
                or source_owner_payload["disposition"] != "INITIALIZED"
                or source_owner_payload["owned_paths"] != [cls.FILE_NAME]
                or receipt.scope != "PRODUCTION"
                or evidence.manifest_sha256 != receipt.manifest_sha256
                or evidence.profile_id != receipt.profile_id
                or evidence.account_id != receipt.account_id
                or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
                or evidence.lease_cut_generation != receipt.lease_cut_generation
                or evidence.profile_binding_sha256
                != evidence.source_root_identity.profile_binding_sha256
                or evidence.source_root_identity.volume_id != receipt.source_volume_id
                or evidence.source_root_identity.file_id != receipt.source_file_id
                or authority_fence.receipt is not receipt
                or authority_fence.grant is not restore_target_grant
                or authority_fence.target_profile_lease is not target_profile_lease
                or authority_fence.target_snapshot_cut is not None
                or bundle_root != authority_fence.bundle_dir
                or restore_target_grant.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.cut_receipt_sha256 != receipt_sha256
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding
                != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding
                != target_root_identity.profile_binding_sha256
                or restore_target_grant.staging_root_device
                != int(target_root_identity.volume_id)
                or restore_target_grant.staging_root_file_id
                != int(target_root_identity.file_id)
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_CONTEXT_INVALID",
                )

            source_path = bundle_root / cls.FILE_NAME
            source_owner_recomputed = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=source_path,
                expected_account_id=evidence.account_id,
                source_root_identity=asdict(evidence.source_root_identity),
                profile_lease_generation=evidence.lease_cut_generation,
            )
            if source_owner_recomputed != source_owner_payload:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_MISMATCH",
                )
            source_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                owned_path=source_path,
                expected_account_id=evidence.account_id,
            )
            if source_projection.get("owner_row") != source_owner_payload:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_MISMATCH",
                )
            source_metadata = source_projection.get("metadata")
            source_binding = (
                source_metadata.get("profile_binding")
                if type(source_metadata) is dict else None
            )
            target_binding_for_lease = cls.profile_binding_for_lease(
                target_profile_lease,
            )
            if (
                type(source_binding) is not str
                or re.fullmatch(r"[0-9a-f]{64}", source_binding) is None
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_SOURCE_BINDING_INVALID",
                )
            if source_binding == target_binding_for_lease:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_NOT_REQUIRED",
                )
            source_history = source_projection.get("path_rebindings")
            if type(source_history) is not tuple:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                )
            if (
                source_history
                and source_history[-1].target_binding_sha256 != source_binding
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                )
            source_proof_sha256 = _digest(source_owner_payload)
            target_root = Path(target_profile_lease.profile_root).resolve(strict=True)
            target_path = target_profile_lease.assert_store_path(
                target_root / cls.FILE_NAME,
            )

            with target_profile_lease.commit_operation():
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                    require_target_commit=True,
                )
                target_profile_lease.assert_owner()
                target_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                    owned_path=target_path,
                    expected_account_id=evidence.account_id,
                )
                target_metadata = target_projection.get("metadata")
                target_binding = (
                    target_metadata.get("profile_binding")
                    if type(target_metadata) is dict else None
                )

                if target_binding == source_binding:
                    target_source_owner = target_projection.get("owner_row")
                    if (
                        target_source_owner != source_owner_payload
                        or not cls._profile_backup_v8_rebound_semantics_match(
                            source_projection,
                            target_projection,
                            source_binding=source_binding,
                            target_binding=source_binding,
                        )
                    ):
                        raise PaperSchedulerError(
                            "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_TARGET_MISMATCH",
                        )
                    operation_generation = (
                        cls._profile_backup_v8_target_lease_generation(
                            target_profile_lease,
                        )
                    )
                    owner_rebinding = cls._profile_backup_v8_make_rebinding(
                        source_binding=source_binding,
                        target_binding=target_binding_for_lease,
                        source_proof_sha256=source_proof_sha256,
                        target_lease_generation=operation_generation,
                    )
                    cls._profile_backup_v8_apply_path_rebind(
                        target_profile_lease=target_profile_lease,
                        target_path=target_path,
                        expected_account_id=evidence.account_id,
                        source_binding=source_binding,
                        target_binding=target_binding_for_lease,
                        owner_rebinding=owner_rebinding,
                    )
                    target_profile_lease.assert_owner()
                    rebound_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                        owned_path=target_path,
                        expected_account_id=evidence.account_id,
                        expected_profile_binding=target_binding_for_lease,
                    )
                elif target_binding == target_binding_for_lease:
                    resolved_rebindings = cls._profile_backup_v8_validate_rebinding_history(
                        source_projection=source_projection,
                        target_projection=target_projection,
                        source_binding=source_binding,
                        target_binding=target_binding_for_lease,
                        source_owner_row=source_owner_payload,
                    )
                    if len(resolved_rebindings) != 1:
                        raise PaperSchedulerError(
                            "PROFILE_BACKUP_SCHEDULER_OWNER_REBINDING_HISTORY_INVALID",
                        )
                    owner_rebinding = resolved_rebindings[0]
                    rebound_projection = target_projection
                else:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_TARGET_BINDING_INVALID",
                    )

                if not cls._profile_backup_v8_rebound_semantics_match(
                    source_projection,
                    rebound_projection,
                    source_binding=source_binding,
                    target_binding=target_binding_for_lease,
                    expected_rebinding=owner_rebinding,
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_STATE_CHANGED",
                    )
                target_profile_lease.assert_owner()
                _assert_profile_cut_authority_fence_current(
                    authority_fence._authority,
                    authority_fence,
                    authority_verified_cut_evidence=revalidation,
                    restore_target_grant=restore_target_grant,
                    target_profile_lease=target_profile_lease,
                    target_snapshot_cut=None,
                    require_target_commit=True,
                )
            return owner_rebinding
        except PaperSchedulerError:
            raise
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_REBIND_UNVERIFIED",
            ) from exc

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
    ):
        """Issue Scheduler's current proof for one exact source cut and target cut."""
        try:
            from aq_next.persistence.profile_backup import (
                ProfileBackupCutEvidence,
                ProfileBackupOwnerEvidence,
                ProfileBackupOwnerSuccessorCheckpointRow,
                ProfileBackupOwnerSuccessorRow,
                ProfileBackupRootIdentity,
                _canonical as backup_canonical,
                _sha256_bytes,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_revalidation_issued,
            )
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SHARED_TYPES_UNAVAILABLE",
            ) from exc

        if cls is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if (
            type(authority_verified_cut_evidence) is not ProfileCutRevalidation
            or type(authority_verified_owner_row) is not ProfileBackupOwnerEvidence
            or authority_verified_owner_row.owner_id != cls._PROFILE_BACKUP_V8_OWNER_ID
            or type(restore_target_grant) is not ProfileRestoreTargetGrant
            or type(target_profile_lease) is not ProfileLease
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_CONTEXT_INVALID")

        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            receipt = revalidation.receipt
            if (
                type(evidence) is not ProfileBackupCutEvidence
                or evidence.manifest_schema != "AQN-PROFILE-BACKUP-MANIFEST/8"
                or receipt.scope != "PRODUCTION"
                or evidence.manifest_sha256 != receipt.manifest_sha256
                or evidence.profile_id != receipt.profile_id
                or evidence.account_id != receipt.account_id
                or evidence.profile_binding_sha256 != receipt.profile_binding_sha256
                or evidence.lease_cut_generation != receipt.lease_cut_generation
                or evidence.profile_binding_sha256
                != evidence.source_root_identity.profile_binding_sha256
                or evidence.source_root_identity.volume_id != receipt.source_volume_id
                or evidence.source_root_identity.file_id != receipt.source_file_id
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_CUT_INVALID",
                )
            source_owner_rows = [
                row for row in evidence.owners
                if row.owner_id == cls._PROFILE_BACKUP_V8_OWNER_ID
            ]
            if (
                len(source_owner_rows) != 1
                or source_owner_rows[0] is not authority_verified_owner_row
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH",
                )
            source_owner_payload = {
                "owner_id": authority_verified_owner_row.owner_id,
                "schema_id": authority_verified_owner_row.schema_id,
                "schema_version": authority_verified_owner_row.schema_version,
                "owned_paths": list(authority_verified_owner_row.owned_paths),
                "disposition": authority_verified_owner_row.disposition,
                "head_sha256": authority_verified_owner_row.head_sha256,
                "validation_result": authority_verified_owner_row.validation_result,
            }
            bundle_root = Path(bundle_dir).expanduser().absolute()
            assert_owned_directory(bundle_root, allow_missing=False)
            source_path = bundle_root / cls.FILE_NAME
            source_root_record = asdict(evidence.source_root_identity)

            receipt_sha256 = _sha256_bytes(backup_canonical(asdict(receipt)))
            grant_sha256 = _sha256_bytes(backup_canonical(asdict(restore_target_grant)))
            target_root_record = _v8_source_root_identity(target_profile_lease)
            target_root_identity = ProfileBackupRootIdentity(**target_root_record)
            if (
                restore_target_grant.scope != "PRODUCTION"
                or receipt.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.cut_receipt_sha256 != receipt_sha256
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding
                != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding
                != target_root_identity.profile_binding_sha256
                or restore_target_grant.staging_root_device
                != int(target_root_identity.volume_id)
                or restore_target_grant.staging_root_file_id
                != int(target_root_identity.file_id)
                or not restore_target_grant.marker_sha256
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_TARGET_BINDING_INVALID",
                )

            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            source_owner_recomputed = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=source_path,
                expected_account_id=evidence.account_id,
                source_root_identity=source_root_record,
                profile_lease_generation=evidence.lease_cut_generation,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if source_owner_recomputed != source_owner_payload:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH",
                )

            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            source_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                owned_path=source_path,
                expected_account_id=evidence.account_id,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if source_projection.get("owner_row") is not None:
                source_projection_owner = source_projection["owner_row"]
                if source_projection_owner != source_owner_payload:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SOURCE_ROW_MISMATCH",
                    )

            target_root = Path(target_profile_lease.profile_root).resolve(strict=True)
            target_lock = assert_regular_owned_file(target_profile_lease.lock_path)
            target_scheduler_binding = _digest({
                "root": os.path.normcase(str(target_root)),
                "lease_device": target_lock.st_dev,
                "lease_inode": target_lock.st_ino,
            })
            target_path = target_profile_lease.assert_store_path(
                target_root / cls.FILE_NAME,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                owned_path=target_path,
                expected_account_id=evidence.account_id,
                expected_profile_binding=target_scheduler_binding,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)

            source_semantic_payload = _profile_backup_scheduler_semantic_payload(
                source_projection,
            )
            target_semantic_payload = _profile_backup_scheduler_semantic_payload(
                target_projection,
            )
            source_disposition = source_projection.get("disposition")
            target_disposition = target_projection.get("disposition")
            source_absence_kind = source_projection.get("absence_kind")
            target_absence_kind = target_projection.get("absence_kind")
            if (
                source_disposition != target_disposition
                or source_absence_kind != target_absence_kind
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SEMANTICS_MISMATCH",
                )

            path_rebindings: tuple[object, ...] = ()
            if source_disposition == "INITIALIZED":
                source_metadata = source_projection.get("metadata")
                target_metadata = target_projection.get("metadata")
                source_binding = (
                    source_metadata.get("profile_binding")
                    if type(source_metadata) is dict else None
                )
                target_binding = (
                    target_metadata.get("profile_binding")
                    if type(target_metadata) is dict else None
                )
                expected_target_binding = cls.profile_binding_for_lease(
                    target_profile_lease,
                )
                if target_binding != expected_target_binding:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_TARGET_BINDING_MISMATCH",
                    )
                path_rebindings = cls._profile_backup_v8_validate_rebinding_history(
                    source_projection=source_projection,
                    target_projection=target_projection,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_owner_row=source_owner_payload,
                )
                if not cls._profile_backup_v8_rebound_semantics_match(
                    source_projection,
                    target_projection,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    expected_rebinding=(
                        path_rebindings[0] if path_rebindings else None
                    ),
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SEMANTICS_MISMATCH",
                    )
                target_semantic_payload = (
                    cls._profile_backup_v8_normalized_target_semantics(
                        target_projection,
                        source_binding=source_binding,
                    )
                )
                if _canonical(source_semantic_payload) != _canonical(
                    target_semantic_payload,
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SEMANTICS_MISMATCH",
                    )
                comparison_kind = "EXACT_SEMANTIC_MATCH"
            else:
                if source_semantic_payload != target_semantic_payload:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SEMANTICS_MISMATCH",
                    )
                comparison_kind = "EXACT_ABSENCE_MATCH"

            source_semantic_sha256 = _digest(source_semantic_payload)
            target_semantic_sha256 = _digest(target_semantic_payload)
            checkpoint_row = ProfileBackupOwnerSuccessorCheckpointRow(
                schema_id=(
                    "AQN-PROFILE-BACKUP-OWNER-SUCCESSOR-CHECKPOINT-ROW/1"
                ),
                policy_id="AQN-PROFILE-OWNER-SUCCESSOR/INITIAL-STOPPED-ADOPTION/1",
                owner_id=cls._PROFILE_BACKUP_V8_OWNER_ID,
                source_disposition=source_disposition,
                source_absence_kind=source_absence_kind,
                target_disposition=target_disposition,
                target_absence_kind=target_absence_kind,
                source_semantic_payload=source_semantic_payload,
                target_semantic_payload=target_semantic_payload,
                source_semantic_sha256=source_semantic_sha256,
                target_semantic_sha256=target_semantic_sha256,
                comparison_kind=comparison_kind,
                source_owner_head_sha256=source_owner_payload["head_sha256"],
                target_owner_head_sha256=target_semantic_sha256,
                path_rebindings=path_rebindings,
            )
            current_proof_head = _profile_backup_scheduler_successor_head(
                target_owner_row=target_projection["owner_row"],
                stable_target_semantic_head=target_semantic_sha256,
                target_profile_id=restore_target_grant.profile_id,
                target_account_id=restore_target_grant.account_id,
                target_profile_binding=target_root_identity.profile_binding_sha256,
                target_root_identity=target_root_record,
                source_cut_id=receipt.cut_id,
                source_cut_receipt_sha256=receipt_sha256,
                source_manifest_sha256=evidence.manifest_sha256,
                grant_id=restore_target_grant.grant_id,
                grant_sha256=grant_sha256,
                stopped_marker_sha256=restore_target_grant.marker_sha256,
                target_lease_generation=target_snapshot_cut.generation,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            owner_successor_row = ProfileBackupOwnerSuccessorRow(
                checkpoint_row=checkpoint_row,
                stable_target_semantic_head=target_semantic_sha256,
                current_target_proof_head=current_proof_head,
                target_profile_id=restore_target_grant.profile_id,
                target_account_id=restore_target_grant.account_id,
                target_profile_binding=target_root_identity.profile_binding_sha256,
                target_root_identity=target_root_identity,
                source_cut_id=receipt.cut_id,
                source_cut_receipt_sha256=receipt_sha256,
                source_manifest_sha256=evidence.manifest_sha256,
                grant_id=restore_target_grant.grant_id,
                grant_sha256=grant_sha256,
                stopped_marker_sha256=restore_target_grant.marker_sha256,
                target_lease_generation=target_snapshot_cut.generation,
                owner_seal=_PROFILE_BACKUP_SCHEDULER_SUCCESSOR_SEAL,
                _target_profile_lease=target_profile_lease,
                _target_snapshot_cut=target_snapshot_cut,
            )
            facts: dict[str, object] = {
                "authority_verified_cut_evidence": revalidation,
                "source_owner_record": authority_verified_owner_row,
                "source_owner_payload": source_owner_payload,
                "source_root_identity": source_root_record,
                "restore_target_grant": restore_target_grant,
                "bundle_dir": bundle_root,
                "target_profile_lease": target_profile_lease,
                "target_snapshot_cut": target_snapshot_cut,
                "target_root_identity": target_root_record,
                "target_owner_row": target_projection["owner_row"],
                "checkpoint_row": checkpoint_row,
                "source_semantic_payload": source_semantic_payload,
                "target_semantic_payload": target_semantic_payload,
            }
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            _register_profile_backup_scheduler_successor_row(
                owner_successor_row, facts,
            )
            return owner_successor_row
        except PaperSchedulerError:
            raise
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_UNVERIFIED",
            ) from exc

    @classmethod
    def assert_profile_backup_v8_owner_successor_row_current(
        cls,
        value,
        *,
        authority_verified_cut_evidence,
        restore_target_grant,
        target_profile_lease,
        target_snapshot_cut,
    ) -> None:
        """Re-read Scheduler source and target facts under the exact live cut."""
        try:
            from aq_next.persistence.profile_backup import (
                ProfileBackupCutEvidence,
                ProfileBackupOwnerSuccessorRow,
                ProfileBackupRootIdentity,
                _canonical as backup_canonical,
                _sha256_bytes,
                _thaw_owner_successor_json,
                _v8_source_root_identity,
            )
            from aq_next.persistence.profile_cut_authority import (
                ProfileCutRevalidation,
                ProfileRestoreTargetGrant,
                _assert_profile_cut_revalidation_issued,
            )
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_SHARED_TYPES_UNAVAILABLE",
            ) from exc

        if cls is not PaperScheduler:
            raise PaperSchedulerError("PROFILE_BACKUP_OWNER_CUT_ORIGINAL_OWNER_REQUIRED")
        if (
            type(value) is not ProfileBackupOwnerSuccessorRow
            or value.owner_id != cls._PROFILE_BACKUP_V8_OWNER_ID
            or value.owner_seal is not _PROFILE_BACKUP_SCHEDULER_SUCCESSOR_SEAL
            or type(authority_verified_cut_evidence) is not ProfileCutRevalidation
            or type(restore_target_grant) is not ProfileRestoreTargetGrant
            or type(target_profile_lease) is not ProfileLease
            or value._target_profile_lease is not target_profile_lease
            or value._target_snapshot_cut is not target_snapshot_cut
        ):
            raise PaperSchedulerError("PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE")

        try:
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            revalidation = _assert_profile_cut_revalidation_issued(
                authority_verified_cut_evidence,
            )
            evidence = revalidation.source_evidence
            if type(evidence) is not ProfileBackupCutEvidence:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            with _PROFILE_BACKUP_SCHEDULER_SUCCESSOR_LOCK:
                registered = _profile_backup_scheduler_successor_rows().get(id(value))
            if registered is None or registered[0] is not value:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            facts = registered[1]
            if (
                facts.get("authority_verified_cut_evidence") is not revalidation
                or facts.get("restore_target_grant") is not restore_target_grant
                or facts.get("target_profile_lease") is not target_profile_lease
                or facts.get("target_snapshot_cut") is not target_snapshot_cut
                or value.checkpoint_row != facts.get("checkpoint_row")
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            source_owner_record = facts["source_owner_record"]
            source_rows = [
                row for row in evidence.owners
                if row.owner_id == cls._PROFILE_BACKUP_V8_OWNER_ID
            ]
            if len(source_rows) != 1 or source_rows[0] is not source_owner_record:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            source_owner_payload = facts["source_owner_payload"]
            if (
                value.checkpoint_row.source_owner_head_sha256
                != source_owner_payload["head_sha256"]
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )

            receipt = revalidation.receipt
            receipt_sha256 = _sha256_bytes(backup_canonical(asdict(receipt)))
            grant_sha256 = _sha256_bytes(backup_canonical(asdict(restore_target_grant)))
            target_root_record = _v8_source_root_identity(target_profile_lease)
            target_root_identity = ProfileBackupRootIdentity(**target_root_record)
            if (
                restore_target_grant.scope != "PRODUCTION"
                or receipt.scope != "PRODUCTION"
                or restore_target_grant.cut_id != receipt.cut_id
                or restore_target_grant.cut_receipt_sha256 != receipt_sha256
                or restore_target_grant.source_manifest_sha256 != evidence.manifest_sha256
                or restore_target_grant.profile_id != evidence.profile_id
                or restore_target_grant.account_id != evidence.account_id
                or restore_target_grant.source_profile_binding
                != evidence.profile_binding_sha256
                or restore_target_grant.target_profile_binding
                != target_root_identity.profile_binding_sha256
                or restore_target_grant.staging_root_device
                != int(target_root_identity.volume_id)
                or restore_target_grant.staging_root_file_id
                != int(target_root_identity.file_id)
                or value.target_profile_id != restore_target_grant.profile_id
                or value.target_account_id != restore_target_grant.account_id
                or value.target_profile_binding
                != target_root_identity.profile_binding_sha256
                or value.target_root_identity != target_root_identity
                or value.source_cut_id != receipt.cut_id
                or value.source_cut_receipt_sha256 != receipt_sha256
                or value.source_manifest_sha256 != evidence.manifest_sha256
                or value.grant_id != restore_target_grant.grant_id
                or value.grant_sha256 != grant_sha256
                or value.stopped_marker_sha256 != restore_target_grant.marker_sha256
                or value.target_lease_generation != target_snapshot_cut.generation
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )

            source_root_record = facts["source_root_identity"]
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            source_owner_recomputed = cls.recompute_profile_backup_v8_cut_owner_row(
                cold_owned_path=Path(facts["bundle_dir"]) / cls.FILE_NAME,
                expected_account_id=evidence.account_id,
                source_root_identity=source_root_record,
                profile_lease_generation=evidence.lease_cut_generation,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            if source_owner_recomputed != source_owner_payload:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )

            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            source_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                owned_path=Path(facts["bundle_dir"]) / cls.FILE_NAME,
                expected_account_id=evidence.account_id,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_root = Path(target_profile_lease.profile_root).resolve(strict=True)
            target_lock = assert_regular_owned_file(target_profile_lease.lock_path)
            target_scheduler_binding = _digest({
                "root": os.path.normcase(str(target_root)),
                "lease_device": target_lock.st_dev,
                "lease_inode": target_lock.st_ino,
            })
            target_path = target_profile_lease.assert_store_path(
                target_root / cls.FILE_NAME,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            target_projection = cls.read_profile_backup_v8_successor_semantic_projection(
                owned_path=target_path,
                expected_account_id=evidence.account_id,
                expected_profile_binding=target_scheduler_binding,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
            source_semantic_payload = _profile_backup_scheduler_semantic_payload(
                source_projection,
            )
            target_semantic_payload = _profile_backup_scheduler_semantic_payload(
                target_projection,
            )
            expected_source_semantics = _thaw_owner_successor_json(
                value.checkpoint_row.source_semantic_payload,
            )
            expected_target_semantics = _thaw_owner_successor_json(
                value.checkpoint_row.target_semantic_payload,
            )
            source_disposition = source_projection.get("disposition")
            target_disposition = target_projection.get("disposition")
            source_absence_kind = source_projection.get("absence_kind")
            target_absence_kind = target_projection.get("absence_kind")
            path_rebindings = value.checkpoint_row.path_rebindings
            if source_disposition == "INITIALIZED":
                source_metadata = source_projection.get("metadata")
                target_metadata = target_projection.get("metadata")
                source_binding = (
                    source_metadata.get("profile_binding")
                    if type(source_metadata) is dict else None
                )
                target_binding = (
                    target_metadata.get("profile_binding")
                    if type(target_metadata) is dict else None
                )
                expected_target_binding = cls.profile_binding_for_lease(
                    target_profile_lease,
                )
                if target_binding != expected_target_binding:
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                    )
                validated_rebindings = cls._profile_backup_v8_validate_rebinding_history(
                    source_projection=source_projection,
                    target_projection=target_projection,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    source_owner_row=source_owner_payload,
                    expected_rebindings=path_rebindings,
                )
                expected_rebinding = (
                    validated_rebindings[0] if validated_rebindings else None
                )
                if not cls._profile_backup_v8_rebound_semantics_match(
                    source_projection,
                    target_projection,
                    source_binding=source_binding,
                    target_binding=target_binding,
                    expected_rebinding=expected_rebinding,
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                    )
                target_semantic_payload = (
                    cls._profile_backup_v8_normalized_target_semantics(
                        target_projection,
                        source_binding=source_binding,
                    )
                )
            if (
                (source_projection.get("owner_row") is not None
                 and source_projection["owner_row"] != source_owner_payload)
                or _canonical(source_semantic_payload)
                != _canonical(expected_source_semantics)
                or _canonical(target_semantic_payload)
                != _canonical(expected_target_semantics)
                or source_disposition != target_disposition
                or source_absence_kind != target_absence_kind
                or source_disposition != value.checkpoint_row.source_disposition
                or target_disposition != value.checkpoint_row.target_disposition
                or source_absence_kind != value.checkpoint_row.source_absence_kind
                or target_absence_kind != value.checkpoint_row.target_absence_kind
                or target_projection.get("owner_row") != facts.get("target_owner_row")
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            if source_disposition == "INITIALIZED":
                if (
                    value.checkpoint_row.comparison_kind != "EXACT_SEMANTIC_MATCH"
                    or _canonical(source_semantic_payload)
                    != _canonical(target_semantic_payload)
                ):
                    raise PaperSchedulerError(
                        "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                    )
            elif (
                path_rebindings
                or value.checkpoint_row.comparison_kind != "EXACT_ABSENCE_MATCH"
                or _canonical(source_semantic_payload)
                != _canonical(target_semantic_payload)
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            source_semantic_sha256 = _digest(source_semantic_payload)
            target_semantic_sha256 = _digest(target_semantic_payload)
            if (
                source_semantic_sha256 != value.checkpoint_row.source_semantic_sha256
                or target_semantic_sha256 != value.checkpoint_row.target_semantic_sha256
                or target_semantic_sha256 != value.stable_target_semantic_head
                or target_semantic_sha256 != value.checkpoint_row.target_owner_head_sha256
            ):
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            current_proof_head = _profile_backup_scheduler_successor_head(
                target_owner_row=target_projection["owner_row"],
                stable_target_semantic_head=target_semantic_sha256,
                target_profile_id=value.target_profile_id,
                target_account_id=value.target_account_id,
                target_profile_binding=value.target_profile_binding,
                target_root_identity=target_root_record,
                source_cut_id=value.source_cut_id,
                source_cut_receipt_sha256=value.source_cut_receipt_sha256,
                source_manifest_sha256=value.source_manifest_sha256,
                grant_id=value.grant_id,
                grant_sha256=value.grant_sha256,
                stopped_marker_sha256=value.stopped_marker_sha256,
                target_lease_generation=value.target_lease_generation,
                target_profile_lease=target_profile_lease,
                target_snapshot_cut=target_snapshot_cut,
            )
            if current_proof_head != value.current_target_proof_head:
                raise PaperSchedulerError(
                    "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
                )
            target_profile_lease.assert_snapshot_cut(target_snapshot_cut)
        except PaperSchedulerError:
            raise
        except Exception as exc:
            raise PaperSchedulerError(
                "PROFILE_BACKUP_SCHEDULER_OWNER_SUCCESSOR_STALE",
            ) from exc


__all__ = [
    "BoundedClock",
    "PaperResearchRunner",
    "PaperScheduler",
    "PaperSchedulerError",
    "ScheduleManifest",
    "ScheduledPaperResearch",
    "verify_profile_backup_connection",
]


def verify_profile_backup_connection(
    db: sqlite3.Connection, *, profile_root: str | Path, profile_lease: ProfileLease
) -> dict[str, Any]:
    """Run the scheduler's original read-only verifier using captured anchor bytes.

    This seam accepts the existing exact lease and profile root. It does not
    instantiate a scheduler, open a writer, or create schema.
    """
    if type(profile_lease) is not ProfileLease:
        raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
    profile_lease.assert_owner()
    root = Path(profile_root).expanduser().absolute().resolve(strict=True)
    if root != profile_lease.profile_root.resolve(strict=True):
        raise PaperSchedulerError("SCHEDULER_PROFILE_INVALID")
    anchor_path = root / PaperScheduler.ANCHOR_FILE_NAME
    anchor_stat = assert_regular_owned_file(anchor_path)
    if anchor_stat is None or anchor_stat.st_size > 4 * 1024 * 1024:
        raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
    raw = anchor_path.read_bytes()
    after = assert_regular_owned_file(anchor_path)
    if after is None or (anchor_stat.st_dev, anchor_stat.st_ino, anchor_stat.st_size, anchor_stat.st_mtime_ns) != (
        after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns
    ):
        raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
    anchor_facts = verify_profile_backup_anchor_bytes(raw)
    return PaperScheduler.verify_profile_backup_captured_connection_for_lease(
        db,
        profile_lease=profile_lease,
        anchor_bytes=raw,
    )


def verify_profile_backup_anchor_bytes(raw: bytes) -> dict[str, Any]:
    """Validate public scheduler-anchor bytes without accessing a profile path."""
    if type(raw) is not bytes or len(raw) > 4 * 1024 * 1024:
        raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID")
    try:
        lines = raw.decode("utf-8").splitlines()
        if len(lines) < 2 or lines[0] != _ANCHOR_MAGIC:
            raise ValueError
        previous, expected_seq, last_head = "GENESIS", 1, "GENESIS"
        for raw_line in lines[1:]:
            record = json.loads(raw_line)
            if type(record) is not dict or set(record) != {"seq", "head", "previous", "digest"}:
                raise ValueError
            if (
                record["seq"] != expected_seq or record["previous"] != previous
                or record["digest"] != PaperScheduler._anchor_digest(record["seq"], record["head"], previous)
            ):
                raise ValueError
            previous, last_head = record["digest"], record["head"]
            expected_seq += 1
        return {"sequence": expected_seq - 1, "head": last_head, "digest": previous}
    except (UnicodeError, ValueError, TypeError, KeyError) as exc:
        raise PaperSchedulerError("SCHEDULER_ANCHOR_INVALID") from exc


def verify_profile_backup_captured_connection(
    db: sqlite3.Connection, *, expected_profile_binding: str, anchor_bytes: bytes
) -> dict[str, Any]:
    """Verify a cold Scheduler DB against its captured anchor and owner binding.

    ``expected_profile_binding`` is Scheduler's lease-bound metadata value. It
    is not PaperProfile's path-only ``profile_binding``; V8 live callers should
    use ``PaperScheduler.verify_profile_backup_captured_connection_for_lease``
    so this owner derives the value from the exact source lease.
    """
    if type(expected_profile_binding) is not str or len(expected_profile_binding) != 64:
        raise PaperSchedulerError("SCHEDULER_METADATA_INVALID")
    anchor_facts = verify_profile_backup_anchor_bytes(anchor_bytes)
    anchor = (anchor_facts["sequence"], anchor_facts["head"], anchor_facts["digest"])
    verified = PaperScheduler._verify_db_with_authority(
        db, profile_binding=expected_profile_binding, anchor=anchor
    )
    return {
        "validator_id": "PaperScheduler._verify_db+anchor/1",
        "result": "UNVERIFIED" if verified.get("unverified_team_references") else "PASS",
        "detail_code": (
            "PROFILE_BACKUP_SCHEDULER_TEAM_REFERENCES_UNVERIFIED"
            if verified.get("unverified_team_references") else None
        ),
        "facts": {
            "profile_binding": expected_profile_binding,
            "schedule_id": verified["state"]["schedule_id"],
            "plan_state": verified["state"]["plan_state"],
            "manifest_count": len(verified["manifests"]),
            "command_count": len(verified["commands"]),
            "task_count": len(verified["tasks"]),
            "unverified_team_reference_count": verified.get("unverified_team_references", 0),
            "head": {"sequence": verified["head"][0], "digest": verified["head"][1]},
        },
    }
