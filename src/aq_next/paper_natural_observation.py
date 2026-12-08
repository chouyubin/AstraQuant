"""Bounded, evidence-linked natural trading-day observation projections."""
from __future__ import annotations

from datetime import date, datetime, time, timedelta, timezone
import hashlib
import json
import re
from typing import Any, Mapping, Sequence
from uuid import UUID


RULE_SCHEMA = "AQN-PAPER-NATURAL-OBSERVATION-RULE/1"
EVENT_SCHEMA = "AQN-PAPER-NATURAL-OBSERVATION-EVENT/2"
REPORT_SCHEMA = "AQN-PAPER-NATURAL-DAY-OBSERVATION/1"
RECORDS_SCHEMA = "AQN-PAPER-NATURAL-OBSERVATION-RECORDS/1"
DAY_SUMMARY_SCHEMA = "AQN-PAPER-NATURAL-DAY-SUMMARY/1"
SCHEDULER_SEGMENT_SCHEMA = "AQN-PAPER-SCHEDULER-OBSERVATION-SEGMENT/1"
MAX_OBSERVATION_GAP_SECONDS = 120
SAMPLE_TARGET_SECONDS = 60
REQUIRED_NATURAL_TRADING_DAYS = 5
MAX_REPORT_DAY_ROWS = 10
SHANGHAI = timezone(timedelta(hours=8), "Asia/Shanghai")
SOURCE_AKSHARE_SINA = "akshare-tool-trade-date-hist-sina"
GRADE_SOURCE_VERIFIED = "SOURCE_VERIFIED"
MARKET_SESSIONS = (
    ("09:30:00", "11:30:00"),
    ("13:00:00", "15:00:00"),
)
_HEX64 = re.compile(r"[0-9a-f]{64}\Z")
_CODE = re.compile(r"[A-Z][A-Z0-9_.-]{0,95}\Z")
_EVENT_TYPES = frozenset({"DAY_START", "DAY_END", "PROCESS_END"})
_PLAN_STATES = frozenset({"ACTIVE", "PAUSED", "STOPPED"})
_TASK_STATES = frozenset({"RUNNING", "SUCCEEDED", "FAILED", "INTERRUPTED"})


def observation_rule() -> dict[str, Any]:
    """Return the versioned software observation rule and its sources."""
    return {
        "schema": RULE_SCHEMA,
        "max_gap_seconds": MAX_OBSERVATION_GAP_SECONDS,
        "max_gap_source": "ASTRA_APPROVED_SOFTWARE_OBSERVATION_RULE",
        "max_gap_is_market_contract": False,
        "sample_target_seconds": SAMPLE_TARGET_SECONDS,
        "sample_target_is_deadline": False,
        "sample_target_reason": "HALF_MAXIMUM_GAP_FOR_WAKE_AND_PROCESSING_JITTER",
        "gap_measurement": (
            "MAX_MONOTONIC_ELAPSED_AND_CURRENT_INTERVAL_UPPER_MINUS_"
            "PREVIOUS_INTERVAL_LOWER"
        ),
        "market_sessions": [
            {"start": start, "end": end} for start, end in MARKET_SESSIONS
        ],
        "market_sessions_source": "EXISTING_INTRADAY_MARKET_EVENT_TIMING_A_SHARE_SESSIONS",
        "window_end_rule": (
            "MAX_LAST_MARKET_SESSION_END_LAST_CONFIGURED_RUN_PLUS_MAX_LATENESS_"
            "AND_ACTUAL_STARTED_TASK_TERMINAL"
        ),
        "start_trigger": "WITHIN_TWO_SAMPLE_TARGETS_BEFORE_FIRST_MARKET_OPEN",
        "allowed_schedule_window_is_not_required_uptime": True,
        "required_complete_natural_trading_days": REQUIRED_NATURAL_TRADING_DAYS,
        "coverage_does_not_establish_technical_or_user_acceptance": True,
        "persistence_rule": "SESSION_DAY_START_DAY_END_PROCESS_END_ONLY",
        "incomplete_on_process_restart_or_unclosed_day": True,
    }


def canonical_sha256(value: object) -> str:
    raw = json.dumps(
        value, ensure_ascii=True, sort_keys=True, separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")
    return hashlib.sha256(raw).hexdigest()


def _digest(value: object) -> bool:
    return type(value) is str and _HEX64.fullmatch(value) is not None


def _date(value: object) -> date:
    if type(value) is not str:
        raise ValueError
    return date.fromisoformat(value)


def _instant(value: object) -> datetime:
    if type(value) is not str or not 1 <= len(value) <= 64:
        raise ValueError
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError
    return parsed.astimezone(SHANGHAI)


def _cursor(value: object, *, optional: bool = False) -> dict[str, Any] | None:
    if value is None and optional:
        return None
    if type(value) is not dict or set(value) != {"seq", "digest"}:
        raise ValueError
    seq, digest = value["seq"], value["digest"]
    if type(seq) is not int or seq < 0:
        raise ValueError
    if seq == 0:
        if digest != "GENESIS":
            raise ValueError
    elif not _digest(digest):
        raise ValueError
    return {"seq": seq, "digest": digest}


def _clock_interval(value: object, *, optional: bool = False) -> dict[str, str] | None:
    if value is None and optional:
        return None
    if type(value) is not dict or set(value) != {"schema", "origin", "lower", "upper"}:
        raise ValueError
    if (
        value.get("schema") != "AQN-TRUSTED-CLOCK-INTERVAL/1"
        or type(value.get("origin")) is not str
        or not 1 <= len(value["origin"]) <= 128
        or not value["origin"].isprintable()
    ):
        raise ValueError
    lower, upper = _instant(value["lower"]), _instant(value["upper"])
    if lower > upper:
        raise ValueError
    return {"schema": value["schema"], "origin": value["origin"],
            "lower": value["lower"], "upper": value["upper"]}


def _validate_scheduler(value: object, *, optional: bool = False) -> dict[str, Any] | None:
    if value is None and optional:
        return None
    fields = {
        "cursor_before", "cursor_after", "has_more", "evidence_truncated",
        "plan_state", "emergency_stop", "schedule_id", "manifest_version",
        "clock_event_count", "running_tasks", "events",
    }
    if type(value) is not dict or set(value) != fields:
        raise ValueError
    _cursor(value["cursor_before"], optional=True)
    _cursor(value["cursor_after"])
    if (
        type(value["has_more"]) is not bool
        or type(value["evidence_truncated"]) is not bool
        or value["plan_state"] not in _PLAN_STATES
        or type(value["emergency_stop"]) is not bool
        or type(value["schedule_id"]) is not str or not 1 <= len(value["schedule_id"]) <= 128
        or type(value["manifest_version"]) is not int or value["manifest_version"] < 1
        or type(value["clock_event_count"]) is not int or value["clock_event_count"] < 0
        or type(value["running_tasks"]) is not list or len(value["running_tasks"]) > 32
        or value["events"] != []
    ):
        raise ValueError
    for task in value["running_tasks"]:
        if type(task) is not dict or set(task) != {
            "task_key", "scheduled_for", "status", "clock_lower", "clock_upper",
            "clock_origin", "finished_at",
        }:
            raise ValueError
        if type(task["task_key"]) is not str or task["status"] != "RUNNING":
            raise ValueError
        _instant(task["scheduled_for"])
    return json.loads(json.dumps(value, ensure_ascii=True, sort_keys=True))


def _validate_calendar(value: object, *, optional: bool = False) -> dict[str, Any] | None:
    if value is None and optional:
        return None
    fields = {
        "schema", "market", "calendar_id", "source", "source_grade",
        "cache_sha256", "content_version", "coverage_start", "coverage_end",
        "configured_calendar_digest", "configured_days_match", "cache_stable",
    }
    if type(value) is not dict or set(value) != fields:
        raise ValueError
    first, last = _date(value["coverage_start"]), _date(value["coverage_end"])
    if (
        value.get("schema") != "AQN-TRADING-CALENDAR/1"
        or value.get("market") != "CN"
        or type(value.get("calendar_id")) is not str
        or value.get("source") != SOURCE_AKSHARE_SINA
        or value.get("source_grade") != GRADE_SOURCE_VERIFIED
        or not _digest(value.get("cache_sha256"))
        or not _digest(value.get("content_version"))
        or not _digest(value.get("configured_calendar_digest"))
        or value.get("configured_days_match") is not True
        or value.get("cache_stable") is not True
        or first > last
    ):
        raise ValueError
    return json.loads(json.dumps(value, ensure_ascii=True, sort_keys=True))


def _validate_schedule(value: object, *, optional: bool = False) -> dict[str, Any] | None:
    if value is None and optional:
        return None
    fields = {"schedule_id", "version", "calendar_id", "trading_days", "run_times", "max_lateness_seconds"}
    if type(value) is not dict or set(value) != fields:
        raise ValueError
    days, run_times = value["trading_days"], value["run_times"]
    if (
        type(value["schedule_id"]) is not str or not 1 <= len(value["schedule_id"]) <= 128
        or type(value["version"]) is not int or value["version"] < 1
        or type(value["calendar_id"]) is not str or not 1 <= len(value["calendar_id"]) <= 128
        or type(days) not in {list, tuple} or not days or len(days) > 3660
        or type(run_times) not in {list, tuple} or not run_times or len(run_times) > 1440
        or type(value["max_lateness_seconds"]) is not int
        or not 0 <= value["max_lateness_seconds"] <= 86400
    ):
        raise ValueError
    normalized_days = [_date(day).isoformat() for day in days]
    if normalized_days != sorted(set(normalized_days)):
        raise ValueError
    for item in run_times:
        if type(item) is not str or time.fromisoformat(item).isoformat() != item:
            raise ValueError
    return {
        "schedule_id": value["schedule_id"], "version": value["version"],
        "calendar_id": value["calendar_id"],
        "trading_days": normalized_days, "run_times": list(run_times),
        "max_lateness_seconds": value["max_lateness_seconds"],
    }


def _validate_segment(value: object) -> dict[str, Any]:
    fields = {
        "schema", "cursor_start", "cursor_end", "event_count", "range_digest",
        "clock_event_count", "clock_max_gap_seconds", "clock_regression", "controls",
        "task_events", "schedule_versions", "plan_states", "emergency_stop_seen",
        "running_tasks", "current_plan_state", "current_emergency_stop",
        "strategy_switch_seen", "current_schedule",
    }
    if type(value) is not dict or set(value) != fields:
        raise ValueError
    start = _cursor(value["cursor_start"])
    end = _cursor(value["cursor_end"])
    numeric = (int, float)
    if (
        value["schema"] != SCHEDULER_SEGMENT_SCHEMA
        or end["seq"] < start["seq"]
        or type(value["event_count"]) is not int or value["event_count"] != end["seq"] - start["seq"]
        or not _digest(value["range_digest"])
        or type(value["clock_event_count"]) is not int or value["clock_event_count"] < 0
        or type(value["clock_max_gap_seconds"]) not in numeric
        or value["clock_max_gap_seconds"] < 0
        or type(value["clock_regression"]) is not bool
        or type(value["controls"]) is not list or len(value["controls"]) > 64
        or type(value["task_events"]) is not list or len(value["task_events"]) > 32
        or type(value["schedule_versions"]) is not list or len(value["schedule_versions"]) > 32
        or type(value["plan_states"]) is not list
        or any(state not in _PLAN_STATES for state in value["plan_states"])
        or type(value["emergency_stop_seen"]) is not bool
        or type(value["strategy_switch_seen"]) is not bool
        or type(value["running_tasks"]) is not list or len(value["running_tasks"]) > 32
        or value["current_plan_state"] not in _PLAN_STATES
        or type(value["current_emergency_stop"]) is not bool
    ):
        raise ValueError
    _validate_schedule(value["current_schedule"])
    for control in value["controls"]:
        if type(control) is not dict or set(control) != {"seq", "action", "clock_lower", "clock_upper"}:
            raise ValueError
        if type(control["seq"]) is not int or control["seq"] < 1 or control["action"] not in {"ACTIVATE", "PAUSE", "STOP"}:
            raise ValueError
        for field in ("clock_lower", "clock_upper"):
            if control[field] is not None:
                _instant(control[field])
    for event in value["task_events"]:
        fields = {
            "seq", "kind", "task_key", "scheduled_for", "status", "clock_lower",
            "clock_upper", "clock_origin", "finished_at",
        }
        if type(event) is not dict or set(event) != fields:
            raise ValueError
        if (
            type(event["seq"]) is not int or event["seq"] < 1
            or type(event["kind"]) is not str
            or type(event["task_key"]) is not str
            or event["status"] not in _TASK_STATES
        ):
            raise ValueError
        _instant(event["scheduled_for"])
        for field in ("clock_lower", "clock_upper", "finished_at"):
            if event[field] is not None:
                _instant(event[field])
    for version in value["schedule_versions"]:
        if type(version) is not dict or set(version) != {"schedule_id", "manifest_version"}:
            raise ValueError
        if type(version["schedule_id"]) is not str or type(version["manifest_version"]) is not int:
            raise ValueError
    for task in value["running_tasks"]:
        _validate_scheduler({
            "cursor_before": None,
            "cursor_after": {"seq": 0, "digest": "GENESIS"},
            "has_more": False, "evidence_truncated": False,
            "plan_state": "ACTIVE", "emergency_stop": False,
            "schedule_id": "bounded", "manifest_version": 1,
            "clock_event_count": 0, "running_tasks": [task], "events": [],
        })
    return json.loads(json.dumps(value, ensure_ascii=True, sort_keys=True))


def validate_observation_event(value: object) -> dict[str, Any]:
    """Validate one sparse App boundary event before it enters Session."""
    fields = {
        "schema", "observation_rule", "event_id", "process_id", "event_type",
        "reference_day", "clock", "scheduler", "calendar", "schedule", "summary",
        "reason_codes",
    }
    if type(value) is not dict or set(value) != fields:
        raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    if value.get("schema") != EVENT_SCHEMA or value.get("observation_rule") != RULE_SCHEMA:
        raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    for name in ("event_id", "process_id"):
        try:
            raw = value.get(name)
            if type(raw) is not str or str(UUID(raw)) != raw:
                raise ValueError
        except (ValueError, TypeError, AttributeError) as exc:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID") from exc
    event_type = value.get("event_type")
    if event_type not in _EVENT_TYPES:
        raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    reference_day = value.get("reference_day")
    if reference_day is not None:
        try:
            _date(reference_day)
        except (ValueError, TypeError) as exc:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID") from exc
    if event_type in {"DAY_START", "DAY_END"} and reference_day is None:
        raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    clock = _clock_interval(value.get("clock"), optional=event_type == "PROCESS_END")
    scheduler = _validate_scheduler(value.get("scheduler"), optional=event_type == "PROCESS_END")
    calendar = _validate_calendar(value.get("calendar"), optional=event_type == "PROCESS_END")
    schedule = _validate_schedule(value.get("schedule"), optional=event_type == "PROCESS_END")
    summary = value.get("summary")
    if event_type == "DAY_START":
        if summary is not None:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    elif event_type == "DAY_END":
        summary_fields = {
            "schema", "start_event_id", "sample_count", "first_clock", "last_clock",
            "actual_max_gap_seconds", "scheduler_segment",
        }
        if type(summary) is not dict or set(summary) != summary_fields:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
        if (
            summary.get("schema") != DAY_SUMMARY_SCHEMA
            or type(summary.get("start_event_id")) is not str
            or type(summary.get("sample_count")) is not int or summary["sample_count"] < 2
            or type(summary.get("actual_max_gap_seconds")) not in {int, float}
            or summary["actual_max_gap_seconds"] < 0
        ):
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
        try:
            str(UUID(summary["start_event_id"]))
            first_clock = _clock_interval(summary["first_clock"])
            last_clock = _clock_interval(summary["last_clock"])
            segment = _validate_segment(summary["scheduler_segment"])
        except (ValueError, TypeError, KeyError) as exc:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID") from exc
        if first_clock is None or last_clock is None or segment is None:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    else:
        if summary is not None or scheduler is not None or calendar is not None or schedule is not None:
            raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    reasons = value.get("reason_codes")
    if type(reasons) is not list or len(reasons) > 32 or any(
        type(code) is not str or _CODE.fullmatch(code) is None for code in reasons
    ):
        raise ValueError("NATURAL_OBSERVATION_EVENT_INVALID")
    result = dict(value)
    result["clock"] = clock
    result["scheduler"] = scheduler
    result["calendar"] = calendar
    result["schedule"] = schedule
    return json.loads(json.dumps(result, ensure_ascii=True, sort_keys=True, allow_nan=False))


def _binding_matches(binding: Mapping[str, Any], identity: Mapping[str, Any], candidate: Mapping[str, Any]) -> bool:
    return (
        binding.get("account_id") == identity.get("account_id")
        and binding.get("session_id") == identity.get("session_id")
        and binding.get("profile_binding") == identity.get("profile_binding")
        and binding.get("origin_profile_binding") == identity.get("profile_binding")
        and binding.get("candidate_fingerprint") == candidate.get("candidate_fingerprint_sha256")
        and binding.get("installation_instance_fingerprint")
        == candidate.get("installation_instance_fingerprint_sha256")
        and all(binding.get(name) == identity.get(name) for name in (
            "configuration_digest", "assembly_digest", "strategy_digest",
            "risk_digest", "calendar_digest", "model_digest",
        ))
    )


def _scheduled_window(day: date, schedule: Mapping[str, Any]) -> tuple[datetime, datetime]:
    schedule = _validate_schedule(dict(schedule))
    start = datetime.combine(day, time.fromisoformat(MARKET_SESSIONS[0][0]), SHANGHAI)
    market_end = datetime.combine(day, time.fromisoformat(MARKET_SESSIONS[-1][1]), SHANGHAI)
    last_run = max(time.fromisoformat(item) for item in schedule["run_times"])
    configured_end = datetime.combine(day, last_run, SHANGHAI) + timedelta(
        seconds=schedule["max_lateness_seconds"],
    )
    return start, max(market_end, configured_end)


def _same_calendar(left: Mapping[str, Any] | None, right: Mapping[str, Any] | None) -> bool:
    return (
        isinstance(left, Mapping) and isinstance(right, Mapping)
        and all(left.get(name) == right.get(name) for name in (
            "calendar_id", "source", "source_grade", "cache_sha256", "content_version",
            "configured_calendar_digest", "configured_days_match", "cache_stable",
        ))
    )


def _report(
    *, status: str, reasons: Sequence[str], identity_context: Mapping[str, Any] | None,
    candidate_identity: Mapping[str, Any] | None,
    calendar_snapshot: Mapping[str, Any] | None,
    days: Sequence[Mapping[str, Any]], complete_count: int = 0,
    evidence_truncated: bool = False,
    technical_acceptance: str = "NOT_ESTABLISHED",
    formal_acceptance_window: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    identity_sha = None
    if isinstance(identity_context, Mapping):
        try:
            identity_sha = canonical_sha256(dict(identity_context))
        except (TypeError, ValueError):
            pass
    return {
        "schema": REPORT_SCHEMA,
        "status": status,
        "rule": observation_rule(),
        "identity_context_sha256": identity_sha,
        "candidate": {
            "status": candidate_identity.get("status"),
            "candidate_fingerprint_sha256": candidate_identity.get("candidate_fingerprint_sha256"),
            "installation_instance_fingerprint_sha256": candidate_identity.get(
                "installation_instance_fingerprint_sha256"
            ),
        } if isinstance(candidate_identity, Mapping) else None,
        "calendar_source": {
            name: calendar_snapshot.get(name) for name in (
                "calendar_id", "source", "source_grade", "cache_sha256",
                "coverage_start", "coverage_end", "content_version",
            )
        } if isinstance(calendar_snapshot, Mapping) else None,
        "observation_days": list(days),
        "evidence_truncated": evidence_truncated,
        "complete_natural_trading_days": complete_count,
        "required_natural_trading_days": REQUIRED_NATURAL_TRADING_DAYS,
        "technical_acceptance": technical_acceptance,
        "formal_acceptance_window": dict(formal_acceptance_window or {
            "status": "NOT_ESTABLISHED", "eligible_days": "NOT_ESTABLISHED",
            "required_days": REQUIRED_NATURAL_TRADING_DAYS, "days": [],
        }),
        "user_acceptance": "NOT_ESTABLISHED",
        "reasons": sorted(set(reasons)),
    }


def reduce_natural_observation(
    records: Sequence[Mapping[str, Any]], *,
    identity_context: Mapping[str, Any] | None,
    candidate_identity: Mapping[str, Any] | None,
    calendar_snapshot: Mapping[str, Any] | None,
    schedule: Mapping[str, Any] | None,
    records_error: bool = False,
    records_truncated: bool = False,
    market_sessions: Sequence[Mapping[str, str]] | None = None,
    technical_review: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Cold-reduce sparse Session boundaries; no incomplete process can infer a day."""
    reasons: list[str] = []
    if records_error:
        reasons.append("SESSION_OBSERVATION_EVIDENCE_UNAVAILABLE")
    identity_ok = (
        isinstance(identity_context, Mapping)
        and identity_context.get("schema") == "AQN-PAPER-USER-UAT-IDENTITY/1"
        and all(_digest(identity_context.get(name)) for name in (
            "profile_binding", "configuration_digest", "assembly_digest", "strategy_digest",
            "risk_digest", "calendar_digest", "model_digest",
        ))
        and type(identity_context.get("account_id")) is str
        and type(identity_context.get("session_id")) is str
    )
    candidate_ok = (
        isinstance(candidate_identity, Mapping)
        and candidate_identity.get("status") == "IDENTITY_VERIFIED_ONLY"
        and _digest(candidate_identity.get("candidate_fingerprint_sha256"))
        and _digest(candidate_identity.get("installation_instance_fingerprint_sha256"))
    )
    calendar_ok = (
        isinstance(calendar_snapshot, Mapping)
        and calendar_snapshot.get("status") == "CACHED"
        and calendar_snapshot.get("market") == "CN"
        and calendar_snapshot.get("source") == SOURCE_AKSHARE_SINA
        and calendar_snapshot.get("source_grade") == GRADE_SOURCE_VERIFIED
        and _digest(calendar_snapshot.get("cache_sha256"))
        and _digest(calendar_snapshot.get("content_version"))
        and type(calendar_snapshot.get("days")) in {list, tuple}
        and type(calendar_snapshot.get("calendar_id")) is str
        and type(calendar_snapshot.get("coverage_start")) is str
        and type(calendar_snapshot.get("coverage_end")) is str
    )
    try:
        current_schedule = _validate_schedule(dict(schedule)) if isinstance(schedule, Mapping) else None
    except (ValueError, TypeError):
        current_schedule = None
    review_upper = None
    review_valid = False
    if technical_review is not None:
        try:
            review_time = technical_review.get("time_evidence")
            if (technical_review.get("source") != "REVIEWER_ATTESTED"
                    or technical_review.get("conclusion") != "POSITIVE_REVIEWER_ATTESTED"
                    or not _digest(technical_review.get("record_sha256"))
                    or type(review_time) is not dict
                    or review_time.get("schema") != "AQN-PAPER-USER-UAT-TIME/1"
                    or type(review_time.get("clock_origin")) is not str
                    or not review_time["clock_origin"]):
                raise ValueError
            review_lower = _instant(review_time.get("lower"))
            review_upper = _instant(review_time.get("upper"))
            if review_lower > review_upper:
                raise ValueError
            review_valid = True
        except (ValueError, TypeError, KeyError):
            review_upper = None
    if not identity_ok:
        reasons.append("IDENTITY_NOT_READY")
    if not candidate_ok:
        reasons.append("INSTALLED_CANDIDATE_NOT_VERIFIED")
    if not calendar_ok:
        reasons.append("SOURCE_VERIFIED_CALENDAR_NOT_READY")
    if current_schedule is None:
        reasons.append("SCHEDULE_NOT_READY")
    if reasons:
        return _report(
            status="NOT_READY", reasons=reasons, identity_context=identity_context,
            candidate_identity=candidate_identity, calendar_snapshot=calendar_snapshot,
            days=[],
        )

    technical_acceptance = "REVIEWER_ATTESTED" if review_valid else "NOT_ESTABLISHED"

    configured_days = tuple(current_schedule["trading_days"])
    cache_days = tuple(calendar_snapshot["days"])
    if (
        current_schedule.get("calendar_id") != calendar_snapshot.get("calendar_id")
        or
        calendar_snapshot.get("configured_calendar_digest") != identity_context.get("calendar_digest")
        or any(day not in cache_days for day in configured_days)
        or tuple(sorted(set(configured_days))) != configured_days
    ):
        reasons.append("CONFIGURED_CALENDAR_NOT_MATCHED_TO_SOURCE_CACHE")
    if market_sessions is not None and tuple(
        (row.get("start"), row.get("end")) for row in market_sessions
    ) != MARKET_SESSIONS:
        reasons.append("MARKET_SESSION_CONTRACT_UNSUPPORTED")
    if reasons:
        return _report(
            status="NOT_READY", reasons=reasons, identity_context=identity_context,
            candidate_identity=candidate_identity, calendar_snapshot=calendar_snapshot,
            days=[], technical_acceptance=technical_acceptance,
        )

    normalized: list[dict[str, Any]] = []
    mismatch_days: dict[str, set[str]] = {}
    invalid = False
    for row in records:
        if (
            type(row) is not dict or type(row.get("binding")) is not dict
            or type(row.get("sequence")) is not int or row["sequence"] < 1
        ):
            invalid = True
            continue
        try:
            event = validate_observation_event(row.get("report"))
        except ValueError:
            invalid = True
            continue
        binding = row["binding"]
        mismatch = set()
        if binding.get("candidate_fingerprint") != candidate_identity.get("candidate_fingerprint_sha256"):
            mismatch.add("INSTALLED_CANDIDATE_CHANGED")
        if binding.get("installation_instance_fingerprint") != candidate_identity.get("installation_instance_fingerprint_sha256"):
            mismatch.add("INSTALLATION_INSTANCE_CHANGED")
        if any(binding.get(name) != identity_context.get(name) for name in (
            "configuration_digest", "assembly_digest", "strategy_digest", "risk_digest",
            "calendar_digest", "model_digest", "profile_binding", "account_id", "session_id",
        )):
            mismatch.add("OBSERVATION_IDENTITY_CHANGED")
        day = event.get("reference_day")
        if mismatch:
            if day is not None:
                mismatch_days.setdefault(day, set()).update(mismatch)
            continue
        if not _binding_matches(binding, identity_context, candidate_identity):
            invalid = True
            continue
        normalized.append({
            "sequence": row["sequence"], "binding": binding, "report": event,
        })
    normalized.sort(key=lambda item: item["sequence"])
    if invalid:
        reasons.append("SESSION_OBSERVATION_EVIDENCE_INVALID")

    starts: dict[str, list[dict[str, Any]]] = {}
    ends: dict[str, list[dict[str, Any]]] = {}
    days_with_records = set(mismatch_days)
    for row in normalized:
        event = row["report"]
        day = event.get("reference_day")
        if day is None:
            continue
        days_with_records.add(day)
        if event["event_type"] == "DAY_START":
            starts.setdefault(day, []).append(row)
        elif event["event_type"] == "DAY_END":
            ends.setdefault(day, []).append(row)

    latest_seen = max(days_with_records) if days_with_records else None
    eligible = [day for day in configured_days if latest_seen is not None and day <= latest_seen]
    required_days = eligible[-REQUIRED_NATURAL_TRADING_DAYS:]
    formal_candidates = []
    if review_valid and review_upper is not None and latest_seen is not None:
        for day_text in configured_days:
            if day_text > latest_seen:
                break
            try:
                window_start, _window_end = _scheduled_window(_date(day_text), current_schedule)
            except (ValueError, TypeError):
                continue
            if window_start > review_upper:
                formal_candidates.append(day_text)
    formal_required_days = formal_candidates[-REQUIRED_NATURAL_TRADING_DAYS:]
    selected_days = sorted(
        set(required_days) | days_with_records | set(formal_required_days)
    )[-MAX_REPORT_DAY_ROWS:]
    day_results = []
    for day_text in selected_days:
        day_reasons = set(mismatch_days.get(day_text, set()))
        start_rows, end_rows = starts.get(day_text, []), ends.get(day_text, [])
        if len(start_rows) != 1:
            day_reasons.add("OBSERVATION_START_MISSING_OR_DUPLICATED")
        if len(end_rows) != 1:
            day_reasons.add("DAY_END_MISSING_OR_DUPLICATED")
        if len(start_rows) != 1 or len(end_rows) != 1:
            day_results.append(_empty_day_result(day_text, day_reasons))
            continue

        start_row, end_row = start_rows[0], end_rows[0]
        start_event, end_event = start_row["report"], end_row["report"]
        summary = end_event["summary"]
        segment = summary["scheduler_segment"]
        if start_event["process_id"] != end_event["process_id"]:
            day_reasons.add("PROCESS_RESTART_OR_IDENTITY_CHANGE_DURING_DAY")
        if start_row["binding"] != end_row["binding"]:
            day_reasons.add("OBSERVATION_IDENTITY_CHANGED")
        if summary["start_event_id"] != start_event["event_id"]:
            day_reasons.add("OBSERVATION_START_LINK_INVALID")
        start_schedule, end_schedule = start_event["schedule"], end_event["schedule"]
        if start_schedule != end_schedule:
            day_reasons.add("SCHEDULE_MANIFEST_CHANGED")
        day = _date(day_text)
        try:
            window_start, planned_end = _scheduled_window(day, start_schedule)
        except (ValueError, TypeError):
            day_reasons.add("SCHEDULE_WINDOW_INVALID")
            window_start, planned_end = datetime.combine(day, time(9, 30), SHANGHAI), datetime.combine(day, time(15), SHANGHAI)
        if start_event["scheduler"]["cursor_after"] != segment["cursor_start"]:
            day_reasons.add("SCHEDULER_START_CURSOR_MISMATCH")
        if end_event["scheduler"]["cursor_after"] != segment["cursor_end"]:
            day_reasons.add("SCHEDULER_END_CURSOR_MISMATCH")
        if segment["event_count"] != segment["cursor_end"]["seq"] - segment["cursor_start"]["seq"]:
            day_reasons.add("SCHEDULER_SEGMENT_CURSOR_GAP")
        if segment["clock_event_count"] < 1:
            day_reasons.add("SCHEDULER_CLOCK_EVENT_NOT_LINKED")
        if segment["clock_regression"]:
            day_reasons.add("SCHEDULER_CLOCK_REGRESSION")
        if segment["clock_max_gap_seconds"] > MAX_OBSERVATION_GAP_SECONDS:
            day_reasons.add("SCHEDULER_OBSERVATION_GAP_OVER_MAXIMUM")
        if segment["current_plan_state"] != "ACTIVE" or segment["current_emergency_stop"] or segment["emergency_stop_seen"]:
            day_reasons.add("SCHEDULER_NOT_CONTINUOUSLY_ACTIVE")
        if segment["strategy_switch_seen"]:
            day_reasons.add("EFFECTIVE_STRATEGY_CHANGED_DURING_WINDOW")
        if start_event["scheduler"]["plan_state"] != "ACTIVE" or start_event["scheduler"]["emergency_stop"]:
            day_reasons.add("SCHEDULER_NOT_CONTINUOUSLY_ACTIVE")
        if any(state != "ACTIVE" for state in segment["plan_states"]):
            day_reasons.add("SCHEDULER_NOT_CONTINUOUSLY_ACTIVE")
        expected_version = {
            "schedule_id": start_schedule["schedule_id"],
            "manifest_version": start_schedule["version"],
        }
        if segment["schedule_versions"] and segment["schedule_versions"] != [expected_version]:
            day_reasons.add("SCHEDULE_MANIFEST_CHANGED")
        if not segment["schedule_versions"]:
            day_reasons.add("SCHEDULER_SCHEDULE_EVENT_NOT_LINKED")
        if any(control["action"] in {"ACTIVATE", "PAUSE", "STOP"} for control in segment["controls"]):
            day_reasons.add("SCHEDULER_PAUSED_OR_STOPPED_DURING_WINDOW")
        if segment["running_tasks"]:
            day_reasons.add("STARTED_TASK_NOT_TERMINAL")

        task_events: dict[str, dict[str, Any]] = {}
        for event in segment["task_events"]:
            try:
                if _instant(event["scheduled_for"]).date() == day:
                    task_events[event["task_key"]] = event
            except (ValueError, TypeError):
                day_reasons.add("SCHEDULER_TASK_EVENT_INVALID")
        task_states = []
        actual_end = planned_end
        for event in task_events.values():
            task_state = event.get("status")
            task_states.append(task_state)
            if task_state == "RUNNING":
                day_reasons.add("STARTED_TASK_NOT_TERMINAL")
            elif task_state == "INTERRUPTED":
                day_reasons.add("STARTED_TASK_INTERRUPTED_WITHOUT_TERMINAL_TIME")
            elif task_state in {"SUCCEEDED", "FAILED"}:
                terminal = event.get("finished_at") or event.get("clock_upper")
                if terminal is None:
                    day_reasons.add("STARTED_TASK_TERMINAL_TIME_MISSING")
                else:
                    actual_end = max(actual_end, _instant(terminal))

        try:
            first_clock = _clock_interval(summary["first_clock"])
            last_clock = _clock_interval(summary["last_clock"])
            if first_clock is None or last_clock is None:
                raise ValueError
            first_upper = _instant(first_clock["upper"])
            last_lower = _instant(last_clock["lower"])
            if first_upper > window_start:
                day_reasons.add("OBSERVATION_STARTED_AFTER_MARKET_OPEN")
            if last_lower < actual_end:
                day_reasons.add("OBSERVATION_ENDED_BEFORE_FINAL_DEADLINE")
            if _instant(start_event["clock"]["lower"]) > first_upper:
                day_reasons.add("OBSERVATION_START_CLOCK_LINK_INVALID")
            if _instant(end_event["clock"]["upper"]) < last_lower:
                day_reasons.add("OBSERVATION_END_CLOCK_LINK_INVALID")
            origins = {first_clock["origin"], last_clock["origin"], start_event["clock"]["origin"], end_event["clock"]["origin"]}
            if len(origins) != 1:
                day_reasons.add("TRUSTED_CLOCK_SOURCE_CHANGED_DURING_WINDOW")
        except (ValueError, TypeError, KeyError):
            day_reasons.add("TRUSTED_CLOCK_OBSERVATION_MISSING")
        if summary["sample_count"] < 2:
            day_reasons.add("INSUFFICIENT_OBSERVATION_SAMPLES")
        actual_max_gap = max(
            float(summary["actual_max_gap_seconds"]),
            float(segment["clock_max_gap_seconds"]),
        )
        if summary["actual_max_gap_seconds"] > MAX_OBSERVATION_GAP_SECONDS:
            day_reasons.add("OBSERVATION_GAP_OVER_MAXIMUM")
        if not _same_calendar(start_event.get("calendar"), end_event.get("calendar")):
            day_reasons.add("BOUND_SOURCE_CHANGED_DURING_WINDOW")
        if (
            start_schedule.get("calendar_id") != start_event.get("calendar", {}).get("calendar_id")
            or end_schedule.get("calendar_id") != end_event.get("calendar", {}).get("calendar_id")
        ):
            day_reasons.add("CONFIGURED_CALENDAR_NOT_MATCHED_TO_SOURCE_CACHE")
        if not _same_calendar(start_event.get("calendar"), calendar_snapshot):
            day_reasons.add("BOUND_SOURCE_CHANGED_DURING_WINDOW")
        if end_event.get("calendar", {}).get("coverage_start") > day_text or end_event.get("calendar", {}).get("coverage_end") < day_text:
            day_reasons.add("CALENDAR_COVERAGE_MISSING_FOR_DAY")
        day_reasons.update(start_event["reason_codes"])
        day_reasons.update(end_event["reason_codes"])
        day_results.append({
            "trading_day": day_text,
            "status": "COMPLETE" if not day_reasons else "INCOMPLETE",
            "reasons": sorted(day_reasons),
            "window_start": window_start.isoformat(),
            "window_end": actual_end.isoformat(),
            "sample_count": summary["sample_count"],
            "actual_max_gap_seconds": actual_max_gap,
            "started_task_terminal_states": sorted(str(item) for item in task_states),
            "session_sequence_start": start_row["sequence"],
            "session_sequence_end": end_row["sequence"],
            "scheduler_cursor_start": dict(segment["cursor_start"]),
            "scheduler_cursor_end": dict(segment["cursor_end"]),
        })

    complete_count = sum(row["status"] == "COMPLETE" for row in day_results)
    latest_five = [row for row in day_results if row["trading_day"] in required_days]
    status = (
        "COVERAGE_ESTABLISHED"
        if len(required_days) == REQUIRED_NATURAL_TRADING_DAYS
        and len(latest_five) == REQUIRED_NATURAL_TRADING_DAYS
        and all(row["status"] == "COMPLETE" for row in latest_five)
        and not reasons
        else "INCOMPLETE"
    )
    if not day_results:
        reasons.append("NO_BOUND_NATURAL_DAY_OBSERVATIONS")
    by_day = {row["trading_day"]: row for row in day_results}
    formal_rows = [
        by_day.get(day) or _empty_day_result(
            day, ("OBSERVATION_START_MISSING_OR_DUPLICATED", "DAY_END_MISSING_OR_DUPLICATED")
        )
        for day in formal_required_days
    ]
    formal_complete = sum(row["status"] == "COMPLETE" for row in formal_rows)
    if not review_valid:
        formal_window = {
            "status": "NOT_ESTABLISHED", "eligible_days": "NOT_ESTABLISHED",
            "required_days": REQUIRED_NATURAL_TRADING_DAYS, "days": [],
        }
    else:
        formal_window = {
            "status": (
                "COVERAGE_ESTABLISHED"
                if len(formal_rows) == REQUIRED_NATURAL_TRADING_DAYS
                and formal_complete == REQUIRED_NATURAL_TRADING_DAYS
                else "INCOMPLETE" if formal_candidates else "NOT_STARTED"
            ),
            "eligible_days": formal_complete,
            "required_days": REQUIRED_NATURAL_TRADING_DAYS,
            "days": [
                {
                    "trading_day": row["trading_day"], "status": row["status"],
                    "reasons": list(row["reasons"]),
                    "day_sha256": canonical_sha256(dict(row)),
                }
                for row in formal_rows
            ],
        }
    return _report(
        status=status, reasons=reasons, identity_context=identity_context,
        candidate_identity=candidate_identity, calendar_snapshot=calendar_snapshot,
        days=day_results, complete_count=complete_count,
        evidence_truncated=records_truncated,
        technical_acceptance=technical_acceptance,
        formal_acceptance_window=formal_window,
    )


def _empty_day_result(day: str, reasons: Sequence[str]) -> dict[str, Any]:
    return {
        "trading_day": day,
        "status": "INCOMPLETE",
        "reasons": sorted(set(reasons)),
        "window_start": None,
        "window_end": None,
        "sample_count": 0,
        "actual_max_gap_seconds": None,
        "started_task_terminal_states": [],
        "session_sequence_start": None,
        "session_sequence_end": None,
        "scheduler_cursor_start": None,
        "scheduler_cursor_end": None,
    }


__all__ = [
    "DAY_SUMMARY_SCHEMA", "EVENT_SCHEMA", "GRADE_SOURCE_VERIFIED", "MARKET_SESSIONS",
    "MAX_OBSERVATION_GAP_SECONDS", "RECORDS_SCHEMA", "REPORT_SCHEMA",
    "MAX_REPORT_DAY_ROWS",
    "REQUIRED_NATURAL_TRADING_DAYS", "RULE_SCHEMA", "SAMPLE_TARGET_SECONDS",
    "SCHEDULER_SEGMENT_SCHEMA", "SOURCE_AKSHARE_SINA", "canonical_sha256",
    "observation_rule", "reduce_natural_observation", "validate_observation_event",
]
