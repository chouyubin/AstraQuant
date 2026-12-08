"""Isolated identity and natural-observation owner boundaries."""
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

import aq_next.paper_application as application_module
import aq_next.paper_runtime_resources as resources_module
from aq_next.account_catalog import AccountCatalog
from aq_next.paper_account_assembly import assemble_account_siblings
from aq_next.paper_account_config import save_account_configuration
from aq_next.paper_bootstrap import create_bootstrap_application
from aq_next.paper_profile import calendar_binding_digest
from aq_next.paper_session import PaperSessionStore
from aq_next.research.team_binding import MODEL_ROLE_IDS
from test_daily_account_config import request
from test_paper_account_config_v4 import _controlled_model_binding
import _lease_support

from aq_next.paper_natural_observation import (
    EVENT_SCHEMA,
    RULE_SCHEMA,
    reduce_natural_observation,
)


def test_shared_uat_identity_reads_original_config7_schedule_and_assembly(tmp_path, monkeypatch):
    original_open = application_module.open_assembled_paper_application

    def static_open(*, calendar_source_owner=None, **kwargs):
        kwargs["auto_tick"] = False
        kwargs["calendar_source_owner"] = calendar_source_owner
        return original_open(**kwargs)

    monkeypatch.setattr(application_module, "open_assembled_paper_application", static_open)
    catalog = AccountCatalog(tmp_path / "identity-catalog")
    created = catalog.create_account(
        name="CONTROLLED identity CONFIG7", initial_cash="100000.00",
        command_key="identity-config7-create",
    )
    profile = catalog.profile_path(created["account_id"])
    assert profile.resolve().is_relative_to(tmp_path.resolve())
    lease = _lease_support.open_for(profile)
    bootstrap = None
    try:
        route, _ = _controlled_model_binding(profile, profile_lease=lease)
        routes = [
            {"role_id": role, "primary": deepcopy(route), "fallbacks": []}
            for role in MODEL_ROLE_IDS
        ]
        configuration = request(created["account_id"], routes=routes)
        configuration["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["schedule"]["calendar_id"] = "CN-EXCHANGE-SSE"
        configuration["calendar_digest"] = calendar_binding_digest(
            "CN-EXCHANGE-SSE", tuple(configuration["schedule"]["trading_days"]),
        )
        body = save_account_configuration(
            profile, profile_lease=lease, command_key="identity-config7-save",
            configuration=configuration,
        )
        assert body["schema"] == "AQN-PAPER-ACCOUNT-CONFIG/7"
        assert "trading_days" not in body
        assert body["schedule"]["trading_days"]
        assembly = assemble_account_siblings(
            profile, lease, command_key="identity-config7-assemble",
        )
        assert assembly["configuration_digest"] == body["digest"]

        def unavailable_clock(**_kwargs):
            raise resources_module.PaperRuntimeResourceError("PAPER_CLOCK_NOT_READY")

        monkeypatch.setattr(resources_module, "WindowsNtpClock", unavailable_clock)
        monkeypatch.setattr(resources_module, "_paper_provider_factories", lambda *_a, **_k: ())
        monkeypatch.setattr(
            resources_module, "_verify_model_inference",
            lambda *_a, **_k: pytest.fail("identity read must not invoke a model"),
        )
        monkeypatch.setattr(
            resources_module.ObservedPaperMarketData, "probe",
            lambda *_a, **_k: pytest.fail("identity read must not invoke a data provider"),
        )
        bootstrap = create_bootstrap_application(profile, lease)
        bootstrap.open_paper_application(command_key="identity-config7-open")

        from aq_next.data.trading_calendar import TradingCalendarProducer

        application = bootstrap.paper_application
        calendar_owner = bootstrap._config6_calendar_producer
        assert type(calendar_owner) is TradingCalendarProducer
        assert application._calendar_source_owner is calendar_owner
        assert calendar_owner._profile_lease is lease
        assert lease.assert_store_path(calendar_owner.cache_path) == lease.assert_store_path(
            profile / "trading-calendar.json"
        )

        identity = application_module.paper_user_uat_identity_context(
            application,
        )
        assert set(identity) == {
            "schema", "account_id", "session_id", "profile_binding",
            "configuration_digest", "assembly_digest", "strategy_digest",
            "risk_digest", "calendar_digest", "model_digest",
        }
        assert identity["schema"] == "AQN-PAPER-USER-UAT-IDENTITY/1"
        assert identity["account_id"] == created["account_id"]
        assert identity["configuration_digest"] == body["digest"]
        assert identity["assembly_digest"] == assembly["digest"]
        assert identity["calendar_digest"] == body["calendar_digest"]
        assert all(
            len(identity[name]) == 64
            for name in (
                "profile_binding", "configuration_digest", "assembly_digest",
                "strategy_digest", "risk_digest", "calendar_digest", "model_digest",
            )
        )
        session = application._runtime._session_store
        head_before_get = session.read_natural_observation_records()["integrity"]["head"]
        view = application.inspect_natural_day_observation()
        head_after_get = session.read_natural_observation_records()["integrity"]["head"]
        assert view["status"] == "NOT_READY"
        assert view["technical_acceptance"] == "NOT_ESTABLISHED"
        assert head_after_get == head_before_get

        candidate = {
            "status": "IDENTITY_VERIFIED_ONLY",
            "candidate_fingerprint_sha256": "a" * 64,
            "installation_instance_fingerprint_sha256": "b" * 64,
        }
        schedule_facts = application._scheduler.observation_facts(cursor=None)
        schedule = schedule_facts["schedule"]
        day = schedule["trading_days"][0]
        application._natural_observation_candidate_owner = lambda **_kwargs: candidate
        application._natural_observation_calendar_snapshot = lambda _identity: {
            "status": "CACHED",
            "schema": "AQN-TRADING-CALENDAR/1",
            "market": "CN",
            "calendar_id": schedule["calendar_id"],
            "source": "akshare-tool-trade-date-hist-sina",
            "source_grade": "SOURCE_VERIFIED",
            "cache_sha256": "c" * 64,
            "content_version": "d" * 64,
            "coverage_start": day,
            "coverage_end": schedule["trading_days"][-1],
            "configured_calendar_digest": identity["calendar_digest"],
            "configured_days_match": True,
            "cache_stable": True,
            "days": list(schedule["trading_days"]),
        }
        reading = SimpleNamespace(
            origin="controlled-clock-fixture",
            lower=datetime.fromisoformat(f"{day}T09:29:00+08:00"),
            upper=datetime.fromisoformat(f"{day}T09:29:01+08:00"),
        )
        assert application._start_natural_observation_day(reading, day) is True
        assert application._natural_observation_day == day
        assert session.read_natural_observation_records()["records"][-1]["report"]["event_type"] == "DAY_START"
        head_before_incomplete_get = session.read_natural_observation_records()["integrity"]["head"]
        incomplete = application.inspect_natural_day_observation()
        head_after_incomplete_get = session.read_natural_observation_records()["integrity"]["head"]
        assert incomplete["status"] == "INCOMPLETE"
        assert incomplete["complete_natural_trading_days"] == 0
        assert head_after_incomplete_get == head_before_incomplete_get

        application._natural_observation_clock_trusted = True
        application._natural_observation_last_sample_monotonic = 100.0
        application._natural_observation_day_last_monotonic = 100.0
        head_before_clock_samples = session.read_natural_observation_records()["integrity"]["head"]
        with monkeypatch.context() as patcher:
            patcher.setattr(application_module, "monotonic", lambda: 300.0)
            application._record_natural_observation_due(SimpleNamespace(
                origin="controlled-clock-fixture",
                lower=datetime.fromisoformat(f"{day}T09:30:00+08:00"),
                upper=datetime.fromisoformat(f"{day}T09:30:01+08:00"),
            ))
        assert "OBSERVATION_GAP_OVER_MAXIMUM" in application._natural_observation_day_reasons
        assert application._natural_observation_actual_max_gap_seconds >= 200.0
        with monkeypatch.context() as patcher:
            patcher.setattr(application_module, "monotonic", lambda: 360.0)
            application._record_natural_observation_due(SimpleNamespace(
                origin="controlled-clock-fixture",
                lower=datetime.fromisoformat(f"{day}T09:30:00+08:00"),
                upper=datetime.fromisoformat(f"{day}T09:30:01+08:00"),
            ))
        assert "TRUSTED_CLOCK_NONADVANCING_OR_SOURCE_CHANGE" in application._natural_observation_day_reasons
        assert session.read_natural_observation_records()["integrity"]["head"] == head_before_clock_samples
        cursor_start = application._natural_observation_scheduler_cursor
        cursor_end = {"seq": cursor_start["seq"] + 3, "digest": "e" * 64}
        scheduler_segment = {
            "schema": "AQN-PAPER-SCHEDULER-OBSERVATION-SEGMENT/1",
            "cursor_start": dict(cursor_start),
            "cursor_end": cursor_end,
            "event_count": 3,
            "range_digest": "f" * 64,
            "clock_event_count": 2,
            "clock_max_gap_seconds": 61.0,
            "clock_regression": False,
            "controls": [],
            "task_events": [],
            "schedule_versions": [{
                "schedule_id": schedule["schedule_id"],
                "manifest_version": schedule["version"],
            }],
            "plan_states": ["ACTIVE"],
            "emergency_stop_seen": False,
            "strategy_switch_seen": False,
            "running_tasks": [],
            "current_plan_state": "ACTIVE",
            "current_emergency_stop": False,
            "current_schedule": application._natural_observation_schedule,
        }
        application._scheduler.observation_segment = lambda **_kwargs: scheduler_segment
        end_reading = SimpleNamespace(
            origin="controlled-clock-fixture",
            lower=datetime.fromisoformat(f"{day}T16:02:00+08:00"),
            upper=datetime.fromisoformat(f"{day}T16:02:01+08:00"),
        )
        assert application._finish_natural_observation_day(end_reading) is True
        day_end_report = session.read_natural_observation_records()["records"][-1]["report"]
        assert day_end_report["event_type"] == "DAY_END"
        assert day_end_report["summary"]["actual_max_gap_seconds"] >= 200.0
        application._record_natural_observation_process_end()
        cold = PaperSessionStore.open(
            profile, profile_lease=lease, configuration_digest=body["digest"],
        )
        recovered = cold.read_natural_observation_records()
        assert recovered["integrity"]["session_chain"] == "VERIFIED"
        assert recovered["integrity"]["jobs_anchor"] == "VERIFIED"
        assert [row["report"]["event_type"] for row in recovered["records"][-3:]] == [
            "DAY_START", "DAY_END", "PROCESS_END",
        ]
    finally:
        if bootstrap is not None:
            bootstrap.close()
        _lease_support.clear()


def _synthetic_five_day_observation():
    days = [f"2030-01-{day:02d}" for day in range(7, 12)]
    from aq_next.paper_profile import calendar_binding_digest

    calendar_id = "CN-EXCHANGE-SSE"
    identity = {
        "schema": "AQN-PAPER-USER-UAT-IDENTITY/1",
        "account_id": "controlled-synthetic-account",
        "session_id": "controlled-synthetic-session",
        "profile_binding": "1" * 64,
        "configuration_digest": "2" * 64,
        "assembly_digest": "3" * 64,
        "strategy_digest": "4" * 64,
        "risk_digest": "5" * 64,
        "calendar_digest": calendar_binding_digest(calendar_id, tuple(days)),
        "model_digest": "6" * 64,
    }
    candidate = {
        "status": "IDENTITY_VERIFIED_ONLY",
        "candidate_fingerprint_sha256": "7" * 64,
        "installation_instance_fingerprint_sha256": "8" * 64,
    }
    schedule = {
        "schedule_id": "synthetic-paper-daily",
        "version": 1,
        "calendar_id": calendar_id,
        "trading_days": days,
        "run_times": ["16:00:00"],
        "max_lateness_seconds": 60,
    }
    calendar = {
        "status": "CACHED",
        "schema": "AQN-TRADING-CALENDAR/1",
        "market": "CN",
        "calendar_id": calendar_id,
        "source": "akshare-tool-trade-date-hist-sina",
        "source_grade": "SOURCE_VERIFIED",
        "cache_sha256": "9" * 64,
        "content_version": "a" * 64,
        "coverage_start": days[0],
        "coverage_end": days[-1],
        "configured_calendar_digest": identity["calendar_digest"],
        "configured_days_match": True,
        "cache_stable": True,
        "days": list(days),
    }
    calendar_event = {
        key: calendar[key] for key in (
            "schema", "market", "calendar_id", "source", "source_grade",
            "cache_sha256", "content_version", "coverage_start", "coverage_end",
            "configured_calendar_digest", "configured_days_match", "cache_stable",
        )
    }

    def clock(day, hh, mm, ss):
        value = f"{day}T{hh:02d}:{mm:02d}:{ss:02d}+08:00"
        return {
            "schema": "AQN-TRUSTED-CLOCK-INTERVAL/1",
            "origin": "controlled-clock-fixture",
            "lower": value,
            "upper": value,
        }

    process_id = str(uuid4())
    rows = []
    for index, day in enumerate(days):
        start_id = str(uuid4())
        start_cursor = {"seq": 100 + index * 10, "digest": "b" * 64}
        end_cursor = {"seq": start_cursor["seq"] + 3, "digest": "c" * 64}
        first = clock(day, 9, 29, 0)
        last = clock(day, 16, 2, 0)
        finished = f"{day}T16:01:30+08:00"
        task_key = f"synthetic-task-{index}"
        segment = {
            "schema": "AQN-PAPER-SCHEDULER-OBSERVATION-SEGMENT/1",
            "cursor_start": start_cursor,
            "cursor_end": end_cursor,
            "event_count": 3,
            "range_digest": "d" * 64,
            "clock_event_count": 3,
            "clock_max_gap_seconds": 61.0,
            "clock_regression": False,
            "controls": [],
            "task_events": [{
                "seq": start_cursor["seq"] + 2,
                "kind": "TASK_FINISHED",
                "task_key": task_key,
                "scheduled_for": f"{day}T16:00:00+08:00",
                "status": "SUCCEEDED",
                "clock_lower": finished,
                "clock_upper": finished,
                "clock_origin": "controlled-clock-fixture",
                "finished_at": finished,
            }],
            "schedule_versions": [{
                "schedule_id": schedule["schedule_id"], "manifest_version": 1,
            }],
            "plan_states": ["ACTIVE"],
            "emergency_stop_seen": False,
            "strategy_switch_seen": False,
            "running_tasks": [],
            "current_plan_state": "ACTIVE",
            "current_emergency_stop": False,
            "current_schedule": schedule,
        }
        start = {
            "schema": EVENT_SCHEMA,
            "observation_rule": RULE_SCHEMA,
            "event_id": start_id,
            "process_id": process_id,
            "event_type": "DAY_START",
            "reference_day": day,
            "clock": first,
            "scheduler": {
                "cursor_before": start_cursor,
                "cursor_after": start_cursor,
                "has_more": False,
                "evidence_truncated": False,
                "plan_state": "ACTIVE",
                "emergency_stop": False,
                "schedule_id": schedule["schedule_id"],
                "manifest_version": 1,
                "clock_event_count": 0,
                "running_tasks": [],
                "events": [],
            },
            "calendar": calendar_event,
            "schedule": schedule,
            "summary": None,
            "reason_codes": [],
        }
        end = {
            "schema": EVENT_SCHEMA,
            "observation_rule": RULE_SCHEMA,
            "event_id": str(uuid4()),
            "process_id": process_id,
            "event_type": "DAY_END",
            "reference_day": day,
            "clock": last,
            "scheduler": {
                "cursor_before": start_cursor,
                "cursor_after": end_cursor,
                "has_more": False,
                "evidence_truncated": False,
                "plan_state": "ACTIVE",
                "emergency_stop": False,
                "schedule_id": schedule["schedule_id"],
                "manifest_version": 1,
                "clock_event_count": 3,
                "running_tasks": [],
                "events": [],
            },
            "calendar": deepcopy(calendar_event),
            "schedule": deepcopy(schedule),
            "summary": {
                "schema": "AQN-PAPER-NATURAL-DAY-SUMMARY/1",
                "start_event_id": start_id,
                "sample_count": 401,
                "first_clock": first,
                "last_clock": last,
                "actual_max_gap_seconds": 61.0,
                "scheduler_segment": segment,
            },
            "reason_codes": [],
        }
        binding = {
            "account_id": identity["account_id"],
            "session_id": identity["session_id"],
            "profile_binding": identity["profile_binding"],
            "origin_profile_binding": identity["profile_binding"],
            "candidate_fingerprint": candidate["candidate_fingerprint_sha256"],
            "installation_instance_fingerprint": candidate[
                "installation_instance_fingerprint_sha256"
            ],
            **{key: identity[key] for key in (
                "configuration_digest", "assembly_digest", "strategy_digest",
                "risk_digest", "calendar_digest", "model_digest",
            )},
        }
        rows.extend((
            {"sequence": index * 2 + 1, "binding": deepcopy(binding), "report": start},
            {"sequence": index * 2 + 2, "binding": deepcopy(binding), "report": end},
        ))
    return rows, identity, candidate, calendar, schedule, days


def test_five_synthetic_natural_days_establish_coverage_only():
    records, identity, candidate, calendar, schedule, _days = _synthetic_five_day_observation()
    report = reduce_natural_observation(
        records,
        identity_context=identity,
        candidate_identity=candidate,
        calendar_snapshot=calendar,
        schedule=schedule,
    )
    assert report["status"] == "COVERAGE_ESTABLISHED"
    assert report["complete_natural_trading_days"] == 5
    assert all(day["status"] == "COMPLETE" for day in report["observation_days"])
    assert all(day["window_end"].endswith("16:01:30+08:00") for day in report["observation_days"])
    assert report["technical_acceptance"] == "NOT_ESTABLISHED"
    assert report["user_acceptance"] == "NOT_ESTABLISHED"


@pytest.mark.parametrize(
    ("boundary", "expected_reason"),
    [
        ("missing_end", "DAY_END_MISSING_OR_DUPLICATED"),
        ("missing_day", "OBSERVATION_START_MISSING_OR_DUPLICATED"),
        ("long_gap", "OBSERVATION_GAP_OVER_MAXIMUM"),
        ("paused", "SCHEDULER_PAUSED_OR_STOPPED_DURING_WINDOW"),
        ("running_task", "STARTED_TASK_NOT_TERMINAL"),
        ("restart", "PROCESS_RESTART_OR_IDENTITY_CHANGE_DURING_DAY"),
        ("identity_change", "OBSERVATION_IDENTITY_CHANGED"),
        ("candidate_change", "INSTALLED_CANDIDATE_CHANGED"),
        ("calendar_change", "BOUND_SOURCE_CHANGED_DURING_WINDOW"),
        ("strategy_change", "EFFECTIVE_STRATEGY_CHANGED_DURING_WINDOW"),
        ("night_only", "OBSERVATION_STARTED_AFTER_MARKET_OPEN"),
    ],
)
def test_natural_day_reducer_fails_closed_on_sparse_boundary_gaps(boundary, expected_reason):
    records, identity, candidate, calendar, schedule, days = _synthetic_five_day_observation()
    changed = deepcopy(records)
    target_day = days[-1]
    start_row = next(row for row in changed if row["report"].get("reference_day") == target_day and row["report"]["event_type"] == "DAY_START")
    end_row = next(row for row in changed if row["report"].get("reference_day") == target_day and row["report"]["event_type"] == "DAY_END")
    report_candidate = deepcopy(candidate)

    if boundary == "missing_end":
        changed.remove(end_row)
    elif boundary == "missing_day":
        target_day = days[-2]
        changed = [row for row in changed if row["report"].get("reference_day") != target_day]
    elif boundary == "long_gap":
        end_row["report"]["summary"]["actual_max_gap_seconds"] = 120.1
    elif boundary == "paused":
        segment = end_row["report"]["summary"]["scheduler_segment"]
        segment["controls"] = [{
            "seq": segment["cursor_start"]["seq"] + 1,
            "action": "PAUSE",
            "clock_lower": f"{target_day}T10:00:00+08:00",
            "clock_upper": f"{target_day}T10:00:01+08:00",
        }]
        segment["plan_states"] = ["ACTIVE", "PAUSED"]
    elif boundary == "running_task":
        segment = end_row["report"]["summary"]["scheduler_segment"]
        task = {
            "task_key": "unfinished-task",
            "scheduled_for": f"{target_day}T16:00:00+08:00",
            "status": "RUNNING",
            "clock_lower": None,
            "clock_upper": None,
            "clock_origin": None,
            "finished_at": None,
        }
        segment["running_tasks"] = [task]
        segment["task_events"][0]["status"] = "RUNNING"
        segment["task_events"][0]["clock_lower"] = None
        segment["task_events"][0]["clock_upper"] = None
        segment["task_events"][0]["finished_at"] = None
    elif boundary == "restart":
        end_row["report"]["process_id"] = str(uuid4())
    elif boundary == "identity_change":
        end_row["binding"]["strategy_digest"] = "f" * 64
    elif boundary == "candidate_change":
        report_candidate["candidate_fingerprint_sha256"] = "f" * 64
    elif boundary == "calendar_change":
        end_row["report"]["calendar"]["cache_sha256"] = "f" * 64
    elif boundary == "strategy_change":
        end_row["report"]["summary"]["scheduler_segment"]["strategy_switch_seen"] = True
    elif boundary == "night_only":
        start_clock = {
            "schema": "AQN-TRUSTED-CLOCK-INTERVAL/1",
            "origin": "controlled-clock-fixture",
            "lower": f"{target_day}T22:00:00+08:00",
            "upper": f"{target_day}T22:00:01+08:00",
        }
        end_clock = {
            "schema": "AQN-TRUSTED-CLOCK-INTERVAL/1",
            "origin": "controlled-clock-fixture",
            "lower": f"{target_day}T23:00:00+08:00",
            "upper": f"{target_day}T23:00:01+08:00",
        }
        start_row["report"]["clock"] = start_clock
        end_row["report"]["summary"]["first_clock"] = start_clock
        end_row["report"]["summary"]["last_clock"] = end_clock
        end_row["report"]["clock"] = end_clock

    report = reduce_natural_observation(
        changed,
        identity_context=identity,
        candidate_identity=report_candidate,
        calendar_snapshot=calendar,
        schedule=schedule,
    )
    assert report["status"] == "INCOMPLETE"
    day_result = next(day for day in report["observation_days"] if day["trading_day"] == target_day)
    assert expected_reason in day_result["reasons"]
