"""Owner-approved ad-hoc paper rounds (2026-12-02, delivery review option 2).

A manual or self-reviewed intent may reach the risk gate outside a scheduled
slot. The scheduled round still wins; only when there is none does the
day-scoped bucket answer. Nothing here creates a task or admits a scheduled
round, and the whole trading day is one bucket so a retry cannot reset a
per-round quota.
"""

from __future__ import annotations

import contextlib
from datetime import datetime, timezone
from types import SimpleNamespace

from aq_next.paper_application import PaperApplication
from aq_next.paper_scheduler import PaperScheduler

SHANGHAI_OFFSET = timezone.utc


def _reading(lower: datetime, upper: datetime | None = None) -> SimpleNamespace:
    return SimpleNamespace(lower=lower, upper=upper or lower)


def _scheduler(state: dict, *, blocked: bool = False, unverified: int = 0) -> PaperScheduler:
    scheduler = object.__new__(PaperScheduler)
    scheduler._lock = contextlib.nullcontext()
    scheduler._profile_lock = contextlib.nullcontext()
    scheduler._profile_lease = SimpleNamespace(operation=lambda: contextlib.nullcontext())
    scheduler._team_reference_access_blocked = blocked
    scheduler._read_verified = lambda: {
        "state": state,
        "unverified_team_references": unverified,
    }
    return scheduler


def test_an_active_plan_yields_one_day_scoped_key() -> None:
    state = {"plan_state": "ACTIVE", "schedule_id": "PAPER-DAILY-RESEARCH@1"}
    scheduler = _scheduler(state)
    reading = _reading(datetime(2026, 12, 2, 3, 30, tzinfo=SHANGHAI_OFFSET))

    first = scheduler.ad_hoc_round_key(reading)
    second = scheduler.ad_hoc_round_key(reading)

    assert first == "ADHOC-PAPER-DAILY-RESEARCH@1-2026-12-02"
    assert first == second


def test_a_paused_plan_refuses_an_off_schedule_intent() -> None:
    scheduler = _scheduler({"plan_state": "PAUSED", "schedule_id": "s"})
    reading = _reading(datetime(2026, 12, 2, 3, 30, tzinfo=SHANGHAI_OFFSET))

    assert scheduler.ad_hoc_round_key(reading) is None


def test_an_unverified_team_reference_refuses_an_off_schedule_intent() -> None:
    scheduler = _scheduler(
        {"plan_state": "ACTIVE", "schedule_id": "s"}, unverified=1
    )
    reading = _reading(datetime(2026, 12, 2, 3, 30, tzinfo=SHANGHAI_OFFSET))

    assert scheduler.ad_hoc_round_key(reading) is None


def test_a_blocked_team_reference_refuses_an_off_schedule_intent() -> None:
    scheduler = _scheduler(
        {"plan_state": "ACTIVE", "schedule_id": "s"}, blocked=True
    )
    reading = _reading(datetime(2026, 12, 2, 3, 30, tzinfo=SHANGHAI_OFFSET))

    assert scheduler.ad_hoc_round_key(reading) is None


def test_a_reading_that_spans_two_days_is_refused() -> None:
    scheduler = _scheduler({"plan_state": "ACTIVE", "schedule_id": "s"})
    lower = datetime(2026, 12, 2, 15, 0, tzinfo=SHANGHAI_OFFSET)
    upper = datetime(2026, 12, 3, 0, 0, tzinfo=SHANGHAI_OFFSET)

    assert scheduler.ad_hoc_round_key(_reading(lower, upper)) is None


def test_the_scheduled_round_still_wins() -> None:
    scheduler = SimpleNamespace(
        current_round_key=lambda reading: "TASK-SCHEDULED",
        ad_hoc_round_key=lambda reading: "ADHOC-NEVER",
    )
    application = object.__new__(PaperApplication)
    application._scheduler = scheduler
    reading = _reading(datetime(2026, 12, 2, 16, 5, tzinfo=SHANGHAI_OFFSET))

    assert application._ad_hoc_round_resolver(reading) == "TASK-SCHEDULED"


def test_an_off_schedule_intent_falls_back_to_the_ad_hoc_bucket() -> None:
    scheduler = SimpleNamespace(
        current_round_key=lambda reading: None,
        ad_hoc_round_key=lambda reading: "ADHOC-PAPER-DAILY-RESEARCH@1-2026-12-02",
    )
    application = object.__new__(PaperApplication)
    application._scheduler = scheduler
    reading = _reading(datetime(2026, 12, 2, 3, 30, tzinfo=SHANGHAI_OFFSET))

    assert (
        application._ad_hoc_round_resolver(reading)
        == "ADHOC-PAPER-DAILY-RESEARCH@1-2026-12-02"
    )
