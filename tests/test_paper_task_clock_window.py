from datetime import datetime
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplicationError, _validate_task_clock
from aq_next.paper_scheduler import ScheduleManifest


def _manifest() -> ScheduleManifest:
    return ScheduleManifest(
        schedule_id="clock-window",
        version=1,
        calendar_id="CN-TEST",
        trading_days=("2026-09-24",),
        run_times=("10:00:00",),
        window_start="09:30:00",
        window_end="15:00:00",
        freeze_time="15:00:00",
        max_lateness_seconds=60,
        max_clock_uncertainty_seconds=1,
    )


def _task() -> SimpleNamespace:
    return SimpleNamespace(
        scheduled_for="2026-09-24T10:00:00+08:00",
        clock_lower="2026-09-24T10:00:01+08:00",
        clock_upper="2026-09-24T10:00:02+08:00",
    )


def test_task_runner_may_resample_after_start_envelope_within_lateness() -> None:
    expires_at, processing_deadline = _validate_task_clock(
        _task(), _manifest(), lambda: datetime.fromisoformat("2026-09-24T10:00:03+08:00")
    )
    assert expires_at == datetime.fromisoformat("2026-09-24T15:00:00+08:00")
    assert processing_deadline == datetime.fromisoformat("2026-09-24T10:01:02+08:00")


@pytest.mark.parametrize(
    "current",
    (
        "2026-09-24T10:00:00+08:00",
        "2026-09-24T10:01:02.000001+08:00",
        "2026-09-24T15:00:00+08:00",
    ),
)
def test_task_runner_rejects_outside_trusted_processing_window(current: str) -> None:
    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_TASK_CLOCK_INCONSISTENT"):
        _validate_task_clock(_task(), _manifest(), lambda: datetime.fromisoformat(current))
