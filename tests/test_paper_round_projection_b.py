"""CONTROLLED read projection of real persisted scheduler task identity."""
import pytest

from test_paper_scheduler import _new, _clock


def test_completed_research_round_ends_at_next_slot_freeze_pause_and_day(tmp_path):
    _, lease, scheduler, _ = _new(tmp_path)
    try:
        assert scheduler.current_round_key(_clock("2026-09-15T08:59:00")) is None
        task = scheduler.tick(_clock("2026-09-15T09:00:01"))["task_key"]
        assert scheduler.status()["last_task"]["status"] == "SUCCEEDED"
        assert scheduler.current_round_key(_clock("2026-09-15T09:00:02")) == task
        assert scheduler.current_round_key(_clock("2026-09-15T09:10:00")) is None
        newer = scheduler.tick(_clock("2026-09-15T09:10:01"))["task_key"]
        assert newer != task
        assert scheduler.current_round_key(_clock("2026-09-15T09:14:00")) == newer
        assert scheduler.current_round_key(_clock("2026-09-15T09:15:00")) is None
        assert scheduler.current_round_key(_clock("2026-09-16T09:00:00")) is None
        scheduler.control("pause", "PAUSE")
        assert scheduler.current_round_key(_clock("2026-09-15T09:14:00")) is None
    finally:
        scheduler.close()
        lease.close()


def test_failed_task_cannot_be_manual_round(tmp_path):
    def fail(task):
        raise RuntimeError("controlled failure")
    _, lease, scheduler, _ = _new(tmp_path, runner=fail)
    try:
        assert scheduler.tick(_clock("2026-09-15T09:00:01"))["status"] == "FAILED"
        assert scheduler.current_round_key(_clock("2026-09-15T09:00:02")) is None
    finally:
        scheduler.close()
        lease.close()
