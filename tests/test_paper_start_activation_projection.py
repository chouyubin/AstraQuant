"""An untouched Paper Scheduler is not a previously activated account."""

from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.persistence.profile_lease import ProfileLease


def test_prior_activation_requires_verified_control_receipt_even_after_cold_reopen(tmp_path):
    profile = tmp_path / "reviewed-start-fixture"
    profile.mkdir()
    manifest = ScheduleManifest(
        schedule_id="reviewed-start-fixture",
        version=1,
        calendar_id="SSE-test-calendar",
        trading_days=("2026-09-15",),
        run_times=("16:00:00",),
        window_start="15:55:00",
        window_end="16:04:00",
        freeze_time="16:05:00",
        max_lateness_seconds=30,
        max_clock_uncertainty_seconds=2,
    )

    def no_task(_):
        raise AssertionError("The lifecycle fixture cannot dispatch a task")

    with ProfileLease.acquire(profile) as lease:
        scheduler = PaperScheduler.create(
            profile, profile_lease=lease, manifest=manifest,
            command_key="review-projection-create", runner=no_task,
        )
        try:
            initial = scheduler.status()
            assert initial["plan_state"] == "ACTIVE"
            assert initial["activation_recorded"] is False
            scheduler.control("paper-application:initial-pause", "PAUSE")
            initial_pause = scheduler.status()
            assert initial_pause["plan_state"] == "PAUSED"
            assert initial_pause["last_task"] is None
            assert initial_pause["activation_recorded"] is False
        finally:
            scheduler.close()

    with ProfileLease.acquire(profile) as lease:
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=no_task)
        try:
            assert scheduler.status()["activation_recorded"] is False
            scheduler.control("review-projection-operator-activate", "ACTIVATE")
            scheduler.control("review-projection-operator-pause", "PAUSE")
            paused = scheduler.status()
            assert paused["plan_state"] == "PAUSED"
            assert paused["last_task"] is None
            assert paused["activation_recorded"] is True
        finally:
            scheduler.close()

    with ProfileLease.acquire(profile) as lease:
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=no_task)
        try:
            reopened = scheduler.status()
            assert reopened["plan_state"] == "PAUSED"
            assert reopened["last_task"] is None
            assert reopened["activation_recorded"] is True
            # This is not durable state, does not authorize a task, and never
            # changes replay of an original command receipt.
            assert scheduler.control_receipt("review-projection-operator-pause", "PAUSE") == {
                "plan_state": "PAUSED", "manifest_version": 1,
            }
            assert "activation_recorded" not in scheduler._read_verified()["state"]
        finally:
            scheduler.close()
