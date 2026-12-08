from __future__ import annotations

from datetime import datetime
from pathlib import Path
from threading import Event, Thread
import time

import pytest

import test_paper_application as app_fixtures
from aq_next.paper_application import (
    PaperApplicationError,
    create_paper_application,
    recover_paper_application,
)
from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


def _tree_bytes(root: Path) -> dict[str, bytes]:
    result: dict[str, bytes] = {}
    for path in root.rglob("*"):
        relative = path.relative_to(root).as_posix()
        if path.is_symlink():
            result[relative] = b"SYMLINK:" + str(path.readlink()).encode()
        elif path.is_dir():
            result[relative + "/"] = b"DIRECTORY"
        elif path.name == ".aq-next-profile.lock":
            result[relative] = f"LOCKED:{path.stat().st_size}".encode()
        elif path.is_file():
            result[relative] = path.read_bytes()
    return result


def _dependencies(tmp_path: Path):
    return app_fixtures._dependencies(
        tmp_path, "http://127.0.0.1:1/v1"
    )


def _create_app(tmp_path: Path):
    profile, lease, snapshots, client, clock = _dependencies(tmp_path)
    spec = app_fixtures._spec()
    app = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        snapshot_resolver=lambda _request: None,
    )
    return app, profile, lease, snapshots, client, clock


def _assert_busy(call):
    with pytest.raises(ProfileLeaseError) as raised:
        call()
    assert raised.value.code == "PROFILE_SNAPSHOT_BUSY"


def test_factory_create_is_denied_before_any_profile_state_is_created(tmp_path):
    profile, lease, snapshots, client, clock = _dependencies(tmp_path)
    before = _tree_bytes(profile)
    try:
        with lease.snapshot_barrier():
            _assert_busy(lambda: create_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=app_fixtures._spec(),
                snapshot_store=snapshots,
                budget_client=client,
                ledger_clock=clock,
                research_clock=lambda: datetime.fromisoformat(clock.value),
                snapshot_resolver=lambda _request: None,
            ))
            assert _tree_bytes(profile) == before
            assert not (profile / "paper.sqlite3").exists()
            assert not (profile / "jobs.sqlite3").exists()
            assert not (profile / "paper-session.sqlite3").exists()
            assert not (profile / "paper-scheduler.sqlite3").exists()
    finally:
        lease.close()


def test_recovery_is_denied_without_mutation_then_same_lease_recovers(tmp_path):
    app, profile, lease, snapshots, client, clock = _create_app(tmp_path)
    app.close()
    before = _tree_bytes(profile)
    recovered = None
    try:
        with lease.snapshot_barrier():
            _assert_busy(lambda: recover_paper_application(
                profile_dir=profile,
                profile_lease=lease,
                spec=app_fixtures._spec(),
                snapshot_store=snapshots,
                budget_client=client,
                ledger_clock=clock,
                research_clock=lambda: datetime.fromisoformat(clock.value),
                snapshot_resolver=lambda _request: None,
            ))
            assert _tree_bytes(profile) == before

        recovered = app_fixtures._recover(profile, lease, snapshots, client, clock)
        session = recovered._runtime._session_store
        assert recovered._profile_lease is lease
        assert session._profile_lease is lease
        assert session.profile_dir.resolve() == profile.resolve()
        # Recovery startup can use the same owner immediately after the busy
        # result; no replacement lease or recreated profile is involved.
        assert recovered._ensure_risk_hub() is not None
    finally:
        if recovered is not None:
            recovered.close()
        lease.close()


def test_original_bootstrap_workbench_and_app_share_the_same_lease(
    tmp_path, monkeypatch
):
    from test_paper_account_config_v4 import _assembled_config4

    bootstrap, lease, workbench, _saved, _derived = _assembled_config4(
        tmp_path / "bootstrap-workbench", monkeypatch
    )
    app = None
    try:
        workbench.execute(
            "open_paper_application", {"command_key": "d5-shared-lease-open"}
        )
        app = bootstrap.paper_application
        assert app is not None
        session = app._runtime._session_store
        assert workbench.application is bootstrap
        assert bootstrap._profile_lease is lease
        assert app._profile_lease is lease
        assert session._profile_lease is lease
        assert session.profile_dir.resolve() == app.profile_dir.resolve()
        workbench.status()
        assert workbench._delegated_workbench._profile_lease is lease

        with lease.snapshot_barrier() as cut:
            # A snapshot barrier drains operations that were already admitted
            # before it freezes the profile. SQLite may checkpoint WAL pages
            # during that drain, so the byte baseline must describe the actual
            # cut rather than the pre-drain tree.
            lease.assert_snapshot_cut(cut)
            before = _tree_bytes(app.profile_dir)
            _assert_busy(app.status)
            _assert_busy(workbench.status)
            lease.assert_snapshot_cut(cut)
            assert _tree_bytes(app.profile_dir) == before
    finally:
        bootstrap.close()
        lease.close()


def test_app_write_admission_rejects_a_different_session_lease(tmp_path):
    app, profile, lease, _snapshots, _client, _clock = _create_app(tmp_path)
    other_profile = tmp_path / "other-profile"
    other_profile.mkdir()
    other_lease = ProfileLease.acquire(other_profile)
    session = app._runtime._session_store
    original_lease = session._profile_lease
    risk_owner = app._risk_components
    assert risk_owner is not None and (profile / "paper-risk.sqlite3").is_file()
    before = _tree_bytes(profile)
    try:
        session._profile_lease = other_lease
        with pytest.raises(PaperApplicationError) as raised:
            app.status()
        assert raised.value.code == "PAPER_APPLICATION_WRITE_ADMISSION_MISMATCH"
        assert _tree_bytes(profile) == before
        assert app._risk_components is risk_owner
    finally:
        session._profile_lease = original_lease
        app.close()
        other_lease.close()
        lease.close()


def test_app_write_entries_fail_closed_before_locks_and_side_effects(tmp_path):
    app, profile, lease, _snapshots, _client, _clock = _create_app(tmp_path)
    try:
        risk_owner = app._risk_components
        assert risk_owner is not None and (profile / "paper-risk.sqlite3").is_file()
        before = _tree_bytes(profile)
        ledger_before = app._runtime._ledger.snapshot()
        scheduler_before = app._scheduler.status()
        epoch_before = app._intervention_gate._epoch
        point = datetime.fromisoformat("2026-09-15T18:01:00+08:00")
        bounded = BoundedClock(point, point, "D5_CONTROLLED", trusted=False)

        with lease.snapshot_barrier():
            pre_control_calls = (
                app.status,
                app._ensure_risk_hub,
                app._risk_settlement_tick,
                app._risk_next_day_recheck,
                app._risk_recovery_pass,
                lambda: app._safe15_observe_due(None),
                app._process_pending_fills,
                app._scheduler_iteration,
                lambda: app.request_research_now(command_key="d5-research"),
                lambda: app.tick(bounded),
                app.start_scheduler,
            )
            for call in pre_control_calls:
                _assert_busy(call)

            _assert_busy(lambda: app.control(command_key="d5-pause", action="PAUSE"))
            # Existing intervention tickets are issued before App/Lease
            # admission. The rejected PAUSE has no durable user-intent effect.
            assert app._intervention_gate._epoch == epoch_before + 1
            assert app._intervention_gate._pending == 0

            remaining_calls = (
                lambda: app.install_schedule_manifest(
                    app.spec.schedule, command_key="d5-schedule"
                ),
                lambda: app.bind_execution_policy(command_key="d5-policy"),
                lambda: app.submit_manual_order(
                    command_key="d5-manual", instrument_id="600519.SH",
                    side="BUY", quantity=100,
                ),
                lambda: app.close_available(command_key="d5-close"),
                lambda: app.cancel_order(
                    command_key="d5-cancel", order_id="O-" + "a" * 24
                ),
                lambda: app.replace_order(
                    command_key="d5-replace", order_id="O-" + "b" * 24,
                    quantity=100,
                ),
                lambda: app.release_risk_lock(
                    lock_id="RISK-LOCK-000000000000000000000000",
                    base_risk_policy_version=1,
                ),
                lambda: app.record_round_attribution({}),
                app.round_attribution_status,
            )
            for call in remaining_calls:
                _assert_busy(call)

            assert app._intervention_gate._epoch == epoch_before + 5
            assert app._intervention_gate._pending == 0
            assert app._scheduler_thread is None
            assert _tree_bytes(profile) == before
            assert app._risk_components is risk_owner

        assert app._runtime._ledger.snapshot() == ledger_before
        assert app._scheduler.status() == scheduler_before
        # The exact same Session/Lease can proceed after the barrier exits.
        assert isinstance(app.status(), dict)
        assert app._risk_components is risk_owner
        assert _tree_bytes(profile) == before
    finally:
        app.close()
        lease.close()


def test_admitted_status_drains_and_pause_ticket_precedes_a_draining_barrier(
    tmp_path, monkeypatch
):
    app, _profile, lease, _snapshots, _client, _clock = _create_app(tmp_path)
    entered_status = Event()
    finish_status = Event()
    barrier_entered = Event()
    finish_barrier = Event()
    failures: list[BaseException] = []
    original_read = app._host_recovery_status

    def hold_after_admission():
        entered_status.set()
        if not finish_status.wait(5):
            raise AssertionError("test status worker was not released")
        return original_read()

    monkeypatch.setattr(app, "_host_recovery_status", hold_after_admission)

    def read_status():
        try:
            app.status()
        except BaseException as exc:  # report cross-thread failures to pytest
            failures.append(exc)

    def cut_profile():
        try:
            with lease.snapshot_barrier(timeout_seconds=4):
                barrier_entered.set()
                if not finish_barrier.wait(4):
                    raise AssertionError("test barrier was not released")
        except BaseException as exc:
            failures.append(exc)

    status_thread = Thread(target=read_status, daemon=True)
    status_thread.start()
    barrier_thread = None
    try:
        assert entered_status.wait(2)
        # A real barrier timeout must reopen the same lease while the already
        # admitted App operation continues; it must not tear down the Session.
        with pytest.raises(ProfileLeaseError) as timed_out:
            with lease.snapshot_barrier(timeout_seconds=0.02):
                pass
        assert timed_out.value.code == "PROFILE_SNAPSHOT_TIMEOUT"
        assert lease._snapshot_state == "OPEN"

        barrier_thread = Thread(
            target=cut_profile, daemon=True
        )
        barrier_thread.start()
        deadline = time.monotonic() + 2
        while lease._snapshot_state != "DRAINING" and time.monotonic() < deadline:
            time.sleep(0.005)
        assert lease._snapshot_state == "DRAINING"

        epoch_before = app._intervention_gate._epoch
        _assert_busy(lambda: app.control(command_key="d5-draining-pause", action="PAUSE"))
        assert app._intervention_gate._epoch == epoch_before + 1
        assert app._intervention_gate._pending == 0

        finish_status.set()
        status_thread.join(timeout=3)
        assert not status_thread.is_alive()
        assert barrier_entered.wait(2)
        assert lease._snapshot_state == "FROZEN"
        finish_barrier.set()
        barrier_thread.join(timeout=3)
        assert not barrier_thread.is_alive()
        assert failures == []

        # Once the cut closes, the same admitted Application remains usable.
        monkeypatch.setattr(app, "_host_recovery_status", original_read)
        assert isinstance(app.status(), dict)
    finally:
        finish_status.set()
        finish_barrier.set()
        status_thread.join(timeout=3)
        if barrier_thread is not None:
            barrier_thread.join(timeout=3)
        app.close()
        lease.close()
