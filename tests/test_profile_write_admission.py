from __future__ import annotations

from contextlib import contextmanager
from pathlib import Path
import threading
import time
from types import SimpleNamespace

import pytest

from aq_next.paper_bootstrap import (
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.profile_lease import LOCK_FILE_NAME, ProfileLease, ProfileLeaseError
from aq_next.workbench import Workbench


RUN_ID = "bt-20261001T080000Z-1234abcd"
BACKTEST_PAYLOAD = {
    "symbols": ["600519.SH"],
    "start_date": "2026-09-21",
    "end_date": "2026-09-25",
    "initial_cash": "10000.00",
}


def _files(root: Path) -> dict[str, bytes]:
    result = {}
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        key = path.relative_to(root).as_posix()
        if path.name == LOCK_FILE_NAME:
            result[key] = f"LOCKED:{path.stat().st_size}".encode()
        else:
            result[key] = path.read_bytes()
    return result


def _bootstrap(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        return create_bootstrap_application(profile, lease), lease
    except BaseException:
        lease.close()
        raise


def test_profile_lease_blocks_workbench_construction_status_and_mutation(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    bench = Workbench(profile, profile_lease=lease)
    bootstrap = create_bootstrap_application(profile, lease)
    bootstrap_workbench = bootstrap_workbench_for(bootstrap)
    before = _files(profile)

    try:
        with lease.snapshot_barrier(timeout_seconds=1.0) as cut:
            with pytest.raises(ProfileLeaseError) as constructor:
                Workbench(profile, profile_lease=lease)
            assert constructor.value.code == "PROFILE_SNAPSHOT_BUSY"

            with pytest.raises(ProfileLeaseError) as workbench_status:
                bench.status()
            assert workbench_status.value.code == "PROFILE_SNAPSHOT_BUSY"

            with pytest.raises(ProfileLeaseError) as bootstrap_status:
                bootstrap.status()
            assert bootstrap_status.value.code == "PROFILE_SNAPSHOT_BUSY"

            with pytest.raises(ProfileLeaseError) as bootstrap_workbench_status:
                bootstrap_workbench.status()
            assert bootstrap_workbench_status.value.code == "PROFILE_SNAPSHOT_BUSY"

            for action, payload in (
                ("save_model_settings", {}),
                ("save_strategy", {}),
                ("import", {}),
                ("capture_free_snapshot", {}),
            ):
                with pytest.raises(ProfileLeaseError) as rejected:
                    bench.execute(action, payload)
                assert rejected.value.code == "PROFILE_SNAPSHOT_BUSY"

            with pytest.raises(ProfileLeaseError) as bootstrap_execute:
                bootstrap_workbench.execute("save_strategy", {})
            assert bootstrap_execute.value.code == "PROFILE_SNAPSHOT_BUSY"
            lease.assert_snapshot_cut(cut)
            assert _files(profile) == before
    finally:
        bootstrap.close()
        lease.close()


def test_workbench_rejects_a_lease_for_another_root_without_closing_it(tmp_path):
    leased_profile = tmp_path / "leased"
    other_profile = tmp_path / "other"
    lease = ProfileLease.acquire(leased_profile)
    try:
        with pytest.raises(ValueError, match="PROFILE_LEASE_PROFILE_MISMATCH"):
            Workbench(other_profile, profile_lease=lease)
        lease.assert_owner()
        assert not other_profile.exists()
    finally:
        lease.close()


def test_workbench_runner_factory_is_not_shadowed_by_its_cache(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    try:
        bench = Workbench(profile, profile_lease=lease)
        from aq_next.backtest_runner import BacktestRunner

        runner = bench._backtest_runner()
        assert type(runner) is BacktestRunner
        assert bench._backtest_runner_instance is runner
    finally:
        lease.close()


def test_unconfigured_real_runner_refuses_before_any_durable_submission(tmp_path):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    bench = Workbench(profile, profile_lease=lease)
    before = _files(profile)
    try:
        with pytest.raises(ValueError, match="BACKTEST_MODEL_UNCONFIGURED"):
            bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert _files(profile) == before
        assert not (profile / "backtest").exists()
    finally:
        lease.close()


def test_bootstrap_missing_submission_reference_returns_unknown_without_opening_workbench(
    tmp_path, monkeypatch
):
    bootstrap, lease = _bootstrap(tmp_path / "profile")
    workbench = bootstrap_workbench_for(bootstrap)
    before = _files(lease.profile_root)
    original_init = Workbench.__init__

    def forbid_workbench_open(*_args, **_kwargs):
        raise AssertionError("missing submission lookup must not initialize profile stores")

    monkeypatch.setattr(Workbench, "__init__", forbid_workbench_open)
    try:
        result = workbench.execute(
            "backtest_submission_status",
            {"submission_id": RUN_ID},
        )
        assert result["status"] == "SUBMISSION_UNKNOWN"
        assert result["submission_status"] == "UNKNOWN"
        assert result["submission_id"] == RUN_ID
        assert result["backtest_id"] is None
        assert _files(lease.profile_root) == before
    finally:
        monkeypatch.setattr(Workbench, "__init__", original_init)
        bootstrap.close()
        lease.close()


def test_submission_status_runner_failure_is_unknown_and_skips_runtime_status(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    bench.runtime = object()  # runtime status would reject this unissued object

    def unavailable(_ticket):
        raise RuntimeError("controlled ambiguous in-memory lookup")

    monkeypatch.setattr(runner, "submission_status", unavailable)
    try:
        result = bench.execute(
            "backtest_submission_status",
            {"submission_id": RUN_ID},
        )
        assert result["status"] == "SUBMISSION_UNKNOWN"
        assert result["submission_status"] == "UNKNOWN"
        assert result["backtest_id"] is None
        assert result["request_key"] is None
    finally:
        lease.close()


def test_real_runner_submit_and_failed_terminal_flow_is_admitted_and_offline(
    tmp_path, monkeypatch
):
    from datetime import datetime, timedelta

    from aq_next.backtest_runner import BACKTEST_DATA_GAP, BacktestRunner
    from aq_next.data.backtest_history_providers import (
        BacktestHistoryDataGapError,
        BacktestHistoryProvider,
    )
    from aq_next.data.trading_calendar import SHANGHAI

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    bench = Workbench(profile, profile_lease=lease)
    bench.budget_client_factory = object()
    actual_runner = bench._backtest_runner()
    assert type(actual_runner) is BacktestRunner
    provider_calls = []

    def empty_controlled_history(self, symbol, begin_date, end_date, adjust, **kwargs):
        provider_calls.append((symbol, begin_date, end_date, adjust))
        raise BacktestHistoryDataGapError("controlled offline no-rows fixture")

    monkeypatch.setattr(BacktestHistoryProvider, "fetch_daily", empty_controlled_history)
    today = datetime.now(SHANGHAI).date()
    trading_days = []
    cursor = today
    while len(trading_days) < 5:
        if cursor.weekday() < 5:
            trading_days.append(cursor)
        cursor -= timedelta(days=1)
    start_day = min(trading_days).isoformat()
    end_day = max(trading_days).isoformat()

    try:
        receipt = bench.execute(
            "backtest_run",
            {
                "symbols": ["600519.SH"],
                "start_date": start_day,
                "end_date": end_day,
                "initial_cash": "10000.00",
            },
        )
        assert receipt["status"] == "RUNNING"
        deadline = time.monotonic() + 5.0
        state = None
        while time.monotonic() < deadline:
            state = bench.execute("backtest_status", {"backtest_id": receipt["backtest_id"]})
            if state["status"] in {"FAILED", "COMPLETED", "STOPPED"}:
                break
            time.sleep(0.01)
        assert state is not None and state["status"] == "FAILED"
        assert state["failure_code"] == BACKTEST_DATA_GAP
        assert provider_calls == [
            (
                "600519",
                (min(trading_days) - timedelta(days=45)).isoformat(),
                end_day,
                "raw",
            )
        ]
        run_profile = Path(receipt["profile_path"])
        assert (run_profile / "backtest-runs.json").is_file()
        assert list((run_profile / "reports").glob("report-*.json"))
    finally:
        lease.close()


def test_bootstrap_preopen_workbench_receives_the_exact_issued_lease(tmp_path, monkeypatch):
    bootstrap, lease = _bootstrap(tmp_path / "profile")
    import aq_next.workbench as workbench_module

    original_init = Workbench.__init__
    seen = []

    def capture_init(self, root, **kwargs):
        seen.append(kwargs.get("profile_lease"))
        return original_init(self, root, **kwargs)

    monkeypatch.setattr(workbench_module.Workbench, "__init__", capture_init)
    try:
        state = bootstrap_workbench_for(bootstrap).status()
        assert state["stage"] == "ACCOUNT_SETUP_NOT_READY"
        assert seen
        assert all(item is lease for item in seen)
    finally:
        bootstrap.close()
        lease.close()


def test_bootstrap_backtest_handoff_does_not_hold_parent_operation(tmp_path, monkeypatch):
    bootstrap, lease = _bootstrap(tmp_path / "profile")
    try:
        # The opened-App branch is the one that delegates a backtest.  The
        # controlled object is not used as a Paper execution capability.
        bootstrap._paper_application = SimpleNamespace(close=lambda: None)
        workbench = bootstrap_workbench_for(bootstrap)
        observed = []

        def delegated(action, payload):
            assert action == "backtest_run"
            assert payload == BACKTEST_PAYLOAD
            with lease.snapshot_barrier(timeout_seconds=1.0):
                observed.append("parent-admission-released")
            return {"status": "CONTROLLED"}

        monkeypatch.setattr(workbench, "_execute_admitted", delegated)
        assert workbench.execute("backtest_run", BACKTEST_PAYLOAD) == {
            "status": "CONTROLLED"
        }
        assert observed == ["parent-admission-released"]
    finally:
        bootstrap.close()
        lease.close()


class _FakeRunner:
    budget_client_factory = object()

    def __init__(self, profile: Path, *, fail_run: bool = False):
        self.profile = profile
        self.lease = None
        self.fail_run = fail_run
        self.prepared = 0
        self.committed = 0
        self.abandoned = 0
        self.commit_admitted = False
        self.run_admitted = False
        self.retention_admitted = False
        self.run_started = threading.Event()
        self.release_run = threading.Event()
        self.retention_done = threading.Event()
        self.abandoned_event = threading.Event()
        self._submission_records = {}

    def prepare_submission(self, **kwargs):
        self.prepared += 1
        ticket = SimpleNamespace(
            backtest_id=RUN_ID,
            request_key=kwargs.get("request_key") or "btreq-" + "a" * 64,
        )
        self._submission_records[id(ticket)] = {
            "submission_status": "PREPARED",
            "receipt": None,
        }
        return ticket

    def submission_status(self, ticket):
        import json

        return json.loads(json.dumps(self._submission_records[id(ticket)]))

    def abandon_submission(self, _ticket):
        self.abandoned += 1
        self.abandoned_event.set()

    def commit_submission(self, _ticket):
        assert self.lease._active_operations.get(threading.get_ident(), 0) > 0
        record = self._submission_records[id(_ticket)]
        record["submission_status"] = "COMMITTING"
        self.committed += 1
        self.commit_admitted = True
        path = self.profile / "backtest" / RUN_ID
        path.mkdir(parents=True, exist_ok=True)
        (path / "submission.txt").write_text("RUNNING", encoding="utf-8")
        receipt = {
            "backtest_id": RUN_ID,
            "status": "RUNNING",
            "request_key": "btreq-" + "a" * 64,
            "deduplicated": False,
            "profile_path": str(path),
            "report_path": None,
            "clock_speed": 600,
            "evidence_label": "CONTROLLED/REPLAY",
            "data_gap": [],
        }
        record["submission_status"] = "COMMITTED"
        record["receipt"] = receipt
        return receipt

    def run(self, _backtest_id, *, stop_requested):
        assert self.lease._active_operations.get(threading.get_ident(), 0) > 0
        self.run_admitted = True
        self.run_started.set()
        if self.fail_run:
            (self.profile / "backtest" / RUN_ID / "terminal.txt").write_text(
                "FAILED", encoding="utf-8"
            )
            raise RuntimeError("controlled worker failure")
        self.release_run.wait(3.0)
        (self.profile / "backtest" / RUN_ID / "terminal.txt").write_text(
            "STOPPED" if stop_requested.is_set() else "COMPLETED", encoding="utf-8"
        )

    def enforce_retention(self):
        assert self.lease._active_operations.get(threading.get_ident(), 0) > 0
        self.retention_admitted = True
        (self.profile / "backtest" / RUN_ID / "retention.txt").write_text(
            "checked", encoding="utf-8"
        )
        self.retention_done.set()


def _leased_workbench(profile: Path, lease: ProfileLease, runner: _FakeRunner, monkeypatch):
    runner.lease = lease
    bench = Workbench(profile, profile_lease=lease)
    monkeypatch.setattr(bench, "_backtest_runner", lambda: runner)
    return bench


def test_backtest_run_and_terminal_retention_drain_as_one_worker_operation(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    try:
        receipt = bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert receipt["status"] == "RUNNING"
        assert runner.run_started.wait(1.0)

        draining_seen = threading.Event()

        def release_after_drain_starts():
            deadline = time.monotonic() + 2.0
            while (
                lease._snapshot_state != lease._SNAPSHOT_DRAINING
                and time.monotonic() < deadline
            ):
                time.sleep(0.005)
            draining_seen.set()
            runner.release_run.set()

        releaser = threading.Thread(target=release_after_drain_starts)
        releaser.start()
        with lease.snapshot_barrier(timeout_seconds=3.0) as cut:
            assert draining_seen.is_set()
            assert runner.retention_done.is_set()
            run_root = Path(receipt["profile_path"])
            assert (run_root / "submission.txt").read_text(encoding="utf-8") == "RUNNING"
            assert (run_root / "terminal.txt").read_text(encoding="utf-8") == "COMPLETED"
            assert (run_root / "retention.txt").read_text(encoding="utf-8") == "checked"
            lease.assert_snapshot_cut(cut)
        releaser.join(timeout=1.0)
        assert runner.prepared == runner.committed == 1
        assert runner.abandoned == 0
        assert runner.commit_admitted and runner.run_admitted and runner.retention_admitted
    finally:
        runner.release_run.set()
        lease.close()


def test_backtest_worker_admission_busy_abandons_before_any_durable_submission(
    tmp_path, monkeypatch
):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    before = _files(profile)
    cut_entered = threading.Event()
    release_cut = threading.Event()
    holder_entered = threading.Event()
    release_holder = threading.Event()
    cut_errors = []

    def hold_prior_admission():
        with lease.operation():
            holder_entered.set()
            release_holder.wait(3.0)

    def hold_snapshot_cut():
        try:
            with lease.snapshot_barrier(timeout_seconds=3.0):
                cut_entered.set()
                release_cut.wait(3.0)
        except BaseException as exc:
            cut_errors.append(exc)

    original_start = threading.Thread.start

    def gated_start(thread, *args, **kwargs):
        if thread.name.startswith("backtest-submit-"):
            deadline = time.monotonic() + 2.0
            while (
                lease._snapshot_state != lease._SNAPSHOT_DRAINING
                and time.monotonic() < deadline
            ):
                time.sleep(0.005)
            assert lease._snapshot_state == lease._SNAPSHOT_DRAINING
        return original_start(thread, *args, **kwargs)

    def prepare(**_kwargs):
        assert holder_entered.is_set()
        threading.Thread(target=hold_snapshot_cut, name="controlled-snapshot-cut").start()
        return SimpleNamespace(backtest_id=RUN_ID)

    monkeypatch.setattr(runner, "prepare_submission", prepare)
    monkeypatch.setattr(threading.Thread, "start", gated_start)
    holder = threading.Thread(target=hold_prior_admission, name="controlled-prior-operation")
    holder.start()
    assert holder_entered.wait(1.0)
    try:
        with pytest.raises(ValueError) as rejected:
            bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert str(rejected.value) == "PROFILE_SNAPSHOT_BUSY"
        assert runner.committed == 0
        assert runner.abandoned == 1
        assert _files(profile) == before
    finally:
        release_cut.set()
        release_holder.set()
        monkeypatch.setattr(threading.Thread, "start", original_start)
        # The snapshot helper is the only named test worker and should finish
        # after the release event; do not close the lease while it is frozen.
        deadline = time.monotonic() + 2.0
        while lease._snapshot_state != lease._SNAPSHOT_OPEN and time.monotonic() < deadline:
            time.sleep(0.01)
        holder.join(timeout=1.0)
        lease.close()
    assert not cut_errors


def test_parent_failure_after_worker_admission_times_out_to_unsubmitted_ticket(
    tmp_path, monkeypatch
):
    import aq_next.workbench as workbench_module

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    before = _files(profile)
    original_event = threading.Event
    event_number = 0

    class ParentSignalFailureEvent:
        def __init__(self):
            self.inner = original_event()

        def set(self):
            if threading.current_thread() is threading.main_thread():
                raise RuntimeError("controlled parent stopped before proceed")
            self.inner.set()

        def wait(self, timeout=None):
            return self.inner.wait(timeout)

        def is_set(self):
            return self.inner.is_set()

    def controlled_event_factory():
        nonlocal event_number
        event_number += 1
        if event_number == 3:  # stop, admitted, then parent-proceed
            return ParentSignalFailureEvent()
        return original_event()

    monkeypatch.setattr(workbench_module.threading, "Event", controlled_event_factory)
    monkeypatch.setattr(workbench_module, "BACKTEST_WORKER_HANDSHAKE_SECONDS", 0.05)
    try:
        with pytest.raises(RuntimeError, match="controlled parent stopped"):
            bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert runner.abandoned_event.wait(1.0)
        assert runner.committed == 0
        assert _files(profile) == before
    finally:
        deadline = time.monotonic() + 1.0
        while lease._active_operations and time.monotonic() < deadline:
            time.sleep(0.005)
        lease.close()


def test_thread_start_failure_never_commits_and_abandons_the_ticket(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    before = _files(profile)
    original_start = threading.Thread.start

    def fail_backtest_start(thread, *args, **kwargs):
        if thread.name.startswith("backtest-submit-"):
            raise RuntimeError("controlled start failure")
        return original_start(thread, *args, **kwargs)

    monkeypatch.setattr(threading.Thread, "start", fail_backtest_start)
    try:
        with pytest.raises(ValueError, match="BACKTEST_WORKER_START_FAILED"):
            bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert runner.committed == 0
        assert runner.abandoned == 1
        assert _files(profile) == before
    finally:
        monkeypatch.setattr(threading.Thread, "start", original_start)
        lease.close()


def test_post_submit_run_failure_still_records_failure_and_runs_retention(
    tmp_path, monkeypatch, capsys
):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    runner = _FakeRunner(profile, fail_run=True)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    try:
        receipt = bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert receipt["status"] == "RUNNING"
        assert runner.retention_done.wait(1.0)
        assert (Path(receipt["profile_path"]) / "terminal.txt").read_text(
            encoding="utf-8"
        ) == "FAILED"
        assert (Path(receipt["profile_path"]) / "retention.txt").exists()
        assert "BACKTEST_RUN_THREAD_FAILED" in capsys.readouterr().out
    finally:
        lease.close()


def test_concurrent_runner_initialization_constructs_and_recovers_once(tmp_path, monkeypatch):
    import aq_next.backtest_runner as backtest_runner_module

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    bench = Workbench(profile, profile_lease=lease)
    workers = 8
    start = threading.Barrier(workers + 1)
    release_constructor = threading.Event()
    created = []
    created_lock = threading.Lock()

    class ControlledRunner:
        def __init__(
            self, *, data_root, profile_lease, budget_client_factory,
            research_team_configuration_factory=None,
            research_team_resources_factory=None,
            model_source_profile=None,
            model_source_lease=None,
        ):
            self.data_root = Path(data_root)
            self.profile_lease = profile_lease
            self.budget_client_factory = budget_client_factory
            self.recoveries = 0
            self.retentions = 0
            with created_lock:
                created.append(self)
            # Let every caller reach the same lazy-init boundary before the
            # first constructor publishes an instance.
            release_constructor.wait(1.0)

        def recover_orphans(self):
            self.recoveries += 1
            return ()

        def enforce_retention(self):
            self.retentions += 1

    monkeypatch.setattr(backtest_runner_module, "BacktestRunner", ControlledRunner)
    results = []
    errors = []

    def resolve_runner():
        try:
            start.wait(timeout=1.0)
            with lease.operation():
                results.append(bench._backtest_runner())
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=resolve_runner) for _ in range(workers)]
    for thread in threads:
        thread.start()
    start.wait(timeout=1.0)
    # Under the per-workbench lock, one constructor is in flight while all
    # remaining callers queue behind it. Without that lock they each enter
    # the deliberately blocked constructor and create competing registries.
    deadline = time.monotonic() + 0.15
    while time.monotonic() < deadline:
        time.sleep(0.005)
    release_constructor.set()
    for thread in threads:
        thread.join(timeout=2.0)

    try:
        assert not errors
        assert all(not thread.is_alive() for thread in threads)
        assert len(created) == 1
        assert created[0].recoveries == 1
        assert results == [created[0]] * workers
    finally:
        lease.close()


def test_same_request_key_dedup_does_not_start_a_second_worker(tmp_path, monkeypatch):
    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    first_receipt = None
    first_stop_event = None

    class DeduplicatingRunner(_FakeRunner):
        def __init__(self, profile, *, lease):
            super().__init__(profile)
            self.lease = lease
            self.commit_calls = 0
            self.first_receipt = None
            self.run_calls = 0

        def commit_submission(self, ticket):
            self.commit_calls += 1
            if self.commit_calls == 1:
                self.first_receipt = super().commit_submission(ticket)
                return self.first_receipt
            return {**self.first_receipt, "deduplicated": True}

        def run(self, backtest_id, *, stop_requested):
            self.run_calls += 1
            return super().run(backtest_id, stop_requested=stop_requested)

    runner = DeduplicatingRunner(profile, lease=lease)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    try:
        first_receipt = bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert runner.run_started.wait(1.0)
        first_stop_event = bench._backtest_stops[RUN_ID]

        second_receipt = bench.execute("backtest_run", BACKTEST_PAYLOAD)
        assert second_receipt["backtest_id"] == first_receipt["backtest_id"]
        assert second_receipt["deduplicated"] is True
        assert runner.run_calls == 1
        assert bench._backtest_stops[RUN_ID] is first_stop_event
    finally:
        runner.release_run.set()
        lease.close()


def test_submission_pending_is_queryable_until_commit_returns_actual_dedup_id(
    tmp_path, monkeypatch
):
    import aq_next.workbench as workbench_module

    profile = tmp_path / "profile"
    lease = ProfileLease.acquire(profile)
    commit_entered = threading.Event()
    release_commit = threading.Event()
    commit_finished = threading.Event()
    candidate_id = RUN_ID
    actual_id = "bt-20261001T081000Z-5678cdef"

    class DelayedDeduplicatingRunner(_FakeRunner):
        def __init__(self, profile, *, lease):
            super().__init__(profile)
            self.lease = lease
            self.run_calls = 0

        def commit_submission(self, ticket):
            assert self.lease._active_operations.get(threading.get_ident(), 0) > 0
            record = self._submission_records[id(ticket)]
            record["submission_status"] = "COMMITTING"
            commit_entered.set()
            assert release_commit.wait(2.0)
            receipt = {
                "backtest_id": actual_id,
                "status": "RUNNING",
                "request_key": ticket.request_key,
                "deduplicated": True,
                "profile_path": str(self.profile / "backtest" / actual_id),
                "report_path": None,
                "clock_speed": 600,
                "evidence_label": "CONTROLLED/REPLAY",
                "data_gap": [],
            }
            record["submission_status"] = "COMMITTED"
            record["receipt"] = receipt
            self.first_receipt = receipt
            commit_finished.set()
            return receipt

        def run(self, _backtest_id, *, stop_requested):
            self.run_calls += 1

    runner = DelayedDeduplicatingRunner(profile, lease=lease)
    bench = _leased_workbench(profile, lease, runner, monkeypatch)
    monkeypatch.setattr(workbench_module, "BACKTEST_WORKER_HANDSHAKE_SECONDS", 0.05)
    payload = {**BACKTEST_PAYLOAD, "request_key": "btreq-" + "b" * 64}
    try:
        pending = bench.execute("backtest_run", payload)
        assert pending["status"] == "SUBMISSION_PENDING"
        assert pending["submission_id"] == candidate_id
        assert pending["candidate_backtest_id"] == candidate_id
        assert pending["backtest_id"] is None
        assert pending["request_key"] == payload["request_key"]
        assert commit_entered.is_set()

        during = bench.execute(
            "backtest_submission_status", {"submission_id": candidate_id}
        )
        assert during["status"] == "SUBMISSION_PENDING"
        assert during["submission_status"] == "COMMITTING"
        assert during["backtest_id"] is None
        assert not (profile / "backtest" / candidate_id).exists()

        release_commit.set()
        assert commit_finished.wait(1.0)
        committed = bench.execute(
            "backtest_submission_status", {"submission_id": candidate_id}
        )
        assert committed["status"] == "SUBMISSION_COMMITTED"
        assert committed["submission_status"] == "COMMITTED"
        assert committed["candidate_backtest_id"] == candidate_id
        assert committed["backtest_id"] == actual_id
        assert committed["receipt"]["backtest_id"] == actual_id
        committed["receipt"]["backtest_id"] = "caller-mutated-copy"
        reread = bench.execute(
            "backtest_submission_status", {"submission_id": candidate_id}
        )
        assert reread["receipt"]["backtest_id"] == actual_id
        assert runner.run_calls == 0, "dedup returns the real run without a second driver"
    finally:
        release_commit.set()
        lease.close()
