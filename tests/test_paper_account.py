from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
from threading import Barrier, Event
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest

from aq_next.paper_account import (
    PaperAccountError,
    initialize_account,
    inspect_account_identity,
    inspect_initialized_account,
    validate_initial_cash,
)
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_bootstrap import (
    BootstrapApplicationError,
    bootstrap_workbench_for,
    create_bootstrap_application,
)
from aq_next.persistence.ledger import (
    DECLARED_CAPACITY_EVENT_ALLOCATION,
    INTRADAY_MARKET_EVENT_TIMING,
    ClockReading,
    OrderTerms,
    PaperLedgerStore,
    canonical,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


def _application(profile: Path):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    try:
        application = create_bootstrap_application(profile, lease)
    except BaseException:
        lease.close()
        raise
    return application, lease, bootstrap_workbench_for(application)


def _counts(path: Path) -> tuple[int, int, int]:
    with sqlite3.connect(path) as db:
        return tuple(
            db.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
            for table in ("state", "audit", "commands")
        )


def _merge_state(
    profile: Path, extra: dict[str, object], *, profile_lease: ProfileLease,
) -> None:
    """Append one integrity-valid fixture event with the requested state fields."""
    path = profile / "paper.sqlite3"
    store = PaperLedgerStore(
        path, policies={}, calendars={}, profile_lease=profile_lease
    )
    with store._transaction() as db:
        state = store._load(db)
        state.update(extra)
        state["version"] += 1
        store._save(db, state, "TEST_FIXTURE_STATE", {})


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        1,
        "",
        "0.00",
        "1",
        "1.0",
        "01.00",
        "+1.00",
        "-1.00",
        "1e3",
        "1000000000000000000.00",
        "1.000",
    ],
)
def test_initial_cash_requires_positive_canonical_string(value):
    with pytest.raises(PaperAccountError) as failure:
        validate_initial_cash(value)
    assert failure.value.code == "INITIAL_CASH_INVALID"


@pytest.mark.parametrize("value", ["0.01", "1.00", "999999999999999999.99"])
def test_initial_cash_accepts_full_contract_range(value):
    assert validate_initial_cash(value) == value


def test_command_key_rejects_non_encodable_text_before_opening_ledger(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "initialize_account", {"command_key": "\ud800", "initial_cash": "1.00"}
            )
        assert failure.value.code == "ACCOUNT_INITIALIZATION_KEY_REQUIRED"
        assert not (application.profile_dir / "paper.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_initializer_writes_one_atomic_event_and_replays_exact_receipt(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        payload = {"command_key": "initialize-1", "initial_cash": "100000.00"}
        receipt = workbench.execute("initialize_account", payload)
        assert workbench.execute("initialize_account", payload) == receipt
        assert receipt == {
            "status": "INITIALIZED",
            "account_id": receipt["account_id"],
            "initial_cash": "100000.00",
            "version": 0,
        }
        assert receipt["account_id"].startswith("paper-account-")
        assert _counts(profile / "paper.sqlite3") == (1, 1, 1)
        recovered = inspect_initialized_account(profile)
        assert recovered["receipt"] == receipt
        account = recovered["account"]
        assert account["cash"] == account["available_cash"] == "100000.00"
        assert account["orders"] == {} and account["lots"] == []
        assert account["new_enabled"] is False
        assert "ledger_capability" not in account
    finally:
        application.close()
        lease.close()


def test_same_key_changed_cash_and_other_key_cannot_add_cash(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    try:
        workbench.execute(
            "initialize_account", {"command_key": "same", "initial_cash": "10.00"}
        )
        with pytest.raises(BootstrapApplicationError) as changed:
            workbench.execute(
                "initialize_account", {"command_key": "same", "initial_cash": "11.00"}
            )
        assert changed.value.code == "ACCOUNT_INITIALIZATION_IDEMPOTENCY_CONFLICT"
        with pytest.raises(BootstrapApplicationError) as another:
            workbench.execute(
                "initialize_account", {"command_key": "other", "initial_cash": "10.00"}
            )
        assert another.value.code == "ACCOUNT_ALREADY_INITIALIZED"
        assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
        assert inspect_initialized_account(application.profile_dir)["account"]["cash"] == "10.00"
    finally:
        application.close()
        lease.close()


def test_concurrent_same_command_has_one_initialize_and_one_receipt(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    payload = {"command_key": "concurrent", "initial_cash": "123.45"}
    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            receipts = list(pool.map(lambda _item: workbench.execute("initialize_account", payload), range(16)))
        assert all(receipt == receipts[0] for receipt in receipts)
        assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
    finally:
        application.close()
        lease.close()


def test_concurrent_distinct_commands_allow_exactly_one_account(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")

    def attempt(index):
        try:
            return workbench.execute(
                "initialize_account",
                {"command_key": f"command-{index}", "initial_cash": "88.00"},
            )
        except BootstrapApplicationError as exc:
            return exc.code

    try:
        with ThreadPoolExecutor(max_workers=8) as pool:
            results = list(pool.map(attempt, range(8)))
        assert sum(isinstance(item, dict) for item in results) == 1
        assert results.count("ACCOUNT_ALREADY_INITIALIZED") == 7
        assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
    finally:
        application.close()
        lease.close()


def test_lost_post_commit_receipt_recovers_without_second_event(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    lost = False

    def fault(stage):
        nonlocal lost
        if stage == "after_commit" and not lost:
            lost = True
            raise RuntimeError("receipt transport lost")

    application._account_fault = fault
    payload = {"command_key": "lost-receipt", "initial_cash": "500.00"}
    try:
        with pytest.raises(RuntimeError, match="receipt transport lost"):
            workbench.execute("initialize_account", payload)
        receipt = workbench.execute("initialize_account", payload)
        assert receipt["initial_cash"] == "500.00"
        assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
    finally:
        application.close()
        lease.close()


@pytest.mark.parametrize("restart", [False, True])
def test_rolled_back_initialization_marker_is_retryable_without_deleting_file(
    tmp_path, restart
):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)

    def fault(stage):
        if stage == "after_command":
            raise RuntimeError("transient initialization failure")

    application._account_fault = fault
    payload = {"command_key": "retry-empty", "initial_cash": "125.00"}
    try:
        with pytest.raises(RuntimeError, match="transient initialization"):
            workbench.execute("initialize_account", payload)
        assert _counts(profile / "paper.sqlite3") == (0, 0, 0)
        application._account_fault = None
        if restart:
            application.close()
            lease.close()
            application, lease, workbench = _application(profile)
        assert workbench.status()["account_setup"] == {
            "status": "NOT_INITIALIZED",
            "can_initialize": True,
            "account": None,
        }
        assert workbench.execute("initialize_account", payload)["initial_cash"] == "125.00"
        assert _counts(profile / "paper.sqlite3") == (1, 1, 1)
    finally:
        application.close()
        lease.close()


def test_restart_recovers_stable_account_and_replays_command(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    payload = {"command_key": "restart", "initial_cash": "700.00"}
    receipt = workbench.execute("initialize_account", payload)
    application.close()
    lease.close()

    reopened, reopened_lease, reopened_workbench = _application(profile)
    try:
        setup = reopened_workbench.status()["account_setup"]
        assert setup["status"] == "INITIALIZED"
        assert setup["can_initialize"] is False
        assert setup["account"]["account_id"] == receipt["account_id"]
        assert reopened_workbench.execute("initialize_account", payload) == receipt
        assert _counts(profile / "paper.sqlite3") == (1, 1, 1)
    finally:
        reopened.close()
        reopened_lease.close()


class _AcceptedOrderClock:
    def __call__(self):
        point = datetime.fromisoformat("2026-09-15T10:00:00+08:00")
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def test_identity_restart_preserves_real_ledger_order_reservation(
    isolated_profile_lease_factory, tmp_path,
):
    profile = tmp_path / "reserved-profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        initialize_account(
            profile,
            lease,
            command_key="initialize-reserved",
            initial_cash="100000.00",
            precommit_guard=lease.assert_owner,
        )
    finally:
        lease.close()

    policy = paper_default_policy_from_config(
        policy_id="PAPER_DEFAULT_POLICY",
        known_at="2026-09-15T08:00:00+08:00",
        instruments=("600000.SH",),
    )
    days = ("2026-09-15",)
    clock = _AcceptedOrderClock()
    lease = isolated_profile_lease_factory(profile)
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"SSE-2026": days},
        profile_lease=lease,
        clock=clock,
    )
    bound = ledger.bind_execution_policy(
        "bind-reserved",
        0,
        policy=policy,
        calendar_id="SSE-2026",
        calendar_days=days,
    )
    resumed = ledger.control("resume-reserved", bound["version"], "resume")
    terms = OrderTerms(
        instrument_id="600000.SH",
        side="BUY",
        quantity=100,
        target_date="2026-09-15",
        decision_at="2026-09-15T09:59:00+08:00",
        knowledge_cutoff="2026-09-15T09:58:00+08:00",
        policy_id=policy.policy_id,
        calendar_id="SSE-2026",
        strategy_id="restart-reservation@1",
        limit_price="10.00",
        expires_at="2026-09-15T10:30:00+08:00",
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
        market_session_start="2026-09-15T09:30:00+08:00",
        market_session_end="2026-09-15T11:30:00+08:00",
        event_allocation_policy_id=DECLARED_CAPACITY_EVENT_ALLOCATION,
    )
    accepted = ledger.accept("accept-reserved", resumed["version"], terms)
    before_restart = ledger.snapshot()

    reopened = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"SSE-2026": days},
        profile_lease=lease,
        clock=clock,
    )
    after_restart = reopened.snapshot()
    identity = inspect_account_identity(profile)["account"]

    assert after_restart["orders"][accepted["order_id"]]["state"] == "ACCEPTED"
    assert after_restart["available_cash"] == before_restart["available_cash"]
    assert identity["available_cash"] == after_restart["available_cash"]
    assert identity["available_cash"] != identity["cash"]


def test_initialized_account_identity_survives_profile_directory_move(tmp_path):
    source = tmp_path / "source"
    application, lease, workbench = _application(source)
    receipt = workbench.execute(
        "initialize_account", {"command_key": "portable", "initial_cash": "700.00"}
    )
    application.close()
    lease.close()
    destination = tmp_path / "restored"
    shutil.copytree(source, destination)

    restored, restored_lease, restored_workbench = _application(destination)
    try:
        setup = restored_workbench.status()["account_setup"]
        assert setup["account"]["account_id"] == receipt["account_id"]
        assert restored_workbench.execute(
            "initialize_account", {"command_key": "portable", "initial_cash": "700.00"}
        ) == receipt
    finally:
        restored.close()
        restored_lease.close()


def test_evolved_ledger_clock_bounds_are_accepted_but_unknown_fields_are_not(tmp_path):
    """A trusted ledger persists observed clock bounds on the account state row.

    Identity inspection must accept those ledger-owned fields (otherwise a
    profile that has actually traded is rejected as PAPER_ACCOUNT_STATE_INVALID
    and the read-only workbench status fails closed), while still rejecting any
    field the ledger itself would never write.
    """
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    try:
        workbench.execute(
            "initialize_account", {"command_key": "evolve", "initial_cash": "100000.00"}
        )
        _merge_state(
            profile,
            {
                "last_clock_lower": "2026-09-17T14:50:00+08:00",
                "last_clock_upper": "2026-09-17T14:50:01+08:00",
            },
            profile_lease=lease,
        )
        identity = inspect_account_identity(profile)
        assert identity["status"] == "COMPLETE"
        assert identity["account"]["last_clock_lower"] == "2026-09-17T14:50:00+08:00"
        assert identity["account"]["cash"] == "100000.00"

        _merge_state(
            profile, {"not_a_ledger_field": 1}, profile_lease=lease
        )
        with pytest.raises(PaperAccountError) as failure:
            inspect_account_identity(profile)
        assert failure.value.code == "PAPER_ACCOUNT_STATE_INVALID"
    finally:
        application.close()
        lease.close()


def test_precommit_application_close_rolls_back_without_deleting_database(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")

    def fault(stage):
        if stage == "before_commit":
            application.close()

    application._account_fault = fault
    with pytest.raises(BootstrapApplicationError) as failure:
        workbench.execute(
            "initialize_account", {"command_key": "close", "initial_cash": "25.00"}
        )
    assert failure.value.code == "PAPER_BOOTSTRAP_CLOSED"
    assert (application.profile_dir / "paper.sqlite3").exists()
    assert _counts(application.profile_dir / "paper.sqlite3") == (0, 0, 0)
    lease.assert_owner()
    lease.close()


def test_commit_fence_rejects_reentrant_lease_release_and_rolls_back(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")

    def fault(stage):
        if stage == "before_commit":
            lease.close()

    application._account_fault = fault
    try:
        with pytest.raises(ProfileLeaseError) as failure:
            workbench.execute(
                "initialize_account", {"command_key": "lease-close", "initial_cash": "25.00"}
            )
        assert failure.value.code == "PROFILE_LEASE_BUSY"
        lease.assert_owner()
        assert _counts(application.profile_dir / "paper.sqlite3") == (0, 0, 0)
    finally:
        application.close()
        lease.close()


def test_close_from_other_thread_waits_for_inflight_initialization(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    entered, release = Event(), Event()

    def fault(stage):
        if stage == "before_commit":
            entered.set()
            assert release.wait(5)

    application._account_fault = fault
    with ThreadPoolExecutor(max_workers=2) as pool:
        initializing = pool.submit(
            workbench.execute,
            "initialize_account",
            {"command_key": "close-race", "initial_cash": "25.00"},
        )
        assert entered.wait(5)
        closing = pool.submit(application.close)
        assert not closing.done()
        release.set()
        assert initializing.result(timeout=5)["status"] == "INITIALIZED"
        closing.result(timeout=5)
    assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
    lease.close()


def test_revoked_lease_cannot_initialize(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    lease.close()
    with pytest.raises(ProfileLeaseError) as failure:
        workbench.execute(
            "initialize_account", {"command_key": "revoked", "initial_cash": "1.00"}
        )
    assert failure.value.code == "PROFILE_LEASE_NOT_OWNER"
    assert not (application.profile_dir / "paper.sqlite3").exists()
    application.close()


@pytest.mark.parametrize("arrival", ["before_request", "before_commit"])
def test_partial_core_appearance_blocks_initialization_and_preserves_empty_marker(
    tmp_path, arrival
):
    application, lease, workbench = _application(tmp_path / "profile")
    foreign = application.profile_dir / "jobs.sqlite3"

    def create_foreign():
        foreign.write_bytes(b"foreign partial core")

    try:
        if arrival == "before_request":
            create_foreign()
        else:
            application._account_fault = (
                lambda stage: create_foreign() if stage == "before_commit" else None
            )
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "initialize_account", {"command_key": "partial", "initial_cash": "1.00"}
            )
        assert failure.value.code == "PAPER_BOOTSTRAP_PARTIAL_CORE_STATE"
        assert foreign.read_bytes() == b"foreign partial core"
        ledger = application.profile_dir / "paper.sqlite3"
        assert (not ledger.exists()) if arrival == "before_request" else _counts(ledger) == (0, 0, 0)
    finally:
        application.close()
        lease.close()


def test_public_profile_property_cannot_rebind_status_to_another_account(tmp_path):
    app_a, lease_a, bench_a = _application(tmp_path / "a")
    app_b, lease_b, bench_b = _application(tmp_path / "b")
    try:
        bench_b.execute(
            "initialize_account", {"command_key": "b", "initial_cash": "98765.00"}
        )
        with pytest.raises(AttributeError):
            app_a.profile_dir = app_b.profile_dir
        assert bench_a.status()["account_setup"]["account"] is None
    finally:
        app_a.close()
        app_b.close()
        lease_a.close()
        lease_b.close()


def test_two_applications_on_same_lease_converge_on_one_concurrent_receipt(tmp_path):
    app_a, lease, bench_a = _application(tmp_path / "profile")
    app_b = create_bootstrap_application(app_a.profile_dir, lease)
    bench_b = bootstrap_workbench_for(app_b)
    barrier = Barrier(2)
    payload = {"command_key": "two-apps", "initial_cash": "33.00"}

    def execute(bench):
        barrier.wait(timeout=5)
        return bench.execute("initialize_account", payload)

    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            receipts = list(
                pool.map(
                    execute,
                    (bench_a, bench_b),
                )
            )
        assert receipts[0] == receipts[1]
        assert _counts(app_a.profile_dir / "paper.sqlite3") == (1, 1, 1)
    finally:
        app_a.close()
        app_b.close()
        lease.close()


@pytest.mark.parametrize("missing_table", ["state", "audit", "commands"])
def test_complete_marker_with_missing_financial_record_is_not_treated_as_empty(
    tmp_path, missing_table
):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    workbench.execute(
        "initialize_account", {"command_key": "complete", "initial_cash": "5.00"}
    )
    application.close()
    lease.close()
    with sqlite3.connect(profile / "paper.sqlite3") as db:
        db.execute(f"DELETE FROM {missing_table}")
    next_lease = ProfileLease.acquire(profile)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            create_bootstrap_application(profile, next_lease)
        assert failure.value.code == "PAPER_BOOTSTRAP_PARTIAL_CORE_STATE"
        assert _counts(profile / "paper.sqlite3") == {
            "state": (0, 1, 1),
            "audit": (1, 0, 1),
            "commands": (1, 1, 0),
        }[missing_table]
    finally:
        next_lease.close()


def test_unmarked_empty_sqlite_schema_is_not_accepted_as_retryable_setup(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        store = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease
        )
        assert not store.path.exists(), "constructor must remain read-only"
        with lease.commit_operation():
            sqlite3.connect(store.path).close()  # controlled empty-file fixture
        assert _counts(store.path) == (0, 0, 0)
        before = store.path.read_bytes()
        with pytest.raises(BootstrapApplicationError) as failure:
            create_bootstrap_application(profile, lease)
        assert failure.value.code == "PAPER_BOOTSTRAP_PARTIAL_CORE_STATE"
        assert store.path.read_bytes() == before
    finally:
        lease.close()


def test_in_memory_schema_failure_publishes_nothing_and_retries_after_restart(
    tmp_path, monkeypatch
):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    original_connect = accounts.sqlite3.connect

    class TransientConnection(sqlite3.Connection):
        def execute(self, statement, *args, **kwargs):
            if statement.startswith("CREATE TABLE commands"):
                raise sqlite3.OperationalError("transient in-memory DDL failure")
            return super().execute(statement, *args, **kwargs)

    def failing_connect(database, *args, **kwargs):
        if database == ":memory:":
            kwargs["factory"] = TransientConnection
        return original_connect(database, *args, **kwargs)

    monkeypatch.setattr(accounts.sqlite3, "connect", failing_connect)
    payload = {"command_key": "ddl-retry", "initial_cash": "123.45"}
    try:
        with pytest.raises(BootstrapApplicationError):
            workbench.execute("initialize_account", payload)
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / ".paper-account-setup.pending.sqlite3").exists()
        monkeypatch.setattr(accounts.sqlite3, "connect", original_connect)
        application.close()
        lease.close()
        application, lease, workbench = _application(profile)
        assert workbench.execute("initialize_account", payload)["initial_cash"] == "123.45"
        assert _counts(profile / "paper.sqlite3") == (1, 1, 1)
    finally:
        application.close()
        lease.close()


def test_partial_staging_write_is_removed_and_restart_can_retry(tmp_path, monkeypatch):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    original_write = accounts.os.write
    failed = False

    def failing_write(descriptor, data):
        nonlocal failed
        if not failed:
            failed = True
            original_write(descriptor, data[: max(1, len(data) // 2)])
            raise OSError("transient staging write failure")
        return original_write(descriptor, data)

    monkeypatch.setattr(accounts.os, "write", failing_write)
    payload = {"command_key": "write-retry", "initial_cash": "9.00"}
    try:
        with pytest.raises(BootstrapApplicationError):
            workbench.execute("initialize_account", payload)
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / ".paper-account-setup.pending.sqlite3").exists()
        monkeypatch.setattr(accounts.os, "write", original_write)
        application.close()
        lease.close()
        application, lease, workbench = _application(profile)
        assert workbench.execute("initialize_account", payload)["initial_cash"] == "9.00"
    finally:
        application.close()
        lease.close()


def test_atomic_publish_failure_cleans_owned_staging_and_retries(tmp_path, monkeypatch):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    original_publish = accounts._publish_staging
    hits = 0

    def failing_publish(source, destination, *, profile_lease):
        nonlocal hits
        hits += 1
        raise OSError("transient publish failure")

    monkeypatch.setattr(accounts, "_publish_staging", failing_publish)
    payload = {"command_key": "publish-retry", "initial_cash": "10.00"}
    try:
        with pytest.raises(BootstrapApplicationError):
            workbench.execute("initialize_account", payload)
        assert hits == 1, "fault injection must actually hit the publish branch"
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / ".paper-account-setup.pending.sqlite3").exists()
        monkeypatch.setattr(accounts, "_publish_staging", original_publish)
        assert workbench.execute("initialize_account", payload)["initial_cash"] == "10.00"
    finally:
        application.close()
        lease.close()


def test_windows_rename_publish_failure_cleans_owned_staging_and_retries(
    tmp_path, monkeypatch
):
    import aq_next.paper_account as accounts

    if os.name != "nt":
        pytest.skip("Windows os.rename publication branch")
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    original_rename = accounts.os.rename
    hits = 0

    def failing_rename(source, destination):
        nonlocal hits
        hits += 1
        raise OSError("transient publish failure")

    monkeypatch.setattr(accounts.os, "rename", failing_rename)
    payload = {"command_key": "win-rename-retry", "initial_cash": "11.00"}
    try:
        with pytest.raises(BootstrapApplicationError):
            workbench.execute("initialize_account", payload)
        assert hits == 1, "Windows rename injection must actually hit"
        assert not (profile / "paper.sqlite3").exists()
        assert not (profile / ".paper-account-setup.pending.sqlite3").exists()
        monkeypatch.setattr(accounts.os, "rename", original_rename)
        assert workbench.execute("initialize_account", payload)["initial_cash"] == "11.00"
    finally:
        application.close()
        lease.close()


def test_preexisting_valid_staging_survives_a_later_failed_publish(tmp_path, monkeypatch):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    staging = profile / ".paper-account-setup.pending.sqlite3"
    staging.write_bytes(accounts._empty_database_bytes())
    before = staging.stat()
    before_digest = hashlib.sha256(staging.read_bytes()).hexdigest()
    hits = 0

    lease = ProfileLease.acquire(profile)

    def fail_publish(_staging, _target, *, profile_lease):
        nonlocal hits
        hits += 1
        raise OSError("transient publication failure")

    monkeypatch.setattr(accounts, "_publish_staging", fail_publish)
    try:
        with pytest.raises(PaperAccountError):
            accounts._prepare_empty_database(profile, lease, lambda: None)
        assert hits == 1, "fault injection must actually hit the publish branch"
        assert staging.exists(), "a prior attempt's inode must not be cleaned"
        after = staging.stat()
        assert (after.st_dev, after.st_ino) == (before.st_dev, before.st_ino)
        assert hashlib.sha256(staging.read_bytes()).hexdigest() == before_digest
    finally:
        monkeypatch.undo()
    # Reused staging remains a valid next-attempt starting point.
    accounts._prepare_empty_database(profile, lease, lambda: None)
    assert (profile / "paper.sqlite3").exists()
    assert not staging.exists()
    assert accounts.inspect_account_setup(profile)["status"] == "EMPTY"
    lease.close()


def test_post_link_unlink_failure_state_has_a_recoverable_cleanup_path(tmp_path):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    staging = profile / ".paper-account-setup.pending.sqlite3"
    target = profile / "paper.sqlite3"
    staging.write_bytes(accounts._empty_database_bytes())
    created = staging.stat()
    identity = (created.st_dev, created.st_ino)

    # Exact filesystem state after POSIX link succeeds and staging.unlink fails.
    os.link(staging, target)
    assert target.stat().st_nlink == 2
    accounts._remove_owned_staging(
        profile, staging, identity, profile_lease=lease
    )

    assert not staging.exists(), "known staging alias must be released after publication"
    assert target.stat().st_nlink == 1
    assert accounts.inspect_account_setup(profile)["status"] == "EMPTY"
    lease.close()


def test_account_inspection_does_not_release_publish_alias(tmp_path):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    staging = profile / accounts._SETUP_STAGING_NAME
    target = profile / "paper.sqlite3"
    staging.write_bytes(accounts._empty_database_bytes())
    os.link(staging, target)
    before = target.stat()

    assert accounts.inspect_account_setup(profile)["status"] == "EMPTY"
    assert staging.exists(), "read-only inspection must leave the staging alias untouched"
    after = target.stat()
    assert (after.st_dev, after.st_ino, after.st_nlink) == (
        before.st_dev,
        before.st_ino,
        2,
    )


def test_initialize_recovers_from_posix_dual_hardlink_crash_state(tmp_path):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    staging = profile / ".paper-account-setup.pending.sqlite3"
    target = profile / "paper.sqlite3"
    lease = ProfileLease.acquire(profile)
    staging.write_bytes(accounts._empty_database_bytes())
    os.link(staging, target)
    assert target.stat().st_nlink == 2

    assert accounts._release_known_publish_alias(profile, profile_lease=lease) is True
    assert not staging.exists()
    assert target.stat().st_nlink == 1
    assert accounts.inspect_account_setup(profile)["status"] == "EMPTY"

    try:
        receipt = accounts.initialize_account(
            profile,
            lease,
            command_key="dual-link-recover",
            initial_cash="42.00",
            precommit_guard=lambda: None,
        )
        assert receipt["initial_cash"] == "42.00"
        assert accounts.inspect_account_setup(profile)["status"] == "COMPLETE"
        assert not staging.exists()
    finally:
        lease.close()


def test_unknown_dual_hardlink_bytes_are_not_released_as_publish_alias(tmp_path):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    staging = profile / ".paper-account-setup.pending.sqlite3"
    target = profile / "paper.sqlite3"
    lease = ProfileLease.acquire(profile)
    staging.write_bytes(b"not the known empty schema")
    os.link(staging, target)
    assert accounts._release_known_publish_alias(profile, profile_lease=lease) is False
    assert staging.exists()
    assert target.stat().st_nlink == 2
    lease.close()


def test_open_success_fstat_failure_does_not_leave_blocking_orphan_staging(
    tmp_path, monkeypatch
):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    original_open = accounts.os.open
    original_fstat = accounts.os.fstat
    injected: set[int] = set()

    def tracking_open(path, flags, mode=0o777, **kwargs):
        fd = original_open(path, flags, mode, **kwargs)
        injected.add(fd)
        return fd

    def failing_fstat(fd):
        if fd in injected:
            raise OSError("injected fstat failure after staging create")
        return original_fstat(fd)

    monkeypatch.setattr(accounts.os, "open", tracking_open)
    monkeypatch.setattr(accounts.os, "fstat", failing_fstat)
    staging = profile / ".paper-account-setup.pending.sqlite3"
    try:
        with pytest.raises(PaperAccountError) as failure:
            accounts._prepare_empty_database(profile, lease, lambda: None)
        assert failure.value.code == "PAPER_ACCOUNT_STORAGE_UNAVAILABLE"
        assert not staging.exists(), "orphan staging after open/fstat gap"
        monkeypatch.setattr(accounts.os, "fstat", original_fstat)
        accounts._prepare_empty_database(profile, lease, lambda: None)
        assert (profile / "paper.sqlite3").exists()
        assert accounts.inspect_account_setup(profile)["status"] == "EMPTY"
    finally:
        monkeypatch.undo()
        lease.close()


def test_atomic_publish_never_replaces_target_created_by_a_racer(tmp_path, monkeypatch):
    import aq_next.paper_account as accounts

    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    original_publish = accounts._publish_staging
    protected = b"racing writer target bytes"

    def racing_publish(staging, target, *, profile_lease):
        target.write_bytes(protected)
        return original_publish(staging, target, profile_lease=profile_lease)

    monkeypatch.setattr(accounts, "_publish_staging", racing_publish)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "initialize_account", {"command_key": "race", "initial_cash": "10.00"}
            )
        assert failure.value.code == "PAPER_ACCOUNT_CREATE_RACE"
        assert (profile / "paper.sqlite3").read_bytes() == protected
        assert not (profile / ".paper-account-setup.pending.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_unknown_reserved_staging_bytes_are_preserved_and_block_publication(tmp_path):
    profile = tmp_path / "profile"
    application, lease, workbench = _application(profile)
    staging = profile / ".paper-account-setup.pending.sqlite3"
    staging.write_bytes(b"unknown user bytes")
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            workbench.execute(
                "initialize_account", {"command_key": "blocked", "initial_cash": "10.00"}
            )
        assert failure.value.code == "PAPER_ACCOUNT_STAGING_UNTRUSTED"
        assert staging.read_bytes() == b"unknown user bytes"
        assert not (profile / "paper.sqlite3").exists()
    finally:
        application.close()
        lease.close()


def test_readonly_preflight_rejects_legacy_initialize_without_changing_bytes(tmp_path):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    try:
        store = PaperLedgerStore(
            profile / "paper.sqlite3", policies={}, calendars={}, profile_lease=lease
        )
        assert store.initialize("legacy", "10.00", origin="PAPER_DEFAULT") is None
        path = profile / "paper.sqlite3"
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        with pytest.raises(PaperAccountError):
            inspect_initialized_account(profile)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == before
        assert _counts(path) == (1, 1, 0)
    finally:
        lease.close()


def test_readonly_preflight_rejects_sidecar_without_opening_database(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    workbench.execute(
        "initialize_account", {"command_key": "sidecar", "initial_cash": "1.00"}
    )
    application.close()
    lease.close()
    path = application.profile_dir / "paper.sqlite3"
    sidecar = Path(str(path) + "-journal")
    sidecar.write_bytes(b"foreign-hot-journal")
    before = path.read_bytes()
    next_lease = ProfileLease.acquire(application.profile_dir)
    try:
        with pytest.raises(BootstrapApplicationError) as failure:
            create_bootstrap_application(application.profile_dir, next_lease)
        assert failure.value.code == "PAPER_BOOTSTRAP_PARTIAL_CORE_STATE"
        assert path.read_bytes() == before
        assert sidecar.read_bytes() == b"foreign-hot-journal"
    finally:
        next_lease.close()


def test_legacy_initialize_and_failed_new_transaction_keep_original_behavior(tmp_path):
    lease = ProfileLease.acquire(tmp_path)
    try:
        legacy = PaperLedgerStore(
            tmp_path / "legacy.sqlite3", policies={}, calendars={}, profile_lease=lease
        )
        assert legacy.initialize("legacy", "0.00", origin="SYNTHETIC") is None
        assert _counts(legacy.path) == (1, 1, 0)

        def fault(stage):
            if stage == "after_command":
                raise RuntimeError("transaction fault")
        failed = PaperLedgerStore(
            tmp_path / "failed.sqlite3", policies={}, calendars={},
            profile_lease=lease, fault=fault
        )
        with pytest.raises(RuntimeError, match="transaction fault"):
            failed.initialize(
                "paper-account-00000000000000000000000000000000",
                "1.00",
                origin="PAPER_DEFAULT",
                command_key="atomic",
            )
        assert failed.path.exists()
        assert _counts(failed.path) == (0, 0, 0)
    finally:
        lease.close()


def test_strict_workbench_request_and_all_other_actions_remain_closed(tmp_path):
    application, lease, workbench = _application(tmp_path / "profile")
    try:
        for payload in (
            {},
            {"command_key": "x"},
            {"command_key": "x", "initial_cash": "1.00", "account_id": "forged"},
        ):
            with pytest.raises(BootstrapApplicationError) as failure:
                workbench.execute("initialize_account", payload)
            assert failure.value.code == "ACCOUNT_INITIALIZATION_REQUEST_INVALID"
        for action in ("research", "accept", "pause", "resume", "stop"):
            with pytest.raises(BootstrapApplicationError) as failure:
                workbench.execute(action, {})
            assert failure.value.code == "PAPER_BOOTSTRAP_NOT_READY"
        # Hand import is reachable before the Paper host opens, but the import
        # contract still refuses a malformed request.
        with pytest.raises(ValueError, match="IMPORT_REQUEST_INVALID"):
            workbench.execute("import", {})
        state = workbench.status()
        assert state["runtime"] is state["scheduler"] is state["validation"] is None
        assert state["broker_enabled"] is state["live_enabled"] is False
        assert "ledger_capability" not in json.dumps(state)
    finally:
        application.close()
        lease.close()


def test_http_initialization_uses_strict_payload_and_projects_authoritative_state(tmp_path):
    from aq_next.desktop import start_backend
    from aq_next.web import handler_for_bootstrap

    application, lease, _workbench = _application(tmp_path / "profile")
    backend = start_backend(handler=handler_for_bootstrap(application))
    try:
        with urlopen(backend.url + "workbench.js", timeout=3) as response:
            prefix = response.read().decode().splitlines()[0]
        token = json.loads(prefix.removeprefix("window.__AQN_TOKEN=").removesuffix(";"))

        def post(payload):
            request = Request(
                backend.url + "api/workbench/initialize_account",
                data=json.dumps(payload).encode(),
                headers={"Content-Type": "application/json", "X-AQN-CSRF": token},
            )
            with urlopen(request, timeout=3) as response:
                return json.load(response)

        payload = {"command_key": "http-init", "initial_cash": "999999999999999999.99"}
        receipt = post(payload)
        assert post(payload) == receipt
        with pytest.raises(HTTPError) as forged:
            post({**payload, "account_id": "client-chosen"})
        assert forged.value.code == 422
        with urlopen(backend.url + "api/workbench", timeout=3) as response:
            state = json.load(response)
        assert state["stage"] == "ACCOUNT_SETUP_NOT_READY"
        assert state["runtime"] is state["scheduler"] is state["validation"] is None
        assert state["account_setup"]["can_initialize"] is False
        assert state["account_setup"]["account"]["account_id"] == receipt["account_id"]
        assert _counts(application.profile_dir / "paper.sqlite3") == (1, 1, 1)
    finally:
        backend.close()
        application.close()
        lease.close()
