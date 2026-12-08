from __future__ import annotations

from datetime import datetime
from copy import deepcopy
from pathlib import Path
from threading import Event, RLock, Thread
from types import SimpleNamespace

import pytest

from aq_next.data.snapshots import SnapshotStore
from aq_next.execution.close_available import (
    CloseAvailableError,
    available_from_initial_lots,
    build_plan,
)
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_application import PaperApplication, PaperApplicationError, _AutomaticPermitGate
from aq_next.paper_scheduler import BoundedClock, PaperScheduler, ScheduleManifest
from aq_next.paper_session import PaperSessionStore
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    ClockReading,
    PaperLedgerStore,
)
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError
from aq_next.runtime import ApplicationRuntime, ApplicationRuntimeError
from aq_next.runtime_activity import RuntimeActivity
from aq_next.portfolio_view import indicative_portfolio

import os


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _close_control_owners()
        _lease_support.clear()
def _register_as_issued(application):
    """把合成单元对象登记为 factory-issued（镜像工厂登记路径；断言强度不变）。"""
    import weakref as _weakref
    from aq_next.paper_application import _ISSUED_APPLICATIONS
    _ISSUED_APPLICATIONS[id(application)] = _weakref.ref(application)



TARGET = "2026-09-22"
SYMBOL = "CN.SH.600000"
CALENDAR = ("2026-09-21", TARGET, "2026-09-23", "2026-09-24")

PREVIEW_REQUEST = "AQN-PAPER-MANUAL-ORDER-PREVIEW-REQUEST/1"
CONFIRM_REQUEST = "AQN-PAPER-MANUAL-ORDER-CONFIRM-REQUEST/1"

_CONTROL_SCHEDULERS: dict[str, PaperScheduler] = {}


def _ensure_control_owner(runtime: ApplicationRuntime) -> PaperScheduler:
    """Bind this Runtime to its profile's single emergency-control owner.

    ``PaperScheduler.create`` refuses a second durable owner for one profile, so
    the owner is created once per profile and reused by later Runtimes over the
    same root (restart recovery). Binding the same owner twice is idempotent.
    """
    profile = Path(runtime._profile_dir)
    lease = runtime.profile_lease
    key = str(profile.resolve())
    scheduler = _CONTROL_SCHEDULERS.get(key)
    if scheduler is None:
        scheduler = PaperScheduler.create(
            profile,
            profile_lease=lease,
            manifest=ScheduleManifest(
                schedule_id="close-control",
                version=1,
                calendar_id="calendar@close/1",
                trading_days=CALENDAR,
                run_times=("10:00:00",),
                window_start="09:30:00",
                window_end="14:55:00",
                freeze_time="15:00:00",
            ),
            command_key="create-close-control",
            runner=lambda _task: {},
        )
        _CONTROL_SCHEDULERS[key] = scheduler
    runtime.bind_emergency_control_owner(scheduler)
    return scheduler


def _close_control_owners() -> None:
    for scheduler in list(_CONTROL_SCHEDULERS.values()):
        scheduler.close()
    _CONTROL_SCHEDULERS.clear()


def _preview_request(runtime: ApplicationRuntime, command_key: str) -> dict:
    state = runtime._ledger.snapshot()
    return {
        "schema": PREVIEW_REQUEST,
        "command_key": command_key,
        "operation": "CLOSE_AVAILABLE",
        "account_id": state["account_id"],
        "expected_ledger_version": state["version"],
    }


def _confirm_request(shown: dict, command_key: str) -> dict:
    return {
        "schema": CONFIRM_REQUEST,
        "command_key": command_key,
        "preview_id": shown["preview_id"],
        "preview_digest": shown["preview_digest"],
        "expected_account_id": shown["account_id"],
        "expected_ledger_version": shown["ledger_version"],
    }


def _frozen_preview(
    runtime: ApplicationRuntime, command_key: str, *,
    policy_id: str = "paper@close/1", calendar_id: str = "calendar@close/1",
) -> dict:
    """Freeze one exact close preview and require it to be confirmable.

    A preview already frozen for this key is recovered from its durable record
    instead of being re-requested against a later Ledger version: the frozen
    aggregate, not a fresh one, is what an operator confirms.
    """
    _ensure_control_owner(runtime)
    shown = runtime.read_close_available_preview(command_key=command_key)
    if shown is None:
        shown = runtime.preview_close_available(
            request=_preview_request(runtime, command_key),
            policy_id=policy_id,
            calendar_id=calendar_id,
        )
    assert shown["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1", shown
    assert shown["operation"] == "CLOSE_AVAILABLE", shown
    assert shown["status"] == "PREVIEW_READY", shown
    assert shown["confirmable"] is True, shown
    return shown


def _refused_preview(
    runtime: ApplicationRuntime, command_key: str, *,
    policy_id: str = "paper@close/1", calendar_id: str = "calendar@close/1",
) -> dict:
    """Freeze one close preview whose current state forbids confirmation."""
    _ensure_control_owner(runtime)
    shown = runtime.read_close_available_preview(command_key=command_key)
    if shown is None:
        shown = runtime.preview_close_available(
            request=_preview_request(runtime, command_key),
            policy_id=policy_id,
            calendar_id=calendar_id,
        )
    assert shown["schema"] == "AQN-PAPER-MANUAL-ORDER-PREVIEW/1", shown
    assert shown["operation"] == "CLOSE_AVAILABLE", shown
    assert shown["status"] != "PREVIEW_READY", shown
    assert shown["confirmable"] is False, shown
    return shown


def _close(
    runtime: ApplicationRuntime, command_key: str, *,
    policy_id: str = "paper@close/1", calendar_id: str = "calendar@close/1",
) -> dict:
    """Close only through the frozen preview plus its explicit confirmation."""
    shown = _frozen_preview(
        runtime, command_key, policy_id=policy_id, calendar_id=calendar_id,
    )
    return runtime.confirm_close_available_preview(
        request=_confirm_request(shown, command_key),
    )


class _Clock:
    value = f"{TARGET}T10:00:00+08:00"

    def __call__(self) -> ClockReading:
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "TEST_BOUNDED_CLOCK")


def _policy():
    return paper_default_policy_from_config(
        policy_id="paper@close/1",
        known_at="2026-09-21T00:00:00+08:00",
        instruments=(SYMBOL,),
        max_position_lots=10,
    )


def _lot(lot_id: str, quantity: int, *, sellable_date: str = TARGET) -> dict:
    return {
        "instrument_id": SYMBOL,
        "quantity": quantity,
        "sellable_date": sellable_date,
        "cost": f"{quantity * 9}.00",
        "order_id": lot_id,
    }


def _state(*, lots=(), orders=None, enabled=True) -> dict:
    return {
        "origin": "PAPER_DEFAULT",
        "account_id": "paper-close-account",
        "version": 7,
        "new_enabled": enabled,
        "hard_lock": False,
        "timing_pending": [],
        "lots": list(lots),
        "orders": dict(orders or {}),
    }


def _plan(state: dict, *, resolver=lambda *_: "9.05") -> dict:
    return build_plan(
        command_key="close-batch-1",
        state=state,
        target_date=TARGET,
        policy=_policy(),
        policy_id="paper@close/1",
        calendar_id="calendar@close/1",
        price_resolver=resolver,
    )


def test_empty_account_has_no_children() -> None:
    plan = _plan(_state())

    assert plan["items"] == []


def test_fully_closed_history_lots_are_ignored() -> None:
    closed = _lot("L-closed", 0)

    assert _plan(_state(lots=(closed,)))["items"] == []


def test_rebuy_after_a_closed_lot_binds_only_the_new_positive_lot() -> None:
    closed = _lot("L-closed", 0)
    rebuy = _lot("L-rebuy", 100)

    plan = _plan(_state(lots=(closed, rebuy)))
    item = plan["items"][0]

    assert [lot["lot_id"] for lot in item["initial_lots"]] == ["L-rebuy"]
    assert item["initial_lots"][0]["position_index"] == 1
    assert [child["quantity"] for child in item["children"]] == [100]


def test_real_buy_sell_rebuy_history_keeps_zero_lot_and_closes_only_rebuy(
    tmp_path: Path,
) -> None:
    clock = _Clock()
    clock.value = "2026-09-21T10:00:00+08:00"
    policy = _policy()
    ledger = PaperLedgerStore(
        tmp_path / "cycle.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'cycle.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR},
        clock=clock,
    )
    ledger.initialize("cycle-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("cycle-resume", ledger.snapshot()["version"], "resume")
    coordinator = PaperCoordinator(ledger, tmp_path / "cycle-jobs.sqlite3", profile_lease=ledger.profile_lease)

    def submit_and_fill(key: str, side: str, day: str, minute: int):
        clock.value = f"{day}T10:{minute:02d}:00+08:00"
        accepted = coordinator.submit_manual_order(
            command_key=key,
            instrument_id=SYMBOL,
            side=side,
            quantity=100,
            limit_price="9.05",
            target_date=day,
            policy_id=policy.policy_id,
            calendar_id="calendar@close/1",
        )
        order = ledger.snapshot()["orders"][accepted["order_id"]]
        clock.value = f"{day}T10:{minute + 1:02d}:00+08:00"
        evidence = {
            "origin": "OBSERVED_FREE",
            "instrument_id": SYMBOL,
            "target_date": day,
            "price_basis": "RAW",
            "policy_id": policy.policy_id,
            "available_at": f"{day}T10:{minute:02d}:30+08:00",
            "kind": "EVENT",
            "price": "9.05",
            "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
            "fee_resolution": "DETERMINED",
            "liquidity_basis": "TRADE",
            "executable_quantity": 100,
            "occurred_at": f"{day}T10:{minute:02d}:15+08:00",
            "event_reference": f"cycle:{key}",
            "timing_policy_id": INTRADAY_MARKET_EVENT_TIMING,
            "execution_policy_digest": order["execution_policy_digest"],
        }
        filled = coordinator.confirm(
            "fill-" + key, accepted["order_id"], evidence
        )
        assert filled["state"] == "FILLED"

    submit_and_fill("cycle-buy-1", "BUY", "2026-09-21", 0)
    submit_and_fill("cycle-sell-1", "SELL", TARGET, 0)
    sold = ledger.snapshot()
    sold_before = deepcopy(sold)
    empty_value = indicative_portfolio(sold, {}, now=datetime.fromisoformat(clock.value))
    assert empty_value["net_asset_estimate"] == sold["cash"]
    assert empty_value["unrealized_pnl_estimate"] == "0.00"
    assert empty_value["ledger_version"] == sold["version"]
    assert sold == sold_before == ledger.snapshot()
    submit_and_fill("cycle-buy-2", "BUY", TARGET, 3)
    state = ledger.snapshot()
    assert [lot["quantity"] for lot in state["lots"]] == [0, 100]
    marks = {SYMBOL: {"instrument_id": SYMBOL, "price": "9.05", "provider": "controlled",
                      "as_of": clock.value, "cache_age_seconds": 0,
                      "display_only": True, "execution_evidence": False}}
    state_before = deepcopy(state)
    rebuy_value = indicative_portfolio(state, marks, now=datetime.fromisoformat(clock.value))
    assert rebuy_value["status"] == "INDICATIVE"
    assert rebuy_value["market_value_estimate"] == "905.00"
    assert rebuy_value["positions"][0]["quantity"] == 100
    assert rebuy_value["ledger_version"] == state["version"]
    assert state == state_before == ledger.snapshot()

    plan = build_plan(
        command_key="cycle-close-rebuy",
        state=state,
        target_date="2026-09-23",
        policy=policy,
        policy_id=policy.policy_id,
        calendar_id="calendar@close/1",
        price_resolver=lambda *_: "9.05",
    )

    assert plan["items"][0]["planned_quantity"] == 100
    assert [lot["lot_id"] for lot in plan["items"][0]["initial_lots"]] == [
        state["lots"][1]["order_id"]
    ]
    assert plan["items"][0]["initial_lots"][0]["position_index"] == 1


def test_t1_reserved_missing_quote_and_policy_split_are_explicit() -> None:
    pending = {
        "state": "ACCEPTED",
        "terms": {"side": "SELL", "instrument_id": SYMBOL},
        "lot_allocations": [{"lot_id": "L-sellable", "quantity": 50}],
    }
    state = _state(
        lots=(
            _lot("L-sellable", 250),
            _lot("L-t1", 100, sellable_date="2026-09-23"),
        ),
        orders={"O-existing": pending},
    )

    plan = _plan(state)
    item = plan["items"][0]

    assert item["held_quantity"] == 350
    assert item["initial_sellable_quantity"] == 250
    assert item["reserved_quantity"] == 50
    assert item["planned_quantity"] == 200
    assert [child["quantity"] for child in item["children"]] == [100, 100]
    assert item["initial_residual_reasons"] == [
        "T1_NOT_SELLABLE",
        "RESERVED_BY_PENDING_SELL",
    ]
    assert {lot["lot_id"] for lot in item["initial_lots"]} == {
        "L-sellable",
        "L-t1",
    }

    unavailable = _plan(state, resolver=lambda *_: (_ for _ in ()).throw(RuntimeError("quote offline")))
    unavailable_item = unavailable["items"][0]
    assert unavailable_item["planned_quantity"] == 0
    assert unavailable_item["children"] == []
    assert unavailable_item["initial_residual_reasons"][-1] == "MISSING_QUOTE"


def test_lot_proof_ignores_fresh_lots_but_rejects_original_changes() -> None:
    plan = _plan(_state(lots=(_lot("L-original", 100),)))
    item = plan["items"][0]
    current = _state(lots=(_lot("L-original", 100), _lot("L-fresh", 100)))
    current["_close_target_date"] = TARGET

    assert available_from_initial_lots(current, item) == 100

    changed = _state(lots=(_lot("L-original", 99), _lot("L-fresh", 101)))
    changed["_close_target_date"] = TARGET
    with pytest.raises(CloseAvailableError) as failure:
        available_from_initial_lots(changed, item)
    assert failure.value.code == "CLOSE_AVAILABLE_INITIAL_LOT_CHANGED"


def test_unrelated_reservation_after_plan_fails_closed() -> None:
    plan = _plan(_state(lots=(_lot("L-original", 100),)))
    item = plan["items"][0]
    current = _state(
        lots=(_lot("L-original", 100),),
        orders={
            "O-other": {
                "state": "ACCEPTED",
                "terms": {"side": "SELL", "instrument_id": SYMBOL},
                "lot_allocations": [{"lot_id": "L-original", "quantity": 100}],
            }
        },
    )
    current["_close_target_date"] = TARGET

    with pytest.raises(CloseAvailableError) as failure:
        available_from_initial_lots(current, item)
    assert failure.value.code == "CLOSE_AVAILABLE_INITIAL_LOT_RESERVATION_CHANGED"


def _seed_lots(ledger: PaperLedgerStore, lots: list[dict]) -> None:
    """Create an integrity-checked isolated fixture state before session binding."""
    with ledger._transaction() as db:
        state = ledger._load(db)
        state["lots"] = lots
        state["version"] += 1
        ledger._save(db, state, "TEST_SEED_CLOSE_AVAILABLE", {"fixture": True})


def _runtime_bundle(tmp_path: Path, *, lots: list[dict]):
    profile = tmp_path / "profile"
    profile.mkdir()
    lease = _lease_support.at(profile)
    clock = _Clock()
    policy = _policy()
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR},
        clock=clock,
    )
    ledger.initialize("paper-close-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume-fixture", ledger.snapshot()["version"], "resume")
    _seed_lots(ledger, lots)
    coordinator = PaperCoordinator(
        ledger,
        profile / "paper-jobs.sqlite3", profile_lease=ledger.profile_lease,
        price_resolver=lambda instrument, target, side: (
            "9.05" if (instrument, target, side) == (SYMBOL, TARGET, "SELL") else None
        ),
    )
    coordinator.initialize_storage()
    store = PaperSessionStore.create(
        profile,
        profile_lease=lease,
        ledger_state=ledger.snapshot(),
        strategy_version="CLOSE-TEST@1",
        configuration_digest="0" * 64,
        jobs_path=coordinator.jobs_path,
    )
    snapshots = SnapshotStore(profile / "imports", profile_lease=_lease_support.for_import_dir(profile / 'imports'))
    runtime = ApplicationRuntime(
        profile_dir=profile,
        snapshot_store=snapshots,
        budget_client=object(),
        ledger=ledger,
        coordinator=coordinator,
        strategy_version="CLOSE-TEST@1",
        research_clock=lambda: datetime.fromisoformat(clock.value),
        session_store=store,
    )
    return profile, lease, clock, policy, snapshots, ledger, runtime


def _reopen(
    profile: Path, lease: ProfileLease, clock, policy, snapshots,
    *, strategy_version: str = "CLOSE-TEST@1", configuration_digest: str = "0" * 64,
):
    """Rebuild the Runtime over the same durable profile, owner included."""
    store = PaperSessionStore.open(
        profile, profile_lease=lease, configuration_digest=configuration_digest,
    )
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        profile_lease=_lease_support.for_path(profile / "paper.sqlite3"),
        policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR},
        clock=clock,
    )
    coordinator = PaperCoordinator(
        ledger, profile / "paper-jobs.sqlite3", profile_lease=ledger.profile_lease,
        price_resolver=lambda *_: "9.05",
    )
    runtime = ApplicationRuntime(
        profile_dir=profile,
        snapshot_store=snapshots,
        budget_client=object(),
        ledger=ledger,
        coordinator=coordinator,
        strategy_version=strategy_version,
        research_clock=lambda: datetime.fromisoformat(clock.value),
        session_store=store,
    )
    _ensure_control_owner(runtime)
    return runtime, ledger, store


def test_runtime_submits_split_orders_without_claiming_fill(tmp_path: Path) -> None:
    profile, lease, _clock, _policy_value, _snapshots, ledger, runtime = _runtime_bundle(
        tmp_path, lots=[_lot("L-1", 250)]
    )
    try:
        confirmation = _close(runtime, "close-all-1")

        assert confirmation["schema"] == "AQN-PAPER-MANUAL-ORDER-CONFIRM/1"
        assert confirmation["operation"] == "CLOSE_AVAILABLE"
        assert confirmation["status"] == "SUBMITTED"
        assert confirmation["preview_id"]
        result = confirmation["operation_receipt"]
        assert result["status"] == "SUBMITTED"
        assert result["completion_state"] == "AWAITING_FILLS"
        assert result["receipt_state_meaning"] == "ACCEPTED_IS_NOT_FILLED"
        item = result["items"][0]
        assert item["planned_quantity"] == 250
        assert item["submitted_quantity"] == 250
        assert item["accepted_receipt_quantity"] == 250
        assert item["pending_fill_quantity"] == 250
        assert item["filled_quantity"] == 0
        assert item["residual_quantity"] == 0
        assert item["residual_scope"] == "INITIAL_BATCH_UNSUBMITTED"
        assert item["current_position_quantity"] == 250
        assert [receipt["state"] for receipt in item["receipts"]] == [
            "ACCEPTED",
            "ACCEPTED",
            "ACCEPTED",
        ]
        state = ledger.snapshot()
        assert sum(lot["quantity"] for lot in state["lots"]) == 250
        assert len(state["orders"]) == 3
        assert all(order["state"] == "ACCEPTED" for order in state["orders"].values())
        assert profile.is_dir()
    finally:
        lease.close()


def test_runtime_reports_partial_and_retry_only_submits_missing_child(tmp_path: Path) -> None:
    _profile, lease, _clock, _policy_value, _snapshots, ledger, runtime = _runtime_bundle(
        tmp_path, lots=[_lot("L-1", 200)]
    )
    original = runtime.submit_manual_order
    calls = 0

    def fail_second(**kwargs):
        nonlocal calls
        calls += 1
        if calls == 2:
            raise ApplicationRuntimeError("INJECTED_SECOND_CHILD_FAILURE", "fixture")
        return original(**kwargs)

    runtime.submit_manual_order = fail_second
    try:
        partial = _close(runtime, "close-partial")["operation_receipt"]
        assert partial["status"] == "PARTIAL"
        assert partial["items"][0]["submitted_quantity"] == 100
        assert partial["items"][0]["residual_quantity"] == 100
        assert partial["items"][0]["residual_reasons"] == [
            "INJECTED_SECOND_CHILD_FAILURE"
        ]
        assert len(ledger.snapshot()["orders"]) == 1

        runtime.submit_manual_order = original
        completed_submission = _close(runtime, "close-partial")["operation_receipt"]
        assert completed_submission["status"] == "SUBMITTED"
        assert completed_submission["items"][0]["submitted_quantity"] == 200
        assert len(ledger.snapshot()["orders"]) == 2
    finally:
        lease.close()


def test_close_plan_and_child_receipts_recover_idempotently(tmp_path: Path) -> None:
    profile, lease, clock, policy, snapshots, ledger, runtime = _runtime_bundle(
        tmp_path, lots=[_lot("L-1", 200)]
    )
    try:
        first = _close(runtime, "close-restart")["operation_receipt"]
        first_ids = [receipt["order_id"] for receipt in first["items"][0]["receipts"]]

        recovered, reopened_ledger, reopened_store = _reopen(
            profile, lease, clock, policy, snapshots,
        )

        replay = _close(recovered, "close-restart")["operation_receipt"]
        replay_ids = [receipt["order_id"] for receipt in replay["items"][0]["receipts"]]

        assert replay_ids == first_ids
        assert len(reopened_ledger.snapshot()["orders"]) == 2
        _meta, rows = reopened_store.load()
        assert [kind for _key, kind, _body, _hash, _seq in rows].count(
            "CLOSE_AVAILABLE_PLAN"
        ) == 1
        assert [kind for _key, kind, _body, _hash, _seq in rows].count("CONTROL") == 2
    finally:
        lease.close()


def test_runtime_refuses_close_while_paused(tmp_path: Path) -> None:
    _profile, lease, _clock, _policy_value, _snapshots, ledger, runtime = _runtime_bundle(
        tmp_path, lots=[_lot("L-1", 100)]
    )
    try:
        runtime.pause("pause-before-close")

        shown = _refused_preview(runtime, "paused-close")
        assert shown["error_code"] == "CLOSE_AVAILABLE_PAUSED"
        assert shown["reason"] == "CLOSE_AVAILABLE_PAUSED"

        with pytest.raises(ApplicationRuntimeError) as failure:
            runtime.confirm_close_available_preview(
                request=_confirm_request(shown, "paused-close"),
            )
        assert failure.value.code == "CLOSE_AVAILABLE_CONFIRMATION_REQUIRED"
        assert ledger.snapshot()["orders"] == {}
    finally:
        lease.close()


def test_application_lock_serializes_close_with_scheduler_tick() -> None:
    entered = Event()
    release = Event()
    ticked = Event()

    class _Runtime:
        _ledger = SimpleNamespace(snapshot=lambda: {"new_enabled": True})

        def close_available(self, **_kwargs):
            entered.set()
            assert release.wait(2)
            return {"status": "NO_AVAILABLE"}

    class _Scheduler:
        def tick(self, _clock):
            ticked.set()
            return {"status": "DONE"}

        def status(self):
            return {}

        def team_recovery_status(self):
            # ``tick`` consults the Scheduler's committed team recovery state on
            # every round; a bare stub must answer, and an empty mapping means
            # "no committed recovery" so the tick falls through to the normal
            # round instead of raising AttributeError.
            return {}

    application = object.__new__(PaperApplication)
    _register_as_issued(application)
    application._intervention_gate = _AutomaticPermitGate()
    application._lock = RLock()
    application._closed = False
    application._closing = False
    application._auto_tick = False
    application._scheduler_thread = None
    application._scheduler_error = None
    application._current_round_key = None
    # A bare __new__ fixture must still carry the dispatch bookkeeping that
    # ``tick`` reserves and releases around the synchronous Scheduler call.
    application._active_research_dispatches = 0
    application._research_dispatch_idle = Event()
    application._research_dispatch_idle.set()
    application._runtime = _Runtime()
    application._scheduler = _Scheduler()
    application._activity = RuntimeActivity()
    application._spec = SimpleNamespace(
        policy=SimpleNamespace(policy_id="paper@close/1"),
        calendar_id="calendar@close/1",
    )
    application.status = lambda: {"status": "READY", "reasons": []}
    clock = BoundedClock(
        datetime.fromisoformat(f"{TARGET}T10:00:00+08:00"),
        datetime.fromisoformat(f"{TARGET}T10:00:00+08:00"),
        "TEST_BOUNDED_CLOCK",
    )

    close_thread = Thread(
        target=lambda: application.close_available(command_key="serialized-close")
    )
    tick_thread = Thread(target=lambda: application.tick(clock))
    close_thread.start()
    assert entered.wait(1)
    tick_thread.start()
    assert not ticked.wait(0.1)
    release.set()
    close_thread.join(2)
    tick_thread.join(2)

    assert not close_thread.is_alive()
    assert not tick_thread.is_alive()
    assert ticked.is_set()
    assert application.activity_status()["last_completed"]["status"] == "DONE"


def test_application_close_does_not_resume_a_paused_account() -> None:
    application = object.__new__(PaperApplication)
    _register_as_issued(application)
    application._intervention_gate = _AutomaticPermitGate()
    application._lock = RLock()
    application._closed = False
    application._spec = SimpleNamespace(
        policy=SimpleNamespace(policy_id="paper@close/1"),
        calendar_id="calendar@close/1",
    )
    application._runtime = SimpleNamespace(
        _ledger=SimpleNamespace(snapshot=lambda: {"new_enabled": False})
    )
    application._activity = RuntimeActivity()
    application._auto_tick = False
    application._scheduler_thread = None
    application._scheduler_error = None
    application.status = lambda: {"status": "READY", "reasons": []}

    with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_PAUSED"):
        application.close_available(command_key="paused")

    assert application.activity_status()["last_completed"] == {
        "operation": "CLOSE_AVAILABLE",
        "status": "FAILED",
        "error": "PAPER_APPLICATION_PAUSED",
        "finished_at": application.activity_status()["last_completed"]["finished_at"],
    }


def test_activity_status_does_not_wait_for_application_trade_lock() -> None:
    application = object.__new__(PaperApplication)
    _register_as_issued(application)
    application._intervention_gate = _AutomaticPermitGate()
    application._lock = RLock()
    application._activity = RuntimeActivity()
    application._auto_tick = True
    application._scheduler_thread = None
    application._scheduler_error = None
    application._closed = False
    token = application._activity.begin("SCHEDULER_TICK")
    application._activity.phase(token, "RUNNING")
    observed: list[dict] = []

    application._lock.acquire()
    try:
        reader = Thread(target=lambda: observed.append(application.activity_status()))
        reader.start()
        reader.join(1)
        assert not reader.is_alive()
    finally:
        application._lock.release()
        application._activity.finish(token, "COMPLETED")

    assert observed[0]["current"]["operation"] == "SCHEDULER_TICK"
    assert observed[0]["current"]["phase"] == "RUNNING"
    assert observed[0]["execution_authority"] is False
