from __future__ import annotations

from datetime import datetime, timedelta, timezone
import hashlib
import json
from threading import Event, Thread

import pytest

from aq_next.execution.risk_safety_contract import CONTRACT_ID
from aq_next.execution.risk_safety_contract import SAFE_LOCK_PREFIX
from aq_next.execution.risk_safety_runtime import MAX_GAP_SECONDS
from aq_next.execution.risk_safety_runtime import TARGET_SAMPLE_SECONDS
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.paper_account_config import inspect_account_configuration
from aq_next.paper_application import spec_from_account_configuration
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore, canonical

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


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
        _lease_support.clear()


class _MutableClock:
    def __init__(self):
        self.value = "2026-10-04T09:00:00+08:00"

    def __call__(self):
        point = datetime.fromisoformat(self.value)
        return ClockReading(point, point, "CONTROLLED_SAFE15_SOURCE")

    def commit_reading(self):
        return self()

    def set(self, value: str):
        self.value = value

    def advance(self, seconds: int):
        point = datetime.fromisoformat(self.value) + timedelta(seconds=seconds)
        self.value = point.isoformat()


def _seed_one_position_before_assembly(workbench, clock, seeded):
    if seeded:
        return
    profile = workbench.root
    inspected = inspect_account_configuration(profile)
    body = inspected.get("configuration") if inspected.get("status") == "CONFIGURED" else None
    assert isinstance(body, dict)
    spec = spec_from_account_configuration(
        body,
        model_grant_id=body["model_grant_id"],
        model_grant_version=body["model_grant_version"],
        model_account_id=body["model_account_id"],
        model_name=body["model_name"],
        model_provider_id=body["model_provider_id"],
        real_data_ready=True,
        trusted_clock_ready=True,
        model_ready=True,
    )
    day = spec.calendar_days[0]
    clock.set(f"{day}T10:00:00+08:00")
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3", profile_lease=_lease_support.for_path(profile / 'paper.sqlite3'),
        policies={spec.policy.policy_id: spec.policy},
        calendars={spec.calendar_id: spec.calendar_days},
        clock=clock,
    )
    state = ledger.snapshot()
    ledger.bind_execution_policy(
        "safe15-fixture-policy-bind",
        state["version"],
        policy=spec.policy,
        calendar_id=spec.calendar_id,
        calendar_days=spec.calendar_days,
    )
    state = ledger.snapshot()
    ledger.control("safe15-fixture-resume", state["version"], "resume")
    # Keep this pre-assembly seed journal outside the account profile: the
    # assembler must still create the real runtime jobs store from scratch.
    coordinator = PaperCoordinator(
        ledger, profile.parent / f"{profile.name}-safe15-seed-jobs.sqlite3", profile_lease=ledger.profile_lease
    )
    receipt = coordinator.submit_manual_order(
        command_key="safe15-fixture-buy",
        instrument_id="CN.SH.600000",
        side="BUY",
        quantity=100,
        limit_price="10.05",
        target_date=day,
        policy_id=spec.policy.policy_id,
        calendar_id=spec.calendar_id,
    )
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    clock.set(f"{day}T10:01:00+08:00")
    event = {
        "origin": "OBSERVED_FREE",
        "instrument_id": "CN.SH.600000",
        "target_date": day,
        "price_basis": "RAW",
        "policy_id": spec.policy.policy_id,
        "available_at": f"{day}T10:00:30+08:00",
        "occurred_at": f"{day}T10:00:15+08:00",
        "kind": "EVENT",
        "price": "10.05",
        "definition": "QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        "fee_resolution": "DETERMINED",
        "liquidity_basis": "TRADE",
        "executable_quantity": 100,
        "event_reference": "controlled:safe15-fixture-buy",
        "timing_policy_id": order["terms"]["timing_policy_id"],
        "execution_policy_digest": order["execution_policy_digest"],
    }
    filled = coordinator.confirm("safe15-fixture-fill", receipt["order_id"], event)
    assert filled["state"] == "FILLED"
    seeded.append({"account_id": state["account_id"], "instrument_id": "CN.SH.600000"})


def _open_safe15_app(profile, monkeypatch):
    import test_paper_account_config_v4 as fixtures
    from aq_next.paper_bootstrap import BootstrapWorkbench

    clock = _MutableClock()
    monkeypatch.setattr(fixtures, "_FixedClock", lambda: clock)
    seeded: list[dict] = []
    original_execute = BootstrapWorkbench.execute

    def execute(workbench, action, payload):
        if action == "assemble_account" and not seeded:
            _seed_one_position_before_assembly(workbench, clock, seeded)
        return original_execute(workbench, action, payload)

    monkeypatch.setattr(BootstrapWorkbench, "execute", execute)
    opened = fixtures._configured_self_selected_runtime(
        profile, monkeypatch, activate_ledger_before_assembly=False
    )
    app = opened["bootstrap"].paper_application
    assert app is not None
    # These cases advance a controlled clock by hand. Stop and join the
    # product's already-started pump so exactly one test driver consumes each
    # due sample; scheduler state and the explicit SAFE15 consumer remain real.
    worker = app._scheduler_thread
    assert worker is not None
    app._scheduler_stop.set()
    app._scheduler_wake.set()
    worker.join(timeout=5)
    assert not worker.is_alive()
    assert app._spec.trusted_clock_ready is True
    assert app._runtime._ledger.snapshot()["lots"]
    app._runtime._valuation_resolver = lambda symbols, day: _marks(
        app, clock, symbols, day, "8.90"
    )
    return opened, app, clock


def _marks(app, clock, symbols, day, price):
    state = app._runtime._ledger.snapshot()
    reading = clock()
    event_time = (reading.upper - timedelta(seconds=10)).isoformat()
    marks = [
        {
            "instrument_id": instrument_id,
            "price": price,
            "price_basis": "RAW",
            "provider_id": "CONTROLLED_SAFE15_VALUATION",
            "event_time": event_time,
            "raw_row_digest": hashlib.sha256(
                f"{instrument_id}|{price}|{event_time}".encode("utf-8")
            ).hexdigest(),
        }
        for instrument_id in symbols
    ]
    body = {
        "schema": "AQN-PAPER-VALUATION-MARKS/1",
        "account_id": state["account_id"],
        "ledger_version": state["version"],
        "target_date": day,
        "instrument_ids": list(symbols),
        "marks": marks,
        "provider_id": "CONTROLLED_SAFE15_VALUATION",
        "clock_origin": reading.origin,
    }
    return {**body, "digest": hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()}


def _enable_trigger_and_activate(app, clock):
    hub = app._ensure_risk_hub()
    assert hub is not None
    account_id = app._spec.account_id
    existing = hub["risk_store"].read(account_id)
    view = hub["risk_store"].save(
        account_id,
        existing["risk_policy_version"],
        {
            "rules": {
                "net_worth_floor": {"enabled": True, "threshold": "99900.00"},
            },
            "recovery_contract": {"contract_id": CONTRACT_ID, "enabled": True},
        },
        confirmation="USER_INTENT",
    )
    bound = app._runtime._coordinator._coordinator.risk_gate
    inputs = app._account_risk_observation(allow_external=True)
    reasons = bound._threshold_rules(
        inputs,
        view["policy"]["rules"],
        view["risk_policy_version"],
        policy_snapshot=view["policy"],
    )
    # A valid SAFE15 lock remains REDUCE_ONLY, so its trigger does not turn
    # permitted reductions into a blanket refusal.
    assert reasons == []
    active = hub["lock_store"].active()
    assert len(active) == 1
    lock = active[0]
    assert lock["lock_id"].startswith(SAFE_LOCK_PREFIX)
    assert lock["mode"] == "REDUCE_ONLY"
    assert app._runtime._ledger.snapshot()["new_enabled"] is True
    app._scheduler.control("safe15-fixture-activate", "ACTIVATE", not_before=clock().upper)
    assert app._scheduler.status()["plan_state"] == "ACTIVE"
    assert app._scheduler.status()["process_state"] == "RUNNING"
    return hub, lock["lock_id"]


def _sample(app, clock, count=1):
    for _ in range(count):
        app._runtime._valuation_resolver = lambda symbols, day: _marks(
            app, clock, symbols, day, "11.00"
        )
        app._safe15_observe_due(clock())
        clock.advance(60)


def test_app_observer_releases_only_after_real_900s_window_and_is_idempotent(
    tmp_path, monkeypatch
):
    opened, app, clock = _open_safe15_app(tmp_path / "safe15-release", monkeypatch)
    try:
        hub, lock_id = _enable_trigger_and_activate(app, clock)
        trigger_at = datetime.fromisoformat(hub["lock_store"].get(lock_id)["triggered_at"])
        _sample(app, clock, 15)
        assert hub["lock_store"].get(lock_id)["status"] == "ACTIVE"
        assert hub["lock_store"].safety_recovery_status(lock_id)["qualified"] is False

        # The sixteenth App-consumer sample is exactly 900 seconds after the
        # first; no test helper writes SAFE records directly.
        now = clock().lower
        assert (now - trigger_at).total_seconds() >= TARGET_SAMPLE_SECONDS
        app._runtime._valuation_resolver = lambda symbols, day: _marks(
            app, clock, symbols, day, "11.00"
        )
        app._safe15_observe_due(clock())
        released = hub["lock_store"].get(lock_id)
        assert released["status"] == "RELEASED"
        receipt = json.loads(released["release_evidence"])
        assert receipt["released_by"] == "SYSTEM_RECOVERY"
        assert receipt["sample_count"] >= 16
        started_at = datetime.fromisoformat(receipt["started_at"])
        qualified_through = datetime.fromisoformat(receipt["qualified_through"])
        assert (qualified_through - started_at).total_seconds() >= TARGET_SAMPLE_SECONDS
        final_observation = receipt["commit_observation"]
        assert final_observation["kind"] == "SAFE_OBSERVATION"
        assert final_observation["clock"]["lower"] == released["released_at"]
        assert final_observation["clock"]["upper"] == released["released_at"]
        assert hub["lock_store"].active() == []

        app._safe15_observe_due(clock())
        assert hub["lock_store"].get(lock_id)["release_evidence"] == released["release_evidence"]
        assert hub["lock_store"].active() == []
    finally:
        opened["bootstrap"].close()
        opened["lease"].close()


def test_app_rejects_non_list_ledger_timing_pending_shape(tmp_path, monkeypatch):
    opened, app, clock = _open_safe15_app(tmp_path / "safe15-invalid-pending-shape", monkeypatch)
    try:
        hub, lock_id = _enable_trigger_and_activate(app, clock)
        ledger = app._runtime._ledger
        original_snapshot = ledger.snapshot

        def invalid_snapshot():
            return {**original_snapshot(), "timing_pending": False}

        monkeypatch.setattr(ledger, "snapshot", invalid_snapshot)
        app._safe15_observe_due(clock())
        assert hub["lock_store"].get(lock_id)["status"] == "ACTIVE"
        assert app._safe15_status[lock_id]["last_reason"] == "OBSERVATION_UNAVAILABLE"
        assert hub["lock_store"].safety_recovery_status(lock_id)["qualified"] is False
    finally:
        opened["bootstrap"].close()
        opened["lease"].close()


@pytest.mark.parametrize("user_action", ["PAUSE", "STOP"])
def test_user_intervention_during_release_quote_resolution_keeps_lock_active(
    tmp_path, monkeypatch, user_action
):
    opened, app, clock = _open_safe15_app(tmp_path / f"safe15-{user_action.lower()}", monkeypatch)
    quote_blocked = Event()
    allow_quote = Event()
    block = {"enabled": False, "calls": 0}
    original_marks = lambda symbols, day: _marks(app, clock, symbols, day, "11.00")

    def valuation(symbols, day):
        if block["enabled"]:
            block["calls"] += 1
            if block["calls"] == 2:
                quote_blocked.set()
                if not allow_quote.wait(5):
                    raise AssertionError("test did not release blocked valuation")
        return original_marks(symbols, day)

    try:
        app._runtime._valuation_resolver = lambda symbols, day: _marks(
            app, clock, symbols, day, "8.90"
        )
        hub, lock_id = _enable_trigger_and_activate(app, clock)
        _sample(app, clock, 15)
        app._runtime._valuation_resolver = valuation
        block["enabled"] = True
        failures: list[BaseException] = []
        worker = Thread(
            target=lambda: _capture_error(failures, app._safe15_observe_due, clock()),
            daemon=True,
        )
        worker.start()
        assert quote_blocked.wait(5), (
            f"quote_calls={block['calls']}; failures={failures!r}; "
            f"status={app._safe15_status.get(lock_id)!r}; "
            f"lock_status={hub['lock_store'].get(lock_id)['status']!r}"
        )
        result = app.control(f"safe15-{user_action.lower()}-during-quote", user_action)
        assert result["scheduler"]["plan_state"] == {
            "PAUSE": "PAUSED",
            "STOP": "STOPPED",
        }[user_action]
        allow_quote.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        assert failures == []
        persisted = hub["lock_store"].get(lock_id)
        assert persisted["status"] == "ACTIVE"
        assert persisted["release_evidence"] is None
        assert app._scheduler.status()["plan_state"] == {
            "PAUSE": "PAUSED",
            "STOP": "STOPPED",
        }[user_action]
        assert app._runtime._ledger.snapshot()["new_enabled"] is False
    finally:
        allow_quote.set()
        opened["bootstrap"].close()
        opened["lease"].close()


@pytest.mark.parametrize(
    ("change", "expected_reason"),
    [
        ("gap", "OBSERVATION_GAP"),
        ("boot", "BOOT_CHANGED"),
        ("quote", "QUOTE_MISSING"),
    ],
)
def test_app_consumer_resets_the_window_after_gap_boot_or_missing_held_quote(
    tmp_path, monkeypatch, change, expected_reason
):
    opened, app, clock = _open_safe15_app(tmp_path / f"safe15-reset-{change}", monkeypatch)
    try:
        hub, lock_id = _enable_trigger_and_activate(app, clock)
        _sample(app, clock, 1)
        if change == "gap":
            clock.advance(MAX_GAP_SECONDS + 1)
        elif change == "boot":
            app._safe15_boot_epoch = "boot-controlled-restart"
        else:
            app._runtime._valuation_resolver = lambda symbols, day: {
                "schema": "AQN-PAPER-VALUATION-MARKS/1",
                "account_id": app._spec.account_id,
                "ledger_version": app._runtime._ledger.snapshot()["version"],
                "target_date": day,
                "instrument_ids": list(symbols),
                "marks": [],
                "provider_id": "CONTROLLED_SAFE15_VALUATION",
                "clock_origin": clock().origin,
            }
        app._safe15_observe_due(clock())
        status = hub["lock_store"].safety_recovery_status(lock_id)
        assert status["qualified"] is False
        assert app._safe15_status[lock_id]["last_reason"] == expected_reason
        assert hub["lock_store"].get(lock_id)["status"] == "ACTIVE"
    finally:
        opened["bootstrap"].close()
        opened["lease"].close()


def _capture_error(errors, function, *args):
    try:
        function(*args)
    except BaseException as exc:
        errors.append(exc)
