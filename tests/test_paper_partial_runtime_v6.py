from __future__ import annotations

from datetime import datetime
from decimal import Decimal
import copy
import hashlib
import json
from pathlib import Path

import pytest

import aq_next.paper_application as paper_application
from aq_next.data.snapshots import SnapshotStore
from aq_next.data.paper_market_data import PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID
from aq_next.execution.lot_rules import A_SHARE_QUANTITY_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.paper_application import (
    PaperApplicationSpec,
    _research_scope,
    create_paper_application,
    recover_paper_application,
)
from aq_next.paper_profile import (
    SCHEMA,
    calendar_binding_digest,
    catalog_binding_from_configuration,
    policy_binding_digest,
    profile_binding,
)
from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
from aq_next.paper_scheduler import BoundedClock, ScheduleManifest
from aq_next.runtime import (
    ApplicationRuntimeError,
    _expiration_receipt_matches_current_order,
)
from aq_next.persistence.ledger import (
    ClockReading,
    ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    PAPER_MINUTE_PARTICIPATION,
    PAPER_PARTIAL_FILL,
    PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
    canonical,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.budgeted import (
    BudgetGrant,
    BudgetKind,
    BudgetStore,
    BudgetedModelClient,
    EvidenceOrigin,
    ModelLocation,
    ModelServiceEvidence,
)
from aq_next.providers.openai_compatible import LLMProviderConfig


DAY = "2026-09-25"
INSTRUMENT = "688001.SH"
POLICY_ID = "partial-runtime-policy@1"
CALENDAR_ID = "partial-runtime-calendar@1"
ACCOUNT_ID = "partial-runtime-account"
MODEL_GRANT_ID = "partial-runtime-model@1"
MODEL_ACCOUNT_ID = "partial-runtime-model-account"
MODEL_PROVIDER_ID = "CONTROLLED_PARTIAL_RUNTIME_TEST"
CLOCK_ORIGIN = "CONTROLLED_PARTIAL_RUNTIME_CLOCK"


class _Clock:
    def __init__(self, value: str = f"{DAY}T10:00:00+08:00"):
        self.value = datetime.fromisoformat(value)

    def set(self, value: str):
        self.value = datetime.fromisoformat(value)

    def __call__(self):
        return ClockReading(self.value, self.value, CLOCK_ORIGIN)

    def commit_reading(self):
        return self()


def _policy():
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=f"{DAY}T00:00:00+08:00",
        instruments=(INSTRUMENT,),
        lower="0.01",
        upper="100000.00",
        max_position_lots=8,
        max_cash_fraction="1.00",
        simulation_closeout_policy_id=PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
        quantity_contract_id=A_SHARE_QUANTITY_CONTRACT,
        max_order_quantity=100_000,
        partial_fill_policy_id=PAPER_PARTIAL_FILL,
        capacity_policy_id=PAPER_MINUTE_PARTICIPATION,
        participation_rate="0.10",
        fee_policy_id=ORDER_CUMULATIVE_GROSS_FEE_DELTA,
    )


def _spec():
    policy = _policy()
    symbols = (INSTRUMENT,)
    catalog = catalog_binding_from_configuration(
        "ALL_MARKET",
        "LAYERED",
        {
            "schema": "AQN-SH-SZ-A-DIRECTORY/1",
            "provider_id": "EASTMONEY_SH_SZ_A_DIRECTORY",
            "market": "SH_SZ_A",
            "observed_at": f"{DAY}T01:00:00Z",
            "catalog_digest": hashlib.sha256(b"controlled-directory").hexdigest(),
            "symbols_digest": hashlib.sha256(
                json.dumps(list(symbols), ensure_ascii=True, separators=(",", ":")).encode()
            ).hexdigest(),
            "reported_total": 1,
            "retrieved_count": 1,
            "eligible_count": 1,
        },
        symbols,
    )
    calendar_days = (DAY, "2026-09-28")
    schedule = ScheduleManifest(
        "partial-runtime-schedule@1",
        1,
        CALENDAR_ID,
        calendar_days,
        ("10:00:00",),
        "09:00:00",
        "16:00:00",
        "15:00:00",
        max_lateness_seconds=60,
    )
    return PaperApplicationSpec(
        mode="PAPER",
        account_id=ACCOUNT_ID,
        initial_cash="100000.00",
        strategy_version="PARTIAL-RUNTIME-STRATEGY@1",
        policy=policy,
        calendar_id=CALENDAR_ID,
        calendar_days=calendar_days,
        schedule=schedule,
        symbols=symbols,
        model_grant_id=MODEL_GRANT_ID,
        model_grant_version=1,
        model_account_id=MODEL_ACCOUNT_ID,
        model_name="controlled-no-call-model",
        model_provider_id=MODEL_PROVIDER_ID,
        data_binding_id="controlled-partial-data@1",
        clock_binding_id="controlled-partial-clock@1",
        real_data_ready=True,
        trusted_clock_ready=True,
        model_ready=True,
        paper_fill_ready=True,
        universe_mode="ALL_MARKET",
        research_mode="LAYERED",
        catalog_binding=catalog,
    )


def _write_profile_manifest(profile: Path, spec: PaperApplicationSpec) -> None:
    body = {
        "schema": SCHEMA,
        "profile_id": "controlled-partial-runtime-profile@1",
        "profile_binding": profile_binding(profile),
        "account_id": spec.account_id,
        "initial_cash": spec.initial_cash,
        "strategy_version": spec.strategy_version,
        "policy_id": spec.policy.policy_id,
        "policy_digest": policy_binding_digest(spec.policy.manifest()),
        "calendar_digest": calendar_binding_digest(spec.calendar_id, spec.calendar_days),
        "schedule": spec.schedule.body(),
        "symbols": list(spec.symbols),
        "model_grant_id": spec.model_grant_id,
        "model_grant_version": spec.model_grant_version,
        "model_account_id": spec.model_account_id,
        "model_name": spec.model_name,
        "model_provider_id": spec.model_provider_id,
        "data_binding_id": spec.data_binding_id,
        "clock_binding_id": spec.clock_binding_id,
        "universe_mode": spec.universe_mode,
        "research_mode": spec.research_mode,
        "catalog_binding": spec.catalog_binding.body(),
    }
    (profile / "paper-profile.json").write_text(
        json.dumps(body, ensure_ascii=True, sort_keys=True, separators=(",", ":")),
        encoding="utf-8",
    )


def _test_model_client(budget: BudgetStore) -> BudgetedModelClient:
    return BudgetedModelClient(
        store=budget,
        grant_id=MODEL_GRANT_ID,
        provider_config=LLMProviderConfig(
            "openai-compatible",
            "http://127.0.0.1:1/v1",
            "controlled-no-call-model",
            "controlled-no-call-model",
            30,
            2,
        ),
        api_key="CONTROLLED_TEST_VALUE_NO_NETWORK_CALL",
        evidence=ModelServiceEvidence(
            EvidenceOrigin.TEST_SERVER,
            ModelLocation.LOCAL,
            MODEL_PROVIDER_ID,
        ),
        request_worst_cost="1",
        max_output_tokens=128,
        timeout_seconds=2,
    )


def _dependencies(profile: Path, spec: PaperApplicationSpec):
    profile.mkdir(parents=True, exist_ok=True)
    lease = ProfileLease.acquire(profile)
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=lease)
    budget.register_grant(
        BudgetGrant(
            MODEL_GRANT_ID,
            1,
            MODEL_ACCOUNT_ID,
            BudgetKind.MODEL,
            "USD",
            Decimal("20"),
            Decimal("1"),
            20,
            128,
        )
    )
    if not (profile / "paper-profile.json").exists():
        _write_profile_manifest(profile, spec)
    return lease, SnapshotStore(profile / "imports", profile_lease=lease), _test_model_client(budget)


class _ControlledEventResolver:
    def __init__(self):
        self.calls = 0
        self.event = None

    def simulation_closeout_contract(self, policy_id):
        return {
            "policy_id": policy_id,
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
        }

    def partial_simulation_closeout_contract(self):
        return {
            "policy_id": PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            "execution_mode": "PAPER_SIMULATION",
            "reference_interval_seconds": 60,
            "timestamp_alignment": "MINUTE",
            "capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
            "source_evidence_contract_id": PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            "source_provider_contract_id": "CONTROLLED_PARTIAL_RUNTIME_PROVIDER/1",
        }

    def resolve_order(self, order):
        self.calls += 1
        if self.event is None:
            return None
        terms = order["terms"]
        event = dict(self.event)
        event.update(
            instrument_id=terms["instrument_id"],
            target_date=terms["target_date"],
            policy_id=terms["policy_id"],
            timing_policy_id=terms["timing_policy_id"],
            execution_policy_digest=order["execution_policy_digest"],
            simulation_closeout_policy_id=terms["simulation_closeout_policy_id"],
            reference_interval_seconds=terms["reference_interval_seconds"],
            source_evidence_contract_id=PARTIAL_BAR_SOURCE_EVIDENCE_CONTRACT_ID,
            source_provider_contract_id="CONTROLLED_PARTIAL_RUNTIME_PROVIDER/1",
        )
        return event

    def resolve_partial_order(self, ledger_snapshot, order_id):
        order = ledger_snapshot["orders"][order_id]
        return self.resolve_order(order)


class _ControlledNoModelRunner:
    def __init__(self):
        self.calls = []

    def __call__(self, task):
        self.calls.append(task.task_key)
        return {"controlled_source": "CONTROLLED_NO_MODEL_HOLD"}


def _new_application(profile: Path, clock: _Clock, resolver: _ControlledEventResolver):
    spec = _spec()
    lease, snapshots, client = _dependencies(profile, spec)
    capability = PaperRuntimeReadinessCapability(
        model_ready=True,
        data_ready=True,
        trusted_clock_ready=True,
        model_evidence="CONTROLLED_TEST_NO_MODEL_CALL",
        data_evidence="CONTROLLED_TEST_FAKE_MARKET_SOURCE",
        clock_evidence="CONTROLLED_TEST_BOUNDED_CLOCK",
        paper_fill_ready=True,
        fill_evidence="CONTROLLED_TEST_PARTIAL_EVENT_RESOLVER",
    )
    app = create_paper_application(
        profile_dir=profile,
        profile_lease=lease,
        spec=spec,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: clock.value,
        snapshot_resolver=lambda _task: None,
        event_resolver=resolver,
        readiness_capability=capability,
    )
    return app, lease, snapshots, client, spec, capability


def _manual_partial_order(app, *, quantity=200):
    result = app.submit_manual_order(
        command_key="controlled-partial-runtime-order",
        instrument_id=INSTRUMENT,
        side="BUY",
        quantity=quantity,
        limit_price="10.00",
    )
    assert result["state"] == "ACCEPTED"
    return result["order_id"]


def _event(*, start="10:01:00", end="10:02:00", volume=1000):
    bar_start = f"{DAY}T{start}+08:00"
    bar_end = f"{DAY}T{end}+08:00"
    return {
        "kind": "EVENT",
        "origin": "OBSERVED_FREE",
        "price_basis": "RAW",
        "price": "10.00",
        "available_at": bar_end,
        "occurred_at": bar_end,
        "event_reference": "controlled-partial-runtime-bar@" + bar_end,
        "execution_mode": "PAPER_SIMULATION",
        "definition": "PAPER_SIMULATED_INTRADAY_QUOTE",
        "liquidity_basis": "PAPER_SIMULATED_QUOTE",
        "simulation_quantity": volume // 10,
        "source_volume": volume,
        "source_volume_unit": "SHARE",
        "participation_rate": "0.10",
        "simulation_capacity_policy_id": PAPER_MINUTE_PARTICIPATION,
        "source_provider": "CONTROLLED_PARTIAL_RUNTIME_PROVIDER",
        "source_quote_hash": hashlib.sha256(bar_end.encode()).hexdigest(),
        "source_quote_time": bar_end,
        "fee_resolution": "DETERMINED",
        "timestamp_alignment": "MINUTE",
        "bar_start": bar_start,
        "bar_end": bar_end,
        "bar_timestamp_basis": "END",
    }


def _run_one_controlled_round(app, clock: _Clock):
    runner = _ControlledNoModelRunner()
    app._scheduler._runner = runner
    resumed = app.control("controlled-resume", "RESUME")
    assert resumed["scheduler"]["plan_state"] == "ACTIVE"
    reading = clock()
    result = app._scheduler.tick(
        BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True)
    )
    assert result["status"] == "SUCCEEDED"
    assert len(runner.calls) == 1
    return runner


def _reopen_application(app, profile, lease, snapshots, client, spec, capability, clock, resolver):
    # Exercise the real assembly/recovery path after orderly process teardown.
    # The old application owns an in-process active-profile claim that must be
    # released before a second factory-issued instance can open the same profile.
    app.close()
    lease.close()
    new_lease = ProfileLease.acquire(profile)
    # Recovery must assemble fresh store owners against the newly acquired
    # Lease. Reusing the closed process's objects correctly fails ownership
    # validation and would bypass the behavior this test intends to exercise.
    budget = BudgetStore(profile / "model-budget.sqlite3", profile_lease=new_lease)
    snapshots = SnapshotStore(profile / "imports", profile_lease=new_lease)
    client = _test_model_client(budget)
    app = recover_paper_application(
        profile_dir=profile,
        profile_lease=new_lease,
        spec=spec,
        snapshot_store=snapshots,
        budget_client=client,
        ledger_clock=clock,
        research_clock=lambda: clock.value,
        snapshot_resolver=lambda _task: None,
        event_resolver=resolver,
        readiness_capability=capability,
    )
    return app, new_lease


def test_partial_orders_stay_in_pending_poll_and_research_scope():
    order = {
        "state": "PARTIALLY_FILLED",
        "terms": {"instrument_id": INSTRUMENT},
    }
    scope, facts = _research_scope(
        {"orders": {"partial-order": order}, "lots": []},
        (),
        (type("Instrument", (), {"symbol": INSTRUMENT, "instrument_id": INSTRUMENT})(),),
        universe_max=1,
    )
    assert scope == (INSTRUMENT,)
    assert facts["requested"] == ["CN.SH.688001"]
    assert "PARTIALLY_FILLED" in paper_application._PENDING_FILL_STATES


@pytest.mark.parametrize("control_action", ("PAUSE", "STOP"))
def test_application_retries_and_recovers_partial_order_after_pause_or_stop(
    tmp_path, monkeypatch, control_action,
):
    profile = tmp_path / "profile"
    clock = _Clock()
    resolver = _ControlledEventResolver()
    app, lease, snapshots, client, spec, capability = _new_application(
        profile, clock, resolver
    )
    try:
        runner = _run_one_controlled_round(app, clock)
        order_id = _manual_partial_order(app)
        before_scheduler_calls = len(runner.calls)
        if control_action == "PAUSE":
            app.control("controlled-drain-pause", "PAUSE")
            scheduler_result = app._scheduler.tick(
                BoundedClock(clock.value, clock.value, CLOCK_ORIGIN, trusted=True)
            )
            assert scheduler_result["status"].startswith("SKIPPED_PLAN_")
            assert len(runner.calls) == before_scheduler_calls

            resolver.event = _event()
            clock.set(f"{DAY}T10:03:00+08:00")
            runtime_confirm = app._runtime.confirm
            response_lost = True

            def commit_then_lose_response(command_key, selected_order_id, evidence):
                nonlocal response_lost
                receipt = runtime_confirm(command_key, selected_order_id, evidence)
                if response_lost:
                    response_lost = False
                    raise ApplicationRuntimeError(
                        "CONFIRM_RESULT_UNKNOWN", "controlled lost confirm response"
                    )
                return receipt

            monkeypatch.setattr(app._runtime, "confirm", commit_then_lose_response)
            with pytest.raises(ApplicationRuntimeError, match="CONFIRM_RESULT_UNKNOWN"):
                app._process_pending_fills()
            # A lost response may follow a durable confirmation. Replaying the
            # same provider event and key must not duplicate the partial fill.
            assert app._runtime.read_ledger()["orders"][order_id]["state"] == "PARTIALLY_FILLED"
            app._process_pending_fills()
            partial = app._runtime.read_ledger()["orders"][order_id]
            progress = partial["fill_progress"]
            assert (progress["filled_quantity"], progress["remaining_quantity"]) == (100, 100)
            assert progress["cancelled_quantity"] == 0
            fills = list(progress["fills"])
            fees = progress["cumulative_fees"]
            cash = app._runtime.read_ledger()["cash"]
            lots = app._runtime.read_ledger()["lots"]
            retried = app._runtime.read_ledger()["orders"][order_id]["fill_progress"]
            assert retried["fills"] == fills
            assert retried["cumulative_fees"] == fees
            assert app._runtime.read_ledger()["cash"] == cash
            assert app._runtime.read_ledger()["lots"] == lots
            expected_state = "PAUSED"
        else:
            # STOP cancels the live remainder. First establish a real partial
            # execution so the test proves that filled quantity is preserved.
            resolver.event = _event()
            clock.set(f"{DAY}T10:03:00+08:00")
            app._process_pending_fills()
            before_stop = app._runtime.read_ledger()
            partial = before_stop["orders"][order_id]
            assert partial["state"] == "PARTIALLY_FILLED"
            assert partial["fill_progress"]["filled_quantity"] == 100
            assert partial["fill_progress"]["remaining_quantity"] == 100

            stop_key = "controlled-drain-stop"
            first_stop = app.control(stop_key, "STOP")
            stopped = app._runtime.read_ledger()
            cancelled = stopped["orders"][order_id]
            assert cancelled["state"] == "CANCELLED"
            progress = cancelled["fill_progress"]
            assert (progress["filled_quantity"], progress["cancelled_quantity"],
                    progress["remaining_quantity"]) == (100, 100, 0)
            assert app._scheduler.status()["plan_state"] == "STOPPED"
            assert stopped["new_enabled"] is False

            # The exact STOP command replays without changing Ledger history.
            repeated_stop = app.control(stop_key, "STOP")
            assert repeated_stop == first_stop
            assert app._runtime.read_ledger() == stopped

            # A stopped, terminal order is no longer polled for new market
            # evidence, including after restart.
            resolver.event = _event(start="10:02:00", end="10:03:00", volume=1000)
            stop_resolver_calls = resolver.calls
            app._process_pending_fills()
            assert resolver.calls == stop_resolver_calls
            assert app._runtime.read_ledger() == stopped
            expected_state = "STOPPED"

        app, new_lease = _reopen_application(
            app, profile, lease, snapshots, client, spec, capability, clock, resolver
        )
        lease = new_lease
        assert app._scheduler.status()["plan_state"] == expected_state
        # The recovery instance uses an explicit fake runner if an erroneous
        # scheduler transition ever lets a new round through.
        app._scheduler._runner = runner
        recovered_tick = app._scheduler.tick(
            BoundedClock(clock.value, clock.value, CLOCK_ORIGIN, trusted=True)
        )
        assert recovered_tick["status"].startswith("SKIPPED_PLAN_")
        assert len(runner.calls) == before_scheduler_calls
        # Restart drops the in-memory response cache for PAUSE; durable Ledger
        # command idempotency must still win. STOP's cancellation is terminal.
        if control_action == "PAUSE":
            app._evidence_backoff._entries.clear()
            app._process_pending_fills()
            after_replay = app._runtime.read_ledger()["orders"][order_id]["fill_progress"]
            assert after_replay["fills"] == fills
            assert after_replay["cumulative_fees"] == fees
            assert app._runtime.read_ledger()["cash"] == cash
            assert app._runtime.read_ledger()["lots"] == lots

            resolver.event = _event(start="10:02:00", end="10:03:00", volume=1000)
            clock.set(f"{DAY}T10:04:00+08:00")
            app._evidence_backoff._entries.clear()
            app._process_pending_fills()
            final = app._runtime.read_ledger()
            order = final["orders"][order_id]
            assert order["state"] == "FILLED"
            assert order["fill_progress"]["filled_quantity"] == 200
            assert order["fill_progress"]["remaining_quantity"] == 0
            assert sum(
                lot["quantity"] for lot in final["lots"]
                if lot["order_id"].startswith(order_id + ":F")
            ) == 200
            assert len(order["fill_progress"]["fills"]) == 2
            assert final["available_cash"] == final["cash"]
        else:
            resolver_calls = resolver.calls
            stopped_after_recovery = app._runtime.read_ledger()
            app._evidence_backoff._entries.clear()
            app._process_pending_fills()
            recovered_order = app._runtime.read_ledger()["orders"][order_id]
            assert resolver.calls == resolver_calls
            assert app._runtime.read_ledger() == stopped_after_recovery
            assert recovered_order["state"] == "CANCELLED"
            assert (recovered_order["fill_progress"]["filled_quantity"],
                    recovered_order["fill_progress"]["cancelled_quantity"],
                    recovered_order["fill_progress"]["remaining_quantity"]) == (100, 100, 0)
        assert len(runner.calls) == 1
    finally:
        app.close()
        lease.close()


@pytest.mark.parametrize("lose_session_handle", (False, True))
def test_partial_deadline_expiry_receipt_recovers_from_session_or_exact_plan(
    tmp_path, monkeypatch, lose_session_handle,
):
    profile = tmp_path / "profile"
    clock = _Clock()
    resolver = _ControlledEventResolver()
    app, lease, snapshots, client, spec, capability = _new_application(
        profile, clock, resolver
    )
    try:
        _run_one_controlled_round(app, clock)
        order_id = _manual_partial_order(app, quantity=300)
        resolver.event = _event()
        clock.set(f"{DAY}T10:03:00+08:00")
        app._process_pending_fills()
        pre_expiration = app._runtime.read_ledger()["orders"][order_id]
        assert pre_expiration["state"] == "PARTIALLY_FILLED"
        assert pre_expiration["fill_progress"]["filled_quantity"] == 100
        settle_by = pre_expiration["terms"]["settle_by"]

        app.control("controlled-expiry-pause", "PAUSE")
        clock.set(settle_by)
        resolver.event = None
        if lose_session_handle:
            record_expiration = app._runtime._session_store.record_expiration
            failed_once = True

            def lose_expiration_session_write(**kwargs):
                nonlocal failed_once
                if failed_once:
                    failed_once = False
                    raise OSError("CONTROLLED_SESSION_RESPONSE_LOSS")
                return record_expiration(**kwargs)

            monkeypatch.setattr(
                app._runtime._session_store,
                "record_expiration",
                lose_expiration_session_write,
            )
            with pytest.raises(ApplicationRuntimeError, match="EXPIRATION_RESULT_UNKNOWN"):
                app._process_pending_fills()
        else:
            app._process_pending_fills()
        expired = app._runtime.read_ledger()["orders"][order_id]
        assert expired["state"] == "EXPIRED_PARTIAL"
        progress = expired["fill_progress"]
        assert (progress["filled_quantity"], progress["remaining_quantity"]) == (100, 0)
        assert progress["cancelled_quantity"] == 200
        expiry_key = "paper-auto-expire:" + order_id + ":" + hashlib.sha256(
            settle_by.encode()
        ).hexdigest()[:16]
        expiry_receipt = app._runtime.expire_unfilled(expiry_key, order_id)
        durable_state = app._runtime._ledger.snapshot()
        assert _expiration_receipt_matches_current_order(
            durable_state, order_id, expiry_receipt
        )
        tampered_state = copy.deepcopy(durable_state)
        tampered_state["orders"][order_id]["fill_progress"]["filled_quantity"] = 99
        assert not _expiration_receipt_matches_current_order(
            tampered_state, order_id, expiry_receipt
        )

        app, new_lease = _reopen_application(
            app, profile, lease, snapshots, client, spec, capability, clock, resolver
        )
        lease = new_lease
        replay = app._runtime.expire_unfilled(expiry_key, order_id)
        assert replay["state"] == "EXPIRED_PARTIAL"
        assert app._runtime.read_ledger()["orders"][order_id]["fill_progress"] == progress
    finally:
        app.close()
        lease.close()


def test_replace_and_cancel_keep_partial_fill_conservation(tmp_path):
    profile = tmp_path / "profile"
    clock = _Clock()
    resolver = _ControlledEventResolver()
    app, lease, _snapshots, _client, _spec_value, _capability = _new_application(
        profile, clock, resolver
    )
    try:
        _run_one_controlled_round(app, clock)
        order_id = _manual_partial_order(app, quantity=300)
        resolver.event = _event()
        clock.set(f"{DAY}T10:02:00+08:00")
        app._process_pending_fills()

        replacement = app.replace_order(
            command_key="controlled-partial-replacement",
            order_id=order_id,
            quantity=200,
            limit_price="10.00",
        )
        state = app._runtime.read_ledger()
        replaced = state["orders"][order_id]
        assert replaced["state"] == "REPLACED"
        assert replaced["fill_progress"]["filled_quantity"] == 100
        assert replaced["fill_progress"]["remaining_quantity"] == 0
        assert replaced["fill_progress"]["cancelled_quantity"] == 200
        replacement_id = replacement["order_id"]
        assert state["orders"][replacement_id]["state"] == "ACCEPTED"
        assert state["orders"][replacement_id]["terms"]["quantity"] == 200

        app.cancel_order(
            command_key="controlled-cancel-replacement",
            order_id=replacement_id,
        )
        state = app._runtime.read_ledger()
        assert state["orders"][replacement_id]["state"] == "CANCELLED"
        assert state["orders"][order_id]["fill_progress"]["filled_quantity"] == 100
    finally:
        app.close()
        lease.close()

