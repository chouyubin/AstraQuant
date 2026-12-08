from datetime import datetime
from threading import Event, RLock
from types import SimpleNamespace

import pytest

from aq_next.paper_application import PaperApplication
from aq_next.paper_scheduled_limit_buy import ScheduledLimitBuyError, ScheduledLimitBuys
from aq_next.paper_scheduler import PaperScheduler, ScheduleManifest
from aq_next.runtime import ApplicationRuntimeError
from test_coordinator_manual_preview import CALENDAR_ID, TARGET, manual_env, session_runtime


def test_scheduled_limit_buy_due_restart_pause_and_missed_window(manual_env, monkeypatch):
    root, lease, ledger, _coordinator, policy = manual_env
    runtime, _session = session_runtime(manual_env)
    manifest = ScheduleManifest(
        "timed-buy-control", 1, CALENDAR_ID, (TARGET,), ("10:00:00",),
        "09:30:00", "14:55:00", "15:00:00",
    )
    scheduler = PaperScheduler.create(
        root, profile_lease=lease, manifest=manifest,
        command_key="test-timed-buy-create",
        runner=lambda _: pytest.fail("the one-shot order must not run research"),
    )
    try:
        runtime.bind_emergency_control_owner(scheduler)
        account_id = ledger.snapshot()["account_id"]
        spec = SimpleNamespace(
            mode="PAPER", account_id=account_id, account_configuration_schema=None,
            policy=policy, calendar_id=CALENDAR_ID, calendar_days=(TARGET,),
            schedule=manifest, trusted_clock_ready=True,
            symbols=("600519.SH",), exclude_symbols=(),
        )
        app = PaperApplication.__new__(PaperApplication)
        app._runtime, app._scheduler, app._spec = runtime, scheduler, spec
        app._closed = app._closing = False
        app._profile_dir, app._profile_lease = root, lease
        app._lock = RLock()
        app._scheduler_wake = Event()
        app.status = lambda: {"status": "READY"}
        # Call the real application method through the original Runtime,
        # Session, Coordinator and Ledger, with only host UI admission mocked.
        submit_manual = PaperApplication.submit_manual_order.__wrapped__.__wrapped__
        app.submit_manual_order = lambda **kwargs: submit_manual(app, **kwargs)

        store = ScheduledLimitBuys(lease, account_id)
        app._scheduled_limit_buys = store
        list_payload = {"account_id": account_id}

        def create(at, **overrides):
            return app.scheduled_limit_buy_request("scheduled_limit_buy_create", {
                **list_payload, "instrument_id": "600519.SH",
                "execute_at": f"{TARGET}T{at}+08:00", "quantity": 100,
                "limit_price": "10", **overrides,
            })["plan"]

        def rows():
            return {
                row["plan_id"]: row
                for row in store.request("scheduled_limit_buy_list", list_payload,
                                         spec=spec, clock=None)["plans"]
            }

        def pump(at, submit=None):
            ledger.clock.value = f"{TARGET}T{at}+08:00"
            lower, upper = app._scheduled_limit_buy_clock()
            store.run_due(
                lower, upper, max_lateness_seconds=60,
                submit=submit or app._submit_scheduled_limit_buy,
                replay=runtime.replay_manual_order,
            )

        daily_policy = SimpleNamespace(manifest=lambda: {
            "execution_timing": {"policy_id": "NEXT_TRADING_DAY_DAILY_OPEN@1"},
        })
        with monkeypatch.context() as context:
            context.setattr(ledger, "policies", {policy.policy_id: daily_policy})
            with pytest.raises(ScheduledLimitBuyError, match="SCHEDULED_LIMIT_BUY_INTRADAY_ROUTE_REQUIRED"):
                create("10:01:00")
            assert not store.exists()
            assert rows() == {}
            assert ledger.snapshot()["orders"] == {}

        first = create("10:01:00")
        assert create("10:01:00", instrument_id="CN.SH.600519", limit_price="10.0") == first
        paused = create("10:02:00")
        missed = create("10:03:00")
        cancelled = create("13:01:00")
        with pytest.raises(ScheduledLimitBuyError, match="INSTRUMENT_OUTSIDE_POOL"):
            create("10:01:30", instrument_id="601899.SH")
        with pytest.raises(ScheduledLimitBuyError, match="OUTSIDE_SESSION"):
            create("12:05:00")
        assert store.request(
            "scheduled_limit_buy_cancel", {**list_payload, "plan_id": cancelled["plan_id"]},
            spec=spec, clock=None,
        )["plan"]["status"] == "CANCELLED"

        pump("10:00:59", lambda *_: pytest.fail("submitted before authorization time"))
        assert ledger.snapshot()["orders"] == {}

        def accept_then_lose_receipt(plan, order):
            confirmed = app._submit_scheduled_limit_buy(plan, order)
            assert confirmed["state"] == "ACCEPTED"
            raise ApplicationRuntimeError("MANUAL_ORDER_RESULT_UNKNOWN", "test: lost acknowledgement")

        pump("10:01:00", accept_then_lose_receipt)
        assert rows()[first["plan_id"]]["status"] == "WAITING"
        assert len(ledger.snapshot()["orders"]) == 1

        # A re-created plan reader (equivalent to re-opening the durable
        # queue with a recovered runtime) must recover the original receipt.
        store = ScheduledLimitBuys(lease, account_id)
        pump("10:01:03", lambda *_: pytest.fail("restarted plan was sent twice"))
        accepted = rows()[first["plan_id"]]
        assert accepted["status"] == "ACCEPTED"
        assert ledger.snapshot()["orders"][accepted["order_id"]]["state"] == "ACCEPTED"

        runtime.pause("scheduled-test-pause", cancel_pending=False)
        pump("10:02:00")
        assert rows()[paused["plan_id"]]["reason_code"] == "NEW_COMMITMENTS_STOPPED"
        pump("10:04:01")
        assert rows()[missed["plan_id"]]["status"] == "EXPIRED"
        pump("13:01:00")
        assert rows()[cancelled["plan_id"]]["status"] == "CANCELLED"
        assert len(ledger.snapshot()["orders"]) == 1
    finally:
        scheduler.close()


def test_workbench_cancelled_plan_survives_cold_open_and_due_time(tmp_path, monkeypatch):
    from contextlib import closing
    from dataclasses import replace

    from aq_next.data.snapshots import SnapshotStore
    from aq_next.execution.paper_default_policy import paper_default_policy_from_config
    from aq_next.paper_application import create_paper_application, recover_paper_application
    from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.providers.budgeted import (
        BudgetStore, BudgetedModelClient, EvidenceOrigin, ModelLocation, ModelServiceEvidence,
    )
    from aq_next.providers.openai_compatible import LLMProviderConfig
    from aq_next.workbench import Workbench
    from test_paper_application import _Clock, _dependencies, _spec, _write_profile_manifest
    from test_workbench_http import serving

    model_url = "http://127.0.0.1:1/v1"
    profile, lease, _snapshots, _client, _clock = _dependencies(tmp_path, model_url)
    policy = paper_default_policy_from_config(
        policy_id="cancelled-scheduled-buy@1",
        known_at=f"{TARGET}T00:00:00+08:00",
        instruments=("CN.SH.600519",),
    )
    base = _spec()
    spec = replace(
        base, policy=policy, model_ready=True, real_data_ready=True, trusted_clock_ready=True,
        paper_fill_ready=True, schedule=replace(
            base.schedule, window_start="09:30:00", window_end="14:55:00",
            freeze_time="15:00:00", run_times=("10:15:00",),
        ),
    )
    readiness = PaperRuntimeReadinessCapability(
        model_ready=True, data_ready=True, trusted_clock_ready=True, paper_fill_ready=True,
        model_evidence="CONTROLLED_NO_MODEL_CALL", data_evidence="CONTROLLED_NO_MARKET_CALL",
        clock_evidence="CONTROLLED_TEST_CLOCK", fill_evidence="CONTROLLED_NO_FILL_EVENT",
    )

    def open_application(factory, profile_lease, clock):
        client = BudgetedModelClient(
            store=BudgetStore(profile / "model-budget.sqlite3", profile_lease=profile_lease),
            grant_id=spec.model_grant_id,
            provider_config=LLMProviderConfig(
                "openai-compatible", model_url, spec.model_name, spec.model_name, 30, 0,
            ),
            api_key=None,
            evidence=ModelServiceEvidence(EvidenceOrigin.TEST_SERVER, ModelLocation.LOCAL, spec.model_provider_id),
            request_worst_cost="1", max_output_tokens=128, timeout_seconds=2,
            opener=lambda *_args, **_kwargs: pytest.fail("unexpected model request"),
        )
        return factory(
            profile_dir=profile, profile_lease=profile_lease, spec=spec,
            snapshot_store=SnapshotStore(profile / "imports", profile_lease=profile_lease),
            budget_client=client, ledger_clock=clock,
            research_clock=lambda: datetime.fromisoformat(clock.value),
            snapshot_resolver=lambda _task: pytest.fail("unexpected research task"),
            readiness_capability=readiness,
        )

    account = {"account_id": spec.account_id}
    execute_at = f"{TARGET}T10:01:00+08:00"
    clock = _Clock()
    clock.value = f"{TARGET}T10:00:00+08:00"
    with closing(lease):
        _write_profile_manifest(profile, spec)
        with closing(open_application(create_paper_application, lease, clock)) as app:
            app.bind_execution_policy(command_key="scheduled-buy-bind-policy")
            app.control("scheduled-buy-resume", "RESUME")
            before = app._runtime._ledger.snapshot()
            assert before["orders"] == {}
            assert before["available_cash"] == before["cash"] == spec.initial_cash

            with serving(Workbench(profile, application=app)) as (request, _url, _token):
                plan = request("scheduled_limit_buy_create", {
                    **account, "instrument_id": "600519.SH", "execute_at": execute_at,
                    "quantity": 100, "limit_price": "10.00",
                })["plan"]
                assert plan["status"] == "PENDING"
                assert request("scheduled_limit_buy_list", account)["plans"] == [plan]
                cancelled = request("scheduled_limit_buy_cancel", {
                    **account, "plan_id": plan["plan_id"],
                })["plan"]
                assert cancelled["status"] == "CANCELLED" and cancelled["order_id"] is None

    cold_clock = _Clock()
    cold_clock.value = clock.value
    with closing(ProfileLease.acquire(profile)) as recovered_lease:
        with closing(open_application(recover_paper_application, recovered_lease, cold_clock)) as recovered:
            assert recovered._runtime._ledger.snapshot()["new_enabled"] is True
            assert recovered._scheduler.status()["plan_state"] == "ACTIVE"
            with serving(Workbench(profile, application=recovered)) as (request, _url, _token):
                assert request("scheduled_limit_buy_list", account) == {"plans": [cancelled]}
                run_due = recovered._run_scheduled_limit_buys
                pump_readings = []

                def observed_run_due(reading):
                    pump_readings.append(reading.lower.isoformat())
                    return run_due(reading)

                monkeypatch.setattr(recovered, "_run_scheduled_limit_buys", observed_run_due)
                cold_clock.value = execute_at
                recovered._scheduler_iteration()
                assert pump_readings == [execute_at]
                assert request("scheduled_limit_buy_list", account) == {"plans": [cancelled]}
            after = recovered._runtime._ledger.snapshot()
            assert after["account_id"] == before["account_id"]
            assert after["orders"] == {}
            assert after["available_cash"] == after["cash"] == before["cash"]
