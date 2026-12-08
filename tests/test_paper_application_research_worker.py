from __future__ import annotations

from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import threading
import time

import pytest

import aq_next.paper_application as paper_application
from aq_next.paper_application import PaperApplicationError
from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.profile_lease import ProfileLeaseError
from test_paper_application import _create


def _point(value: str) -> datetime:
    return datetime.fromisoformat(value)


def _ready_status():
    return {
        "status": "READY",
        "reasons": [],
        "runtime": {"ledger": {"new_enabled": True}},
    }


def _start_active_app(app) -> None:
    # This isolates worker/concurrency behavior from external readiness
    # providers while keeping the original App -> Runtime -> Scheduler path.
    app.status = _ready_status
    app.control("d4-test-resume", "RESUME")


def _wait(event: threading.Event, message: str) -> None:
    assert event.wait(3.0), message


def test_research_worker_keeps_pump_and_controls_live_during_runner_io(
    tmp_path, monkeypatch
):
    app, _profile, lease, _snapshots, _client, _clock = _create(
        tmp_path, "http://127.0.0.1:1/v1"
    )
    entered = threading.Event()
    release = threading.Event()
    pump_again = threading.Event()
    count_lock = threading.Lock()
    pump_counts = {"fills": 0, "settlement": 0, "next_day": 0, "safe15": 0}
    request_clocks: list[str] = []
    callback_threads: list[str] = []
    callback_count = 0

    def controlled_runner(request):
        nonlocal callback_count
        callback_count += 1
        request_clocks.append(request.clock_lower)
        callback_threads.append(threading.current_thread().name)
        entered.set()
        assert release.wait(3.0)
        return {
            "status": "SKIPPED",
            "skip_reason": "WAITING_MARKET_DATA",
            "research_scope": {},
        }

    app._scheduler._runner = controlled_runner
    app._auto_tick = True
    app._spec = replace(app._spec, trusted_clock_ready=True)
    original_status = app.status
    app.status = _ready_status

    original_methods = {
        "fills": app._process_pending_fills,
        "settlement": app._risk_settlement_tick,
        "next_day": app._risk_next_day_recheck,
        "safe15": app._safe15_observe_due,
    }

    def wrap(name):
        original = original_methods[name]

        def observed(*args, **kwargs):
            with count_lock:
                pump_counts[name] += 1
                if pump_counts["safe15"] >= 2 and pump_counts["fills"] >= 2:
                    pump_again.set()
            return original(*args, **kwargs)

        return observed

    for name in original_methods:
        monkeypatch.setattr(app, {
            "fills": "_process_pending_fills",
            "settlement": "_risk_settlement_tick",
            "next_day": "_risk_next_day_recheck",
            "safe15": "_safe15_observe_due",
        }[name], wrap(name))

    pump_time = "2026-09-15T18:02:01+08:00"
    worker_time = "2026-09-15T18:02:02+08:00"

    def fresh_ledger_clock():
        selected = worker_time if threading.current_thread().name == "aq-next-paper-research" else pump_time
        point = _point(selected)
        return paper_application.ClockReading(point, point, "D4_CONTROLLED_THREAD_CLOCK")

    app._runtime._ledger.clock = fresh_ledger_clock
    try:
        _start_active_app(app)
        app.start_scheduler()
        _wait(entered, "the scheduled callback did not enter")
        assert callback_threads == ["aq-next-paper-research"]
        assert request_clocks == [worker_time]

        # The sole worker is inside controlled model I/O. Repeated coalesced
        # wakes and a direct tick must not start a second scheduler callback.
        for _ in range(5):
            assert app._queue_research_worker_wake() is True
        duplicate = app.tick(
            BoundedClock(_point(worker_time), _point(worker_time), "D4_DIRECT_DUPLICATE", trusted=True)
        )
        assert duplicate["status"] == "TASK_ALREADY_RUNNING"
        assert callback_count == 1

        # The periodic pump continues its original fills, Risk, and SAFE15
        # consumers while the scheduler runner remains blocked.
        app._scheduler_wake.set()
        _wait(pump_again, "the original pump stopped during research I/O")
        assert all(pump_counts[name] >= 2 for name in pump_counts)

        # Status and PAUSE remain usable while the sole research worker waits.
        status_result: list[object] = []
        status_thread = threading.Thread(target=lambda: status_result.append(original_status()))
        status_thread.start()
        status_thread.join(timeout=1.0)
        assert not status_thread.is_alive()
        assert status_result
        paused: list[object] = []
        control_thread = threading.Thread(
            target=lambda: paused.append(app.control("d4-test-pause", "PAUSE"))
        )
        control_thread.start()
        control_thread.join(timeout=1.0)
        assert not control_thread.is_alive()
        assert paused

        with pytest.raises(ProfileLeaseError) as barrier_error:
            with lease.snapshot_barrier(timeout_seconds=0.05):
                pytest.fail("active research unexpectedly drained into a snapshot cut")
        assert barrier_error.value.code in {"PROFILE_SNAPSHOT_TIMEOUT", "PROFILE_SNAPSHOT_BUSY"}
        with lease.operation():
            pass
    finally:
        release.set()
        app.close()
        lease.close()

    assert callback_count == 1
    assert callback_threads == ["aq-next-paper-research"]


def test_original_pump_fills_real_accepted_order_while_runner_is_blocked(tmp_path):
    """The background pump advances Ledger finances during model I/O.

    This uses the existing controlled partial-runtime fixture and the actual
    App -> Runtime -> Coordinator -> Ledger accept/confirm path. The runner,
    market bar, clock and readiness are explicitly SOURCE fixtures; no model
    request or production-market qualification is implied.
    """
    import test_paper_partial_runtime_v6 as partial_runtime
    from aq_next.paper_runtime_resources import PaperRuntimeReadinessCapability

    profile = tmp_path / "partial-runtime-profile"
    clock = partial_runtime._Clock()
    resolver = partial_runtime._ControlledEventResolver()
    base_spec = partial_runtime._spec()
    spec = replace(
        base_spec,
        schedule=replace(base_spec.schedule, run_times=("10:03:00",)),
    )
    lease, snapshots, client = partial_runtime._dependencies(profile, spec)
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
    app = paper_application.create_paper_application(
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
    entered = threading.Event()
    release = threading.Event()
    callback_threads: list[str] = []

    def blocked_runner(_task):
        callback_threads.append(threading.current_thread().name)
        entered.set()
        assert release.wait(5.0)
        return {"controlled_source": "D4_BLOCKED_RUNNER_NO_MODEL_CALL"}

    app._scheduler._runner = blocked_runner
    try:
        assert app.status()["status"] == "READY"
        resumed = app.control("d4-fill-test-resume", "RESUME")
        assert resumed["scheduler"]["plan_state"] == "ACTIVE"
        clock.set(f"{partial_runtime.DAY}T10:03:00+08:00")
        app._auto_tick = True
        app.start_scheduler()
        _wait(entered, "the controlled scheduler runner did not block")
        assert callback_threads == ["aq-next-paper-research"]

        accepted = app.submit_manual_order(
            command_key="d4-fill-during-runner-io",
            instrument_id=partial_runtime.INSTRUMENT,
            side="BUY",
            quantity=200,
            limit_price="10.00",
        )
        order_id = accepted["order_id"]
        before = app._runtime.read_ledger()
        order = before["orders"][order_id]
        assert order["state"] == "ACCEPTED"
        assert before["cash"] == "100000.00"
        assert Decimal(order["reserved_cash"]) > 0
        assert Decimal(before["available_cash"]) < Decimal(before["cash"])

        # The quote interval begins after the durable acceptance and closes
        # before its deadline. The existing pump alone observes and confirms
        # the full 200-share capacity while the research callback still waits.
        resolver.event = partial_runtime._event(
            start="10:04:00", end="10:05:00", volume=2000
        )
        clock.set(f"{partial_runtime.DAY}T10:06:00+08:00")
        app._scheduler_wake.set()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            # Do not race Runtime's short provisional-anchor interval while
            # Ledger.commit is returning and the Session receipt is being
            # sealed by the same confirmation call. This polling snapshot is
            # only a wait condition; the final assertion below uses Runtime's
            # verified read/recovery chain once the transaction has returned.
            current = app._runtime._ledger.snapshot()
            current_order = current["orders"][order_id]
            if current_order["state"] == "FILLED":
                break
            time.sleep(0.025)

        assert not release.is_set(), "the model callback finished before Ledger fill progress"
        assert current_order["state"] == "FILLED", app._fill_errors
        assert current_order["fill_progress"]["filled_quantity"] == 200
        assert current_order["fill_progress"]["remaining_quantity"] == 0
        assert current_order["reserved_cash"] == "0.00"
        assert current["cash"] == "97994.98"
        assert current["available_cash"] == current["cash"]
        assert app._runtime.read_ledger() == current
        assert sum(
            lot["quantity"] for lot in current["lots"]
            if lot["order_id"].startswith(order_id + ":F")
        ) == 200
        assert callback_threads == ["aq-next-paper-research"]
    finally:
        release.set()
        app.close()
        lease.close()


@pytest.mark.parametrize("dispatch_kind", ["research_worker", "direct_tick"])
def test_close_timeout_latches_dispatch_and_retry_preserves_resources(
    tmp_path, monkeypatch, dispatch_kind
):
    monkeypatch.setattr(
        paper_application, "_APPLICATION_WORKER_CLOSE_TIMEOUT_SECONDS", 0.08
    )
    closed_resources: list[str] = []
    app, _profile, lease, _snapshots, _client, _clock = _create(
        tmp_path,
        "http://127.0.0.1:1/v1",
        closers=(lambda: closed_resources.append("closed"),),
    )
    entered = threading.Event()
    release = threading.Event()
    failure: list[BaseException] = []

    def controlled_runner(_request):
        entered.set()
        assert release.wait(3.0)
        return {
            "status": "SKIPPED",
            "skip_reason": "WAITING_MARKET_DATA",
            "research_scope": {},
        }

    app._scheduler._runner = controlled_runner
    app._spec = replace(app._spec, trusted_clock_ready=True)
    app.status = _ready_status
    app._runtime._ledger.clock = lambda: paper_application.ClockReading(
        _point("2026-09-15T18:02:01+08:00"),
        _point("2026-09-15T18:02:01+08:00"),
        "D4_CLOSE_CONTROLLED_CLOCK",
    )
    _start_active_app(app)

    def synchronous_tick():
        try:
            app.tick(
                BoundedClock(
                    _point("2026-09-15T18:02:01+08:00"),
                    _point("2026-09-15T18:02:01+08:00"),
                    "D4_DIRECT_TICK",
                    trusted=True,
                )
            )
        except BaseException as exc:
            failure.append(exc)

    try:
        if dispatch_kind == "research_worker":
            app._auto_tick = True
            app.start_scheduler()
            app._scheduler_wake.set()
        else:
            direct = threading.Thread(target=synchronous_tick, name="d4-direct-tick")
            direct.start()
        _wait(entered, f"{dispatch_kind} did not enter the callback")

        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSE_BUSY"):
            app.close()
        assert app._closing is True
        assert app._closed is False
        assert closed_resources == []
        with lease.operation():
            pass

        with pytest.raises(PaperApplicationError, match="PAPER_APPLICATION_CLOSED"):
            app.tick(
                BoundedClock(
                    _point("2026-09-15T18:02:02+08:00"),
                    _point("2026-09-15T18:02:02+08:00"),
                    "D4_AFTER_CLOSE_LATCH",
                    trusted=True,
                )
            )

        release.set()
        if dispatch_kind == "direct_tick":
            direct.join(timeout=2.0)
            assert not direct.is_alive()
            assert failure == []
        else:
            assert app._research_dispatch_idle.wait(2.0)
        app.close()
        assert app._closed is True
        assert closed_resources == ["closed"]
        with lease.operation():
            pass
    finally:
        release.set()
        if dispatch_kind == "direct_tick" and "direct" in locals():
            direct.join(timeout=2.0)
        if not app._closed:
            app.close()
        lease.close()


def test_formal_v2_runtime_accept_is_clamped_by_app_pause_at_ledger_commit(
    tmp_path, monkeypatch
):
    import json
    from pathlib import Path

    from test_paper_account_config_v4 import (
        _ContinuousFixedClock,
        _FakeOpenAIResponse,
        _configured_self_selected_runtime,
        _minimal,
    )

    # The shared CONFIG/4 fixture normally creates its account before the
    # configuration is available. For this acceptance test, install the exact
    # configured policy/calendar through the original Ledger API before the
    # Runtime session is created, so the session's first anchor is complete.
    from aq_next.paper_account_config import inspect_account_configuration
    from aq_next.paper_application import spec_from_account_configuration
    from aq_next.persistence import ledger as ledger_module

    original_ledger_type = ledger_module.PaperLedgerStore

    original_ledger_init = original_ledger_type.__init__

    def configured_pre_session_init(
        self, path, *, policies, calendars, profile_lease, clock=None, fault=None,
    ):
        candidate = policies == {} and calendars == {} and Path(path).name == "paper.sqlite3"
        config_state = inspect_account_configuration(Path(path).parent) if candidate else {}
        configured = config_state.get("status") == "CONFIGURED"
        if configured:
            body = config_state.get("configuration")
            assert type(body) is dict
            spec = spec_from_account_configuration(
                body,
                model_grant_id=body["model_grant_id"],
                model_grant_version=body["model_grant_version"],
                model_account_id=body["model_account_id"],
                model_name=body["model_name"],
                model_provider_id=body["model_provider_id"],
                model_ready=True, real_data_ready=True, trusted_clock_ready=True,
            )
            policies = {spec.policy.policy_id: spec.policy}
            calendars = {spec.calendar_id: spec.calendar_days}
        init_kwargs = {"policies": policies, "calendars": calendars, "profile_lease": profile_lease}
        if clock is not None:
            init_kwargs["clock"] = clock
        if fault is not None:
            init_kwargs["fault"] = fault
        original_ledger_init(self, path, **init_kwargs)
        if configured:
            state = self.snapshot()
            self.bind_execution_policy(
                "d4-pre-session-bind-" + state["account_id"], state["version"],
                policy=spec.policy, calendar_id=spec.calendar_id,
                calendar_days=spec.calendar_days,
            )

    monkeypatch.setattr(original_ledger_type, "__init__", configured_pre_session_init)

    chain = _configured_self_selected_runtime(
        tmp_path / "config4-v2-commit-race",
        monkeypatch,
        activate_ledger_before_assembly=True,
        clock_override=_ContinuousFixedClock(),
        minimal_request=_minimal(symbols=["600000.SH"]),
    )
    app = chain["bootstrap"].paper_application
    runtime = app._runtime
    gate = app._intervention_gate
    phase_events: list[dict[str, object]] = []

    def phase(stage: str, **details):
        row = {
            "stage": stage,
            "monotonic": time.monotonic(),
            "thread": threading.current_thread().name,
            **details,
        }
        phase_events.append(row)
        print(
            "AQ_PAPER_APP_PAUSE_PHASE="
            + json.dumps(row, sort_keys=True, separators=(",", ":")),
            flush=True,
        )

    assert runtime._decision_schema_version == 2
    assert runtime._automatic_permit_gate is gate

    route_clients = set(
        runtime._team_runner_factory._route_clients.values()
    )
    original_opener = next(iter(route_clients))._opener

    def buy_synthesizer(request, *, timeout):
        phase("model_opener.enter")
        try:
            response = original_opener(request, timeout=timeout)
            body = response.read1()
        except BaseException as exc:
            call = chain["calls"][-1] if chain["calls"] else {}
            phase(
                "model_opener.raise", role_id=call.get("role_id"),
                error=type(exc).__name__, code=getattr(exc, "code", None),
            )
            raise
        call = chain["calls"][-1]
        phase("model_role_response.body_read", role_id=call["role_id"])
        if call["role_id"] == "synthesizer":
            envelope = json.loads(body)
            content = json.loads(envelope["choices"][0]["message"]["content"])
            content["intents"][0]["action"] = "BUY"
            content["intents"][0]["target_weight_bps"] = 1000
            envelope["choices"][0]["message"]["content"] = json.dumps(
                content, ensure_ascii=False, separators=(",", ":")
            )
            body = json.dumps(
                envelope, ensure_ascii=False, separators=(",", ":")
            ).encode("utf-8")
            call["response_bytes"] = body
            phase("model_role_response.buy_signal_ready", role_id=call["role_id"])
        return _FakeOpenAIResponse(body, response.geturl())

    for client in route_clients:
        monkeypatch.setattr(client, "_opener", buy_synthesizer)

    from dataclasses import replace as dataclass_replace
    import hashlib
    from aq_next.data.equity_disclosures import EquityDisclosureProviderRegistry
    from aq_next.data.snapshots import SourceOrigin
    from aq_next.persistence.ledger import ClockReading
    from test_runtime_qualified_news_v1 import (
        _one_security_snapshot_bytes,
        _qualified_registry,
    )

    registry, _adapter, _repository = _qualified_registry(runtime._ledger.clock)
    registration = next(iter(registry._contracts.values()))
    registration = dataclass_replace(
        registration,
        verify_trusted_clock=lambda reading: (
            type(reading) is ClockReading
            and reading.origin == "CONTROLLED_CONFIG4_TEST"
        ),
    )
    # This is a source-controlled, fully issued disclosure registry fixture;
    # it exercises the same typed qualification and full sidecar path as the
    # product factory without claiming a production source qualification.
    runtime._team_runner_factory._disclosure_registry = (
        EquityDisclosureProviderRegistry((registration,))
    )
    raw_coordinator = getattr(runtime._coordinator, "_coordinator", runtime._coordinator)
    raw_coordinator._price_resolver = lambda _instrument_id, _target_date: "10.00"

    def controlled_valuation(instrument_ids, valuation_date):
        state = runtime._ledger.snapshot()
        marks = [{
            "instrument_id": instrument_id,
            "price": "10.00",
            "provider_id": "D4_CONTROLLED_VALUATION",
            "price_basis": "RAW",
            "event_time": valuation_date + "T09:30:00+08:00",
            "raw_row_digest": hashlib.sha256(instrument_id.encode("utf-8")).hexdigest(),
        } for instrument_id in instrument_ids]
        unsigned = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": valuation_date,
            "instrument_ids": list(instrument_ids),
            "marks": marks,
            "provider_id": "D4_CONTROLLED_VALUATION",
            "clock_origin": "CONTROLLED_CONFIG4_TEST",
        }
        encoded = json.dumps(
            unsigned, ensure_ascii=False, sort_keys=True,
            separators=(",", ":"), allow_nan=False,
        ).encode("utf-8")
        return {**unsigned, "digest": hashlib.sha256(encoded).hexdigest()}

    raw_coordinator._valuation_resolver = controlled_valuation
    snapshot = runtime.import_snapshot(
        _one_security_snapshot_bytes(),
        cutoff=_point("2026-09-14T18:00:00+08:00"),
        # Controlled SOURCE fixture: the policy accepts only OBSERVED_FREE
        # inputs; this does not assert that the test bytes are a production
        # feed or grant any external source qualification.
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    target_date = chain["saved"]["schedule"]["trading_days"][0]
    entered_ledger = threading.Event()
    release_ledger = threading.Event()
    accept_failures: list[BaseException] = []
    accept_returns: list[object] = []
    accept_contexts: list[dict[str, object]] = []
    original_accept = runtime._ledger.accept

    def pause_before_final_transaction(*args, **kwargs):
        current = runtime._ledger.snapshot()
        terms = args[2]
        accept_contexts.append({
            "expected_version": args[1],
            "current_version": current["version"],
            "terms_policy_id": terms.policy_id,
            "terms_calendar_id": terms.calendar_id,
            "bound_policies": sorted(current["policy_bindings"]),
            "bound_calendars": sorted(current["calendar_bindings"]),
            "bound_policy_matches": current["policy_bindings"].get(terms.policy_id),
        })
        phase(
            "ledger.accept.enter", expected_version=args[1],
            current_version=current["version"],
        )
        entered_ledger.set()
        assert release_ledger.wait(15.0)
        result = original_accept(*args, **kwargs)
        phase("ledger.accept.return")
        return result

    runtime._ledger.accept = pause_before_final_transaction
    pause_entered = threading.Event()
    release_pause = threading.Event()
    pause_ticket_entered = threading.Event()
    original_set_ticket = gate._set_ticket

    def observe_pause_ticket(ticket):
        previous = original_set_ticket(ticket)
        if ticket.command_key == "d4-v2-commit-pause" and ticket.action == "PAUSE":
            phase(
                "app.intervention_ticket.enter",
                action=ticket.action,
                epoch=ticket.epoch,
            )
            pause_ticket_entered.set()
        return previous

    monkeypatch.setattr(gate, "_set_ticket", observe_pause_ticket)
    original_runtime_pause = runtime.pause

    def pause_after_intervention_ticket(
        control_key, *, cancel_pending=True, cancellation_owner=None,
    ):
        phase("runtime.pause.enter", control_key=control_key)
        pause_entered.set()
        assert release_pause.wait(15.0)
        result = original_runtime_pause(
            control_key,
            cancel_pending=cancel_pending,
            cancellation_owner=cancellation_owner,
        )
        phase("runtime.pause.return")
        return result

    monkeypatch.setattr(runtime, "pause", pause_after_intervention_ticket)

    def research_and_accept():
        try:
            with gate.automatic_run() as permit:
                phase("automatic_permit.enter")
                assert permit is not None
                phase("runtime.research_snapshot.enter")
                result = runtime.research_snapshot(
                    snapshot,
                    task_id="d4-config4-formal-v2-commit-race",
                    expires_at=_point(target_date + "T10:30:00+08:00"),
                    symbols=("600000.SH",),
                    mode="PAPER",
                )
                phase(
                    "runtime.research_snapshot.return",
                    acceptable_for_paper=result.acceptable_for_paper,
                    intent_action=result.intents[0].action if result.intents else None,
                )
                assert result.task.decision_schema_version == 2
                synthesizer_payload = json.loads(chain["calls"][-1]["response_bytes"])
                synthesizer_intents = json.loads(
                    synthesizer_payload["choices"][0]["message"]["content"]
                )["intents"]
                assert result.intents[0].action == "BUY", (
                    result.intents[0].action, synthesizer_intents,
                )
                phase("automatic_permit.bind_result.enter")
                runtime._bind_automatic_permit_result(result, gate, permit)
                phase("automatic_permit.bind_result.return")
                acceptance_point = _point(target_date + "T09:30:00+08:00")
                def acceptance_clock():
                    return ClockReading(
                        acceptance_point, acceptance_point, "CONTROLLED_CONFIG4_TEST"
                    )

                acceptance_clock.commit_reading = acceptance_clock
                runtime._ledger.clock = acceptance_clock
                phase("runtime.accept_intent.enter")
                accepted = runtime.accept_intent(
                    result,
                    instrument_id=result.intents[0].instrument_id,
                    target_date=target_date,
                    policy_id=chain["saved"]["policy_id"],
                    calendar_id=chain["saved"]["calendar_id"],
                    automatic_permit=(gate, permit),
                )
                phase("runtime.accept_intent.return")
                accept_returns.append(accepted)
        except BaseException as exc:
            accept_failures.append(exc)
            phase(
                "research_worker.raise", error=type(exc).__name__,
                code=getattr(exc, "code", None),
            )

    worker = threading.Thread(target=research_and_accept, name="d4-v2-accept-worker")
    pause_failures: list[BaseException] = []

    def pause_while_acceptance_is_blocked():
        try:
            phase("app.control.enter", action="PAUSE")
            app.control("d4-v2-commit-pause", "PAUSE")
            phase("app.control.return", action="PAUSE")
        except BaseException as exc:
            pause_failures.append(exc)
            phase(
                "app.control.raise", error=type(exc).__name__,
                code=getattr(exc, "code", None), message=str(exc)[:256],
            )

    try:
        phase("research_worker.thread.start")
        worker.start()
        ledger_entered = entered_ledger.wait(8.0)
        phase("ledger.accept.wait.return", reached=ledger_entered)
        assert ledger_entered, (
            "the v2 decision did not reach its final ledger call; "
            f"failures={[ (type(exc).__name__, getattr(exc, 'code', None), str(exc)) for exc in accept_failures ]}; "
            f"roles={[call['role_id'] for call in chain['calls']]}; phases={phase_events}"
        )
        # PAUSE first advances the original intervention ticket/epoch. The
        # profile operation may then wait for the in-flight acceptance, so
        # drive PAUSE concurrently and release only after its ticket is live.
        pauser = threading.Thread(
            target=pause_while_acceptance_is_blocked, name="d4-v2-pause-control"
        )
        phase("app.pause.thread.start")
        pauser.start()
        ticket_reached = pause_ticket_entered.wait(3.0)
        phase("app.intervention_ticket.wait.return", reached=ticket_reached)
        assert ticket_reached, f"PAUSE did not install its intervention ticket; phases={phase_events}"
        observation_epoch = gate.observation_epoch()
        phase("automatic_permit.observation_epoch", epoch=observation_epoch)
        assert observation_epoch is None, "PAUSE did not fence the automatic permit"
        phase("automatic_permit.invalidated")
        release_ledger.set()
        phase("ledger.accept.release")
        worker.join(timeout=10.0)
        release_pause.set()
        pauser.join(timeout=10.0)
        assert not worker.is_alive()
        assert not pauser.is_alive()
        phase("runtime.pause.completed", reached=pause_entered.is_set())
        assert pause_entered.is_set(), "PAUSE did not reach Runtime.pause after ledger release"
        assert pause_failures == []
        assert accept_returns == []
        assert len(accept_failures) == 1
        cause = accept_failures[0]
        cause_chain = []
        while cause is not None and len(cause_chain) < 6:
            cause_chain.append((type(cause).__name__, getattr(cause, "code", None), str(cause)))
            cause = cause.__cause__
        assert getattr(accept_failures[0], "code", None) == "AUTO_RESEARCH_SUPERSEDED", (
            cause_chain, accept_contexts,
        )
        ledger = runtime._ledger.snapshot()
        assert ledger["orders"] == {}
        assert ledger["new_enabled"] is False
    finally:
        release_ledger.set()
        release_pause.set()
        worker.join(timeout=5.0)
        if "pauser" in locals():
            pauser.join(timeout=5.0)
        chain["bootstrap"].close()
        chain["lease"].close()

