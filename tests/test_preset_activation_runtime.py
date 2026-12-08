from dataclasses import replace
from datetime import datetime, timedelta, timezone
from http.server import ThreadingHTTPServer
import threading
from types import SimpleNamespace

import pytest

import _lease_support
import aq_next.paper_application as paper_application_module
import test_ledger_partial_fills as partial_ledger
import test_runtime_chain as runtime_chain
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.persistence.ledger import LedgerError, PaperLedgerStore, canonical
from aq_next.paper_scheduler import (
    BoundedClock,
    PaperScheduler,
    PaperSchedulerError,
    ScheduleManifest,
)
from aq_next.paper_application import (
    PaperApplication,
    PaperApplicationError,
    _normalize_intervention_request,
    _resolve_task_research_scope,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.research.decision_pipeline import ResearchIntent
from aq_next.runtime import ApplicationRuntimeError


@pytest.fixture
def _runtime_chain_model_server():
    server = ThreadingHTTPServer(("127.0.0.1", 0), runtime_chain.ModelHandler)
    server.requests = []
    server.actions = {}
    server.target_weights = {}
    server.blocked = set()
    server.started = threading.Event()
    server.release = threading.Event()
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield server, f"http://127.0.0.1:{server.server_port}/v1"
    finally:
        server.release.set()
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)


def _binding(task_key="scheduler-task-1"):
    return {
        "schema_id": "AQN-PAPER-PRESET-TASK-BINDING/1",
        "activation_command_key": "preset-activation-1",
        "activation_task_key": task_key,
        "task_key": task_key,
        "schedule_id": "paper-schedule",
        "manifest_version": 3,
        "scheduled_for": "2026-10-16T10:00:00+08:00",
        "preset_ref": {"preset_id": "preset-1", "version": 2},
        "preset_digest": "a" * 64,
        "configuration_digest": "b" * 64,
        "qualification_report_digest": "c" * 64,
        "request_digest": "d" * 64,
        "activation_generation": 1,
    }


def _hold_intent(task_key="scheduler-task-1"):
    return ResearchIntent(
        task_id=task_key,
        snapshot_id="snapshot-1",
        strategy_version="strategy-1",
        instrument_id="000001.SZ",
        action="HOLD",
        rationale="controlled binding test",
        evidence_refs=(),
        counter_evidence=(),
        invalidation_conditions=(),
        expires_at="2026-10-16T10:15:00+08:00",
        response_hash="e" * 64,
        model_origin="SYNTHETIC",
        data_origin="SYNTHETIC",
    )


def test_preset_intervention_normalizes_prefixed_request_digest():
    request = {
        "command_key": "preset-activation-1",
        "expected_head": {"sequence": 4, "digest": "f" * 64},
        "expected_task_key": "scheduler-task-1",
        "preset_ref": {"preset_id": "preset-1", "version": 2},
        "preset_digest": "a" * 64,
        "configuration_digest": "b" * 64,
        "qualification_report_digest": "c" * 64,
        "request_digest": "sha256:" + "d" * 64,
    }

    action, normalized = _normalize_intervention_request("PRESET_ACTIVATION", request)

    assert action == "PRESET_ACTIVATION"
    assert normalized["expected_head"] == request["expected_head"]
    assert normalized["expected_task_key"] == request["expected_task_key"]
    assert normalized["preset_ref"] == request["preset_ref"]
    assert normalized["request_digest"] == "d" * 64


def test_preset_intervention_rejects_malformed_preview_head():
    request = {
        "command_key": "preset-activation-1",
        "expected_head": {"sequence": 4, "digest": "GENESIS"},
        "expected_task_key": "scheduler-task-1",
        "preset_ref": {"preset_id": "preset-1", "version": 2},
        "preset_digest": "a" * 64,
        "configuration_digest": "b" * 64,
        "qualification_report_digest": "c" * 64,
        "request_digest": "d" * 64,
    }

    with pytest.raises(PaperApplicationError) as invalid:
        _normalize_intervention_request("PRESET_ACTIVATION", request)

    assert invalid.value.code == "PAPER_PRESET_ACTIVATION_REQUEST_INVALID"


def test_coordinator_saved_plan_binds_exact_preset_activation():
    coordinator = PaperCoordinator.__new__(PaperCoordinator)
    captured = {}
    coordinator._accept_receipt_first = lambda _key, _request: None

    def save_plan(_key, request, _build):
        captured.update(request)
        return {"hold": True, "reason": "CONTROLLED_TEST"}

    coordinator._saved_plan = save_plan
    binding = _binding()

    receipt = coordinator.submit_intent(
        _hold_intent(),
        target_date="2026-10-16",
        policy_id="paper-policy",
        calendar_id="paper-calendar",
        expected_version=7,
        preset_activation_binding=binding,
    )

    assert receipt == {"state": "HOLD", "reason": "CONTROLLED_TEST", "orders_created": 0}
    assert captured["preset_activation_binding"] == binding


def test_coordinator_exact_replay_rejects_a_different_preset_binding():
    coordinator = PaperCoordinator.__new__(PaperCoordinator)
    captured = {}

    def existing_plan(_key, request):
        captured.update(request)
        return None

    coordinator._existing_plan = existing_plan
    binding = _binding()
    binding["activation_generation"] = 2

    with pytest.raises(LedgerError) as missing:
        coordinator.reconcile_intent(
            _hold_intent(),
            target_date="2026-10-16",
            policy_id="paper-policy",
            calendar_id="paper-calendar",
            expected_version=7,
            preset_activation_binding=binding,
        )

    assert str(missing.value) == "INTENT_RECEIPT_NOT_FOUND"
    assert captured["preset_activation_binding"] == binding


def test_coordinator_rejects_activation_bound_to_another_research_task():
    coordinator = PaperCoordinator.__new__(PaperCoordinator)
    coordinator._accept_receipt_first = lambda _key, _request: None
    coordinator._saved_plan = lambda *_args: pytest.fail("invalid binding reached plan storage")

    with pytest.raises(LedgerError) as invalid:
        coordinator.submit_intent(
            _hold_intent(),
            target_date="2026-10-16",
            policy_id="paper-policy",
            calendar_id="paper-calendar",
            expected_version=7,
            preset_activation_binding=_binding("another-task"),
        )

    assert str(invalid.value) == "PAPER_PRESET_ACTIVATION_BINDING_INVALID"


def _readiness_app(clock_status):
    class ControlledClock:
        provider_id = "CONTROLLED_TEST_CLOCK"

        def status(self):
            return dict(clock_status)

    policy = SimpleNamespace(policy_id="paper-policy")
    runtime_status = {
        "mode": "PAPER",
        "broker_capability": False,
        "live_capability": False,
        "ledger": {
            "new_enabled": True,
            "hard_lock": False,
            "timing_pending": False,
            "policy_bindings": {policy.policy_id: "bound"},
        },
    }
    app = SimpleNamespace(
        _closed=False,
        _closing=False,
        _ensure_host_recovery_current=lambda: {"validated": True},
        _ensure_risk_hub=lambda: object(),
        _risk_hub_error=None,
        _runtime=SimpleNamespace(
            status=lambda: runtime_status,
            _ledger=SimpleNamespace(clock=ControlledClock()),
        ),
        _scheduler=SimpleNamespace(status=lambda: {"plan_state": "ACTIVE"}),
        _spec=SimpleNamespace(
            model_ready=True,
            real_data_ready=True,
            trusted_clock_ready=True,
            paper_fill_ready=True,
            policy=policy,
            account_configuration_schema="legacy",
        ),
    )
    app.status = lambda: pytest.fail("preset readiness must not call accounting status")
    app._risk_settlement_tick = lambda **_kwargs: pytest.fail(
        "preset readiness must not settle risk accounting"
    )
    return app


def test_preset_readiness_uses_read_only_owner_status_without_settlement():
    app = _readiness_app({
        "trusted": True,
        "provider": "CONTROLLED_TEST_CLOCK",
        "code": None,
    })

    PaperApplication._assert_preset_activation_ready(app)


def test_preset_readiness_fails_closed_on_stale_dynamic_clock():
    app = _readiness_app({
        "trusted": False,
        "provider": "CONTROLLED_TEST_CLOCK",
        "code": "PAPER_TRUSTED_CLOCK_STALE",
    })

    with pytest.raises(PaperApplicationError) as stale:
        PaperApplication._assert_preset_activation_ready(app)

    assert stale.value.code == "PAPER_TRUSTED_CLOCK_STALE"


def test_preset_scope_uses_task_configuration_owner_api_and_fails_closed_without_it():
    task = SimpleNamespace(task_key="scheduler-task-1")
    ledger = {"lots": [], "orders": {}}
    configuration = {
        "exclude_symbols": ["000001.SZ"],
        "research_universe_max": 3,
    }
    binding = _binding()
    activation = {
        "preset_digest": binding["preset_digest"],
        "configuration_digest": binding["configuration_digest"],
        "configuration": configuration,
    }
    captured = {}
    expected = (("600000.SH",), {"scope_status": "READY"})

    class PresetScopeOwner:
        def __call__(self, actual_task, actual_ledger, *, preset_activation):
            captured.update(
                task=actual_task,
                ledger=actual_ledger,
                preset_activation=preset_activation,
            )
            return expected

    resolved = _resolve_task_research_scope(
        PresetScopeOwner(), task, ledger,
        preset_activation=activation,
    )

    assert resolved == expected
    assert captured == {
        "task": task,
        "ledger": ledger,
        "preset_activation": activation,
    }
    with pytest.raises(PaperApplicationError) as missing:
        _resolve_task_research_scope(
            lambda _task, _ledger: pytest.fail(
                "the legacy callable must not ignore active preset scope"
            ),
            task,
            ledger,
            preset_activation=activation,
        )
    assert missing.value.code == "PAPER_PRESET_RESEARCH_SCOPE_OWNER_UNAVAILABLE"


def test_unactivated_research_scope_keeps_legacy_resolver_call():
    task = SimpleNamespace(task_key="scheduler-task-1")
    ledger = {"lots": [], "orders": {}}
    calls = []
    expected = (("600000.SH",), {"scope_status": "READY"})

    def resolver(actual_task, actual_ledger):
        calls.append((actual_task, actual_ledger))
        return expected

    resolved = _resolve_task_research_scope(
        resolver, task, ledger,
        preset_activation=None,
    )

    assert resolved == expected
    assert calls == [(task, ledger)]


def test_real_scheduler_binds_next_round_and_rejects_late_activation_result(tmp_path):
    shanghai = timezone(timedelta(hours=8), "Asia/Shanghai")
    profile = tmp_path / "preset-activation-scheduler"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    observed = []
    scheduler_owner = {}

    def runner(task):
        binding = task.preset_activation_binding
        assert isinstance(binding, dict)
        scheduler_owner["scheduler"].assert_preset_activation_current(binding)
        observed.append(task)
        return {"research": "HOLD", "task_key": task.task_key}

    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=ScheduleManifest(
            schedule_id="preset-activation-schedule",
            version=1,
            calendar_id="controlled-calendar-v1",
            trading_days=("2026-10-16",),
            run_times=("10:00:00", "10:10:00"),
            window_start="09:59:00",
            window_end="10:15:00",
            freeze_time="10:20:00",
            max_lateness_seconds=30,
            max_clock_uncertainty_seconds=2,
        ),
        command_key="preset-activation-scheduler-create",
        runner=runner,
    )
    scheduler_owner["scheduler"] = scheduler

    def clock_at(value):
        lower = datetime.fromisoformat(value).replace(tzinfo=shanghai)
        return BoundedClock(
            lower=lower,
            upper=lower + timedelta(milliseconds=1),
            origin="controlled-test-clock",
            trusted=True,
        )

    try:
        first_clock = clock_at("2026-10-16T10:00:01")
        target = scheduler.next_unclaimed_task(first_clock)
        receipt = scheduler.reserve_next_unclaimed_task(
            command_key="preset-activation-scheduler-reserve",
            expected_head=target["expected_head"],
            expected_task_key=target["task_key"],
            preset_ref={"preset_id": "preset-1", "version": 2},
            preset_digest="a" * 64,
            configuration_digest="b" * 64,
            qualification_report_digest="c" * 64,
            request_digest="d" * 64,
            clock=first_clock,
        )

        first = scheduler.tick(first_clock)

        assert first["status"] == "SUCCEEDED", first
        first_binding = observed[0].preset_activation_binding
        assert first_binding["activation_generation"] == receipt["activation_generation"] == 1
        assert first_binding["activation_task_key"] == first_binding["task_key"]
        with pytest.raises(PaperSchedulerError, match="PRESET_ACTIVATION_STALE_RESULT"):
            scheduler.assert_preset_activation_current(first_binding)

        scheduler.close()
        scheduler = PaperScheduler.open(
            profile, profile_lease=lease, runner=runner,
        )
        scheduler_owner["scheduler"] = scheduler
        scheduler_projection = scheduler.preset_activation_snapshot()
        active_reference = scheduler_projection["active_reference"]
        assert active_reference["command_key"] == "preset-activation-scheduler-reserve"
        application_projection = PaperApplication.preset_activation_snapshot.__wrapped__(
            SimpleNamespace(
                _spec=SimpleNamespace(trusted_clock_ready=False),
                _runtime=SimpleNamespace(_ledger=SimpleNamespace(clock=None)),
                _scheduler=SimpleNamespace(
                    preset_activation_snapshot=lambda _clock: scheduler_projection,
                ),
            )
        )
        application_reference = application_projection["active_reference"]
        assert application_reference["command_key"] == active_reference["command_key"]
        assert application_reference["preset_digest"].startswith("sha256:")
        assert application_reference["configuration_digest"].startswith("sha256:")
        recovered_receipt = scheduler.preset_activation_receipt(active_reference["command_key"])
        assert recovered_receipt is not None
        assert {key: recovered_receipt[key] for key in receipt} == receipt
        assert recovered_receipt["state"] == "ACTIVE"
        assert recovered_receipt["consumed_task_key"] == first_binding["task_key"]

        second = scheduler.tick(clock_at("2026-10-16T10:10:01"))
        second_binding = observed[1].preset_activation_binding

        assert second["status"] == "SUCCEEDED"
        assert second_binding["task_key"] != first_binding["task_key"]
        assert second_binding["activation_task_key"] == first_binding["activation_task_key"]
        assert second_binding["activation_generation"] == first_binding["activation_generation"]
        assert second_binding["preset_digest"] == first_binding["preset_digest"]
    finally:
        scheduler.close()
        lease.close()


def test_real_scheduler_applies_cadence_successor_on_claim_and_recovers_it(tmp_path):
    shanghai = timezone(timedelta(hours=8), "Asia/Shanghai")
    profile = tmp_path / "preset-activation-successor-schedule"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    observed = []
    scheduler_owner = {}
    initial = ScheduleManifest(
        schedule_id="preset-successor-schedule",
        version=1,
        calendar_id="controlled-calendar-v1",
        trading_days=("2026-10-16",),
        run_times=("10:00:00", "10:10:00"),
        window_start="09:59:00",
        window_end="10:15:00",
        freeze_time="10:20:00",
        max_lateness_seconds=30,
        max_clock_uncertainty_seconds=2,
    )
    successor = ScheduleManifest(
        schedule_id=initial.schedule_id,
        version=2,
        calendar_id=initial.calendar_id,
        trading_days=initial.trading_days,
        run_times=("10:00:00", "10:12:00"),
        window_start=initial.window_start,
        window_end=initial.window_end,
        freeze_time=initial.freeze_time,
        max_lateness_seconds=initial.max_lateness_seconds,
        max_clock_uncertainty_seconds=initial.max_clock_uncertainty_seconds,
    )

    def runner(task):
        binding = task.preset_activation_binding
        scheduler = scheduler_owner["scheduler"]
        task_manifest = scheduler.schedule_manifest_for_task(
            task_key=task.task_key,
            schedule_id=task.schedule_id,
            manifest_version=task.manifest_version,
            manifest_digest=task.manifest_digest,
            scheduled_for=task.scheduled_for,
        )
        effective = scheduler.preset_activation_effective_schedule(binding)
        observed.append((task, task_manifest, effective))
        return {"research": "HOLD", "task_key": task.task_key}

    def clock_at(value):
        lower = datetime.fromisoformat(value).replace(tzinfo=shanghai)
        return BoundedClock(
            lower=lower,
            upper=lower + timedelta(milliseconds=1),
            origin="controlled-test-clock",
            trusted=True,
        )

    scheduler = PaperScheduler.create(
        profile, profile_lease=lease, manifest=initial,
        command_key="preset-successor-create", runner=runner,
    )
    scheduler_owner["scheduler"] = scheduler
    try:
        first_clock = clock_at("2026-10-16T10:00:01")
        target = scheduler.next_unclaimed_task(first_clock)
        original_head = scheduler._read_verified()["head"]
        invalid_successor = ScheduleManifest(
            schedule_id=successor.schedule_id,
            version=successor.version,
            calendar_id="unapproved-calendar",
            trading_days=successor.trading_days,
            run_times=successor.run_times,
            window_start=successor.window_start,
            window_end=successor.window_end,
            freeze_time=successor.freeze_time,
            max_lateness_seconds=successor.max_lateness_seconds,
            max_clock_uncertainty_seconds=successor.max_clock_uncertainty_seconds,
        )
        with pytest.raises(PaperSchedulerError) as invalid:
            scheduler.reserve_next_unclaimed_task(
                command_key="preset-successor-reserve",
                expected_head=target["expected_head"],
                expected_task_key=target["task_key"],
                preset_ref={"preset_id": "preset-1", "version": 2},
                preset_digest="a" * 64,
                configuration_digest="b" * 64,
                qualification_report_digest="c" * 64,
                request_digest="d" * 64,
                clock=first_clock,
                successor_manifest=invalid_successor,
            )
        assert invalid.value.code == "PRESET_ACTIVATION_SUCCESSOR_SCHEDULE_INVALID"
        assert scheduler._read_verified()["head"] == original_head

        receipt = scheduler.reserve_next_unclaimed_task(
            command_key="preset-successor-reserve",
            expected_head=target["expected_head"],
            expected_task_key=target["task_key"],
            preset_ref={"preset_id": "preset-1", "version": 2},
            preset_digest="a" * 64,
            configuration_digest="b" * 64,
            qualification_report_digest="c" * 64,
            request_digest="d" * 64,
            clock=first_clock,
            successor_manifest=successor,
        )
        assert scheduler.status()["manifest_version"] == 1
        assert scheduler.preset_activation_receipt(
            "preset-successor-reserve",
        )["state"] == "PENDING"

        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        scheduler_owner["scheduler"] = scheduler
        assert scheduler.status()["manifest_version"] == 1
        assert scheduler.preset_activation_receipt(
            "preset-successor-reserve",
        )["request_digest"] == receipt["request_digest"]
        assert scheduler.tick(first_clock)["status"] == "SUCCEEDED"
        assert scheduler.status()["manifest_version"] == 2
        assert observed[0][1] == initial
        assert observed[0][2] == successor
        first_binding = observed[0][0].preset_activation_binding

        scheduler.close()
        scheduler = PaperScheduler.open(profile, profile_lease=lease, runner=runner)
        scheduler_owner["scheduler"] = scheduler
        assert scheduler.status()["manifest_version"] == 2
        recovered_active = scheduler.preset_activation_snapshot()["active_reference"]
        assert recovered_active["command_key"] == "preset-successor-reserve"

        assert scheduler.tick(clock_at("2026-10-16T10:12:01"))["status"] == "SUCCEEDED"
        second_task, second_manifest, second_effective = observed[1]
        assert second_manifest == successor
        assert second_effective == successor
        assert second_task.preset_activation_binding["activation_generation"] == 1
        assert second_task.preset_activation_binding["activation_task_key"] == first_binding["task_key"]
        assert second_task.manifest_version == 2
    finally:
        scheduler.close()
        lease.close()


def test_cadence_successor_does_not_resume_paused_or_stopped_scheduler(tmp_path):
    shanghai = timezone(timedelta(hours=8), "Asia/Shanghai")
    profile = tmp_path / "preset-successor-respects-scheduler-control"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    calls = []
    initial = ScheduleManifest(
        schedule_id="preset-control-successor-schedule",
        version=1,
        calendar_id="controlled-calendar-v1",
        trading_days=("2026-10-16",),
        run_times=("10:00:00", "10:10:00"),
        window_start="09:59:00",
        window_end="10:15:00",
        freeze_time="10:20:00",
        max_lateness_seconds=30,
        max_clock_uncertainty_seconds=2,
    )
    successor = ScheduleManifest(
        schedule_id=initial.schedule_id,
        version=2,
        calendar_id=initial.calendar_id,
        trading_days=initial.trading_days,
        run_times=("10:00:00", "10:12:00"),
        window_start=initial.window_start,
        window_end=initial.window_end,
        freeze_time=initial.freeze_time,
        max_lateness_seconds=initial.max_lateness_seconds,
        max_clock_uncertainty_seconds=initial.max_clock_uncertainty_seconds,
    )

    def clock_at(value):
        lower = datetime.fromisoformat(value).replace(tzinfo=shanghai)
        return BoundedClock(
            lower=lower,
            upper=lower + timedelta(milliseconds=1),
            origin="controlled-test-clock",
            trusted=True,
        )

    scheduler = PaperScheduler.create(
        profile,
        profile_lease=lease,
        manifest=initial,
        command_key="preset-control-successor-create",
        runner=lambda task: calls.append(task) or {"research": "HOLD"},
    )
    try:
        clock = clock_at("2026-10-16T10:00:01")
        target = scheduler.next_unclaimed_task(clock)
        scheduler.reserve_next_unclaimed_task(
            command_key="preset-control-successor-reserve",
            expected_head=target["expected_head"],
            expected_task_key=target["task_key"],
            preset_ref={"preset_id": "preset-control", "version": 1},
            preset_digest="a" * 64,
            configuration_digest="b" * 64,
            qualification_report_digest="c" * 64,
            request_digest="d" * 64,
            clock=clock,
            successor_manifest=successor,
        )

        assert scheduler.control("pause-before-successor", "PAUSE")["plan_state"] == "PAUSED"
        assert scheduler.tick(clock)["status"] == "SKIPPED_PLAN_PAUSED"
        assert scheduler.status()["manifest_version"] == 1
        assert scheduler.preset_activation_receipt(
            "preset-control-successor-reserve",
        )["state"] == "PENDING"

        scheduler.close()
        scheduler = PaperScheduler.open(
            profile, profile_lease=lease,
            runner=lambda task: calls.append(task) or {"research": "HOLD"},
        )
        assert scheduler.status()["plan_state"] == "PAUSED"
        assert scheduler.status()["manifest_version"] == 1
        assert scheduler.tick(clock)["status"] == "SKIPPED_PLAN_PAUSED"
        assert scheduler.control("stop-before-successor", "STOP")["plan_state"] == "STOPPED"

        scheduler.close()
        scheduler = PaperScheduler.open(
            profile, profile_lease=lease,
            runner=lambda task: calls.append(task) or {"research": "HOLD"},
        )
        assert scheduler.status()["plan_state"] == "STOPPED"
        assert scheduler.status()["manifest_version"] == 1
        assert scheduler.tick(clock)["status"] == "SKIPPED_PLAN_STOPPED"
        assert scheduler.preset_activation_receipt(
            "preset-control-successor-reserve",
        )["state"] == "PENDING"
        assert calls == []
    finally:
        scheduler.close()
        lease.close()


def test_preset_policy_rebind_preserves_existing_partial_order_terms_and_fees(tmp_path):
    profile = tmp_path / "preset-policy-rebind-preserves-partial-order"
    profile.mkdir()
    lease = ProfileLease.acquire(profile)
    clock = partial_ledger.ControlledClock(
        f"{partial_ledger.DAY_1}T09:30:00+08:00",
        origin="CONTROLLED_PAPER_DEFAULT_CLOCK",
    )

    def policy(policy_id, max_cash_fraction):
        return paper_default_policy_from_config(
            policy_id=policy_id,
            known_at=f"{partial_ledger.DAY_1}T00:00:00+08:00",
            instruments=("600000.SH",),
            lower="0.01",
            upper="100000.00",
            max_position_lots=8,
            max_cash_fraction=max_cash_fraction,
            simulation_closeout_policy_id=partial_ledger.PAPER_SIMULATED_PARTIAL_COMMIT_DEADLINE,
            quantity_contract_id=partial_ledger.A_SHARE_QUANTITY_CONTRACT,
            max_order_quantity=100,
            partial_fill_policy_id=partial_ledger.PAPER_PARTIAL_FILL,
            capacity_policy_id=partial_ledger.PAPER_MINUTE_PARTICIPATION,
            participation_rate="0.10",
            fee_policy_id=partial_ledger.ORDER_CUMULATIVE_GROSS_FEE_DELTA,
        )

    old_policy = policy("paper-risk-old@6", "0.20")
    target_policy = policy("paper-risk-successor@6", "0.40")
    ledger = PaperLedgerStore(
        profile / "paper.sqlite3",
        policies={old_policy.policy_id: old_policy},
        calendars={"calendar@1": partial_ledger.CALENDAR},
        clock=clock,
        profile_lease=lease,
    )
    app = PaperApplication.__new__(PaperApplication)
    app._lock = threading.RLock()
    app._closed = False
    app._profile_lease = lease
    app._spec = SimpleNamespace(strategy_version="controlled-strategy@1")
    app._runtime = SimpleNamespace(_ledger=ledger, _session_store=None)
    try:
        with lease.operation():
            ledger.initialize(
                "preset-rebind-account", "100000.00", origin="PAPER_DEFAULT",
            )
            initial = ledger.bind_execution_policy(
                "bind-original-risk-policy", ledger.snapshot()["version"],
                policy=old_policy,
                calendar_id="calendar@1",
                calendar_days=partial_ledger.CALENDAR,
            )
            ledger.control("resume-original-risk-policy", initial["version"], "resume")
            order_terms = replace(
                partial_ledger.terms(
                    policy_id=old_policy.policy_id,
                    quantity=100,
                    limit_price="10.00",
                ),
                market_session_end=f"{partial_ledger.DAY_1}T11:30:00+08:00",
            )
            accepted = partial_ledger.accept(
                ledger, "accept-under-original-risk", order_terms,
            )
            clock.set(partial_ledger.DAY_1, "09:32:30")
            event_policy = SimpleNamespace(
                policy_id=old_policy.policy_id,
                rate=old_policy.participation_rate,
                partial=True,
                manifest=old_policy.manifest,
            )
            partial_receipt = partial_ledger.confirm(
                ledger,
                "partial-fill-under-original-risk",
                accepted["order_id"],
                partial_ledger.event_for(
                    order_terms, event_policy, volume=500,
                    hash_token="preset-rebind-old-policy-fill",
                ),
            )
            assert partial_receipt["state"] == "PARTIALLY_FILLED"
            assert partial_receipt["fill_progress"]["filled_quantity"] == 50
            assert partial_receipt["fill_progress"]["cumulative_fees"] != "0.00"

            before = ledger.snapshot()
            order_id = accepted["order_id"]
            before_order = before["orders"][order_id]
            before_old_manifest = canonical(old_policy.manifest())
            before_cash = before["cash"]
            before_old_policy_binding = before["policy_bindings"][old_policy.policy_id]
            assert before_old_policy_binding == before_old_manifest
            assert ledger.policies[old_policy.policy_id] is old_policy

            result = app._bind_preset_execution_policy(
                target_policy,
                command_key="preset-successor-risk-policy-bind",
                calendar_id="calendar@1",
                calendar_days=partial_ledger.CALENDAR,
            )

            after = ledger.snapshot()
            after_order = after["orders"][order_id]
            assert result["status"] == "BOUND"
            assert result["policy_id"] == target_policy.policy_id
            assert after["policy_bindings"][old_policy.policy_id] == before_old_policy_binding
            assert after["policy_bindings"][target_policy.policy_id] == canonical(
                target_policy.manifest()
            )
            assert ledger.policies[old_policy.policy_id] is old_policy
            assert canonical(ledger.policies[old_policy.policy_id].manifest()) == before_old_manifest
            assert ledger.policies[target_policy.policy_id] is target_policy
            assert after["cash"] == before_cash
            assert after_order == before_order
            assert after_order["terms"]["policy_id"] == old_policy.policy_id
            assert after_order["fill_progress"] == before_order["fill_progress"]
            assert after_order["fill_progress"]["cumulative_fees"] == partial_receipt[
                "fill_progress"
            ]["cumulative_fees"]
    finally:
        lease.close()


def test_all_market_risk_cadence_claim_applies_target_and_recovers_cold_owner(
    tmp_path, monkeypatch,
):
    from importlib import import_module

    from aq_next.paper_bootstrap import create_bootstrap_application
    from aq_next.persistence.ledger import canonical

    preset_tests = import_module("test_executable_preset_service")
    fixture = preset_tests.qualified_all_market_preset_host.__wrapped__
    fixture_run = fixture(tmp_path, monkeypatch)
    _profile, lease, bootstrap, base, _workspace, service = next(fixture_run)
    cold_bootstrap = None
    try:
        application = bootstrap.paper_application
        assert application is not None
        risk = service.create({
            "command_key": "preset-activation-runtime-risk-v1",
            "title": "Risk envelope edit",
            "changes": {
                "risk_envelope": {
                    "max_position_lots": 3,
                    "max_cash_fraction": "0.25",
                },
            },
        })
        cadence = service.create({
            "command_key": "preset-activation-runtime-cadence-v2",
            "title": "Cadence edit",
            "parent_preset_digest": risk["preset_digest"],
            "changes": {
                "research_interval_minutes": 30,
                "market_observation_interval_seconds": 90,
            },
        })
        target_record = service._get_record(cadence["preset_digest"])
        target_configuration = target_record["account_configuration"]["body"]
        target_manifest = target_configuration["execution_bundle"]["policy_manifest"]
        assert target_configuration["policy_id"] != base["policy_id"]
        assert target_configuration["schedule_version"] == base["schedule_version"] + 1
        identity_before_activation = (
            paper_application_module.paper_user_uat_identity_context(application)
        )

        before_ledger = application._runtime._ledger.snapshot()
        preview = service.preview_activation({"preset_digest": cadence["preset_digest"]})
        assert preview["state"] == "PREVIEW_AVAILABLE", preview
        activation_target = application.inspect_preset_activation_target()
        receipt = service.activate({
            "command_key": "preset-activation-runtime-risk-cadence-activate",
            "preview_ref": preview["preview_ref"],
        })
        assert receipt["task_key"] == activation_target["task_key"]
        assert application._scheduler.status()["manifest_version"] == base["schedule_version"]
        assert application._runtime._ledger.snapshot() == before_ledger
        identity_pending = paper_application_module.paper_user_uat_identity_context(application)
        assert identity_pending["configuration_digest"] == identity_before_activation[
            "configuration_digest"
        ]
        assert identity_pending["strategy_digest"] == identity_before_activation["strategy_digest"]
        assert identity_pending["risk_digest"] == identity_before_activation["risk_digest"]

        runner = application._scheduler._runner
        original_resolver = runner._preset_execution_spec_resolver
        resolved_specs = []

        def capture_target_spec(task, binding, projection):
            target_spec = original_resolver(task, binding, projection)
            effective_schedule = application._scheduler.preset_activation_effective_schedule(
                binding,
            )
            resolved_specs.append((task, target_spec, effective_schedule))
            return target_spec

        monkeypatch.setattr(
            runner, "_preset_execution_spec_resolver", capture_target_spec,
        )
        reading = application._runtime._ledger.clock()
        tick_result = application._scheduler.tick(BoundedClock(
            reading.lower, reading.upper, reading.origin, trusted=True,
        ))
        assert tick_result["task_key"] == receipt["task_key"]
        assert resolved_specs, tick_result
        task, target_spec, effective_schedule = resolved_specs[0]
        assert task.manifest_version == base["schedule_version"]
        assert target_spec.schedule.version == task.manifest_version
        assert effective_schedule.version == target_configuration["schedule_version"]
        assert effective_schedule.run_times == tuple(
            target_configuration["schedule"]["run_times"]
        )
        assert target_spec.policy.policy_id == target_configuration["policy_id"]
        assert canonical(target_spec.policy.manifest()) == canonical(target_manifest)
        identity_active = paper_application_module.paper_user_uat_identity_context(application)
        assert identity_active["configuration_digest"] == identity_before_activation[
            "configuration_digest"
        ]
        assert identity_active["strategy_digest"] != identity_before_activation["strategy_digest"]
        assert identity_active["risk_digest"] != identity_before_activation["risk_digest"]

        after_ledger = application._runtime._ledger.snapshot()
        assert after_ledger["policy_bindings"][target_spec.policy.policy_id] == canonical(
            target_manifest
        )
        assert after_ledger["policy_bindings"][application._spec.policy.policy_id] == (
            before_ledger["policy_bindings"][application._spec.policy.policy_id]
        )
        assert after_ledger["cash"] == before_ledger["cash"]
        assert application._scheduler.status()["manifest_version"] == effective_schedule.version

        bootstrap.control_paper_application(
            command_key="preset-activation-runtime-pause-before-cold-open",
            action="PAUSE",
        )
        assert application._scheduler.status()["plan_state"] == "PAUSED"
        paused_ledger = application._runtime._ledger.snapshot()
        assert paused_ledger["new_enabled"] is False

        bootstrap.close()
        cold_bootstrap = create_bootstrap_application(application._profile_dir, lease)
        cold_bootstrap.open_paper_application(
            command_key="preset-activation-runtime-cold-open",
        )
        cold_application = cold_bootstrap.paper_application
        assert cold_application is not None
        cold_state = cold_application._runtime._ledger.snapshot()
        assert cold_application._scheduler.status()["manifest_version"] == effective_schedule.version
        assert cold_application._scheduler.status()["plan_state"] == "PAUSED"
        assert cold_application._auto_tick is False
        assert cold_state["new_enabled"] is False
        assert cold_state["cash"] == paused_ledger["cash"]
        assert cold_state["policy_bindings"][application._spec.policy.policy_id] == (
            before_ledger["policy_bindings"][application._spec.policy.policy_id]
        )
        assert cold_state["policy_bindings"][target_spec.policy.policy_id] == canonical(
            target_manifest
        )
        assert canonical(cold_application._runtime._ledger.policies[
            application._spec.policy.policy_id
        ].manifest()) == before_ledger["policy_bindings"][
            application._spec.policy.policy_id
        ]
        assert canonical(cold_application._runtime._ledger.policies[
            target_spec.policy.policy_id
        ].manifest()) == canonical(target_manifest)
        active = cold_application.preset_activation_snapshot()["active_reference"]
        assert active["preset_ref"] == {
            "preset_id": cadence["preset_id"], "version": cadence["preset_version"],
        }
        assert active["command_key"] == "preset-activation-runtime-risk-cadence-activate"
        from aq_next.paper_presets import PaperPresetService
        from aq_next.strategy_workspace import StrategyWorkspaceStore

        cold_workspace = StrategyWorkspaceStore(
            cold_application._profile_dir, profile_lease=lease,
        )
        cold_service = PaperPresetService(
            application=cold_application, workspace=cold_workspace,
        )
        cold_application.bind_preset_service(cold_service)
        identity_cold = paper_application_module.paper_user_uat_identity_context(
            cold_application,
        )
        assert identity_cold["configuration_digest"] == identity_active[
            "configuration_digest"
        ]
        assert identity_cold["strategy_digest"] == identity_active["strategy_digest"]
        assert identity_cold["risk_digest"] == identity_active["risk_digest"]
    finally:
        if cold_bootstrap is not None:
            cold_bootstrap.close()
        try:
            next(fixture_run)
        except StopIteration:
            pass


def test_runtime_rechecks_activation_immediately_before_ledger_accept(
    tmp_path, _runtime_chain_model_server,
):
    server, url = _runtime_chain_model_server
    server.actions["preset-runtime-fence"] = "BUY"
    _lease_support.open_for(tmp_path)
    try:
        clock = runtime_chain.VirtualClock()
        runtime, _profile, _snapshots, _client, _budget_store, _policy = (
            runtime_chain._build_paper(tmp_path, url, clock)
        )
        snapshot = runtime.import_snapshot(
            runtime_chain._snapshot_bytes(),
            cutoff=datetime.fromisoformat("2026-09-14T18:00:00+08:00"),
            synthetic=True,
        )
        binding = _binding("preset-runtime-fence")
        binding["scheduled_for"] = "2026-09-15T09:00:00+08:00"
        result = runtime.research_snapshot(
            snapshot,
            task_id=binding["task_key"],
            expires_at=datetime.fromisoformat("2026-09-15T09:15:00+08:00"),
            symbols=("600519.SH",),
            mode="PAPER",
            preset_activation_binding=binding,
        )
        calls = []

        def validator(current):
            assert current == binding
            calls.append(current)
            if len(calls) == 2:
                raise PaperApplicationError("PRESET_ACTIVATION_STALE_RESULT")

        runtime._preset_activation_validator = validator
        before = runtime.read_ledger()

        with pytest.raises(ApplicationRuntimeError) as stale:
            runtime.accept_intent(
                result,
                instrument_id="CN.SH.600519",
                target_date="2026-09-15",
                policy_id="runtime-policy@1",
                calendar_id="runtime-calendar@1",
            )

        assert stale.value.code == "PRESET_ACTIVATION_STALE_RESULT"
        assert len(calls) == 2
        assert runtime.read_ledger() == before
        assert runtime.read_ledger()["orders"] == {}
    finally:
        _lease_support.clear()


def test_runtime_v3_adapter_rejects_foreign_configuration_before_persist(tmp_path, monkeypatch):
    import test_paper_scheduler as scheduler_fixtures
    import test_paper_team_runtime_v2 as team_owner

    _lease_support.open_for(tmp_path)
    scheduler = None
    try:
        context = team_owner._build_runtime(tmp_path, team_owner._UNUSED_MODEL_URL)
        context["clock"].value = "2026-09-15T14:56:00+08:00"
        runtime, store = context["runtime"], context["store"]
        scheduler = PaperScheduler.create(
            context["profile"], profile_lease=context["lease"],
            manifest=scheduler_fixtures._manifest(), command_key="preset-binding-reject-owner",
            runner=lambda _task: pytest.fail("direct controlled research only"),
        )
        runtime.bind_emergency_control_owner(scheduler)
        snapshot = team_owner._prepare_fixture(monkeypatch, context)
        task_key = "runtime-v3-configuration-mismatch"
        activation = _binding(task_key)
        activation["scheduled_for"] = context["clock"].value
        activation["configuration_digest"] = "e" * 64
        ledger_before = runtime.read_ledger()

        with pytest.raises(ApplicationRuntimeError) as rejected:
            runtime.research_snapshot(
                snapshot, task_id=task_key, symbols=("600519.SH",), mode="PAPER",
                expires_at=datetime.fromisoformat(team_owner._TASK_EXPIRY),
                preset_activation_binding=activation,
            )

        assert rejected.value.code == "TEAM_RUNTIME_BINDING_INVALID"
        assert store.list_runs() == ()
        prepared_binding = context["factory"].binding
        assert store.get_binding(prepared_binding["run_id"]) is None
        assert store.list_requests(prepared_binding["run_id"]) == ()
        assert context["factory"].router.external_calls == []
        assert runtime.read_ledger() == ledger_before
    finally:
        if scheduler is not None:
            scheduler.close()
        _lease_support.clear()


def test_persisted_v3_research_decoder_preserves_exact_preset_binding(tmp_path, monkeypatch):
    from copy import deepcopy

    import test_paper_scheduler as scheduler_fixtures
    import test_paper_team_runtime_v2 as team_owner
    from aq_next.research.team_binding import BINDING_SCHEMA_ID_V3
    from aq_next.research.team_runtime import (
        PaperTeamRuntimeError,
        trusted_runtime_identity,
        verify_completed_team_run,
    )
    from aq_next.runtime import (
        _fingerprint,
        _research_result_fingerprint,
        _research_result_unsigned,
        research_result_payload,
    )

    _lease_support.open_for(tmp_path)
    scheduler = None
    try:
        context = team_owner._build_runtime(tmp_path, team_owner._UNUSED_MODEL_URL)
        context["clock"].value = "2026-09-15T14:56:00+08:00"
        runtime, store = context["runtime"], context["store"]
        scheduler = PaperScheduler.create(
            context["profile"], profile_lease=context["lease"],
            manifest=scheduler_fixtures._manifest(), command_key="preset-decoder-owner",
            runner=lambda _task: pytest.fail("direct controlled research only"),
        )
        runtime.bind_emergency_control_owner(scheduler)
        snapshot = team_owner._prepare_fixture(monkeypatch, context)
        activation = _binding("persisted-preset-v3")
        activation["scheduled_for"] = context["clock"].value
        activation["configuration_digest"] = team_owner._CONFIG_DIGEST
        result = runtime.research_snapshot(
            snapshot, task_id=activation["task_key"], symbols=("600519.SH",), mode="PAPER",
            expires_at=datetime.fromisoformat(team_owner._TASK_EXPIRY),
            preset_activation_binding=activation,
        )
        original_binding = store.get_binding(result.team_run_id)
        original_run = store.get_run(result.team_run_id)
        assert original_binding["schema_id"] == BINDING_SCHEMA_ID_V3
        assert original_binding["preset_digest"] == activation["preset_digest"]
        assert original_binding["configuration_digest"] == activation["configuration_digest"]
        assert original_run["status"] == "COMPLETED"
        assert original_run["result_id"] == result.result_id
        assert context["factory"].router.external_calls == list(team_owner.MODEL_ROLE_IDS)
        requests = store.list_requests(result.team_run_id)
        assert len(requests) == len(team_owner.MODEL_ROLE_IDS)
        assert all(row["result"]["status"] == "SUCCEEDED" for row in requests)
        original_session = runtime._session_store.load()
        original_ledger = runtime.read_ledger()

        # This public read uses the same real decoder as feedback and recovery.
        facts = runtime.persistent_round_facts(handle_keys=["research:" + result.result_id])
        assert facts["results"][result.result_id] == result

        wrong_activation = {**activation, "configuration_digest": "e" * 64}
        # Keep the original result/run ids: the original verifier must reject
        # the preset mismatch itself, not a newly invented result identity.
        with pytest.raises(PaperTeamRuntimeError, match="TEAM_RUNTIME_JOURNAL_MISMATCH"):
            verify_completed_team_run(
                store, task=result.task, result_id=result.result_id,
                team_run_id=result.team_run_id, binding_hash=result.team_binding_hash,
                snapshot_hash=result.provenance.snapshot_content_hash,
                runtime_identity=trusted_runtime_identity(original_session[0]),
                intents=result.intents, preset_activation_binding=wrong_activation,
            )

        # A self-consistent forged Session envelope still cannot replace the
        # original Team owner's immutable preset binding. Nothing is persisted.
        forged = replace(result, preset_activation_binding=wrong_activation)
        forged = replace(forged, result_id=_fingerprint(_research_result_unsigned(forged)))
        fingerprint = _research_result_fingerprint(forged)
        body = deepcopy(facts["rows"][0][2])
        body["result"] = research_result_payload(forged)
        body["result_fingerprint"] = fingerprint
        body["binding"].update(
            result_id=forged.result_id, result_fingerprint=fingerprint,
            preset_activation_binding=wrong_activation,
        )
        with pytest.raises(ApplicationRuntimeError, match="PAPER_SESSION_RECOVERY_FAILED") as rejected:
            runtime._decode_persisted_research(
                original_session[0], body, body["binding"], _fingerprint(body["binding"]),
            )
        assert type(rejected.value.__cause__) is PaperTeamRuntimeError
        assert str(rejected.value.__cause__) == "TEAM_RUNTIME_JOURNAL_MISMATCH"
        assert store.get_binding(result.team_run_id) == original_binding
        assert store.get_run(result.team_run_id) == original_run
        assert store.list_requests(result.team_run_id) == requests
        assert runtime._session_store.load() == original_session
        assert runtime.read_ledger() == original_ledger
        assert context["factory"].router.external_calls == list(team_owner.MODEL_ROLE_IDS)
    finally:
        if scheduler is not None:
            scheduler.close()
        _lease_support.clear()
