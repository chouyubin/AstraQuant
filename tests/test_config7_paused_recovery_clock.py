"""Original recovery fold, pump and blocked assessment with no opened profile."""

from contextlib import nullcontext
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from threading import Event, RLock, current_thread
from types import MappingProxyType, SimpleNamespace
import weakref

import pytest

from aq_next import paper_application as application
from aq_next import paper_runtime_resources as resources
from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
from aq_next.paper_runtime_qualification import _RuntimeQualificationOwner
from aq_next.paper_scheduler import (
    BoundedClock, PaperScheduler, PaperSchedulerError, SHANGHAI, _team_recovery_projection, _team_recovery_time,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
from aq_next.runtime import RuntimeResearchResult


_D = datetime(2026, 11, 24, 8, 55, tzinfo=timezone.utc)
_CONFIG7 = "AQN-PAPER-ACCOUNT-CONFIG/7"
_PAUSE = "controlled-recovery-normal-pause"
_BLOCKED = "MODEL_CAPABILITY_NOT_READY"


@pytest.fixture
def input_clock(monkeypatch):
    """The original Windows clock parser sees only the single in-process W32 seam."""
    state = SimpleNamespace(elapsed=0.0, probe_samples=[], probes_after_open=0)

    def monotonic():
        return state.elapsed

    def fake_w32(args, **options):
        assert tuple(args) == ("w32tm", "/stripchart", "/computer:ntp.aliyun.com", "/dataonly", "/samples:1")
        assert options == {"stdin": -3, "capture_output": True, "text": False, "timeout": 5,
                           "check": False, "shell": False}
        state.probe_samples.append(monotonic())
        return SimpleNamespace(returncode=0, stdout=b"08:55:00, +0.000s\n", stderr=b"")

    class ControlledUtc(datetime):
        @classmethod
        def now(cls, tz):
            assert tz is timezone.utc
            return _D + timedelta(seconds=monotonic())

    monkeypatch.setattr(resources, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(resources, "time", SimpleNamespace(monotonic=monotonic, sleep=lambda *_: pytest.fail("no clock retry")))
    monkeypatch.setattr(resources, "datetime", ControlledUtc)
    monkeypatch.setattr(resources, "subprocess", SimpleNamespace(
        run=fake_w32, DEVNULL=-3, TimeoutExpired=type("ControlledTimeout", (TimeoutError,), {}),
    ))
    monkeypatch.setattr(application, "monotonic", monotonic)
    state.owner = resources.WindowsNtpClock()
    assert state.owner.calibration_generation == 1
    return state


def folded_pause():
    recovery = _team_recovery_projection()
    assert recovery["status"] == "INACTIVE"
    # This is the exact original CONTROLLED record payload shape; no extra
    # TEAM_RECOVERY event or fabricated status is supplied.
    PaperScheduler._fold_team_recovery_event(
        recovery, seq=33, kind="CONTROLLED", state={"plan_state": "PAUSED"},
        command={"key": _PAUSE, "request": {"action": "PAUSE"},
                 "result": {"plan_state": "PAUSED", "manifest_version": 1}},
    )
    assert recovery["status"] == "PENDING" and recovery["next_attempt_at"] is None
    assert recovery["subject"]["command_key"] == _PAUSE and recovery["subject"]["sequence"] == 33
    assert recovery["attempt"] is None
    return recovery


def component_case(state, recovery=None):
    app = application.PaperApplication.__new__(application.PaperApplication)
    app._lock = RLock()
    app._scheduler_thread = current_thread()
    app._closed = app._closing = app._close_research_quiesced = False
    app._active_research_dispatches = 0
    app._research_dispatch_claimed = False
    app._research_stop, app._research_wake = Event(), Event()
    app._research_thread = SimpleNamespace(is_alive=lambda: True)
    app._intervention_gate = application._AutomaticPermitGate()
    app._spec = SimpleNamespace(
        account_configuration_schema=_CONFIG7, clock_binding_id=resources.PAPER_DEFAULT_CLOCK_BINDING_ID,
        model_ready=False, real_data_ready=False, trusted_clock_ready=False, paper_fill_ready=False,
        schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    book = MappingProxyType({"version": 5, "new_enabled": False, "tail_enabled": True,
                             "cash": "100000.00", "orders": ("accepted-1", "accepted-2")})
    owner = state.owner
    ledger = SimpleNamespace(clock=owner, snapshot=lambda: book)
    runtime = SimpleNamespace(_ledger=ledger)
    app._runtime = runtime

    # Private ownership links only, including the actual typed Resources and
    # issued-owner identity check. No production owner factory reads a profile.
    resource_set = resources.PaperRuntimeResources(None, None, owner, None, None)
    qualification = _RuntimeQualificationOwner.__new__(_RuntimeQualificationOwner)
    lifecycle = _InferenceQualificationLifecycle.__new__(_InferenceQualificationLifecycle)
    lifecycle._application_ref = weakref.ref(app)
    qualification._resources_ref = weakref.ref(resource_set)
    qualification._daily, qualification._retired = True, False
    qualification._resource_bindings = {"ledger_clock": owner}
    qualification._inference_qualification = lifecycle
    qualification._scope_clock_status = resources.WindowsNtpClock.status
    qualification._scope_clock_commit = resources.WindowsNtpClock.commit_reading
    resource_set._runtime_qualification_owner = qualification
    app._runtime_qualification_resources = resource_set

    projection = folded_pause() if recovery is None else recovery
    app._scheduler = SimpleNamespace(status=lambda: {"plan_state": "PAUSED"}, team_recovery_status=lambda: projection)
    app._natural_observation_day = app._risk_components = None
    app._scheduler_error = None
    app._host_recovery_pending = lambda: False
    app._ensure_host_recovery_current = lambda: {"validated": True}
    logs, ticks = [], []
    app._process_pending_fills = lambda *, receipt_first_only=False: logs.append(("fills", receipt_first_only))
    app._risk_settlement_tick = lambda *, allow_external: logs.append(("risk", allow_external))
    app._risk_next_day_recheck = lambda: logs.append(("next-day",))
    app._record_natural_observation_due = lambda reading: logs.append(("clock", reading))
    app._safe15_observe_due = lambda reading: logs.append(("safe15", reading))
    app._queue_source_refresh_worker_wake = lambda _: False

    def tick(clock):
        result = application.PaperApplication.tick(app, clock)
        ticks.append((clock, result["status"]))
        return result

    app.tick = tick
    return SimpleNamespace(app=app, book=book, ledger=ledger, resources=resource_set, qualification=qualification,
                           logs=logs, ticks=ticks, recovery=projection, input=state)


def assert_no_execution_or_publication(case):
    assert case.app._runtime._ledger.snapshot() is case.book
    assert not any(getattr(case.app._spec, name) for name in (
        "model_ready", "real_data_ready", "trusted_clock_ready", "paper_fill_ready",
    ))
    assert getattr(case.app, "_scheduler_team_recovery_reading", None) is None


@pytest.mark.parametrize("elapsed, gen, samples", [(2.0, 1, [0.0]), (45.0, 2, [0.0, 45.0])])
def test_actual_paused_pump_uses_only_original_dated_read_even_during_original_renewal(input_clock, elapsed, gen, samples):
    case = component_case(input_clock)
    input_clock.elapsed = elapsed
    # A pump read at upper == due must keep the original inclusive boundary.
    case.recovery["next_attempt_at"] = (_D + timedelta(seconds=elapsed + 1)).isoformat()

    case.app._scheduler_iteration_body()

    assert case.logs[:3] == [("fills", False), ("risk", True), ("next-day",)]
    assert len(case.logs) == 5 and type(case.logs[3][1]) is ClockReading and case.logs[4][1] is case.logs[3][1]
    passed, status = case.ticks[0]
    assert type(passed) is BoundedClock and passed.trusted is False  # aggregate flags still false
    assert passed.lower == _D + timedelta(seconds=elapsed) and status == "RESEARCH_DISPATCH_PENDING"
    assert case.app._research_wake.is_set() and case.app._scheduler_error is None
    assert input_clock.owner.calibration_generation == gen and input_clock.probe_samples == samples
    assert_no_execution_or_publication(case)


def test_inactive_real_pump_never_checks_recovery_status_on_its_clock(input_clock, monkeypatch):
    case = component_case(input_clock, _team_recovery_projection())
    monkeypatch.setattr(input_clock.owner, "status", lambda: pytest.fail("inactive recovery must not read live trust"))

    case.app._scheduler_iteration_body()

    assert case.ticks[0][1] == "PAUSED" and case.app._scheduler_error is None
    assert not case.app._research_wake.is_set()
    assert_no_execution_or_publication(case)


def test_external_trusted_clock_is_not_pump_proof_and_cannot_advance_due(input_clock):
    case = component_case(input_clock)
    foreign = BoundedClock(_D, _D + timedelta(minutes=30), "FOREIGN_BUT_CALLER_SAYS_TRUSTED")
    with pytest.raises(PaperSchedulerError, match="^CLOCK_NOT_TRUSTED$"):
        case.app.tick(foreign)
    assert not case.app._research_wake.is_set()

    case.recovery["next_attempt_at"] = (_D + timedelta(seconds=2)).isoformat()
    # Even a substituted parameter while the actual pump runs is not used as
    # recovery timing. Its captured reading is still before the due time.
    actual = case.app.tick
    case.app.tick = lambda _: actual(foreign)
    case.app._scheduler_iteration_body()

    assert case.ticks[0][1] == "PAUSED" and not case.app._research_wake.is_set()
    assert_no_execution_or_publication(case)


@pytest.mark.parametrize("mismatch, code", [
    ("unbound", "CLOCK_NOT_TRUSTED"), ("foreign_clock", "CLOCK_NOT_TRUSTED"),
    ("foreign_resources", "CLOCK_NOT_TRUSTED"), ("new_epoch_after_read", "CLOCK_NOT_TRUSTED"),
    ("expired_after_read", "CLOCK_NOT_TRUSTED"), ("status_method_swapped", "CLOCK_NOT_TRUSTED"),
    ("status_generation_not_int", "CLOCK_NOT_TRUSTED"), ("origin", "CLOCK_NOT_TRUSTED"),
    ("uncertainty", "CLOCK_UNCERTAINTY_EXCEEDED"),
])
def test_paused_pump_refuses_missing_stale_or_changed_live_proof(input_clock, monkeypatch, mismatch, code):
    if mismatch == "status_generation_not_int":
        original = resources.WindowsNtpClock.status
        monkeypatch.setattr(resources.WindowsNtpClock, "status", lambda c: {**original(c), "calibration_generation": True})
    case = component_case(input_clock)
    clock = input_clock.owner
    if mismatch == "unbound":
        case.app._runtime_qualification_resources = None
    elif mismatch == "foreign_clock":
        # Even two agreeing mutable pointers cannot replace the original
        # clock captured by the issued Resources owner.
        foreign = resources.WindowsNtpClock()
        case.ledger.clock = case.resources.ledger_clock = foreign
    elif mismatch == "foreign_resources":
        foreign = resources.PaperRuntimeResources(None, None, clock, None, None)
        foreign._runtime_qualification_owner = case.qualification
        case.app._runtime_qualification_resources = foreign
    elif mismatch == "new_epoch_after_read":
        def refresh_after_original_read(_reading):
            input_clock.elapsed = 45.0
            clock()
        case.app._queue_source_refresh_worker_wake = refresh_after_original_read
    elif mismatch == "expired_after_read":
        case.app._queue_source_refresh_worker_wake = lambda _: setattr(input_clock, "elapsed", 60.0)
    elif mismatch == "status_method_swapped":
        monkeypatch.setattr(clock, "status", lambda: pytest.fail("a foreign status method was invoked"))
    elif mismatch == "origin":
        clock._source = resources._resolve_clock_source(resources.PAPER_CLOUDFLARE_CLOCK_BINDING_ID)
    elif mismatch == "uncertainty":
        case.app._spec.schedule.max_clock_uncertainty_seconds = 0

    case.app._scheduler_iteration_body()

    assert case.app._scheduler_error == code and case.ticks == []
    assert not case.app._research_wake.is_set()
    assert_no_execution_or_publication(case)


def recovery_journal_spy(case):
    journal = []

    def begin(owned_app, *, subject_id, attempt_id, task_id, clock):
        assert owned_app is case.app and subject_id == case.recovery["subject"]["subject_id"]
        gate = owned_app._intervention_gate
        gate.assert_team_recovery_permit(gate.current_team_recovery_permit(), subject_id=subject_id,
                                         attempt_id=attempt_id, task_id=task_id)
        journal.append(("BEGIN_BOUNDARY", subject_id, attempt_id, task_id, clock))
        lower, upper = clock.validated(1)
        return {"clock_lower": lower.isoformat(), "clock_upper": upper.isoformat(), "clock_origin": clock.origin,
                "task_binding": {"schedule_id": "CONTROLLED", "manifest_version": 1, "manifest_digest": "a" * 64,
                                 "calendar_id": "CONTROLLED-CALENDAR"}}

    def fail(owned_app, *, subject_id, attempt_id, task_id, reason_code, failed_at):
        assert owned_app is case.app and journal[0][1:4] == (subject_id, attempt_id, task_id)
        assert _team_recovery_time(failed_at) == journal[0][4].upper
        journal.append(("FAIL_BOUNDARY", reason_code, failed_at))

    case.app._scheduler.begin_team_recovery_evaluation = begin
    case.app._scheduler.fail_team_recovery_evaluation = fail
    case.app._scheduler._runner = SimpleNamespace(run_recovery_assessment=lambda *_: pytest.fail("no role or MODEL admission"))
    case.app._resume_from_team_recovery = lambda *_a, **_kw: pytest.fail("blocked recovery cannot resume")
    return journal


def test_original_blocked_assessment_revalidates_fresh_owned_bounds_before_durable_boundary(input_clock):
    case = component_case(input_clock)
    journal = recovery_journal_spy(case)
    stale_worker_argument = BoundedClock(_D, _D + timedelta(seconds=1), input_clock.owner.provider_id)
    input_clock.elapsed = 4.0

    result = case.app._run_team_recovery_assessment(stale_worker_argument, blocked_reason=_BLOCKED)

    assert [row[0] for row in journal] == ["BEGIN_BOUNDARY", "FAIL_BOUNDARY"]
    clock = journal[0][4]
    assert type(clock) is BoundedClock and clock.trusted is True and clock.origin == input_clock.owner.provider_id
    assert clock.lower == _D + timedelta(seconds=4) and clock.upper == _D + timedelta(seconds=5)
    assert result == {"status": "TEAM_RECOVERY_STAY_STOPPED", "task_key": journal[0][3], "reason_code": _BLOCKED}
    assert journal[1][1:] == (_BLOCKED, clock.upper.astimezone(SHANGHAI).isoformat()) and input_clock.probe_samples == [0.0]
    assert case.app._intervention_gate.current_team_recovery_permit() is None
    assert_no_execution_or_publication(case)


@pytest.mark.parametrize("mismatch, code", [
    ("false", "PAPER_TRUSTED_CLOCK_STALE"), ("stale", "PAPER_TRUSTED_CLOCK_STALE"),
    ("foreign", "CLOCK_NOT_TRUSTED"), ("changed", "CLOCK_NOT_TRUSTED"),
])
def test_bad_or_changed_worker_clock_never_reaches_original_begin(input_clock, monkeypatch, mismatch, code):
    if mismatch == "changed":
        original = resources.WindowsNtpClock.status
        def refresh_during_status(clock):
            input_clock.elapsed = 45.0
            clock()
            return original(clock)
        monkeypatch.setattr(resources.WindowsNtpClock, "status", refresh_during_status)
    case = component_case(input_clock)
    journal = recovery_journal_spy(case)
    original_clock = input_clock.owner
    if mismatch == "false":
        original_clock._last_error = "PAPER_TRUSTED_CLOCK_REFRESH_FAILED"
    elif mismatch == "stale":
        input_clock.elapsed = 60.0
    elif mismatch == "foreign":
        case.ledger.clock = lambda: pytest.fail("must not read a foreign owner at the recovery boundary")

    with pytest.raises((PaperSchedulerError, resources.PaperRuntimeResourceError), match="^" + code):
        case.app._run_team_recovery_assessment(BoundedClock(_D, _D, "FAKE_ARGUMENT"), blocked_reason=_BLOCKED)

    assert journal == [] and case.app._intervention_gate.current_team_recovery_permit() is None
    assert input_clock.probe_samples == ([0.0, 45.0] if mismatch == "changed" else [0.0])
    assert_no_execution_or_publication(case)


def memory_recovery_scheduler(case):
    """Run the original admission, terminal methods and fold without a store."""
    scheduler = PaperScheduler.__new__(PaperScheduler)
    case.app._scheduler = scheduler
    scheduler._lock = RLock()
    scheduler._profile_lock = RLock()
    scheduler._profile_lease = SimpleNamespace(operation=nullcontext)
    scheduler._process_state = "RUNNING"
    scheduler._team_reference_access_blocked = False
    scheduler._callback_thread_id = None
    state = {"plan_state": "PAUSED", "schedule_id": "CONTROLLED",
             "manifest_version": 1, "emergency_stop": None}
    manifest = SimpleNamespace(schedule_id="CONTROLLED", version=1, calendar_id="CONTROLLED-CALENDAR",
                               max_clock_uncertainty_seconds=1)
    facts = {"state": state, "team_recovery": deepcopy(case.recovery), "head": (33, "d" * 64), "tasks": {},
             "manifests": {("CONTROLLED", 1): (manifest, "a" * 64)}}
    rows = []

    def exact_component_app(candidate, owning_scheduler):
        assert candidate is case.app and owning_scheduler is scheduler
        return candidate  # only replace the actual issued host/Lease boundary

    def append(kind, new_state, *, command, expected_head):
        assert new_state == state and expected_head == facts["head"]
        sequence, previous = expected_head
        seq = sequence + 1
        body = {"state": deepcopy(new_state), "command": deepcopy(command), "task": None}
        PaperScheduler._fold_team_recovery_event(facts["team_recovery"], seq=seq, kind=kind,
                                                state=body["state"], command=body["command"])
        facts["head"] = seq, PaperScheduler._event_digest(seq, kind, body, previous)
        rows.append((kind, body["command"]))

    scheduler._issued_recovery_application = exact_component_app
    scheduler._read_verified = lambda: facts
    scheduler._append_event = append
    case.app._resume_from_team_recovery = lambda *_a, **_kw: pytest.fail("no RESUME in this component")
    return scheduler, facts, rows


@pytest.mark.parametrize("terminal", ["blocked", "controlled-hold"])
def test_utc_terminal_instant_passes_original_scheduler_and_fold_without_shift(input_clock, terminal):
    case = component_case(input_clock)
    scheduler, facts, rows = memory_recovery_scheduler(case)
    runtime = case.app._runtime
    if terminal == "controlled-hold":
        # No role is invoked: inject one inert typed result solely at the
        # assessment return boundary and let the original decision code run.
        runner = application._ScheduledResearchRunner.__new__(application._ScheduledResearchRunner)
        case.app._spec.account_id = "CONTROLLED-PAPER"
        case.app._safe15_identity = lambda: {"profile_id": "CONTROLLED-PROFILE"}
        runtime._decision_schema_version = 2
        runtime._team_runner_factory = object()

        def assessment(task, context):
            assert context["task_id"] == task.task_key and context["action"] == "PAUSE"
            source = ResearchTask(task.task_key, "LOCAL-SNAPSHOT", "CONTROLLED-STRATEGY", ("CN.SH.600000",), (),
                                  task.clock_lower, task.clock_upper, "SYNTHETIC", decision_schema_version=2)
            intent = ResearchIntent(source.task_id, source.snapshot_id, source.strategy_version, "CN.SH.600000", "HOLD",
                                    "Controlled fixture only", (), (), (), source.expires_at, "b" * 64, "SYNTHETIC", "SYNTHETIC",
                                    decision_schema_version=2)
            return RuntimeResearchResult("c" * 64, "PAPER", source, (intent,), None, False, None,
                                         team_run_id="LOCAL-FIXTURE-PROOF")

        def identity(run_id, *, account_id, profile_id, expected_task_id, expected_result_id):
            assert run_id == "LOCAL-FIXTURE-PROOF" and expected_result_id == "c" * 64
            return {"schema": "AQN-PAPER-TEAM-RECOVERY-IDENTITY/1", "run_id": run_id, "task_id": expected_task_id,
                    "team_binding_hash": "e" * 64, "account_id": account_id, "profile_id": profile_id,
                    "role_record_ids": [f"controlled-role-{n}" for n in range(5)]}

        runner.run_recovery_assessment = assessment
        scheduler._runner = runner
        runtime.team_recovery_identity = identity

    input_clock.elapsed = 4.125
    genuine_upper = input_clock.owner.commit_reading().upper
    assert genuine_upper.utcoffset() == timedelta(0)
    with pytest.raises(PaperSchedulerError, match="^TEAM_RECOVERY_TIME_INVALID$"):
        _team_recovery_time(genuine_upper.isoformat())
    result = case.app._run_team_recovery_assessment(
        BoundedClock(_D, _D, input_clock.owner.provider_id), blocked_reason=_BLOCKED if terminal == "blocked" else None,
    )

    assert result["status"] == "TEAM_RECOVERY_STAY_STOPPED"
    start_kind, start_command = rows[0]
    end_kind, end_command = rows[1]
    assert len(rows) == 2 and start_kind == "TEAM_RECOVERY_EVALUATION_STARTED"
    if terminal == "blocked":
        assert end_kind == "TEAM_RECOVERY_EVALUATION_FAILED" and end_command["request"]["reason_code"] == _BLOCKED
        timestamp = end_command["request"]["failed_at"]
    else:
        assert end_kind == "TEAM_RECOVERY_EVALUATION_COMPLETED" and end_command["request"]["decision"] == "STAY_STOPPED"
        timestamp = end_command["request"]["decided_at"]
    assert timestamp == "2026-11-24T16:55:05.125000+08:00"
    assert _team_recovery_time(timestamp) == genuine_upper and start_command["request"]["clock_upper"] == timestamp
    assert facts["team_recovery"]["status"] == "WAITING" and facts["head"][0] == 35
    assert facts["team_recovery"]["next_attempt_at"] == "2026-11-24T16:56:05.125000+08:00"
    assert facts["state"]["plan_state"] == "PAUSED" and not facts["tasks"] and input_clock.probe_samples == [0.0]
    assert_no_execution_or_publication(case)


@pytest.mark.parametrize("missing", ["clock_error", "wrong_type"])
def test_original_started_fallback_is_sent_byte_exact_when_terminal_clock_unavailable(input_clock, missing):
    case = component_case(input_clock)
    scheduler, _, rows = memory_recovery_scheduler(case)
    start = scheduler.begin_team_recovery_evaluation

    def no_terminal_sample():
        if missing == "clock_error":
            raise resources.PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_STALE")
        return object()

    def start_then_unavailable(*args, **kwargs):
        receipt = start(*args, **kwargs)
        case.ledger.clock = no_terminal_sample
        return receipt

    scheduler.begin_team_recovery_evaluation = start_then_unavailable
    case.app._run_team_recovery_assessment(BoundedClock(_D, _D, input_clock.owner.provider_id), blocked_reason=_BLOCKED)

    assert len(rows) == 2 and rows[1][0] == "TEAM_RECOVERY_EVALUATION_FAILED"
    assert rows[1][1]["request"]["failed_at"] == rows[0][1]["request"]["clock_upper"]
    assert input_clock.probe_samples == [0.0]
    assert_no_execution_or_publication(case)


def test_original_emergency_fence_still_blocks_terminal_journal_after_canonicalization(input_clock):
    case = component_case(input_clock)
    scheduler, facts, rows = memory_recovery_scheduler(case)
    start = scheduler.begin_team_recovery_evaluation

    def start_then_assert_emergency(*args, **kwargs):
        receipt = start(*args, **kwargs)
        facts["state"]["emergency_stop"] = {"active": True}
        return receipt

    scheduler.begin_team_recovery_evaluation = start_then_assert_emergency
    case.app._run_team_recovery_assessment(BoundedClock(_D, _D, input_clock.owner.provider_id), blocked_reason=_BLOCKED)

    assert [kind for kind, _ in rows] == ["TEAM_RECOVERY_EVALUATION_STARTED"]
    assert facts["team_recovery"]["status"] == "EVALUATING" and facts["state"]["emergency_stop"]["active"] is True
    assert_no_execution_or_publication(case)


@pytest.mark.parametrize("tz, events", [(timezone.utc, 1), (SHANGHAI, 2)])
def test_legacy_recovers_with_its_existing_timestamp_behavior(input_clock, tz, events):
    case = component_case(input_clock)
    case.app._spec.account_configuration_schema = "AQN-PAPER-ACCOUNT-CONFIG/6"
    case.app._spec.trusted_clock_ready = True
    native = input_clock.owner.commit_reading()
    case.ledger.clock = lambda: ClockReading(native.lower.astimezone(tz), native.upper.astimezone(tz), native.origin)
    _, facts, rows = memory_recovery_scheduler(case)
    case.app._run_team_recovery_assessment(BoundedClock(_D, _D, native.origin), blocked_reason=_BLOCKED)

    assert len(rows) == events and rows[0][0] == "TEAM_RECOVERY_EVALUATION_STARTED"
    if events == 2:
        assert rows[1][0] == "TEAM_RECOVERY_EVALUATION_FAILED"
        assert rows[1][1]["request"]["failed_at"] == native.upper.astimezone(tz).isoformat()
    assert facts["state"]["plan_state"] == "PAUSED" and case.ledger.snapshot() is case.book

def test_paused_host_clock_survives_unrelated_execution_invalidation(input_clock):
    case = component_case(input_clock)
    assert case.app._paused_host_clock_ready("PAUSED")
    assert case.app._paused_host_clock_ready("STOPPED")
    assert not case.app._paused_host_clock_ready("ACTIVE")
    input_clock.elapsed = 61
    assert not case.app._paused_host_clock_ready("PAUSED")
    assert_no_execution_or_publication(case)
