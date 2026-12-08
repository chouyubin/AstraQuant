"""Completed-task authority over isolated original stores and controlled wire I/O."""
from dataclasses import asdict, replace
from datetime import datetime, time
import json
import os
from pathlib import Path
from types import SimpleNamespace

import pytest

from aq_next.paper_runtime_qualification import PaperRuntimeQualificationError


def _unwrapped_fixture_factory(fixture, label):
    factory = getattr(fixture, "__wrapped__", None)
    if not callable(factory):
        raise RuntimeError(label + "_UNWRAPPED_FIXTURE_UNAVAILABLE")
    return factory


def _start_personal_task_stack_snapshot_timer(*, enabled, started_at, repository_root):
    if not enabled:
        return None

    import sys
    from threading import Timer, enumerate as enumerate_threads
    from time import perf_counter

    def emit_safe_stack_snapshot():
        frames = None
        frame_items = []
        frame = None
        active = None
        names = {}
        threads = []
        try:
            frames = sys._current_frames()
            names = {thread.ident: thread.name for thread in enumerate_threads()}
            frame_items = sorted(
                frames.items(),
                key=lambda item: (
                    names.get(item[0]) != "MainThread",
                    names.get(item[0], "unknown"),
                ),
            )[:16]
            for thread_id, active in frame_items:
                frame_rows = []
                frame = active
                while frame is not None and len(frame_rows) < 16:
                    source_path = Path(frame.f_code.co_filename)
                    if not source_path.is_absolute():
                        source_path = repository_root / source_path
                    try:
                        safe_path = source_path.relative_to(repository_root).as_posix()
                    except ValueError:
                        safe_path = "<external>/" + source_path.name
                    frame_rows.append({
                        "file": safe_path,
                        "function": frame.f_code.co_name,
                        "line": frame.f_lineno,
                    })
                    frame = frame.f_back
                threads.append({
                    "name": names.get(thread_id, "unknown"),
                    "frames": frame_rows,
                })
            print("PERSONAL_TASK_STACK_SNAPSHOT " + json.dumps({
                "elapsed_seconds": round(perf_counter() - started_at, 3),
                "threads": threads,
            }, sort_keys=True, allow_nan=False), flush=True)
        except Exception as exc:
            print("PERSONAL_TASK_STACK_SNAPSHOT_ERROR " + type(exc).__name__, flush=True)
        finally:
            frame = None
            active = None
            frame_items.clear()
            names.clear()
            threads.clear()
            if frames is not None:
                frames.clear()

    timer = Timer(45.0, emit_safe_stack_snapshot)
    timer.name = "aqn-personal-task-stack-snapshot"
    timer.daemon = True
    timer.start()
    return timer


def test_completed_task_schedule_binding_does_not_reapply_runner_start_window():
    from threading import get_ident
    from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
    from aq_next.paper_scheduler import ScheduleManifest, ScheduledPaperResearch

    manifest = ScheduleManifest(
        schedule_id="personal-completed-window", version=1, calendar_id="CN-TEST",
        trading_days=("2026-11-04",), run_times=("16:30:00",),
        window_start="09:30:00", window_end="17:00:00", freeze_time="17:00:00",
        max_lateness_seconds=60, max_clock_uncertainty_seconds=1,
    )
    task = ScheduledPaperResearch(
        task_key="task-window-proof", schedule_id=manifest.schedule_id, manifest_version=1,
        manifest_digest="a" * 64, calendar_id=manifest.calendar_id,
        scheduled_for="2026-11-04T16:30:00+08:00",
        clock_lower="2026-11-04T16:30:02+08:00",
        clock_upper="2026-11-04T16:30:03+08:00",
        clock_origin="WINDOWS_NTP_TIME_WINDOWS_COM@1",
    )
    record = {key: value for key, value in asdict(task).items() if key != "mode"}
    record.update(started_at=task.clock_upper, finished_at=None, status="RUNNING", outcome=None)
    scheduler = SimpleNamespace(
        _callback_thread_id=get_ident(), _team_reference_access_blocked=False,
        _read_verified=lambda: {"tasks": {task.task_key: record}, "head": ("event-head",)},
        schedule_manifest_for_task=lambda **_kwargs: manifest,
    )
    clock_reads = []

    def late_current_reading():
        clock_reads.append(True)
        return SimpleNamespace(upper=datetime.fromisoformat("2026-11-04T16:31:04+08:00"))

    application = SimpleNamespace(
        _scheduler=scheduler,
        _runtime=SimpleNamespace(_ledger=SimpleNamespace(
            clock=SimpleNamespace(commit_reading=late_current_reading),
        )),
    )
    lifecycle = object.__new__(_InferenceQualificationLifecycle)

    head, current_manifest = lifecycle._personal_scheduled_task(application, task)

    assert head == ("event-head",)
    assert current_manifest is manifest
    assert clock_reads == []

    record["clock_upper"] = "2026-11-04T16:30:04+08:00"
    with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_TASK_EXECUTION_SCHEDULE_NOT_CURRENT"):
        lifecycle._personal_scheduled_task(application, task)


@pytest.fixture
def execution_case(tmp_path, monkeypatch, request):
    from time import perf_counter

    target_test = getattr(request.node, "originalname", request.node.name)
    diagnostic_enabled = target_test == "test_original_completed_personal_task_owner_and_local_revocation_fences"
    fixture_started = perf_counter()
    trace_phases = diagnostic_enabled and os.environ.get("AQ_PERSONAL_TASK_PHASE_TRACE") == "1"
    stack_timer = _start_personal_task_stack_snapshot_timer(
        enabled=(diagnostic_enabled and os.environ.get("AQ_PERSONAL_TASK_STACK_SNAPSHOT") == "1"),
        started_at=fixture_started, repository_root=Path(__file__).absolute().parent.parent,
    )

    def phase(name):
        if trace_phases:
            print(f"PERSONAL_TASK_PHASE fixture-{name} elapsed={perf_counter() - fixture_started:.3f}", flush=True)

    generator = None
    try:
        phase("start")
        import socket
        import test_daily_account_config as daily
        import test_personal_research_source as source
        import test_free_four_board_directory as directory
        from test_personal_team_run import original_personal_case

        original_request = daily.request
        original_source = _unwrapped_fixture_factory(source.personal_source, "PERSONAL_SOURCE")

        def no_network(*_args, **_kwargs):
            raise AssertionError("controlled task fixture must not access any real socket")

        monkeypatch.setattr(socket.socket, "connect", no_network)
        monkeypatch.setattr(socket, "create_connection", no_network)

        def adjusted_request(*args, **kwargs):
            value = original_request(*args, **kwargs)
            value["schedule"]["run_times"] = ["16:30:00"]
            return value

        def with_directory(path, patch, request):
            return original_source(path, patch, SimpleNamespace(param={**request.param, "official_listing": True}))

        monkeypatch.setattr(daily, "request", adjusted_request)
        monkeypatch.setattr(directory, "NOW", datetime.fromisoformat("2026-11-04T16:29:59+08:00"))
        monkeypatch.setattr(source, "personal_source", SimpleNamespace(__wrapped__=with_directory))
        original_case_factory = _unwrapped_fixture_factory(original_personal_case, "ORIGINAL_PERSONAL_CASE")
        phase("before-original-generator")
        generator = original_case_factory(tmp_path, monkeypatch, real_monotonic=True)
        phase("after-original-generator-create")
        case = next(generator)
        phase("after-original-generator-next")
        phase("ready")
        try:
            yield case
        finally:
            phase("teardown-start")
            try:
                if generator is not None:
                    generator.close()
            finally:
                phase("teardown-finished")
    finally:
        if stack_timer is not None:
            stack_timer.cancel()
            stack_timer.join()


def _complete_transport(calls):
    from test_team_role_router import _Response
    from test_research_team_v2_five_roles import _response

    def opener(request, *, timeout):
        body = json.loads(request.data)
        bound = json.loads(body["messages"][1]["content"].split("\nEvidence:\n", 1)[0])
        role = bound["role_id"]
        calls.append(role)
        content = _response(role, body["messages"], None)
        return _Response({"model": body["model"], "choices": [{"message": {"content": content}}],
                          "usage": {"prompt_tokens": 64, "completion_tokens": 16}}, request.full_url)
    return opener


def _start_original_clock_sample_driver(clock):
    from threading import Event, Lock, Thread
    from time import monotonic

    stop = Event()
    pause = Event()
    call_lock = Lock()
    refreshed = Event()
    refreshed_twice = Event()
    state = {
        "error_count": 0,
        "error_samples": [],
        "generation": clock.calibration_generation,
        "initial_generation": clock.calibration_generation,
        "last_error": None,
        "max_sample_age_seconds": clock.status()["max_sample_age_seconds"],
        "refresh_count": 0,
        "started_at": monotonic(),
    }

    def drive():
        previous_generation = state["generation"]
        while not stop.wait(0.25):
            with call_lock:
                if pause.is_set():
                    continue
                try:
                    clock()
                    generation = clock.calibration_generation
                except Exception as exc:
                    code = getattr(exc, "code", None)
                    safe_code = (
                        code if isinstance(code, str) and code.isascii() and code.isupper()
                        and code.replace("_", "").isalnum() else None
                    )
                    error = (type(exc).__name__, safe_code)
                    state["error_count"] += 1
                    state["last_error"] = error
                    if len(state["error_samples"]) < 12:
                        state["error_samples"].append(error)
                    generation = None
                else:
                    state["last_error"] = None
            if generation is None:
                continue
            if generation > previous_generation:
                state["refresh_count"] += generation - previous_generation
                state["generation"] = generation
                previous_generation = generation
                refreshed.set()
                if state["refresh_count"] >= 2:
                    refreshed_twice.set()

    thread = Thread(target=drive, name="test-original-ntp-sample-driver", daemon=True)
    state.update(stop=stop, pause=pause, call_lock=call_lock, refreshed=refreshed,
                 refreshed_twice=refreshed_twice, thread=thread)
    thread.start()
    return state


def _pause_original_clock_sample_driver(state, paused):
    with state["call_lock"]:
        if paused:
            state["pause"].set()
        else:
            state["pause"].clear()


def _stop_original_clock_sample_driver(state):
    from time import monotonic

    state["stop"].set()
    state["thread"].join(timeout=5.0)
    state["elapsed_seconds"] = monotonic() - state["started_at"]
    if state["thread"].is_alive():
        raise AssertionError("original clock sample driver did not stop")


def _acquired_personal_task_snapshot_with_listing(case, monkeypatch):
    from aq_next.data.paper_daily_acquisition_receipt import validate_daily_listing_snapshot_acquisition
    from aq_next.data.paper_daily_listing_source import daily_listing_source_binding
    from aq_next.persistence.ledger import canonical
    from test_personal_team_run import _acquired_inputs

    instrument_ids = ("CN.SH.600000",)
    snapshot = _acquired_inputs(case, monkeypatch, include_listing_facts=True)
    receipt = validate_daily_listing_snapshot_acquisition(
        case.market, snapshot, instrument_ids=instrument_ids,
    )
    assert receipt.listing_scope == instrument_ids
    assert receipt.listing_binding_json == canonical(daily_listing_source_binding(case.market, case.app.spec))
    assert len(receipt.listing_captures) == 1
    capture = receipt.listing_captures[0]
    assert capture.instrument_id == instrument_ids[0]
    assert datetime.fromisoformat(capture.observed_at_end) <= snapshot.knowledge_cutoff
    return snapshot


def test_completed_task_listing_receipt_is_current_before_team_dispatch(execution_case, monkeypatch):
    snapshot = _acquired_personal_task_snapshot_with_listing(execution_case, monkeypatch)
    assert snapshot.knowledge_cutoff.tzinfo is not None


def test_safe15_identity_during_uncommitted_ledger_precommit(execution_case, monkeypatch):
    from threading import Thread

    from aq_next.persistence.ledger import LedgerError
    from aq_next.runtime import _PrecommitIdentityProof

    case = execution_case
    ledger = case.app._runtime._ledger
    runtime = case.app._runtime
    coordinator = runtime._coordinator
    controlled_capability = SimpleNamespace(application=case.app)
    monkeypatch.setattr(
        runtime, "_current_personal_task_execution",
        lambda: controlled_capability,
    )
    before = ledger.snapshot()
    observed = {"identity": [], "proofs": []}

    class RollBackProbe(Exception):
        pass

    def run_rollback_probe(precommit_guard):
        with pytest.raises(RollBackProbe):
            with coordinator._admission_guard(precommit_guard=precommit_guard):
                with ledger._transaction() as db:
                    state = ledger._load(db)
                    state["version"] += 1
                    ledger._save(db, state, "LOCAL_PRECOMMIT_DIAGNOSTIC", {})
        assert ledger.snapshot() == before

    def inspect_identity():
        proof = coordinator._current_safe15_precommit_identity_proof(application=case.app)
        assert type(proof) is _PrecommitIdentityProof, observed
        observed["proofs"].append(proof)
        identity = case.app._safe15_identity()
        assert identity["profile_id"]
        observed["identity"].append(identity)

        cross_thread = {}
        worker = Thread(target=lambda: cross_thread.update(
            proof=coordinator._current_safe15_precommit_identity_proof(application=case.app),
        ))
        worker.start()
        worker.join(timeout=2.0)
        assert not worker.is_alive()
        assert cross_thread.get("proof") is None
        raise RollBackProbe()

    run_rollback_probe(inspect_identity)
    proof = observed["proofs"][-1]
    assert proof._active is False
    assert coordinator._current_safe15_precommit_identity_proof(application=case.app) is None
    with pytest.raises(TypeError, match="PRECOMMIT_IDENTITY_PROOF_PRIVATE"):
        _PrecommitIdentityProof(_token=object())

    for file_name in ("paper-account-config.json", "paper-account-assembly.json"):
        path = Path(case.app._profile_dir) / file_name
        original = path.read_bytes()

        def reject_changed_file(path=path, original=original):
            path.write_bytes(original + b" ")
            try:
                with pytest.raises(LedgerError, match="CONFIG_CHANGED"):
                    case.app._safe15_identity()
            finally:
                path.write_bytes(original)
            raise RollBackProbe()

        run_rollback_probe(reject_changed_file)

    # A stage string invoked outside the real Ledger transaction cannot issue
    # a proof; SAFE15 falls back to its strict cold identity check.
    cold = {}

    def cold_guard():
        assert coordinator._current_safe15_precommit_identity_proof(application=case.app) is None
        cold.update(case.app._safe15_identity())

    with coordinator._admission_guard(precommit_guard=cold_guard):
        ledger.fault("before_commit")
    assert cold["profile_id"]

    sidecar = Path(str(ledger.path) + "-wal")
    assert not sidecar.exists()
    sidecar.write_bytes(b"stale-sidecar-probe")
    try:
        with pytest.raises(LedgerError) as caught:
            case.app._safe15_identity()
        chain_codes = []
        pending, seen = [caught.value], set()
        while pending and len(chain_codes) < 8:
            current = pending.pop(0)
            if id(current) in seen:
                continue
            seen.add(id(current))
            chain_codes.append(getattr(current, "code", None))
            pending.extend(item for item in (current.__cause__, current.__context__) if item is not None)
        assert "PAPER_ACCOUNT_SIDECAR_PRESENT" in chain_codes
    finally:
        sidecar.unlink()

    print("SAFE15_PRECOMMIT_IDENTITY status=PASS proof_lifetime=single_transaction config=reject assembly=reject sidecar=reject", flush=True)


@pytest.mark.parametrize(
    "scenario", ("rollback", "commit", "same_value_config_rewrite"),
)
def test_safe15_identity_at_final_ledger_guard_after_fault_callback(
    execution_case, monkeypatch, scenario,
):
    """Run each identity mutation on its own fresh owner and Ledger state."""
    from aq_next._paper_model_qualification import _trusted_profile_id

    case = execution_case
    app = case.app
    runtime = app._runtime
    ledger = runtime._ledger
    coordinator = runtime._coordinator
    # Reuse the existing controlled identity-probe seam; this is not Team qualification.
    controlled_capability = SimpleNamespace(application=app)
    monkeypatch.setattr(
        runtime, "_current_personal_task_execution",
        lambda: controlled_capability,
    )
    qualification_owner = case.resources._runtime_qualification_owner
    configuration_digest = json.loads(qualification_owner._configuration_json)["digest"]
    config_path = Path(app._profile_dir) / "paper-account-config.json"
    issued_proofs = []

    class RollBackFinalGuardProbe(Exception):
        pass

    def safe_exception_summary(exc):
        rows, seen = [], set()
        pending = [exc]
        while pending and len(rows) < 8:
            current = pending.pop(0)
            if current is None or id(current) in seen:
                continue
            seen.add(id(current))
            code = getattr(current, "code", None)
            if code is None:
                code = getattr(current, "error_code", None)
            if not (
                type(code) is str and 1 <= len(code) <= 96
                and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in code)
            ):
                args = getattr(current, "args", ())
                candidate = args[0] if len(args) == 1 else None
                code = (
                    candidate if type(candidate) is str and 1 <= len(candidate) <= 96
                    and all(char in "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_" for char in candidate)
                    else None
                )
            rows.append({"type": type(current).__name__, "code": code})
            pending.extend(item for item in (current.__cause__, current.__context__) if item is not None)
        return rows

    def identity_result(reference_profile_id=None):
        try:
            profile_id = _trusted_profile_id(
                app, case.lease, expected_configuration_digest=configuration_digest,
            )
        except Exception as exc:
            return {"status": "error", "exception_chain": safe_exception_summary(exc)}, None
        matches = profile_id == reference_profile_id if reference_profile_id is not None else None
        return {"status": "ok", "matches_before_commit": matches}, profile_id

    def run_transaction(*, rollback, mutate_config_after_before_commit=False):
        observed = {}
        reference_profile_id = None
        before = ledger.snapshot()
        original_config = config_path.read_bytes()

        def before_commit_guard():
            nonlocal reference_profile_id
            proof = coordinator._current_safe15_precommit_identity_proof(application=app)
            context = ledger._current_transaction_identity_context()
            observed["before_commit"] = {
                "proof_active": proof is not None,
                "ledger_context_active": ledger._current_before_commit_context() is not None,
                "transaction_stage": context[2] if context is not None else None,
            }
            assert proof is not None and context is not None
            assert context[2] == "before_commit"
            issued_proofs.append(proof)
            result, reference_profile_id = identity_result()
            observed["before_commit"].update(result)
            assert result["status"] == "ok", observed
            if mutate_config_after_before_commit:
                # Semantically unchanged JSON with changed bytes must still fail the fresh final read.
                config_path.write_bytes(original_config + b" ")

        def final_ledger_guard(db):
            proof = coordinator._current_safe15_precommit_identity_proof(application=app)
            context = ledger._current_transaction_identity_context()
            observed["final_guard"] = {
                "proof_active": proof is not None,
                "before_commit_context_active": ledger._current_before_commit_context() is not None,
                "transaction_active": db.in_transaction,
                "transaction_stage": context[2] if context is not None else None,
            }
            assert proof is not None and context is not None
            assert context[2] == "final_guard"
            result, profile_id = identity_result(reference_profile_id)
            observed["final_guard"].update(result)
            if mutate_config_after_before_commit:
                assert result["status"] == "error", observed
                assert "CONFIG_CHANGED" in {
                    row["code"] for row in result["exception_chain"]
                }, observed
            else:
                assert result == {"status": "ok", "matches_before_commit": True}, observed
                assert profile_id == reference_profile_id
            if rollback:
                raise RollBackFinalGuardProbe()

        try:
            if rollback:
                with pytest.raises(RollBackFinalGuardProbe):
                    with coordinator._admission_guard(precommit_guard=before_commit_guard):
                        with ledger._transaction(guard=lambda: final_ledger_guard(db)) as db:
                            state = ledger._load(db)
                            state["version"] += 1
                            ledger._save(db, state, "LOCAL_SAFE15_FINAL_GUARD_PROBE", {})
            else:
                with coordinator._admission_guard(precommit_guard=before_commit_guard):
                    with ledger._transaction(guard=lambda: final_ledger_guard(db)) as db:
                        state = ledger._load(db)
                        state["version"] += 1
                        ledger._save(db, state, "LOCAL_SAFE15_FINAL_GUARD_PROBE", {})
        finally:
            if mutate_config_after_before_commit:
                config_path.write_bytes(original_config)

        assert issued_proofs[-1]._active is False
        assert coordinator._current_safe15_precommit_identity_proof(application=app) is None
        assert ledger._current_transaction_identity_context() is None
        after = ledger.snapshot()
        if rollback:
            assert after == before
        else:
            assert after["version"] == before["version"] + 1
            assert _trusted_profile_id(
                app, case.lease, expected_configuration_digest=configuration_digest,
            ) == reference_profile_id
        return observed

    if scenario == "rollback":
        observed = run_transaction(rollback=True)
        assert observed["final_guard"]["matches_before_commit"] is True
    elif scenario == "commit":
        observed = run_transaction(rollback=False)
        assert observed["final_guard"]["matches_before_commit"] is True
    else:
        observed = run_transaction(
            rollback=True, mutate_config_after_before_commit=True,
        )
        assert observed["final_guard"]["status"] == "error"
    print("SAFE15_FINAL_GUARD_IDENTITY " + json.dumps({
        "scenario": scenario,
        "result": observed,
    }, sort_keys=True), flush=True)


def test_personal_control_commit_reentry_preserves_operator_linearization(execution_case):
    from datetime import timedelta
    from threading import Event, Thread

    from aq_next.persistence.ledger import LedgerError

    case = execution_case
    app = case.app
    gate = app._intervention_gate
    ledger = app._runtime._ledger
    lifecycle = case.resources._runtime_qualification_owner._inference_qualification
    reading = case.clock.commit_reading()
    valid_until = (reading.upper + timedelta(minutes=2)).isoformat()
    attempting = Event()
    entered = Event()
    worker_errors = []

    def operator_stop():
        attempting.set()
        try:
            with gate.intervention("commit-linearization-stop", "STOP", {}):
                entered.set()
        except BaseException as exc:
            worker_errors.append(exc)

    with gate.automatic_run() as permit:
        assert permit is not None
        commit_epoch = gate._epoch
        with gate.commit_context(permit, valid_until=valid_until, ledger=ledger):
            assert lifecycle._control_is_current(app, gate, commit_epoch)
            current, version = lifecycle._personal_control(
                app, require_automatic=True, expected_permit=permit,
            )
            assert current is permit
            assert version == ledger.snapshot()["version"]

            with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
                lifecycle._personal_control(
                    app, require_automatic=True, expected_permit=object(),
                )
            for action in ("PAUSE", "STOP"):
                with pytest.raises(LedgerError, match="AUTO_RESEARCH_COMMIT_CONTEXT_REENTRANT"):
                    with gate.intervention("same-thread-" + action.lower(), action, {}):
                        pass
            with pytest.raises(LedgerError, match="AUTO_RESEARCH_COMMIT_CONTEXT_REENTRANT"):
                with gate.commit_context(permit, valid_until=valid_until, ledger=ledger):
                    pass
            assert gate._epoch == commit_epoch
            assert gate._pending == 0

            worker = Thread(target=operator_stop, name="test-operator-stop")
            worker.start()
            assert attempting.wait(2.0)
            assert not entered.wait(0.05)

        assert entered.wait(2.0)
        worker.join(timeout=2.0)
        assert not worker.is_alive()
        assert worker_errors == []
        assert not lifecycle._control_is_current(app, gate, commit_epoch)
        with pytest.raises(PaperRuntimeQualificationError, match="PERSONAL_RESEARCH_CONTROL_CHANGED"):
            lifecycle._personal_control(
                app, require_automatic=True, expected_permit=permit,
            )

    assert gate._epoch == commit_epoch + 1


def test_personal_control_allows_only_exact_pending_durability_observer_scope(tmp_path):
    """Short Ledger/Session-owner probe; this is not a Team or product qualification."""
    from threading import Thread
    from types import SimpleNamespace

    import test_transaction_ledger as ledger_fixture
    from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
    from aq_next.paper_application import _AutomaticPermitGate
    from aq_next.paper_scheduler import PaperScheduler
    from aq_next.paper_session import PaperSessionStore, _digest as session_digest
    from aq_next.persistence.ledger import (
        LedgerError, PaperLedgerStore, anchor_state,
    )
    from aq_next.persistence.profile_lease import ProfileLease

    class ProbeClock(ledger_fixture.VirtualClock):
        def commit_reading(self):
            return self()

    profile = tmp_path / "profile"
    profile.mkdir()
    foreign_profile = tmp_path / "foreign-profile"
    foreign_profile.mkdir()
    with ProfileLease.acquire(profile) as lease, ProfileLease.acquire(foreign_profile) as foreign_lease:
        clock = ProbeClock()
        policy = ledger_fixture.SyntheticFixedFee()
        calendars = {"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")}
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", policies={"fixed@1": policy}, calendars=calendars,
            profile_lease=lease, clock=clock,
        )
        ledger.initialize("personal-control-probe", "2000.00", origin="SYNTHETIC")
        ledger.control("personal-control-probe-resume", 0, "resume")
        session = PaperSessionStore(
            profile, profile_lease=lease, configuration_digest="b" * 64,
        )

        # Controlled qualification seam: exact original Scheduler type, with
        # an active status projection; no scheduler worker or Team is started.
        scheduler = PaperScheduler(profile, profile_lease=lease, runner=lambda _task: {})
        scheduler.status = lambda: {"plan_state": "ACTIVE", "process_state": "RUNNING"}
        gate = _AutomaticPermitGate()
        runtime = SimpleNamespace(
            _ledger=ledger, _automatic_permit_gate=gate, _emergency_control_owner=scheduler,
            _assert_runtime_active=lambda: None,
            _assert_emergency_stop_clear=lambda: None,
        )
        application = SimpleNamespace(
            _runtime=runtime, _scheduler=scheduler, _intervention_gate=gate,
            _host_recovery_pending=lambda: False, _risk_recovery_error=None,
            _close_research_quiesced=False, _source_refresh_running=False,
            _source_refresh_dispatch_claimed=False,
        )
        same_lease_other_ledger = PaperLedgerStore(
            ledger.path, policies=ledger.policies, calendars=ledger.calendars,
            profile_lease=lease, clock=clock,
        )
        other_lease_ledger = PaperLedgerStore(
            foreign_profile / "paper.sqlite3", policies=ledger.policies, calendars=calendars,
            profile_lease=foreign_lease, clock=clock,
        )

        lifecycle = _InferenceQualificationLifecycle
        proof_stages = []
        pending_scope_checked = []
        initial_fault = ledger.fault

        def publish_proof(proof):
            ledger._validate_pending_durability_commit_proof(proof, stage=proof._stage)
            session.note_provisional_ledger_state(ledger.snapshot())
            proof_stages.append((proof._stage, proof._key))

        def assert_not_active(owner, *, snapshot=None):
            prior_ledger = runtime._ledger
            had_snapshot_override = "snapshot" in vars(owner)
            prior_snapshot = vars(owner).get("snapshot")
            runtime._ledger = owner
            if snapshot is not None:
                owner.snapshot = snapshot
            try:
                with pytest.raises(PaperRuntimeQualificationError) as rejected:
                    lifecycle._personal_control(
                        application, require_automatic=True, expected_permit=permit,
                    )
                assert rejected.value.code == "PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"
            finally:
                runtime._ledger = prior_ledger
                if snapshot is not None:
                    if had_snapshot_override:
                        owner.snapshot = prior_snapshot
                    else:
                        del owner.snapshot

        def inspect_before_commit(stage):
            if stage != "before_commit":
                return initial_fault(stage)
            state = ledger.snapshot()
            pending = state.get("timing_pending")
            if not pending:
                current, _version = lifecycle._personal_control(
                    application, require_automatic=True, expected_permit=permit,
                )
                assert current is permit
                return initial_fault(stage)

            assert pending == ["personal-control-durability"]
            key = pending[0]
            assert ledger._current_pending_durability_observation_key() == key
            current, version = lifecycle._personal_control(
                application, require_automatic=True, expected_permit=permit,
            )
            assert current is permit
            assert version == state["version"]
            assert session.provisional_ledger_anchor() == (
                state["version"], session_digest(anchor_state(state)),
            )

            # The marker is bound to this exact Ledger instance, Lease and thread.
            assert same_lease_other_ledger._current_pending_durability_observation_key() is None
            assert other_lease_ledger._current_pending_durability_observation_key() is None
            assert same_lease_other_ledger._current_pending_durability_observation() is None
            assert other_lease_ledger._current_pending_durability_observation() is None
            thread_values = []
            thread = Thread(
                target=lambda: thread_values.append(
                    (
                        ledger._current_pending_durability_observation_key(),
                        ledger._current_pending_durability_observation(),
                    ),
                ),
                name="pending-observer-scope-probe",
            )
            thread.start()
            thread.join(timeout=2.0)
            assert not thread.is_alive()
            assert thread_values == [(None, None)]

            assert_not_active(same_lease_other_ledger)
            assert_not_active(
                other_lease_ledger,
                snapshot=lambda: {**state, "timing_pending": list(pending)},
            )
            original_snapshot = ledger.snapshot
            ledger.snapshot = lambda: {
                **original_snapshot(), "timing_pending": [key, "foreign-pending-key"],
            }
            try:
                with pytest.raises(PaperRuntimeQualificationError) as foreign_pending:
                    lifecycle._personal_control(
                        application, require_automatic=True, expected_permit=permit,
                    )
                assert foreign_pending.value.code == "PERSONAL_RESEARCH_CONTROL_NOT_ACTIVE"
            finally:
                del ledger.snapshot

            with pytest.raises(PaperRuntimeQualificationError) as wrong_permit:
                lifecycle._personal_control(
                    application, require_automatic=True, expected_permit=object(),
                )
            assert wrong_permit.value.code == "PERSONAL_RESEARCH_CONTROL_CHANGED"
            for action in ("PAUSE", "STOP"):
                with pytest.raises(LedgerError, match="AUTO_RESEARCH_COMMIT_CONTEXT_REENTRANT"):
                    with gate.intervention("pending-scope-" + action.lower(), action, {}):
                        pass
            pending_scope_checked.append(key)
            return initial_fault(stage)

        with gate.automatic_run() as permit:
            assert permit is not None
            with gate.commit_context(
                permit, valid_until="2026-09-15T14:55:00+08:00", ledger=ledger,
            ):
                ledger.fault = inspect_before_commit
                try:
                    with lease.commit_operation():
                        with ledger._pending_durability_commit_observer(publish_proof):
                            result = ledger.accept(
                                "personal-control-durability", 1, ledger_fixture.terms(),
                            )
                finally:
                    ledger.fault = initial_fault
            assert result["state"] == "ACCEPTED"
            assert pending_scope_checked == ["personal-control-durability"]
            assert proof_stages == [
                ("PENDING", "personal-control-durability"),
                ("VERIFIED", "personal-control-durability"),
            ]
            assert ledger.snapshot()["timing_pending"] == []
            assert ledger._current_pending_durability_observation_key() is None

        with pytest.raises(PaperRuntimeQualificationError) as expired_permit:
            lifecycle._personal_control(
                application, require_automatic=True, expected_permit=permit,
            )
        assert expired_permit.value.code == "PERSONAL_RESEARCH_CONTROL_CHANGED"


def test_personal_execution_book_uses_only_exact_pending_result_command(tmp_path, monkeypatch):
    """The current Ledger proof may bridge its own unrecorded acceptance delta only."""
    import hashlib

    import test_transaction_ledger as ledger_fixture
    import aq_next.daily_scope_source as daily_scope_source
    from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.paper_session import PaperSessionStore

    class ProbeClock(ledger_fixture.VirtualClock):
        def commit_reading(self):
            return self()

    profile = tmp_path / "profile"
    profile.mkdir()
    instrument_id = "CN.SH.600001"
    task_id = "personal-result-task"
    with ProfileLease.acquire(profile) as lease:
        clock = ProbeClock()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3",
            policies={"fixed@1": ledger_fixture.SyntheticFixedFee()},
            calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
            profile_lease=lease,
            clock=clock,
        )
        ledger.initialize("personal-result-pending", "2000.00", origin="SYNTHETIC")
        ledger.control("personal-result-resume", 0, "resume")
        session = PaperSessionStore(
            profile, profile_lease=lease, configuration_digest="b" * 64,
        )
        initial = ledger.snapshot()
        initial_json = json.dumps(
            initial, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        )
        app = SimpleNamespace(
            _runtime=SimpleNamespace(_ledger=ledger),
            _profile_lease=lease,
        )

        def make_capability(*, task_key=task_id, intent_instrument=instrument_id):
            task = SimpleNamespace(
                task_key=task_key,
                schedule_id="personal-result-schedule",
                manifest_version=1,
                manifest_digest="c" * 64,
                daily_scope_binding_json=None,
                clock_lower="2026-09-15T09:30:00+08:00",
                clock_upper="2026-09-15T09:30:01+08:00",
                clock_origin="SYNTHETIC",
            )
            result = SimpleNamespace(
                result_id="d" * 64,
                task=SimpleNamespace(task_id=task_key),
                intents=(SimpleNamespace(instrument_id=intent_instrument, action="BUY"),),
                ledger_version=initial["version"],
            )
            proof = SimpleNamespace(initial_book_json=initial_json, result=result)
            return SimpleNamespace(
                application=app,
                task=task,
                _proof=proof,
                _permit=SimpleNamespace(
                    _task=SimpleNamespace(instrument_ids=(instrument_id,)),
                    _ledger_version=initial["version"],
                    _scope=SimpleNamespace(_snapshot=object()),
                ),
                configuration_digest="b" * 64,
                _scheduler_head=("personal-result-head",),
                execution_consumers=(None, object()),
                _source_view=None,
            ), result

        capability, result = make_capability()
        monkeypatch.setattr(
            daily_scope_source,
            "_assert_research_result_registration",
            lambda _runtime, *, proof, **_kwargs: proof.result,
        )
        monkeypatch.setattr(
            daily_scope_source,
            "_verified_result_acceptances",
            lambda _capability, _proof, _result: ((), ()),
        )
        lifecycle = object.__new__(_InferenceQualificationLifecycle)
        command_key = "intent-" + hashlib.sha256(
            (task_id + ":" + instrument_id).encode("utf-8")
        ).hexdigest()
        order_terms = ledger_fixture.terms(instrument_id=instrument_id)
        original_fault = ledger.fault
        checked = []

        def publish_proof(proof):
            ledger._validate_pending_durability_commit_proof(proof, stage=proof._stage)
            session.note_provisional_ledger_state(ledger.snapshot())

        def inspect_before_commit(stage):
            if stage == "before_commit":
                visible = ledger.snapshot()
                if visible.get("timing_pending") == [command_key]:
                    observation = ledger._current_pending_durability_observation()
                    assert observation is not None
                    assert observation["key"] == command_key
                    assert observation["proof"]._before_anchor[0] == initial["version"]
                    assert observation["before_book"]["version"] == initial["version"]
                    lifecycle._personal_execution_book_current(capability)

                    wrong_task, _ = make_capability(task_key=task_id + "-other")
                    with pytest.raises(PaperRuntimeQualificationError) as wrong_task_error:
                        lifecycle._personal_execution_book_current(wrong_task)
                    assert wrong_task_error.value.code == "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT"

                    wrong_instrument, _ = make_capability(intent_instrument="CN.SH.600002")
                    with pytest.raises(PaperRuntimeQualificationError) as wrong_instrument_error:
                        lifecycle._personal_execution_book_current(wrong_instrument)
                    assert wrong_instrument_error.value.code == "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT"

                    wrong_key = {**observation, "key": "foreign-command-key"}
                    with pytest.raises(PaperRuntimeQualificationError) as wrong_key_error:
                        lifecycle._personal_pending_result_order_current(
                            capability, result, wrong_key,
                        )
                    assert wrong_key_error.value.code == "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT"

                    changed_state = {**observation["current_state"], "cash": "1.00"}
                    changed_book = {**observation, "current_state": changed_state}
                    with pytest.raises(PaperRuntimeQualificationError) as changed_error:
                        lifecycle._personal_pending_result_order_current(
                            capability, result, changed_book,
                        )
                    assert changed_error.value.code == "DAILY_SCOPE_RESULT_RECEIPTS_NOT_CURRENT"
                    checked.append(command_key)
            return original_fault(stage)

        with lease.commit_operation():
            with ledger._pending_durability_commit_observer(publish_proof):
                ledger.fault = inspect_before_commit
                try:
                    accepted = ledger.accept(command_key, initial["version"], order_terms)
                finally:
                    ledger.fault = original_fault

        assert accepted["state"] == "ACCEPTED"
        assert checked == [command_key]
        assert ledger._current_pending_durability_observation() is None
        assert ledger.snapshot()["timing_pending"] == []


def test_personal_execution_book_revalidates_after_session_acceptance_and_clock_advance(
    tmp_path, monkeypatch,
):
    """A completed Session receipt anchors only its own accepted clock/book state."""
    import copy
    import hashlib
    from dataclasses import replace
    from decimal import Decimal

    import test_transaction_ledger as ledger_fixture
    import aq_next.daily_scope_source as daily_scope_source
    from aq_next._paper_model_qualification import _InferenceQualificationLifecycle
    from aq_next.daily_scope_result_receipts import (
        DailyScopeResultReceiptError, validate_daily_scope_result_receipts,
    )
    from aq_next.execution.coordinator import PaperCoordinator
    from aq_next.persistence.ledger import PaperLedgerStore, anchor_state, canonical
    from aq_next.persistence.profile_lease import ProfileLease
    from aq_next.paper_session import PaperSessionStore
    from aq_next.research.decision_pipeline import ResearchIntent, ResearchTask
    from aq_next.runtime import (
        ResearchProvenance, RuntimeResearchResult, _fingerprint,
        _research_result_fingerprint, _research_result_unsigned,
    )

    class ProbeClock(ledger_fixture.VirtualClock):
        def commit_reading(self):
            return self()

    profile = tmp_path / "profile"
    profile.mkdir()
    instrument_id = "CN.SH.600601"
    task_id = "personal-result-session-clock"
    strategy_version = "personal-result-strategy@1"
    configuration_digest = "b" * 64
    with ProfileLease.acquire(profile) as lease:
        clock = ProbeClock()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3",
            policies={"fixed@1": ledger_fixture.SyntheticFixedFee()},
            calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
            profile_lease=lease,
            clock=clock,
        )
        ledger.initialize("personal-result-session-clock", "3000.00", origin="SYNTHETIC")
        ledger.control("personal-result-session-clock-resume", 0, "resume")
        baseline_order = ledger_fixture.terms(instrument_id="CN.SH.600600")
        baseline = ledger.accept("personal-result-clock-baseline", 1, baseline_order)
        assert baseline["state"] == "ACCEPTED"
        initial = ledger.snapshot()
        assert type(initial.get("last_clock_lower")) is str
        assert type(initial.get("last_clock_upper")) is str

        coordinator = PaperCoordinator(
            ledger, profile / "jobs.sqlite3", profile_lease=lease,
        )
        coordinator.initialize_storage()
        session = PaperSessionStore.create(
            profile, profile_lease=lease, ledger_state=initial,
            strategy_version=strategy_version, configuration_digest=configuration_digest,
            jobs_path=coordinator.jobs_path,
        )
        session.bind_runtime_state(initial, coordinator.jobs_path)

        research_task = ResearchTask(
            task_id, "personal-result-snapshot", strategy_version, (instrument_id,), (),
            "2026-09-14T18:01:00+08:00", "2026-09-16T16:00:00+08:00", "SYNTHETIC",
        )
        intent = ResearchIntent(
            task_id, research_task.snapshot_id, strategy_version, instrument_id, "BUY",
            "controlled receipt boundary", (), (), (), research_task.expires_at,
            "d" * 64, "SYNTHETIC", "SYNTHETIC",
        )
        provenance = ResearchProvenance(
            research_task.snapshot_id, "e" * 64, "SYNTHETIC", "CONTROLLED_FIXTURE",
            "TEST", "fixture-provider", "fixture-model", False, "f" * 64, (),
        )
        unsigned = RuntimeResearchResult(
            "", "PAPER", research_task, (intent,), provenance, True, initial["version"],
        )
        result = replace(
            unsigned, result_id=_fingerprint(_research_result_unsigned(unsigned)),
        )
        result_fingerprint = _research_result_fingerprint(result)
        session.record_research(
            result, snapshot_cutoff=research_task.created_at,
            snapshot_id=research_task.snapshot_id, snapshot_revision_id="controlled-r1",
            result_fingerprint=result_fingerprint,
        )

        order_terms = ledger_fixture.terms(instrument_id=instrument_id)
        acceptance_payload = {
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "target_date": order_terms.target_date,
            "policy_id": order_terms.policy_id,
            "calendar_id": order_terms.calendar_id,
        }
        acceptance_request = _fingerprint(acceptance_payload)
        session.record_acceptance_prepared(
            result=result, instrument_id=instrument_id,
            target_date=order_terms.target_date, policy_id=order_terms.policy_id,
            calendar_id=order_terms.calendar_id, acceptance_request=acceptance_request,
            expected_version=initial["version"],
        )

        task = SimpleNamespace(
            task_key=task_id,
            schedule_id="personal-result-schedule",
            manifest_version=1,
            manifest_digest="c" * 64,
            daily_scope_binding_json=None,
            clock_lower="2026-09-15T09:30:00+08:00",
            clock_upper="2026-09-15T09:30:01+08:00",
            clock_origin="SYNTHETIC",
        )
        proof = SimpleNamespace(initial_book_json=json.dumps(
            initial, ensure_ascii=False, sort_keys=True, separators=(",", ":"),
        ), result=result)
        capability = SimpleNamespace(
            application=SimpleNamespace(
                _runtime=SimpleNamespace(_ledger=ledger), _profile_lease=lease,
            ),
            task=task,
            _proof=proof,
            _permit=SimpleNamespace(
                _task=SimpleNamespace(instrument_ids=(instrument_id,)),
                _ledger_version=initial["version"],
                _scope=SimpleNamespace(_snapshot=object()),
            ),
            configuration_digest=configuration_digest,
            _scheduler_head=("personal-result-session-head",),
            execution_consumers=(None, object()),
            _source_view=None,
        )
        accepted_facts = []
        preparation_facts = []
        monkeypatch.setattr(
            daily_scope_source,
            "_assert_research_result_registration",
            lambda _runtime, *, proof, **_kwargs: result,
        )
        monkeypatch.setattr(
            daily_scope_source,
            "_verified_result_acceptances",
            lambda _capability, _proof, _result: (
                tuple(accepted_facts), tuple(preparation_facts),
            ),
        )
        lifecycle = object.__new__(_InferenceQualificationLifecycle)
        command_key = "intent-" + hashlib.sha256(
            (task_id + ":" + instrument_id).encode("utf-8")
        ).hexdigest()

        original_upper = initial["last_clock_upper"]
        clock.value = "2026-09-15T09:14:05+08:00"
        initial_fault = ledger.fault

        def publish_proof(proof):
            ledger._validate_pending_durability_commit_proof(proof, stage=proof._stage)
            session.note_provisional_ledger_state(ledger.snapshot())

        with lease.commit_operation():
            with ledger._pending_durability_commit_observer(publish_proof):
                accepted = ledger.accept(command_key, initial["version"], order_terms)

        assert accepted["state"] == "ACCEPTED"
        assert accepted["timing_status"] == "VERIFIED"
        assert ledger._current_pending_durability_observation() is None
        current = ledger.snapshot()
        assert current["version"] == initial["version"] + 1
        assert current["last_clock_upper"] != original_upper
        assert accepted["durable_at_upper"] == current["last_clock_upper"]

        session.clear_provisional_ledger_anchor()
        session.bind_runtime_state(current, coordinator.jobs_path)
        session.record_acceptance(
            result=result, instrument_id=instrument_id,
            target_date=order_terms.target_date, policy_id=order_terms.policy_id,
            calendar_id=order_terms.calendar_id, acceptance_request=acceptance_request,
            expected_version=initial["version"], command_version=accepted["version"],
            receipt=accepted, ledger_state=current,
        )
        _meta, rows, _head, _previous = session._read_verified()
        rows_by_key = {row[0]: row for row in rows}
        research_row = rows_by_key["research:" + result.result_id]
        prepared_row = rows_by_key[
            "acceptance-prepared:" + result.result_id + ":" + instrument_id
        ]
        acceptance_row = rows_by_key["acceptance:" + result.result_id + ":" + instrument_id]
        prepared_binding = prepared_row[2]["binding"]
        acceptance_binding = acceptance_row[2]["binding"]
        acceptance_receipt = acceptance_row[2]["receipt"]
        accepted_facts.append({
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "intent_action": "BUY",
            "acceptance_request": acceptance_binding["acceptance_request"],
            "expected_version": acceptance_binding["expected_version"],
            "command_version": acceptance_binding["command_version"],
            "receipt": acceptance_receipt,
            "verified_receipt": dict(accepted),
            "receipt_hash": acceptance_binding["receipt_hash"],
            "ledger_state_hash": acceptance_binding["ledger_state_hash"],
            "research_binding_hash": research_row[3],
            "prepared_binding_hash": prepared_row[3],
            "session_sequence": acceptance_row[4],
            "prepared_sequence": prepared_row[4],
        })
        preparation_facts.append({
            "result_id": result.result_id,
            "instrument_id": instrument_id,
            "acceptance_request": prepared_binding["acceptance_request"],
            "expected_version": prepared_binding["expected_version"],
            "research_binding_hash": research_row[3],
            "prepared_binding_hash": prepared_row[3],
            "session_sequence": prepared_row[4],
            "target_date": prepared_binding["target_date"],
            "policy_id": prepared_binding["policy_id"],
            "calendar_id": prepared_binding["calendar_id"],
        })

        # This is the normal post-return revalidation: the original Session
        # owner has written its acceptance, and the whole Ledger anchor matches it.
        lifecycle._personal_execution_book_current(capability)

        from aq_next.daily_scope_result_receipts import _digest

        original_context = lifecycle._personal_result_book_context(capability, initial)
        current_context = lifecycle._personal_result_book_context(capability, current)
        validation = dict(
            initial_book=initial,
            current_book=current,
            original_context=original_context,
            current_context=current_context,
            result_id=result.result_id,
            result_task_id=task_id,
            result_ledger_version=initial["version"],
            intents=({"instrument_id": instrument_id, "action": "BUY"},),
            acceptances=tuple(accepted_facts),
            preparations=tuple(preparation_facts),
        )

        wrong_hash = [dict(accepted_facts[0], ledger_state_hash="0" * 64)]
        with pytest.raises(DailyScopeResultReceiptError):
            validate_daily_scope_result_receipts(**{**validation, "acceptances": tuple(wrong_hash)})

        rolled_back_clock = copy.deepcopy(current)
        rolled_back_clock["last_clock_lower"] = "2026-09-15T09:13:59+08:00"
        rolled_back_clock["last_clock_upper"] = "2026-09-15T09:14:00+08:00"
        rollback_receipt = dict(acceptance_receipt)
        rollback_receipt["durable_at_upper"] = rolled_back_clock["last_clock_upper"]
        rollback_fact = dict(
            accepted_facts[0], receipt=rollback_receipt,
            verified_receipt=rollback_receipt,
            receipt_hash=_digest(rollback_receipt),
            ledger_state_hash=hashlib.sha256(
                canonical(anchor_state(rolled_back_clock)).encode("utf-8")
            ).hexdigest(),
        )
        rollback_validation = {
            **validation,
            "current_book": rolled_back_clock,
            "current_context": lifecycle._personal_result_book_context(
                capability, rolled_back_clock,
            ),
            "acceptances": (rollback_fact,),
        }
        with pytest.raises(DailyScopeResultReceiptError):
            validate_daily_scope_result_receipts(**rollback_validation)

        changed_cash = copy.deepcopy(current)
        changed_cash["cash"] = format(Decimal(changed_cash["cash"]) - Decimal("1.00"), ".2f")
        cash_fact = dict(
            accepted_facts[0], ledger_state_hash=hashlib.sha256(
                canonical(anchor_state(changed_cash)).encode("utf-8")
            ).hexdigest(),
        )
        cash_validation = {
            **validation,
            "current_book": changed_cash,
            "current_context": lifecycle._personal_result_book_context(capability, changed_cash),
            "acceptances": (cash_fact,),
        }
        with pytest.raises(DailyScopeResultReceiptError):
            validate_daily_scope_result_receipts(**cash_validation)

        changed_lots = copy.deepcopy(current)
        changed_lots["lots"] = [{"instrument_id": instrument_id, "quantity": 100}]
        lot_fact = dict(
            accepted_facts[0], ledger_state_hash=hashlib.sha256(
                canonical(anchor_state(changed_lots)).encode("utf-8")
            ).hexdigest(),
        )
        lot_validation = {
            **validation,
            "current_book": changed_lots,
            "current_context": lifecycle._personal_result_book_context(capability, changed_lots),
            "acceptances": (lot_fact,),
        }
        with pytest.raises(DailyScopeResultReceiptError):
            validate_daily_scope_result_receipts(**lot_validation)


def test_pending_durability_observer_scope_expires_after_observation_rollback(tmp_path):
    """A persisted pending receipt has no in-memory admission scope after rollback."""
    import test_transaction_ledger as ledger_fixture
    from aq_next.persistence.ledger import PaperLedgerStore
    from aq_next.persistence.profile_lease import ProfileLease

    class ObservationAbort(Exception):
        pass

    profile = tmp_path / "profile"
    profile.mkdir()
    with ProfileLease.acquire(profile) as lease:
        policy = ledger_fixture.SyntheticFixedFee()
        ledger = PaperLedgerStore(
            profile / "paper.sqlite3", policies={"fixed@1": policy},
            calendars={"calendar@1": ("2026-09-15", "2026-09-16", "2026-09-17")},
            profile_lease=lease, clock=ledger_fixture.VirtualClock(),
        )
        ledger.initialize("pending-scope-rollback", "2000.00", origin="SYNTHETIC")
        ledger.control("pending-scope-rollback-resume", 0, "resume")
        key = "pending-scope-rollback-accept"
        initial_fault = ledger.fault

        def validate_proof(proof):
            ledger._validate_pending_durability_commit_proof(proof, stage=proof._stage)

        def abort_observation_commit(stage):
            if stage == "before_commit":
                state = ledger.snapshot()
                if state.get("timing_pending"):
                    assert state["timing_pending"] == [key]
                    assert ledger._current_pending_durability_observation_key() == key
                    raise ObservationAbort
            return initial_fault(stage)

        ledger.fault = abort_observation_commit
        try:
            with lease.commit_operation():
                with ledger._pending_durability_commit_observer(validate_proof):
                    with pytest.raises(ObservationAbort):
                        ledger.accept(key, 1, ledger_fixture.terms())
        finally:
            ledger.fault = initial_fault

        assert ledger.snapshot()["timing_pending"] == [key]
        assert ledger._current_pending_durability_observation_key() is None
        assert ledger._current_pending_durability_observation() is None


def test_original_completed_personal_task_owner_and_local_revocation_fences(execution_case, monkeypatch):
    from aq_next.paper_scheduler import BoundedClock
    from aq_next.research.team_binding import MODEL_ROLE_IDS
    from test_personal_cninfo_observations import _news3_preparation
    from time import perf_counter

    case = execution_case
    app, resources, runtime = case.app, case.resources, case.app._runtime
    test_started = perf_counter()
    trace_phases = os.environ.get("AQ_PERSONAL_TASK_PHASE_TRACE") == "1"

    def test_phase(name):
        if trace_phases:
            print(f"PERSONAL_TASK_PHASE test-{name} elapsed={perf_counter() - test_started:.3f}", flush=True)

    test_phase("body-start")
    owner = resources._issued_runtime_qualification_owner()
    lifecycle = owner._inference_qualification
    common = dict(resources=resources, application=app, profile_lease=case.lease, execution_policy=app.spec.policy)
    assert owner.current_personal_task_execution_capability(resources=resources, application=app) is None
    with pytest.raises(PaperRuntimeQualificationError, match="CAPABILITY_REVOKED"):
        owner.revalidate_personal_task_execution({"qualification": "PERSONAL_RESEARCH"}, **common)
    app.control("task-execution-enable", "RESUME")
    test_phase("before-news-preparation")
    prepared = _news3_preparation(case, monkeypatch, count=0)
    test_phase("after-news-preparation")
    preparation = dict(request_id="execution-inputs", requested_instrument_ids=["CN.SH.600000"],
                       prepared=[prepared.checkpoint], unprepared_instrument_ids=[], reason_code=None)
    app._source_refresh_running = True
    try:
        test_phase("before-news-source-refresh")
        report = resources.prepare_personal_research_sources(
            application=app, profile_lease=case.lease, execution_policy=app.spec.policy,
            assert_current=lambda: None, assert_wait_current=lambda: None,
            instrument_ids=("CN.SH.600000",), request_id="execution-inputs",
            clock=case.clock.commit_reading(), news_preparation=preparation,
        )
        test_phase("after-news-source-refresh")
        assert report["news_preparation"]["prepared"] == [prepared.checkpoint]
    finally:
        app._source_refresh_running = False
    test_phase("before-listing-acquisition")
    snapshot = _acquired_personal_task_snapshot_with_listing(case, monkeypatch)
    test_phase("after-listing-acquisition")
    calls, captured, failures = [], {}, []
    for client in resources.research_team_runner_factory._route_clients.values():
        monkeypatch.setattr(client, "_opener", _complete_transport(calls))

    clock_driver = {}

    def run(task, **_kwargs):
        from time import perf_counter

        phase_started = perf_counter()
        trace_phases = os.environ.get("AQ_PERSONAL_TASK_PHASE_TRACE") == "1"
        sample_driver = None

        def phase(name):
            if trace_phases:
                print(f"PERSONAL_TASK_PHASE {name} elapsed={perf_counter() - phase_started:.3f}", flush=True)

        try:
            phase("run-start")
            manifest = app._scheduler.schedule_manifest_for_task(
                task_key=task.task_key,
                schedule_id=task.schedule_id,
                manifest_version=task.manifest_version,
                manifest_digest=task.manifest_digest,
                scheduled_for=task.scheduled_for,
            )
            phase("schedule-manifest-loaded")
            scheduled_for = datetime.fromisoformat(task.scheduled_for)
            claim_reading = case.clock.commit_reading()
            claim_lateness = (claim_reading.upper - scheduled_for).total_seconds()
            assert 0 <= claim_lateness < manifest.max_lateness_seconds
            phase("claim-window-confirmed")
            expires_at = datetime.combine(
                scheduled_for.date(), time.fromisoformat(manifest.freeze_time),
            ).replace(tzinfo=scheduled_for.tzinfo)
            case.start_real_monotonic()
            phase("test-clock-live")
            sample_driver = _start_original_clock_sample_driver(case.clock)
            clock_driver["state"] = sample_driver
            permit = app._intervention_gate.current_permit()
            phase("before-research-snapshot")
            result = runtime.research_snapshot(snapshot, task_id=task.task_key,
                expires_at=expires_at,
                symbols=("600000.SH",), mode="PAPER", personal_research_application=app)
            phase("after-research-snapshot")
            runtime._bind_automatic_permit_result(result, app._intervention_gate, permit)
            phase("permit-bound")
            captured.update(result=result, task=task)
            assert calls == list(MODEL_ROLE_IDS)
            assert len(resources.research_team_record_store.list_requests(result.team_run_id)) == 5
            context_args = dict(**common, scheduled_task=task, result=result, snapshot=snapshot)
            phase("before-wrong-task-rejection")
            with pytest.raises(PaperRuntimeQualificationError, match="RESULT_INVALID"):
                with owner.personal_completed_task_execution_context(**{**context_args, "scheduled_task": replace(task, task_key="foreign-task")}):
                    pytest.fail("wrong scheduled task was admitted")
            phase("after-wrong-task-rejection")
            phase("before-forged-result-rejection")
            with pytest.raises(Exception):
                with owner.personal_completed_task_execution_context(**{**context_args, "result": replace(result, result_id="0" * 64)}):
                    pytest.fail("forged result was admitted")
            phase("after-forged-result-rejection")
            phase("before-completed-capability-context")
            with app._personal_completed_task_execution_scope(
                task=task, result=result, snapshot=snapshot,
            ) as capability:
                phase("completed-capability-context-entered")
                captured["capability"] = capability
                assert owner.current_personal_task_execution_capability(resources=resources, application=app) is capability
                phase("before-initial-capability-revalidation")
                assert owner.revalidate_personal_task_execution(capability, **common, task_id=task.task_key,
                                                               intent=result.intents[0]) is capability
                phase("after-initial-capability-revalidation")
                assert capability.policy_id == app.spec.policy.policy_id
                assert capability.snapshot_hash == snapshot.content_hash
                with pytest.raises(TypeError, match="IMMUTABLE"):
                    capability.task_id = "foreign"
                with pytest.raises(PaperRuntimeQualificationError, match="INTENT_MISMATCH"):
                    owner.revalidate_personal_task_execution(capability, **common, task_id="foreign")
                with pytest.raises(PaperRuntimeQualificationError, match="INTENT_MISMATCH"):
                    owner.revalidate_personal_task_execution(capability, **common, intent=replace(result.intents[0]))
                # No external sample or provider operation is allowed at a fence.
                def forbidden(*_args, **_kwargs):
                    raise AssertionError("execution fence attempted external I/O")
                _pause_original_clock_sample_driver(sample_driver, True)
                try:
                    with monkeypatch.context() as local:
                        local.setattr(type(case.clock), "_probe_offset", forbidden)
                        local.setattr(type(case.clock), "_sample_anchor", forbidden)
                        for _role, _request, _route, client in capability._route_clients:
                            local.setattr(client, "_opener", forbidden)
                        generation = case.clock._calibration_generation
                        case.clock._calibration_generation += 1
                        phase("before-generation-revalidation")
                        assert owner.revalidate_personal_task_execution(capability, **common) is capability
                        case.clock._calibration_generation = generation
                        with pytest.raises(ValueError, match="TRUSTED_CLOCK_CHANGED"):
                            phase("before-clock-change-rejection")
                            owner.revalidate_personal_task_execution(capability, **common)
                        case.clock._calibration_generation = generation + 1
                        phase("before-restored-generation-revalidation")
                        assert owner.revalidate_personal_task_execution(capability, **common) is capability
                        phase("after-restored-generation-revalidation")
                finally:
                    _pause_original_clock_sample_driver(sample_driver, False)
                before = runtime.read_ledger()
                phase("before-runtime-accept-intent")
                ledger = runtime._ledger
                original_fault = ledger.fault

                def traced_fault(stage):
                    if stage == "before_commit":
                        test_phase("accept-original-fault-callback-enter")
                    try:
                        return original_fault(stage)
                    finally:
                        if stage == "before_commit":
                            test_phase("accept-original-fault-callback-exit")

                with monkeypatch.context() as observe:
                    observe.setattr(ledger, "fault", traced_fault)
                    accept_started = perf_counter()
                    accept_stack_timer = _start_personal_task_stack_snapshot_timer(
                        enabled=os.environ.get("AQ_PERSONAL_TASK_ACCEPT_STACK_SNAPSHOT") == "1",
                        started_at=accept_started,
                        repository_root=Path(__file__).absolute().parent.parent,
                    )
                    try:
                        receipt = runtime.accept_intent(result, instrument_id=result.intents[0].instrument_id,
                            target_date="2026-11-05", policy_id=app.spec.policy.policy_id,
                            calendar_id=app.spec.calendar_id,
                            automatic_permit=(app._intervention_gate, permit))
                    finally:
                        if accept_stack_timer is not None:
                            accept_stack_timer.cancel()
                            accept_stack_timer.join()
                phase("after-runtime-accept-intent")
                captured["acceptance"] = receipt
                assert receipt["state"] in {"ACCEPTED", "NO_ORDER"}, receipt
                assert owner.revalidate_personal_task_execution(capability, **common) is capability
                captured["version_advance"] = runtime.read_ledger()["version"] - before["version"]
            phase("completed-capability-context-exited")
            assert owner.current_personal_task_execution_capability(resources=resources, application=app) is None
            with pytest.raises(PaperRuntimeQualificationError, match="CAPABILITY_REVOKED"):
                owner.revalidate_personal_task_execution(capability, **common)
            with pytest.raises(PaperRuntimeQualificationError, match="COMPLETED_PERMIT_REQUIRED"):
                with owner.personal_completed_task_execution_context(**context_args):
                    pytest.fail("completed capability was reissued")
            assert lifecycle._receipt is None and app._runtime_qualified_capability is None
            return {"status": "CONTROLLED_OWNER_VERIFIED"}
        except BaseException as exc:
            failures.append(exc)
            if sample_driver is not None and sample_driver["error_samples"]:
                print("PERSONAL_CLOCK_DRIVER_ERRORS " + json.dumps({
                    "count": sample_driver["error_count"],
                    "samples": sample_driver["error_samples"],
                }, sort_keys=True), flush=True)
            raise
        finally:
            if sample_driver is not None:
                _stop_original_clock_sample_driver(sample_driver)
                clock_status = case.clock.status()
                print("PERSONAL_CLOCK_DRIVER_SUMMARY " + json.dumps({
                    "elapsed_seconds": round(sample_driver["elapsed_seconds"], 3),
                    "error_count": sample_driver["error_count"],
                    "error_samples": sample_driver["error_samples"],
                    "final_generation": case.clock.calibration_generation,
                    "initial_generation": sample_driver["initial_generation"],
                    "last_error": sample_driver["last_error"],
                    "max_sample_age_seconds": sample_driver["max_sample_age_seconds"],
                    "refresh_count": sample_driver["refresh_count"],
                    "thread_alive_after_join": sample_driver["thread"].is_alive(),
                    "clock_status": {
                        key: clock_status.get(key) for key in (
                            "trusted", "provider", "sample_age_seconds",
                            "max_sample_age_seconds", "code",
                        )
                    },
                }, sort_keys=True, allow_nan=False), flush=True)

    monkeypatch.setattr(app._scheduler._runner, "_run_task", run)
    reading = case.clock.commit_reading()
    with app._intervention_gate.automatic_run():
        outcome = app._scheduler.tick(BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True))
    if failures:
        raise failures[0]
    sample_state = clock_driver.get("state")
    assert sample_state is not None
    assert sample_state["last_error"] is None, sample_state["last_error"]
    if sample_state["elapsed_seconds"] >= sample_state["max_sample_age_seconds"]:
        assert sample_state["refresh_count"] >= 1, sample_state
    assert captured.get("capability") is not None, outcome
    assert prepared.calls == [], "empty sufficient NEWS performs no PDF request"
    assert lifecycle._receipt is None


def test_personal_task_receipt_reads_checkpointed_usage_store_without_sidecars(execution_case):
    from aq_next.paper_runtime_qualification import _read_only_owner_state
    from aq_next.providers.budgeted import BudgetStore

    case = execution_case
    clients = tuple(case.resources.research_team_runner_factory._route_clients.values())
    assert clients
    client = clients[0]
    store = client.budget_store
    assert type(store) is BudgetStore
    grant_id = client.usage_grant_identity[0]
    sidecars = tuple(Path(str(store.path) + suffix) for suffix in ("-journal", "-wal", "-shm"))
    assert not any(path.exists() for path in sidecars)
    grant, active, _reservations = _read_only_owner_state(
        store.path,
        lambda connection: store._verify_integrity(connection, grant_id),
        profile_lease=case.lease,
        checkpointed=True,
    )

    assert grant.grant_id == grant_id
    assert active is True
    assert not any(path.exists() for path in sidecars)


def test_personal_task_fixture_claim_window_monotonic_and_manifest_expiry(execution_case, monkeypatch):
    from time import sleep
    from aq_next.paper_scheduler import BoundedClock

    case = execution_case
    app = case.app
    app.control("task-execution-enable", "RESUME")
    claimed = {}

    def local_runner(task):
        claimed["task"] = task
        return {"status": "CONTROLLED_OWNER_VERIFIED"}

    monkeypatch.setattr(app._scheduler, "_runner", local_runner)
    reading = case.clock.commit_reading()
    with app._intervention_gate.automatic_run():
        outcome = app._scheduler.tick(
            BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True)
        )

    task = claimed["task"]
    assert outcome["task_key"] == task.task_key
    manifest = app._scheduler.schedule_manifest_for_task(
        task_key=task.task_key,
        schedule_id=task.schedule_id,
        manifest_version=task.manifest_version,
        manifest_digest=task.manifest_digest,
        scheduled_for=task.scheduled_for,
    )
    scheduled_for = datetime.fromisoformat(task.scheduled_for)
    lateness = (reading.upper - scheduled_for).total_seconds()
    assert 0 <= lateness < manifest.max_lateness_seconds
    expires_at = datetime.combine(
        scheduled_for.date(), time.fromisoformat(manifest.freeze_time),
    ).replace(tzinfo=scheduled_for.tzinfo)
    assert manifest.freeze_time == "17:00:00"
    assert expires_at == datetime.fromisoformat("2026-11-04T17:00:00+08:00")

    case.start_real_monotonic()
    sleep(0.02)
    advanced = case.clock.commit_reading()
    assert advanced.lower > reading.lower
    assert advanced.upper < expires_at


def test_personal_task_clock_ordinary_call_renews_original_sample(execution_case):
    case = execution_case
    clock = case.clock
    before = clock.commit_reading()
    initial_generation = clock.calibration_generation
    case.start_real_monotonic()
    driver = _start_original_clock_sample_driver(clock)
    max_sample_age = driver["max_sample_age_seconds"]
    try:
        assert driver["refreshed"].wait(max_sample_age + 3.0), driver
    finally:
        _stop_original_clock_sample_driver(driver)

    assert driver["last_error"] is None, driver["last_error"]
    assert driver["refresh_count"] >= 1
    assert driver["generation"] > initial_generation
    status = clock.status()
    assert status["trusted"] is True
    assert status["sample_age_seconds"] < status["max_sample_age_seconds"]
    assert clock.commit_reading().lower > before.lower
    assert driver["elapsed_seconds"] >= max_sample_age


def test_personal_task_clock_ordinary_call_repeats_sample_renewal(execution_case):
    case = execution_case
    clock = case.clock
    before = clock.commit_reading()
    initial_generation = clock.calibration_generation
    case.start_real_monotonic()
    driver = _start_original_clock_sample_driver(clock)
    max_sample_age = driver["max_sample_age_seconds"]
    try:
        assert driver["refreshed_twice"].wait((2 * max_sample_age) + 3.0), driver
    finally:
        _stop_original_clock_sample_driver(driver)

    assert driver["last_error"] is None, driver["last_error"]
    assert driver["refresh_count"] >= 2
    assert driver["generation"] >= initial_generation + 2
    status = clock.status()
    assert status["trusted"] is True
    assert status["sample_age_seconds"] < status["max_sample_age_seconds"]
    assert clock.commit_reading().lower > before.lower
    assert driver["elapsed_seconds"] >= 2 * max_sample_age


@pytest.mark.skipif(os.environ.get("AQ_PERSONAL_TASK_PROFILE") != "1", reason="explicit bounded local performance diagnosis only")
def test_profile_personal_task_input_validation(execution_case, monkeypatch, tmp_path):
    """Bounded diagnosis before Team creation; never dispatches a model role."""
    import _thread
    import cProfile
    import pstats
    from threading import Timer
    from time import perf_counter
    from aq_next.data.snapshot_model_input import LOCAL_MODEL_INPUT
    from test_personal_team_run import _acquired_inputs

    case = execution_case
    runtime = case.app._runtime

    def measured(name, call):
        profile = cProfile.Profile()
        timer = Timer(45, _thread.interrupt_main)
        timer.daemon = True
        timer.start()
        start = perf_counter()
        print("PROFILE_START", name, flush=True)
        try:
            return profile.runcall(call)
        finally:
            timer.cancel()
            profile.disable()
            profile.dump_stats(str(tmp_path / (name + ".prof")))
            with (tmp_path / (name + "-profile.txt")).open("w", encoding="utf-8") as stream:
                pstats.Stats(profile, stream=stream).strip_dirs().sort_stats("cumulative").print_stats(45)
            print("PROFILE_END", name, round(perf_counter() - start, 3), flush=True)

    snapshot = measured("personal-acquisition", lambda: _acquired_inputs(case, monkeypatch))
    measured("personal-preflight", lambda: runtime._personal_research_resources(case.app))
    selections = runtime._personal_model_input_selections(snapshot, ("CN.SH.600000",))
    resolution = measured("personal-local-fields", lambda: case.resources.snapshot_model_input_registry.resolve(
        application=case.app, snapshot_id=snapshot.snapshot_id, content_hash=snapshot.content_hash,
        knowledge_cutoff=snapshot.knowledge_cutoff, snapshot_knowledge_cutoff=snapshot.knowledge_cutoff,
        selections=selections, required_uses=(LOCAL_MODEL_INPUT,), max_records_per_field=1,
    ))
    if os.environ.get("AQ_PERSONAL_DISPATCH_PROFILE") == "1":
        assert resolution.capability is not None
        measured("personal-local-dispatch", lambda: resolution.capability.revalidate_for_dispatch(
            payload=resolution.as_dict(), required_uses=(LOCAL_MODEL_INPUT,),
        ))
