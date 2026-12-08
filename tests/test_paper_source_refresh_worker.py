"""Controlled App collector scheduling, with original Lease/Scheduler/Store.

The refresh resource and readiness are explicit fixtures. These tests prove no
provider rights, network collection, model qualification, or trading readiness.
"""
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timedelta
import json
from threading import Event, RLock, Thread, current_thread
from types import SimpleNamespace

import pytest

import aq_next.paper_application as application_module
import aq_next.research.limited_analysis as limited_analysis
from aq_next.paper_application import PaperApplication
from aq_next.paper_scheduler import BoundedClock, PaperScheduler
from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
from test_paper_application import _create, _snapshot_bytes


CONFIG = "a" * 64
POINT = datetime.fromisoformat("2026-09-15T18:02:01+08:00")
BOUNDARY = {"model_input_authorized": False, "trade_eligible": False,
            "hold_eligible": False, "orders_created": 0}


def bounded(point=POINT):
    return BoundedClock(point, point, "CONTROLLED_SOURCE_WORKER_CLOCK", trusted=True)


def ready_status():
    return {"status": "READY", "reasons": [], "runtime": {"ledger": {"new_enabled": True}}}


class ControlledResource:
    def __init__(self, store, refresh=None):
        self.snapshot_store = store
        self.refresh = refresh
        self.requests = []
        self.snapshot_model_input_registry = None

    def invalidate_model_inference_probe(self):
        # The fixture has no model qualification; PAUSE still traverses the
        # actual App intervention gate, Runtime and Scheduler control path.
        pass

    def refresh_analysis_snapshot(self, **request):
        request["assert_current"]()
        assert 0 < len(request["instrument_ids"]) <= 8
        assert request["profile_lease"] is self.snapshot_store._profile_lease
        self.requests.append(request)
        if self.refresh is not None:
            return self.refresh(request)
        return {"status": "NOT_READY", "reason_code": "CONTROLLED_SOURCE_NOT_CONFIGURED",
                "limitations": [], **BOUNDARY}


@pytest.fixture
def source_app(tmp_path, request):
    app, profile, lease, store, client, clock = _create(tmp_path, "http://127.0.0.1:1/v1")
    app.status = ready_status
    if getattr(request, "param", None) == "initial_disabled":
        app._runtime.pause("source-test-initial-unqualified", cancel_pending=False)
        app._scheduler.control("source-test-observation-plan", "ACTIVATE")
    else:
        app.control("source-test-resume", "RESUME")
    # Deliberate scheduling-only projection, not a fabricated CONFIG6 owner.
    app._spec = replace(app._spec, account_configuration_schema="AQN-PAPER-ACCOUNT-CONFIG/6",
                        account_configuration_digest=CONFIG, trusted_clock_ready=True)
    resources = ControlledResource(store)
    app._runtime_qualification_resources = resources
    app._ensure_research_followup_scope()
    case = SimpleNamespace(app=app, profile=profile, lease=lease, store=store,
                           client=client, clock=clock, resources=resources)
    try:
        yield case
    finally:
        app.close()
        lease.close()


def run_refresh(case, point=POINT):
    case.clock.value = point.isoformat()
    with case.app._profile_operation():
        return case.app._run_source_refresh_if_due(bounded(point))


def saved_result(case, cutoff=POINT):
    snapshot = case.store.import_json(_snapshot_bytes(), knowledge_cutoff=cutoff, synthetic=True)
    return {"status": "SAVED", "snapshot_id": snapshot.snapshot_id,
            "snapshot_content_hash": snapshot.content_hash, "knowledge_cutoff": cutoff.isoformat(),
            "instrument_ids": ["CN.SH.600519"], "limitations": [], **BOUNDARY}


def checkpoint(case, *, account=None, config=CONFIG):
    return case.app._scheduler.read_research_followup(
        "SOURCE_REFRESH", account or case.app._spec.account_id, config,
    )


def test_model_wait_does_not_block_source_worker_pump_or_app_lock(source_app, monkeypatch):
    case, model_entered, source_entered = source_app, Event(), Event()
    release_model, release_source, pump_again, lock_available = Event(), Event(), Event(), Event()
    model_threads, source_threads, pump_counts = [], [], {"fills": 0, "safe": 0}

    def model_wait(_task):
        model_threads.append(current_thread().name)
        model_entered.set()
        assert release_model.wait(8), "controlled model was not released"
        return {"status": "SKIPPED", "skip_reason": "WAITING_MARKET_DATA"}

    def source_wait(request):
        assert model_entered.wait(4), "original research worker never entered"
        assert case.app._intervention_gate.has_active_runs()
        request["assert_current"]()
        source_threads.append(current_thread().name)
        source_entered.set()
        assert release_source.wait(8), "controlled source was not released"
        request["assert_current"]()
        return {"status": "NOT_READY", "reason_code": "CONTROLLED_SOURCE_NOT_CONFIGURED", **BOUNDARY}

    for key, method in (("fills", "_process_pending_fills"), ("safe", "_safe15_observe_due")):
        original = getattr(case.app, method)

        def observed(*args, _key=key, _original=original, **kwargs):
            result = _original(*args, **kwargs)
            if model_entered.is_set() and source_entered.is_set():
                pump_counts[_key] += 1
                if all(pump_counts.values()):
                    pump_again.set()
            return result

        monkeypatch.setattr(case.app, method, observed)

    case.resources.refresh = source_wait
    case.app._scheduler._runner = model_wait
    case.app._auto_tick = True
    case.clock.value = POINT.isoformat()
    # Clock-owner integration belongs to the separate Data/CONFIG6 case;
    # this fixture establishes only worker independence and fresh reads.
    source_point = POINT + timedelta(seconds=2)

    def thread_clock():
        point = source_point if current_thread().name == "aq-next-paper-source-refresh" else POINT
        return ClockReading(point, point, "CONTROLLED_WORKER_FRESH_READ")

    def controlled_observation_clock():
        reading = case.app._runtime._ledger.clock()
        return BoundedClock(reading.lower, reading.upper, reading.origin, trusted=True)

    monkeypatch.setattr(case.app._runtime._ledger, "clock", thread_clock)
    monkeypatch.setattr(case.app, "_research_observation_clock", controlled_observation_clock)
    try:
        case.app.start_scheduler()
        assert source_entered.wait(5), case.app._source_refresh_status
        assert model_threads == ["aq-next-paper-research"]
        assert source_threads == ["aq-next-paper-source-refresh"]
        assert case.app._source_refresh_status["checked_at"] == source_point.isoformat()
        assert checkpoint(case)["report"]["status"] == "RUNNING"
        for _ in range(4):
            assert case.app._queue_source_refresh_worker_wake(case.clock()) is True
        assert run_refresh(case)["status"] == "WAITING"

        def read_short_state():
            with case.app._lock:
                assert case.app._source_refresh_status["status"] == "RUNNING"
            lock_available.set()

        reader = Thread(target=read_short_state)
        reader.start()
        assert lock_available.wait(1), "source I/O retained the App lock"
        reader.join(1)
        case.app._scheduler_wake.set()
        assert pump_again.wait(3), "original fills/SAFE15 pump stalled during source/model I/O"
        assert len(case.resources.requests) == 1
    finally:
        release_source.set()
        release_model.set()
        assert case.app._source_dispatch_idle.wait(4)
        assert case.app._research_dispatch_idle.wait(4)
    assert case.client.budget_store.state("app-model@1").used_calls == 0


def test_due_backoff_uses_completion_time_caps_and_success_resets(source_app, monkeypatch):
    case = source_app
    case.app._spec = replace(case.app._spec, symbols=tuple(f"{600519 + i}.SH" for i in range(10)))
    elapsed = [0.0]
    point = POINT

    def failed(request):
        request["assert_current"]()
        elapsed[0] += 7
        return {"status": "FAILED", "reason_code": "CONTROLLED_TIMEOUT", **BOUNDARY}

    case.resources.refresh = failed
    with monkeypatch.context() as patch:
        patch.setattr(application_module, "monotonic", lambda: elapsed[0])
        for failures, delay in enumerate((60, 120, 240, 480, 960, 1800, 1800), 1):
            report = run_refresh(case, point)
            due = point + timedelta(seconds=delay + 7)
            assert report["status"] == "BACKOFF"
            assert report["consecutive_failures"] == failures
            assert report["next_run_at"] == due.isoformat()
            assert report["research_scope"]["total_symbols"] == 10
            assert report["research_scope"]["not_scanned_this_batch"] == 2
            assert run_refresh(case, due - timedelta(microseconds=1))["status"] == "WAITING"
            assert len(case.resources.requests) == failures
            assert checkpoint(case)["cursor"] == failures * 8
            point = due
        assert case.resources.requests[0]["instrument_ids"] != case.resources.requests[1]["instrument_ids"]

        def success(request):
            request["assert_current"]()
            elapsed[0] += 11
            return saved_result(case, point)

        case.resources.refresh = success
        report = run_refresh(case, point)
        assert report["status"] == "SAVED"
        assert report["consecutive_failures"] == case.app._source_refresh_failures == 0
        assert report["next_run_at"] == (point + timedelta(seconds=311)).isoformat()
    assert checkpoint(case)["report"]["snapshot_content_hash"] == report["snapshot_content_hash"]
    assert case.app._scheduler.status()["last_task_key"] is None
    assert case.app._runtime._ledger.snapshot()["orders"] == {}


@pytest.mark.parametrize("interrupted", [False, True])
def test_original_checkpoint_cold_restore_and_scope_isolation(source_app, interrupted):
    case = source_app
    run_refresh(case)
    original_spec = case.app._spec
    saved = checkpoint(case)
    if interrupted:
        saved["report"]["status"] = "RUNNING"
        case.app._scheduler.record_research_followup("SOURCE_REFRESH", original_spec.account_id, CONFIG, saved)
    case.app.close()
    case.lease.close()
    lease = ProfileLease.acquire(case.profile)
    scheduler = PaperScheduler.open(case.profile, profile_lease=lease,
                                    runner=lambda _task: pytest.fail("restore must not create a research task"))
    try:
        # Invoke the real App restore/scope methods over a cold original
        # Scheduler and Lease. No worker or in-flight state is reconstructed.
        restored = object.__new__(PaperApplication)
        restored._lock = RLock()
        restored._spec = original_spec
        restored._scheduler = scheduler
        restored._source_refresh_running = False
        restored._source_refresh_dispatch_claimed = False
        for prefix in ("_source_refresh", "_news_followup", "_limited_analysis"):
            setattr(restored, prefix + "_status", {"status": "NOT_CHECKED"})
            setattr(restored, prefix + "_due", None)
            setattr(restored, prefix + "_cursor", 0)
        restored._source_refresh_failures = 0
        restored._restore_research_followups()
        assert restored._source_refresh_due.isoformat() == saved["next_run_at"]
        assert restored._source_refresh_cursor == saved["cursor"]
        assert restored._source_refresh_failures == 1
        assert restored._source_refresh_status["restored_from_checkpoint"] is True
        assert restored._source_refresh_status["status"] == ("INTERRUPTED" if interrupted else "NOT_READY")
        if interrupted:
            assert restored._source_refresh_status["reason_code"] == "FOLLOWUP_INTERRUPTED_BEFORE_CHECKPOINT"
        assert restored._source_refresh_running is restored._source_refresh_dispatch_claimed is False

        for changed in (replace(original_spec, account_configuration_digest="b" * 64),
                        replace(original_spec, account_id="other-controlled-account")):
            restored._spec = changed
            restored._ensure_research_followup_scope()
            assert restored._source_refresh_due is None
            assert restored._source_refresh_cursor == restored._source_refresh_failures == 0
            assert restored._source_refresh_status == {"status": "NOT_CHECKED"}
            restored._spec = original_spec
            restored._ensure_research_followup_scope()
            assert restored._source_refresh_due.isoformat() == saved["next_run_at"]
        assert scheduler.status()["last_task_key"] is None
    finally:
        scheduler.close()
        lease.close()


@pytest.mark.parametrize("intervention", ["pause", "stop", "close", "emergency"])
def test_request_guard_rejects_next_source_after_intervention(source_app, intervention):
    case, entered, release = source_app, Event(), Event()
    sent, reports, errors, close_errors = [], [], [], []

    def requests(request):
        request["assert_current"]()
        sent.append("first")
        entered.set()
        assert release.wait(5)
        request["assert_current"]()
        sent.append("second")
        return {"status": "NOT_READY", **BOUNDARY}

    def collect():
        try:
            reports.append(run_refresh(case))
        except Exception as exc:
            errors.append(exc)

    def close():
        try:
            case.app.close()
        except Exception as exc:
            close_errors.append(exc)

    case.resources.refresh = requests
    worker, closer = Thread(target=collect), None
    worker.start()
    try:
        assert entered.wait(3)
        if intervention in {"pause", "stop"}:
            case.app.control("source-test-" + intervention, intervention.upper())
        elif intervention == "emergency":
            case.app._scheduler.assert_emergency_stop("source-test-emergency", "controlled emergency")
        else:
            closer = Thread(target=close)
            closer.start()
            assert case.app._source_stop.wait(2)
        release.set()
        worker.join(3)
        assert not worker.is_alive()
        assert errors == []
        assert sent == ["first"]
        assert reports[0]["status"] == "BACKOFF"
        expected = {"pause": "AUTO_RESEARCH_SUPERSEDED", "stop": "AUTO_RESEARCH_SUPERSEDED",
                    "close": "SOURCE_REFRESH_CONTEXT_CHANGED",
                    "emergency": "PAPER_EMERGENCY_STOP_ACTIVE"}
        assert reports[0]["reason_code"] == expected[intervention]
        assert reports[0]["orders_created"] == 0
    finally:
        release.set()
        worker.join(3)
        if closer is not None:
            closer.join(3)
            assert not closer.is_alive()
            assert close_errors == []


@pytest.mark.parametrize("change", ["account", "configuration"])
def test_inflight_old_scope_does_not_publish_under_new_scope(source_app, change):
    case, entered, release = source_app, Event(), Event()
    old_spec, reports = case.app._spec, []

    def source(request):
        entered.set()
        assert release.wait(4)
        request["assert_current"]()
        pytest.fail("a second source request was admitted for a changed scope")

    case.resources.refresh = source
    worker = Thread(target=lambda: reports.append(run_refresh(case)))
    worker.start()
    try:
        assert entered.wait(3)
        with case.app._lock:
            case.app._spec = replace(old_spec, **({"account_id": "other-controlled-account"}
                                                if change == "account" else {"account_configuration_digest": "b" * 64}))
        case.app._ensure_research_followup_scope()
        release.set()
        worker.join(3)
        assert not worker.is_alive()
        assert reports[0]["reason_code"] == "SOURCE_REFRESH_CONTEXT_CHANGED"
        assert case.app._source_refresh_status == {"status": "NOT_CHECKED"}
        assert case.app._source_refresh_due is None
        assert case.app._source_refresh_cursor == case.app._source_refresh_failures == 0
        assert checkpoint(case, account=old_spec.account_id)["report"]["status"] == "RUNNING"
        assert checkpoint(case, config=case.app._spec.account_configuration_digest) is None
    finally:
        release.set()
        worker.join(3)


@pytest.mark.parametrize("source_app", ["initial_disabled"], indirect=True)
def test_initial_disabled_ledger_allows_active_nonexecution_collection(source_app):
    case = source_app
    assert case.app._runtime._ledger.snapshot()["new_enabled"] is False
    assert case.app._scheduler.status()["plan_state"] == "ACTIVE"
    case.resources.refresh = lambda _request: saved_result(case)
    report = run_refresh(case)
    assert report["status"] == "SAVED"
    assert len(case.resources.requests) == 1
    assert report["model_input_authorized"] is report["trade_eligible"] is report["hold_eligible"] is False
    assert report["orders_created"] == 0
    assert case.app._runtime._ledger.snapshot()["new_enabled"] is False
    assert case.app._runtime._ledger.snapshot()["orders"] == {}
    assert case.app._scheduler.status()["last_task_key"] is None


def test_scope_restore_does_not_publish_empty_due_to_a_parallel_ensure(source_app, monkeypatch):
    case = source_app
    run_refresh(case)
    original_spec = case.app._spec
    future_due = case.app._source_refresh_due
    expected_cursor = case.app._source_refresh_cursor
    with case.app._lock:
        case.app._spec = replace(original_spec, account_configuration_digest="b" * 64)
    case.app._ensure_research_followup_scope()
    assert case.app._source_refresh_due is None
    with case.app._lock:
        case.app._spec = original_spec

    reading, release, second_started, second_done = Event(), Event(), Event(), Event()
    observations, failures = [], []
    original_read = case.app._scheduler.read_research_followup

    def blocked_read(*args, **kwargs):
        if kwargs.get("kind") == "SOURCE_REFRESH" and kwargs.get("configuration_digest") == CONFIG:
            reading.set()
            assert release.wait(4), "controlled checkpoint read was not released"
        return original_read(*args, **kwargs)

    monkeypatch.setattr(case.app._scheduler, "read_research_followup", blocked_read)

    def restore(first):
        if not first:
            second_started.set()
        try:
            case.app._ensure_research_followup_scope()
            with case.app._lock:
                observations.append((case.app._source_refresh_due, case.app._source_refresh_cursor))
        except Exception as exc:
            failures.append(exc)
        finally:
            if not first:
                second_done.set()

    first, second = Thread(target=lambda: restore(True)), Thread(target=lambda: restore(False))
    first.start()
    try:
        assert reading.wait(3)
        second.start()
        assert second_started.wait(1)
        assert not second_done.wait(0.15), "parallel ensure passed before checkpoint restore published due"
        release.set()
        first.join(3)
        second.join(3)
        assert not first.is_alive() and not second.is_alive()
        assert failures == []
        assert observations == [(future_due, expected_cursor), (future_due, expected_cursor)]
        assert case.app._source_refresh_due == future_due > POINT
    finally:
        release.set()
        first.join(3)
        if second.ident is not None:
            second.join(3)


def test_clock_preflight_failure_coalesces_wakes_until_monotonic_retry(source_app, monkeypatch):
    case, elapsed, clock_reads, writes = source_app, [100.0], [], []
    clock_called, cooldown_seen = Event(), Event()

    def untrusted_clock():
        clock_reads.append(current_thread().name)
        clock_called.set()
        return BoundedClock(POINT, POINT, "CONTROLLED_UNTRUSTED_CLOCK", trusted=False)

    def monotonic_clock():
        if (current_thread() is case.app._source_thread
                and case.app._source_preflight_retry_at > elapsed[0]):
            cooldown_seen.set()
        return elapsed[0]

    def unexpected_checkpoint(*args, **kwargs):
        writes.append((args, kwargs))
        pytest.fail("untrusted clock must not create a timestamped checkpoint")

    monkeypatch.setattr(application_module, "monotonic", monotonic_clock)
    monkeypatch.setattr(case.app, "_research_observation_clock", untrusted_clock)
    monkeypatch.setattr(case.app._scheduler, "record_research_followup", unexpected_checkpoint)
    worker = Thread(target=case.app._source_refresh_worker_loop, name="aq-next-paper-source-refresh")
    case.app._source_thread = worker
    worker.start()
    try:
        assert case.app._queue_source_refresh_worker_wake() is True
        assert clock_called.wait(3)
        assert case.app._source_dispatch_idle.wait(3)
        assert case.app._source_refresh_status["reason_code"] == "CLOCK_NOT_TRUSTED"
        assert case.app._source_refresh_status["next_run_at"] is None
        assert case.app._source_preflight_retry_at == 160.0
        elapsed[0] = 159.9
        for _ in range(5):
            assert case.app._queue_source_refresh_worker_wake(case.clock()) is True
        assert not case.app._source_wake.is_set()
        # Also inject an already queued wake: the worker has its own cooldown
        # fence, independent of the pump-side wake coalescing above.
        case.app._source_wake.set()
        assert cooldown_seen.wait(2)
        with case.app._lock:
            assert len(clock_reads) == 1
        clock_called.clear()
        elapsed[0] = 160.0
        assert case.app._queue_source_refresh_worker_wake() is True
        assert clock_called.wait(3)
        assert case.app._source_dispatch_idle.wait(3)
        assert len(clock_reads) == 2
        assert case.app._source_preflight_retry_at == 220.0
        assert case.resources.requests == writes == []
        assert checkpoint(case) is None
        assert case.app._scheduler.status()["last_task_key"] is None
    finally:
        case.app._source_stop.set()
        case.app._source_wake.set()
        worker.join(3)
        assert not worker.is_alive()


def test_saved_empty_store_is_consumed_by_next_analysis_clock_without_rewriting_cutoff(source_app, monkeypatch):
    case, inputs = source_app, []
    initial = POINT - timedelta(minutes=1)
    collected = initial + timedelta(minutes=6)
    next_analysis = collected + timedelta(minutes=1)
    assert case.store.list_model_input_candidates(limit=32)["candidates"] == []

    @contextmanager
    def dispatcher(**request):
        assert request["application"] is case.app and request["profile_lease"] is case.lease
        yield SimpleNamespace(_clients_by_digest={})

    def observe_final_input(**request):
        request["assert_current"]()
        inputs.append(json.loads(json.dumps(request["source_bundle"])))
        return {"status": "LIMITED_ANALYSIS", "run_id": f"controlled-input-{len(inputs)}",
                "state": "COMPLETED", "role_views": [], "next_research": None,
                "trade_eligible": False, "hold_eligible": False, "orders_created": 0}

    case.resources.analysis_only_dispatcher = dispatcher
    case.app._research_team_runner_factory = SimpleNamespace(record_store=None, disclosure_registry=None)
    monkeypatch.setattr(limited_analysis, "run_limited_analysis", observe_final_input)
    ledger = case.app._runtime._ledger.snapshot()
    state = {"status": "NOT_READY", "reasons": ["CONTROLLED_NO_MODEL_INPUT_RIGHTS"]}
    first = case.app._run_limited_analysis_if_due(bounded(initial), ledger, state)
    assert first["status"] == "LIMITED_ANALYSIS"
    assert all(row["status"] == "NOT_PROVIDED" for row in inputs[0]["entries"]
               if row["kind"] in {"MARKET", "FINANCIAL"})
    original_input = json.dumps(inputs[0], sort_keys=True)
    case.resources.refresh = lambda _request: saved_result(case, collected)
    report = run_refresh(case, collected)
    assert report["status"] == "SAVED"
    assert case.app._research_wake.is_set()
    assert report["knowledge_cutoff"] == collected.isoformat()

    second = case.app._run_limited_analysis_if_due(bounded(next_analysis), ledger, state)
    assert second["status"] == "LIMITED_ANALYSIS"
    assert json.dumps(inputs[0], sort_keys=True) == original_input
    assert inputs[0]["knowledge_cutoff"] == initial.isoformat()
    assert inputs[1]["knowledge_cutoff"] == next_analysis.isoformat()
    saved_rows = [row for row in inputs[1]["entries"] if row["kind"] in {"MARKET", "FINANCIAL"}]
    assert saved_rows and all(row["status"] == "NOT_QUALIFIED" for row in saved_rows)
    assert all("SNAPSHOT_MODEL_INPUT_SOURCE_REGISTRATION_REQUIRED" in row["limitations"] for row in saved_rows)
    assert all(row["value"] is None and row["model_input_authorized"] is False for row in saved_rows)
    context = case.app._limited_analysis_snapshot_context(case.resources)
    assert context["snapshot_cutoffs"][report["snapshot_content_hash"]] == collected
    assert case.client.budget_store.state("app-model@1").used_calls == 0
    assert case.app._runtime._ledger.snapshot()["orders"] == {}


@pytest.mark.parametrize("action", ["PAUSE", "STOP"])
def test_limited_analysis_rechecks_plan_after_control_before_fresh_permit(source_app, monkeypatch, action):
    import aq_next.research.limited_sources as limited_sources

    case, windows, sends, permits = source_app, [], [], []
    gate = case.app._intervention_gate
    original_window = case.app._scheduler.research_window_state
    original_automatic_run = gate.automatic_run

    def observe_window(clock):
        result = original_window(clock)
        windows.append(result["active"])
        return result

    @contextmanager
    def control_then_fresh_permit():
        # The actual ACTIVE read has already completed. Commit ordinary
        # control before acquiring a new permit, so epoch checks alone pass.
        assert windows == [True]
        prior_epoch = gate.observation_epoch()
        case.app.control("limited-before-permit-" + action.lower(), action)
        assert gate.observation_epoch() != prior_epoch
        with original_automatic_run() as permit:
            assert permit is not None
            gate.assert_permit(permit)
            permits.append(permit)
            yield permit

    @contextmanager
    def dispatcher(**_request):
        yield SimpleNamespace(_clients_by_digest={})

    def forbidden_send(kind):
        def send(**_request):
            sends.append(kind)
            raise AssertionError("paused limited analysis attempted " + kind)
        return send

    case.resources.analysis_only_dispatcher = dispatcher
    case.app._research_team_runner_factory = SimpleNamespace(record_store=None, disclosure_registry=None)
    monkeypatch.setattr(case.app._scheduler, "research_window_state", observe_window)
    monkeypatch.setattr(gate, "automatic_run", control_then_fresh_permit)
    monkeypatch.setattr(limited_sources, "collect_saved_analysis_sources", forbidden_send("source"))
    monkeypatch.setattr(limited_analysis, "run_limited_analysis", forbidden_send("model"))
    with pytest.raises(application_module.PaperApplicationError) as rejected:
        with case.app._profile_operation():
            case.app._run_limited_analysis_if_due(
                bounded(), case.app._runtime._ledger.snapshot(),
                {"status": "NOT_READY", "reasons": ["CONTROLLED_NOT_EXECUTION_QUALIFIED"]},
            )
    assert rejected.value.code == "PAPER_RESEARCH_PLAN_NOT_ACTIVE"
    assert len(permits) == 1 and sends == case.resources.requests == []
    assert case.app._scheduler.status()["plan_state"] == ("PAUSED" if action == "PAUSE" else "STOPPED")
    assert case.app._scheduler.status()["last_task_key"] is None
    assert case.app._limited_analysis_status["reason_code"] == "PAPER_RESEARCH_PLAN_NOT_ACTIVE"
    assert case.app._limited_analysis_running is False
    assert case.client.budget_store.state("app-model@1").used_calls == 0
    assert case.app._runtime._ledger.snapshot()["orders"] == {}
