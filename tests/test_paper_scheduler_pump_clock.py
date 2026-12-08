"""Clock/pump component contract only: no assembled App, data, or model fixtures."""
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import os
from queue import Empty, Queue
import socket
import subprocess
from threading import Event, RLock, current_thread
from time import monotonic
from types import SimpleNamespace
from urllib import request as urlrequest

import pytest


_BASE = datetime(2026, 11, 4, 8, 30, tzinfo=timezone.utc)
_OFFSET_SAMPLE = b"08:30:00, +0.125s\n"
_PUMP_NAME = "aq-next-paper-scheduler"


@pytest.fixture
def in_process_clock(monkeypatch):
    """Only the expected W32 sample is simulated, before any owner exists."""
    blocked = []

    def deny(name):
        def reject(*_args, **_kwargs):
            blocked.append(name)
            raise AssertionError(f"Unexpected external or retry operation: {name}")
        return reject

    for name in ("create_connection", "getaddrinfo", "gethostbyname", "gethostbyname_ex"):
        monkeypatch.setattr(socket, name, deny(f"socket.{name}"))
    for name in ("__init__", "connect", "connect_ex", "sendto"):
        monkeypatch.setattr(socket.socket, name, deny(f"socket.socket.{name}"))
    monkeypatch.setattr(urlrequest, "urlopen", deny("urllib.urlopen"))
    monkeypatch.setattr(urlrequest, "urlretrieve", deny("urllib.urlretrieve"))
    monkeypatch.setattr(urlrequest.OpenerDirector, "open", deny("urllib.OpenerDirector.open"))
    for name in ("Popen", "run", "call", "check_call", "check_output"):
        monkeypatch.setattr(subprocess, name, deny(f"subprocess.{name}"))
    for name in ("system", "popen", "posix_spawn", "posix_spawnp"):
        if hasattr(os, name):
            monkeypatch.setattr(os, name, deny(f"os.{name}"))

    from aq_next import paper_runtime_resources as resources

    def make(*outcomes):
        case = SimpleNamespace(elapsed=0.0, probes=[])
        remaining = iter(outcomes)

        def take_sample(command, **options):
            if tuple(command) != (
                "w32tm", "/stripchart", "/computer:ntp.aliyun.com", "/dataonly", "/samples:1",
            ) or options != dict(
                stdin=subprocess.DEVNULL, capture_output=True, text=False,
                timeout=5, check=False, shell=False,
            ):
                deny("unexpected W32 probe")()
            try:
                outcome = next(remaining)
            except StopIteration:
                deny("extra W32 probe")()
            case.probes.append((current_thread().name, case.elapsed))
            if isinstance(outcome, OSError):
                raise outcome
            return subprocess.CompletedProcess(command, 0, stdout=outcome, stderr=b"")

        class ControlledUtc(datetime):
            @classmethod
            def now(cls, tz=None):
                assert tz is timezone.utc
                return _BASE + timedelta(seconds=case.elapsed)

        monkeypatch.setattr(resources, "os", SimpleNamespace(name="nt"))
        monkeypatch.setattr(resources, "datetime", ControlledUtc)
        monkeypatch.setattr(resources, "time", SimpleNamespace(
            monotonic=lambda: case.elapsed, sleep=deny("clock retry sleep"),
        ))
        # Do not restore an executable subprocess path to the Clock. Its
        # original parser/refresh/lease code sees only these in-memory bytes.
        monkeypatch.setattr(resources, "subprocess", SimpleNamespace(
            run=take_sample, DEVNULL=subprocess.DEVNULL, TimeoutExpired=subprocess.TimeoutExpired,
        ))
        case.owner = resources.WindowsNtpClock()
        return case

    yield resources, make
    assert blocked == []


@contextmanager
def _original_pump(case):
    from aq_next.paper_application import PaperApplication

    app = PaperApplication.__new__(PaperApplication)
    app._lock = RLock()
    app._auto_tick = True
    app._closed = app._closing = app._close_in_progress = False
    app._scheduler_error = None
    app._risk_components = app._natural_observation_day = None
    app._runtime = SimpleNamespace(_ledger=SimpleNamespace(
        clock=case.owner, snapshot=lambda: {"new_enabled": False},
    ))
    app._spec = SimpleNamespace(
        trusted_clock_ready=True, account_configuration_schema=None,
        schedule=SimpleNamespace(max_clock_uncertainty_seconds=1),
    )
    app._active_research_dispatches = 0
    for name in ("scheduler", "research", "source"):
        setattr(app, f"_{name}_thread", None)
        setattr(app, f"_{name}_stop", Event())
        setattr(app, f"_{name}_wake", Event())
    app._research_dispatch_idle = Event()
    app._research_dispatch_idle.set()
    scheduler_closed = Event()
    app._scheduler = SimpleNamespace(team_recovery_status=dict, close=scheduler_closed.set)
    app._resource_closers = ()
    app._next_closer = 0
    app._release_registry = lambda: None

    # Nearby work is inert; none of these stubs calls the Clock. The actual
    # start/loop/iteration, synchronous pump tick, and close all run unchanged.
    app._research_worker_loop = app._research_stop.wait
    app._source_refresh_worker_loop = app._source_stop.wait
    app._host_recovery_pending = lambda: False
    app._ensure_host_recovery_current = app._prepare_host_recovery = lambda: {"validated": True}
    app._queue_source_refresh_worker_wake = lambda _reading: False
    app._record_natural_observation_due = lambda _reading: None
    app._record_natural_observation_process_end = lambda: None

    passes = Queue()
    effects = []
    elapsed = None

    def settle(*, allow_external):
        nonlocal elapsed
        elapsed = case.elapsed
        effects.append(("risk", allow_external))

    def observed_clock(reading):
        PaperApplication._observe_natural_observation_clock_status(app, reading)
        effects.append(("clock", reading))

    def observed_tick(reading):
        value = PaperApplication.tick(app, reading)
        effects.append(("tick", reading, value["status"]))
        return value

    def record_error(error):
        PaperApplication._record_scheduler_error(app, error)
        passes.put(SimpleNamespace(
            thread=current_thread(), elapsed=elapsed, effects=tuple(effects),
            clock=app.activity_status()["clock"], error=error, probes=tuple(case.probes),
        ))
        effects.clear()

    app._process_pending_fills = lambda *, receipt_first_only=False: effects.append(("fills", receipt_first_only))
    app._risk_settlement_tick = settle
    app._risk_next_day_recheck = lambda: effects.append(("next_day",))
    app._observe_natural_observation_clock_status = observed_clock
    app._safe15_observe_due = lambda reading: effects.append(("safe15", reading))
    app.tick = observed_tick
    app._record_scheduler_error = record_error

    def next_pass(age):
        # Advance only the simulated clock inputs. No test heartbeat posts a
        # wake or calls the Clock; the loop's original Event wait does both
        # startup and subsequent one-second passes.
        case.elapsed = age
        deadline = monotonic() + 5.0
        while (remaining := deadline - monotonic()) > 0:
            try:
                result = passes.get(timeout=remaining)
            except Empty:
                break
            if result.elapsed == age:
                assert result.thread is app._scheduler_thread
                assert result.thread.name == _PUMP_NAME
                return result
        pytest.fail(f"No original scheduler pump pass at synthetic time {age!r}")

    try:
        app.start_scheduler()
        yield next_pass
    finally:
        app.close()
    assert app._closed and scheduler_closed.is_set()
    assert app._scheduler_iteration_active == 0
    for name in ("scheduler", "research", "source"):
        assert not getattr(app, f"_{name}_thread").is_alive()


def _assert_original_tick(pump_pass, clock, at):
    from aq_next.paper_scheduler import BoundedClock

    effects = pump_pass.effects
    assert effects[:3] == (("fills", False), ("risk", True), ("next_day",))
    assert [step[0] for step in effects[3:]] == ["clock", "safe15", "tick"]
    raw, tick = effects[3][1], effects[5][1]
    assert effects[4][1] is raw
    assert type(tick) is BoundedClock
    assert tick.lower == raw.lower == _BASE + timedelta(seconds=at, milliseconds=125)
    assert tick.upper == raw.upper == tick.lower + timedelta(seconds=1)
    assert tick.origin == raw.origin == clock.provider_id
    assert tick.trusted is True and effects[5][2] == "PAUSED"
    assert pump_pass.error is None
    assert pump_pass.clock["trusted"] is True


def test_original_pump_renews_at_45_seconds_without_changing_the_early_path(in_process_clock):
    _, make = in_process_clock
    case = make(_OFFSET_SAMPLE, _OFFSET_SAMPLE)
    initial = case.owner.calibration_generation
    startup_sample = (current_thread().name, 0.0)
    with _original_pump(case) as next_pass:
        _assert_original_tick(next_pass(0.0), case.owner, 0.0)
        early = next_pass(44.999)
        _assert_original_tick(early, case.owner, 44.999)
        assert early.clock["sample_age_seconds"] == 44.999
        assert early.clock["max_sample_age_seconds"] == 60.0
        assert early.clock["calibration_generation"] == initial
        assert early.probes == (startup_sample,)

        renewed = next_pass(45.0)
        _assert_original_tick(renewed, case.owner, 45.0)
        assert renewed.clock["sample_age_seconds"] == 0.0
        assert renewed.clock["max_sample_age_seconds"] == 60.0
        assert renewed.clock["calibration_generation"] == initial + 1
        assert renewed.probes == (startup_sample, (_PUMP_NAME, 45.0))


def test_original_pump_reports_early_refresh_failure_and_waits_for_retry(in_process_clock):
    resources, make = in_process_clock
    case = make(_OFFSET_SAMPLE, OSError("controlled sample failure"), _OFFSET_SAMPLE)
    initial = case.owner.calibration_generation
    with _original_pump(case) as next_pass:
        _assert_original_tick(next_pass(0.0), case.owner, 0.0)
        for age in (45.0, 49.999):
            failed = next_pass(age)
            assert failed.effects == (("fills", False), ("risk", True), ("next_day",), ("safe15", None))
            assert failed.error == "PAPER_TRUSTED_CLOCK_STALE"
            assert failed.clock == {
                "trusted": False, "provider": case.owner.provider_id,
                "code": "PAPER_TRUSTED_CLOCK_REFRESH_FAILED", "sample_age_seconds": age,
                "max_sample_age_seconds": 60.0, "calibration_generation": initial,
                "last_refresh_failure_classification": "PAPER_TRUSTED_CLOCK_REFRESH_FAILED",
                "last_refresh_failure_age_seconds": round(age - 45.0, 3),
                "last_refresh_cause_code": "PAPER_TRUSTED_CLOCK_NOT_READY",
                "last_refresh_probe_failure": resources.CLOCK_INITIALIZATION_PROBE_OS_ERROR,
            }
            assert failed.probes == ((current_thread().name, 0.0), (_PUMP_NAME, 45.0))

        retried = next_pass(50.0)
        _assert_original_tick(retried, case.owner, 50.0)
        assert "last_refresh_failure_classification" not in retried.clock
        assert retried.clock["calibration_generation"] == initial + 1
        assert retried.probes[-1] == (_PUMP_NAME, 50.0)


def test_original_status_first_router_renews_only_while_the_sample_is_reachable(in_process_clock):
    from aq_next.research.team_router import TeamRoleRouterError, TrustedTeamRoleRouter

    resources, make = in_process_clock
    case = make(_OFFSET_SAMPLE, _OFFSET_SAMPLE)
    owner = case.owner
    initial = owner.calibration_generation
    # This isolated check needs no Team clients, request records, or dispatch.
    router = TrustedTeamRoleRouter.__new__(TrustedTeamRoleRouter)
    router._clock = owner
    router._clock_reading_lock = RLock()
    router._last_clock_bounds = None
    router._clock_ready = resources._trusted_clock_ready_reader(owner, trusted_clock_ready=True)
    router._binding = {"created_at": _BASE.isoformat(), "expires_at": (_BASE + timedelta(minutes=5)).isoformat()}

    case.elapsed = 45.0
    assert router._clock_ready() is True
    assert owner.calibration_generation == initial and len(case.probes) == 1
    assert router._check_clock(require_unexpired=True).origin == owner.provider_id
    assert owner.calibration_generation == initial + 1 and len(case.probes) == 2

    case.elapsed = 105.0  # 60s since the last sample, with no pump call.
    stale = owner.status()
    assert stale["trusted"] is False
    assert stale["sample_age_seconds"] == stale["max_sample_age_seconds"] == 60.0
    assert stale["code"] == "PAPER_TRUSTED_CLOCK_STALE"
    assert stale["last_refresh_failure_classification"] is None
    assert router._clock_ready() is False
    with pytest.raises(TeamRoleRouterError, match="^TRUSTED_CLOCK_NOT_READY$") as rejected:
        router._check_clock(require_unexpired=True)
    assert rejected.value.__cause__ is None
    with pytest.raises(resources.PaperRuntimeResourceError) as commit:
        owner.commit_reading()
    assert commit.value.code == "PAPER_TRUSTED_CLOCK_STALE"
    assert owner.calibration_generation == initial + 1 and len(case.probes) == 2
