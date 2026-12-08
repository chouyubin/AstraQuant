"""Original daily binder/source loop on in-memory owners and real Events."""
from collections import Counter
from contextlib import contextmanager
from datetime import timedelta
from hashlib import sha256
from queue import Queue
from threading import Event, RLock, Thread, current_thread
from time import monotonic
from types import SimpleNamespace

import pytest

from aq_next import paper_runtime_resources as resources_module
from aq_next.data.paper_market_data import ObservedPaperMarketData
from aq_next.paper_application import PaperApplication, PaperApplicationError, _ScheduledResearchRunner
from aq_next.paper_runtime_resources import PaperRuntimeResourceError, PaperRuntimeResources, WindowsNtpClock
from aq_next.persistence.ledger import canonical
from aq_next.persistence.profile_lease import ProfileLeaseError


_CONFIG7 = "AQN-PAPER-ACCOUNT-CONFIG/7"
_CONFIG6 = "AQN-PAPER-ACCOUNT-CONFIG/6"
_LATCH_WAIT = 4


class _ObservedWake(Event):
    def __init__(self, on_set):
        super().__init__()
        self.requests = []
        self.waits = Queue()
        self.on_set = on_set

    def wait(self, timeout=None):
        self.waits.put(True)
        return super().wait(timeout)

    def set(self):
        self.requests.append(self.on_set())
        return super().set()

    def parked(self):
        assert self.waits.get(timeout=_LATCH_WAIT) is True


@pytest.fixture
def case(monkeypatch):
    calls = Counter()

    def sample(self, *, attempts):
        calls["in_process_sample"] += 1
        assert attempts == self._MAX_PROBE_ATTEMPTS
        return 0.0

    monkeypatch.setattr(resources_module, "os", SimpleNamespace(name="nt"))
    monkeypatch.setattr(WindowsNtpClock, "_probe_offset", sample)
    clock = WindowsNtpClock()
    app = PaperApplication.__new__(PaperApplication)
    app._lock = RLock()
    app._closed = app._closing = app._close_research_quiesced = False
    app._source_stop = Event()
    app._source_thread = None
    app._source_dispatch_idle = Event()
    app._source_dispatch_idle.set()
    app._source_preflight_retry_at = 0.0
    app._source_refresh_running = app._source_refresh_dispatch_claimed = False
    app._source_refresh_due = None
    app._source_refresh_status = {"status": "NOT_CHECKED"}
    app._runtime_qualification_resources = None
    app._event_resolver = app._research_team_runner_factory = None
    app._resource_close_cursor = object()
    config_digest = "1" * 64
    account_id = "CONTROLLED-SOURCE-STARTUP"
    app._account_configuration_digest = config_digest
    policy = SimpleNamespace(manifest=lambda: {"policy_id": "controlled"})
    app._spec = SimpleNamespace(account_configuration_schema=_CONFIG7, account_id=account_id,
                                account_configuration_digest=config_digest, policy=policy,
                                execution_bundle_json="controlled bundle", trusted_clock_ready=False,
                                schedule=SimpleNamespace(max_clock_uncertainty_seconds=1))
    app._profile_lease = SimpleNamespace(assert_owner=lambda: calls.update(["assert_lease"]))
    snapshot_store = SimpleNamespace(_profile_lease=app._profile_lease)
    runtime = SimpleNamespace(_snapshot_store=snapshot_store, _budget_client=object(),
                              _ledger=SimpleNamespace(clock=clock), _valuation_resolver=None)
    app._runtime = runtime

    market = ObservedPaperMarketData.__new__(ObservedPaperMarketData)
    market._runtime = None
    market._clock = clock
    market._phase_evidence_registry = None
    resolver = market.snapshot
    research_clock = object()
    runner = _ScheduledResearchRunner(runtime, app._spec, research_clock, resolver)
    app._scheduler = SimpleNamespace(_runner=runner)

    # Exact resource and market types for the original binder; its stored
    # binding receipt and resource-owner registration are inert, in-memory
    # seams here. The binder validates all original identities and calls the
    # original market.bind_runtime and its original runner-fence assignment.
    resources = PaperRuntimeResources.__new__(PaperRuntimeResources)
    resources.snapshot_store = snapshot_store
    resources.budget_client = runtime._budget_client
    resources.ledger_clock = clock
    resources.research_clock = research_clock
    resources.snapshot_resolver = resolver
    resources._close_cursor = app._resource_close_cursor
    resources.personal_research_policy_assert_current = lambda: {}
    binding = {"schema": _CONFIG7, "account_id": account_id, "configuration_digest": config_digest,
               "execution_bundle_canonical_json": app._spec.execution_bundle_json,
               "phase_execution_binding_canonical_json": None,
               "policy_digest": sha256(canonical(policy.manifest()).encode()).hexdigest()}
    resources.runtime_qualification_binding = lambda: dict(binding)
    harness = SimpleNamespace(app=app, calls=calls, clock=clock, resources=resources, runner=runner, market=market,
                              binding=binding, fail_registration=False, worker_refusal=None, handoffs=[])

    @contextmanager
    def profile_operation():
        if current_thread() is app._source_thread:
            calls["source_profile_admission"] += 1
            assert app._source_refresh_dispatch_claimed and not app._source_dispatch_idle.is_set()
            if harness.worker_refusal:
                raise harness.worker_refusal
        yield

    def register(application):
        calls["register_resource_owner"] += 1
        assert application is app and app._runtime_qualification_resources is resources
        assert market._runtime is runtime
        if harness.fail_registration:
            raise PaperRuntimeResourceError("CONTROLLED_BIND_FAILURE")

    def graph_at_wake():
        check = runner._runtime_qualification_check
        return (app._runtime_qualification_resources is resources, market._runtime is runtime,
                getattr(check, "__self__", None) is app,
                getattr(check, "__func__", None) is PaperApplication._assert_runtime_qualified)

    observe = app._research_observation_clock

    def clock_observation():
        calls["source_clock"] += 1
        return observe()

    def inert_handoff(clock):
        harness.handoffs.append((clock, graph_at_wake()))

    resources.bind_qualification_application = register
    app._host_recovery_pending = lambda: False
    app._profile_operation = profile_operation
    app._research_observation_clock = clock_observation
    app._run_source_refresh_if_due = inert_handoff
    app._source_wake = _ObservedWake(graph_at_wake)
    return harness


@contextmanager
def _worker(case):
    app = case.app
    failures = []

    def run():
        try:
            app._source_refresh_worker_loop()
        except BaseException as exc:
            failures.append(exc)
            app._source_wake.waits.put(False)

    source = Thread(target=run, name="controlled-source-startup-worker", daemon=True)
    app._source_thread = source
    source.start()
    try:
        app._source_wake.parked()
        yield
    finally:
        app._source_stop.set()
        app._source_wake.set()
        source.join(_LATCH_WAIT)
        assert not source.is_alive() and not failures


def _wake_and_wait(app):
    app._source_wake.set()
    app._source_wake.parked()
    assert app._source_dispatch_idle.is_set() and not app._source_refresh_dispatch_claimed


def test_prebind_wake_has_no_clock_or_retry_then_original_bind_wakes_existing_worker(case):
    app = case.app
    assert case.clock.status()["trusted"] is True
    with _worker(case):
        sole_worker = app._source_thread
        _wake_and_wait(app)
        assert case.calls["source_clock"] == case.calls["source_profile_admission"] == 0
        assert app._source_preflight_retry_at == 0.0 and app._source_refresh_status == {"status": "NOT_CHECKED"}
        assert app._source_wake.requests == [(False, False, False, False)] and not case.handoffs

        app._bind_runtime_qualification_owner(case.resources)
        app._source_wake.parked()
        assert app._source_thread is sole_worker
        assert app._source_wake.requests == [(False, False, False, False), (True, True, True, True)]
        assert case.calls == Counter(in_process_sample=1, assert_lease=1, register_resource_owner=1,
                                     source_profile_admission=1, source_clock=1)
        clock, graph = case.handoffs[0]
        assert len(case.handoffs) == 1 and all(graph) and clock.origin == case.clock.provider_id
        clock.validated(app._spec.schedule.max_clock_uncertainty_seconds)
        assert app._source_preflight_retry_at == 0.0 and app._source_dispatch_idle.is_set()

        app._bind_runtime_qualification_owner(case.resources)
        assert len(app._source_wake.requests) == 2  # same-owner replay is not an extra startup wake


@pytest.mark.parametrize("mode,code,reads", [
    ("different_bound_clock", "CLOCK_NOT_TRUSTED", 1),
    ("bound_clock_realigning", "PAPER_TRUSTED_CLOCK_REALIGNING", 1),
    ("bound_profile_retired", "PROFILE_ROOT_RETIRED", 0),
    ("unbound_config6", "CLOCK_NOT_TRUSTED", 1),
])
def test_other_clock_or_profile_refusals_keep_original_backoff(case, mode, code, reads):
    app, clock = case.app, case.clock
    if mode == "unbound_config6":
        app._spec.account_configuration_schema = _CONFIG6
    else:
        app._runtime_qualification_resources = case.resources
    if mode == "different_bound_clock":
        case.resources.ledger_clock = object()
        assert clock.status()["trusted"] is True
    elif mode == "bound_clock_realigning":
        # Fix only the synthetic sample in an in-flight realignment; preserve
        # the original __call__/status/clock gates and worker's actual timer.
        clock._monotonic = lambda: clock._sampled_at_monotonic
        clock._alignment_floor = clock._sampled_at_utc + timedelta(microseconds=20)
        assert clock.status()["code"] == code
    elif mode == "bound_profile_retired":
        case.worker_refusal = ProfileLeaseError(code, "controlled retired bound admission")

    with _worker(case):
        before = monotonic()
        _wake_and_wait(app)
        assert app._source_refresh_status["status"] == "NOT_READY"
        assert app._source_refresh_status["reason_code"] == code
        assert before + 60 <= app._source_preflight_retry_at <= monotonic() + 60
        assert not case.handoffs and case.calls["source_clock"] == reads
        assert case.calls["source_profile_admission"] == 1
        prior_report = dict(app._source_refresh_status)
        _wake_and_wait(app)
        assert app._source_refresh_status == prior_report and case.calls["source_profile_admission"] == 1


def test_pre_config6_unbound_worker_still_runs_its_existing_preflight(case):
    app = case.app
    app._spec.account_configuration_schema = "AQN-PAPER-ACCOUNT-CONFIG/4"
    app._spec.trusted_clock_ready = True
    with _worker(case):
        _wake_and_wait(app)
        assert case.calls["source_clock"] == case.calls["source_profile_admission"] == 1
        assert len(case.handoffs) == 1 and case.handoffs[0][0].trusted
        assert app._source_preflight_retry_at == 0.0


@pytest.mark.parametrize("failure,expected", [
    ("closed", "PAPER_APPLICATION_CLOSED"),
    ("closing", "PAPER_APPLICATION_CLOSED"),
    ("bad_graph", "PAPER_RUNTIME_QUALIFICATION_OWNER_MISMATCH"),
    ("registration", "CONTROLLED_BIND_FAILURE"),
])
def test_failed_or_closed_binding_has_no_worker_wake(case, failure, expected):
    app = case.app
    with _worker(case):
        if failure == "closed":
            app._closed = True
        elif failure == "closing":
            app._closing = True
        elif failure == "bad_graph":
            case.binding["configuration_digest"] = "foreign binding"
        else:
            case.fail_registration = True
        with pytest.raises((PaperApplicationError, PaperRuntimeResourceError), match=expected):
            app._bind_runtime_qualification_owner(case.resources)
        assert app._runtime_qualification_resources is case.market._runtime is None
        assert case.runner._runtime_qualification_check is None and not app._source_wake.requests
        assert case.calls["source_clock"] == 0 and not case.handoffs


def test_maintenance_binding_does_not_start_worker_or_queue_a_wake(case):
    app = case.app
    assert app._source_thread is None
    app._bind_runtime_qualification_owner(case.resources)
    assert app._runtime_qualification_resources is case.resources and app._source_thread is None
    assert case.runner._runtime_qualification_check.__func__ is PaperApplication._assert_runtime_qualified
    assert not app._source_wake.requests and not case.handoffs


def test_successful_bind_does_not_override_existing_source_backoff(case):
    app = case.app
    backoff = monotonic() + 60
    app._source_preflight_retry_at = backoff
    with _worker(case):
        app._bind_runtime_qualification_owner(case.resources)
        assert app._runtime_qualification_resources is case.resources
        assert app._source_preflight_retry_at == backoff and not app._source_wake.requests
        assert case.calls["source_clock"] == 0 and not case.handoffs
