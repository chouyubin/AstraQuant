"""Controlled host wiring for entitled IFIND analysis-minute acquisition."""
from datetime import datetime
from threading import Event, Lock, RLock, Thread, get_ident
from types import SimpleNamespace
import time
import pytest

from aq_next.persistence.ledger import ClockReading
from aq_next.persistence.profile_lease import ProfileLease
import aq_next.paper_runtime_resources as resources_module
import aq_next.data.analysis_snapshot_acquisition as acquisition
import aq_next.data.configured_history as history
import aq_next.persistence.profile_cut_authority as transfer


AT = datetime.fromisoformat("2026-10-30T10:30:00+08:00")


def new_resources():
    # These focused tests bypass the dataclass constructor to avoid issuing
    # any real provider or runtime capabilities.
    resources = object.__new__(resources_module.PaperRuntimeResources)
    resources._ifind_discovery_lock = RLock()
    resources._ifind_discoveries = {}
    resources._ifind_discovery_generation = 0
    return resources


class ControlledClock:
    provider_id = "CONTROLLED_CLOCK"
    calibration_generation = 7

    def __call__(self):
        return ClockReading(AT, AT, self.provider_id)

    def commit_reading(self):
        return self()

    def status(self):
        return {"trusted": True, "provider": self.provider_id}


def make_host(tmp_path, monkeypatch, *, preflight):
    lease = ProfileLease.acquire(tmp_path)
    clock = ControlledClock()
    resources = new_resources()
    store = object()
    runtime = SimpleNamespace(_snapshot_store=store)
    market = SimpleNamespace(_clock=clock, _runtime=runtime, _analysis_snapshot_lock=Lock())
    app = SimpleNamespace(_lock=RLock(), _profile_lease=lease, _runtime=runtime,
                          _runtime_qualification_resources=resources, _closed=False, _closing=False,
                          _spec=SimpleNamespace(account_id="controlled", account_configuration_digest="a" * 64,
                                                data_binding_id="IFIND"))
    resources.snapshot_store, resources.ledger_clock = store, clock
    resources.analysis_source_preflight = preflight
    resources.data_usage_capability_factory = lambda **_kwargs: object()
    resources.trusted_clock_ready = True
    resources._assert_analysis_snapshot_host = lambda **_kwargs: (runtime, market)
    monkeypatch.setattr(resources_module, "WindowsNtpClock", ControlledClock)
    monkeypatch.setattr(transfer, "assert_profile_transfer_execution_allowed", lambda **_kwargs: None)
    return resources, app, lease


def test_auto_minute_without_host_entitlement_never_calls_collector(tmp_path, monkeypatch):
    resources, app, lease = make_host(tmp_path, monkeypatch, preflight=None)
    sent = []
    monkeypatch.setattr(history, "collect_ifind_analysis_minute_observation", lambda *_a, **_k: sent.append(True))
    try:
        result = resources.refresh_analysis_snapshot(application=app, profile_lease=lease,
            instrument_ids=("CN.SH.600000",), request_id="controlled-no-rights",
            assert_current=lambda: None)
        assert result["status"] == "NOT_READY"
        assert result["reason_code"] == "IFIND_ANALYSIS_ACQUISITION_ENTITLEMENT_REQUIRED"
        assert result["model_input_authorized"] is False and result["trade_eligible"] is False
        assert sent == []
    finally:
        lease.close()


def test_auto_minute_preserves_trusted_window_and_per_security_gap(tmp_path, monkeypatch):
    resources, app, lease = make_host(tmp_path, monkeypatch, preflight=lambda _request: {"controlled": True})
    calls, settlements = [], []

    class ControlledGuard:
        def __init__(self, **kwargs):
            self.kwargs, self.pending, self.blockers = kwargs, [], set()
            self.cancelled_code, self.closed = None, False
        def current(self):
            self.kwargs["assert_current"]()
            self.kwargs["verify_source_clock"](resources.ledger_clock())
        def reading(self):
            self.current()
            return resources.ledger_clock()
        def fail_pending(self, _index, _code):
            assert _index == len(self.pending)
        def finish(self, *, success):
            settlements.append(success)
            self.closed = True

    monkeypatch.setattr(acquisition, "AnalysisSnapshotAttemptGuard", ControlledGuard)
    monkeypatch.setattr(acquisition, "build_ifind_analysis_source_preflight", lambda **_kwargs: lambda _r: {})
    monkeypatch.setattr(history.DataSourceSettings, "revision", lambda _self, _provider: {
        "source_revision_status": "TRACKED", "source_revision": "dsr_" + "b" * 32,
    })
    monkeypatch.setattr(history, "read_saved_ifind_security_query", lambda *_a, **_k: {
        "status": "NOT_READY", "reason_code": "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND",
        "discovery_state": "EXHAUSTED", "next_cursor": None,
        "limitations": ["IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED"],
    })
    def collect(symbol, **kwargs):
        assert lease._active_operations.get(get_ident(), 0) == 0
        assert kwargs["attempt_guard"].kwargs["owner"] is not None
        calls.append((symbol, kwargs["start"], kwargs["end"]))
        return {"observation": {"symbol": symbol, "observation_id": "mrd_" + "a" * 32,
                                "content_digest": "a" * 64}}
    monkeypatch.setattr(history, "collect_ifind_analysis_minute_observation", collect)
    try:
        result = resources.refresh_analysis_snapshot(application=app, profile_lease=lease,
            instrument_ids=("CN.SH.600000", "CN.BJ.920001"), request_id="controlled-selected",
            assert_current=lambda: None, assert_wait_current=lambda: None)
        assert result["status"] == "SAVED" and result["source_kind"] == "IFIND_MINUTE_OBSERVATION"
        assert calls == [("600000.SH", "2026-10-30T09:30:00+08:00", "2026-10-30T10:30:00+08:00")]
        assert result["observations"] == [{"instrument_id": "CN.SH.600000", "observation_id": "mrd_" + "a" * 32,
                                            "content_digest": "a" * 64}]
        assert result["missing"] == [{"instrument_id": "CN.BJ.920001", "code": "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND"}]
        assert "IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED" in result["limitations"]
        assert result["model_input_authorized"] is False and result["trade_eligible"] is False
        assert settlements == [True]
    finally:
        lease.close()


def test_runtime_uses_original_guard_source_and_data_meter(automatic_case, monkeypatch):
    import requests
    from test_ifind_selected_minute_observation import MINUTE_RAW
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAttemptGuard
    from test_ifind_analysis_minute_acquisition import AT as SOURCE_AT
    from datetime import timedelta

    case = automatic_case
    lease = case.lease
    snapshot = case.guard.store
    runtime = case.guard.runtime
    market = case.guard.owner

    class SourceClock(ControlledClock):
        def __call__(self):
            return ClockReading(SOURCE_AT, SOURCE_AT + timedelta(milliseconds=500), self.provider_id)

    clock = SourceClock()
    market._clock, market._analysis_snapshot_lock = clock, Lock()
    resources = new_resources()
    resources.snapshot_store, resources.ledger_clock = snapshot, clock
    resources.analysis_source_preflight = lambda _request: {
        "provider_id": "IFIND", "entitlement": "CONTROLLED_TEST_ONLY", "configuration_digest": "a" * 64,
    }
    resources.data_usage_capability_factory = case.guard.capability_factory
    resources.trusted_clock_ready = True
    resources._assert_analysis_snapshot_host = lambda **_kwargs: (runtime, market)
    app = SimpleNamespace(_lock=RLock(), _profile_lease=lease, _runtime=runtime,
                          _runtime_qualification_resources=resources, _closed=False, _closing=False,
                          _spec=SimpleNamespace(account_id="controlled", account_configuration_digest="a" * 64,
                                                data_binding_id="IFIND"))
    monkeypatch.setattr(resources_module, "WindowsNtpClock", SourceClock)
    monkeypatch.setattr(transfer, "assert_profile_transfer_execution_allowed", lambda **_kwargs: None)
    original_init = AnalysisSnapshotAttemptGuard.__init__
    def capture_guard(self, **kwargs):
        original_init(self, **kwargs)
        case.guard = self
    monkeypatch.setattr(AnalysisSnapshotAttemptGuard, "__init__", capture_guard)
    OriginalSession = requests.Session
    class ControlledSession(OriginalSession):
        def post(self, url, **kwargs):
            return self.wire("MINUTE_OBSERVATION", MINUTE_RAW.replace(b"920001.BJ", b"600000.SH"), kwargs)
    monkeypatch.setattr(requests, "Session", ControlledSession)

    result = resources.refresh_analysis_snapshot(application=app, profile_lease=lease,
        instrument_ids=("CN.SH.600000",), request_id="controlled-full-ifind-source",
        assert_current=lambda: None, assert_wait_current=lambda: None)
    assert result["status"] == "SAVED", result
    assert result["source_kind"] == "IFIND_MINUTE_OBSERVATION"
    assert result["knowledge_cutoff"] == (SOURCE_AT + timedelta(milliseconds=500)).isoformat()
    assert case.wires == ["MINUTE_OBSERVATION"]
    assert len(case.guard.pending) == 1 and case.guard.pending[0]["settled"] is True
    assert result["observations"][0]["instrument_id"] == "CN.SH.600000"
    assert result["model_input_authorized"] is False and result["trade_eligible"] is False


def test_runtime_bj_rechecks_cold_selected_query_with_original_data_guard(automatic_case, monkeypatch):
    from datetime import timedelta
    from aq_next.data.analysis_snapshot_acquisition import AnalysisSnapshotAttemptGuard
    from test_ifind_analysis_minute_acquisition import AT as SOURCE_AT, acquire

    case = automatic_case
    # A prior explicitly supplied query produces the original dual-response
    # observation under a separate, settled source attempt.
    prior = acquire(case)
    assert prior["observation"]["symbol"] == "920001.BJ"
    case.guard.finish(success=True)
    case.wires.clear()
    case.requests.clear()
    lease, runtime, market = case.lease, case.guard.runtime, case.guard.owner
    snapshot = case.guard.store

    class SourceClock(ControlledClock):
        def __call__(self):
            lower = SOURCE_AT + timedelta(seconds=2)
            return ClockReading(lower, lower + timedelta(milliseconds=500), self.provider_id)

    clock = SourceClock()
    market._clock, market._analysis_snapshot_lock = clock, Lock()
    resources = new_resources()
    resources.snapshot_store, resources.ledger_clock = snapshot, clock
    resources.analysis_source_preflight = lambda _request: {
        "provider_id": "IFIND", "entitlement": "CONTROLLED_TEST_ONLY", "configuration_digest": "a" * 64,
    }
    resources.data_usage_capability_factory = case.guard.capability_factory
    resources.trusted_clock_ready = True
    resources._assert_analysis_snapshot_host = lambda **_kwargs: (runtime, market)
    app = SimpleNamespace(_lock=RLock(), _profile_lease=lease, _runtime=runtime,
                          _runtime_qualification_resources=resources, _closed=False, _closing=False,
                          _spec=SimpleNamespace(account_id="controlled", account_configuration_digest="a" * 64,
                                                data_binding_id="IFIND"))
    monkeypatch.setattr(resources_module, "WindowsNtpClock", SourceClock)
    monkeypatch.setattr(transfer, "assert_profile_transfer_execution_allowed", lambda **_kwargs: None)
    original_init = AnalysisSnapshotAttemptGuard.__init__
    def capture_guard(self, **kwargs):
        original_init(self, **kwargs)
        case.guard = self
    monkeypatch.setattr(AnalysisSnapshotAttemptGuard, "__init__", capture_guard)

    result = resources.refresh_analysis_snapshot(application=app, profile_lease=lease,
        instrument_ids=("CN.BJ.920001",), request_id="controlled-bj-cold-query",
        assert_current=lambda: None, assert_wait_current=lambda: None)
    assert result["status"] == "SAVED", result
    assert case.wires == ["ENTITY_LOOKUP", "MINUTE_OBSERVATION"]
    assert len(case.guard.pending) == 2 and all(item["settled"] for item in case.guard.pending)
    assert result["observations"][0]["instrument_id"] == "CN.BJ.920001"
    assert "IFIND_BJ_SELECTION_DISCOVERY_BOUNDED" in result["limitations"]
    assert result["model_input_authorized"] is False and result["trade_eligible"] is False


def test_bj_local_discovery_resumes_fixed_scope_and_cancel_closes_cursor(tmp_path, monkeypatch):
    resources, app, lease = make_host(tmp_path, monkeypatch, preflight=lambda _request: {})
    cursor = "isq_" + "a" * 32 + "_" + "b" * 32
    calls, closed, collected = [], [], []

    class Guard:
        def __init__(self, **kwargs):
            self.kwargs, self.pending, self.blockers = kwargs, [], set()
            self.cancelled_code, self.closed = None, False
        def current(self):
            self.kwargs["assert_current"]()
        def reading(self):
            return resources.ledger_clock()
        def fail_pending(self, _index, _code):
            pass
        def finish(self, *, success):
            self.closed = True

    monkeypatch.setattr(acquisition, "AnalysisSnapshotAttemptGuard", Guard)
    monkeypatch.setattr(acquisition, "build_ifind_analysis_source_preflight", lambda **_kwargs: lambda _r: {})
    monkeypatch.setattr(history.DataSourceSettings, "revision", lambda _self, _provider: {
        "source_revision_status": "TRACKED", "source_revision": "dsr_" + "b" * 32,
    })
    def read_saved(_symbol, **kwargs):
        calls.append(kwargs)
        if kwargs["cursor"] is None:
            return {"status": "NOT_READY", "discovery_state": "IN_PROGRESS", "next_cursor": cursor,
                    "cursor_idle_timeout_seconds": 86400,
                    "limitations": ["IFIND_SAVED_SECURITY_QUERY_NOT_FOUND",
                                    "IFIND_SAVED_SECURITY_DISCOVERY_TRUNCATED"]}
        return {"status": "FOUND", "discovery_state": "FOUND", "next_cursor": None,
                "requires_entity_recheck": True,
                "selection": {"symbol": "920001.BJ", "source_revision": "dsr_" + "b" * 32,
                              "query": "selected name"}}
    monkeypatch.setattr(history, "read_saved_ifind_security_query", read_saved)
    monkeypatch.setattr(history, "close_saved_ifind_security_discovery",
                        lambda **kwargs: (closed.append(kwargs) or {"closed": 1, "pending": 0}))
    def collect(symbol, **kwargs):
        collected.append((symbol, kwargs["security_query"]))
        return {"observation": {"symbol": symbol, "observation_id": "mrd_" + "a" * 32,
                                "content_digest": "a" * 64}}
    monkeypatch.setattr(history, "collect_ifind_analysis_minute_observation", collect)
    try:
        args = dict(application=app, profile_lease=lease, instrument_ids=("CN.BJ.920001",),
                    assert_current=lambda: None, assert_wait_current=lambda: None)
        first = resources.refresh_analysis_snapshot(request_id="first", **args)
        assert first["reason_code"] == "IFIND_SAVED_SECURITY_DISCOVERY_IN_PROGRESS"
        assert "IFIND_SAVED_SECURITY_QUERY_NOT_FOUND" not in first["limitations"]
        assert not collected
        second = resources.refresh_analysis_snapshot(request_id="second", **args)
        assert second["status"] == "SAVED" and collected == [("920001.BJ", "selected name")]
        assert calls[1]["cursor"] == cursor
        assert calls[0]["knowledge_cutoff"] == calls[1]["knowledge_cutoff"]
        assert calls[0]["not_before"] == calls[1]["not_before"]
        resources.refresh_analysis_snapshot(request_id="third", **args)
        resources._cancel_saved_ifind_discoveries()
        assert closed == [{"profile_lease": lease, "cursor": cursor}]
        assert not resources._ifind_discoveries
    finally:
        lease.close()


def test_bj_discovery_close_pending_preserves_token_for_retry(monkeypatch):
    resources = new_resources()
    cursor = "isq_" + "a" * 32 + "_" + "b" * 32
    item = {"lease": object(), "cursor": cursor}
    key = (("owner", "config"), "920001.BJ")
    resources._ifind_discoveries[key] = item
    outcomes = iter([{"closed": 0, "pending": 1}, {"closed": 1, "pending": 0}])
    monkeypatch.setattr(history, "close_saved_ifind_security_discovery", lambda **_kwargs: next(outcomes))
    with pytest.raises(resources_module.PaperRuntimeResourceError,
                       match="IFIND_SAVED_SECURITY_DISCOVERY_CLOSE_FAILED"):
        resources._cancel_saved_ifind_discoveries()
    assert resources._ifind_discoveries[key] is item
    resources._cancel_saved_ifind_discoveries()
    assert resources._ifind_discoveries == {}


def test_pending_bj_hints_are_account_lease_bound_and_never_wait_for_discovery_lock(tmp_path):
    one, two = tmp_path / "one", tmp_path / "two"
    one.mkdir(); two.mkdir()
    resources = new_resources()
    with ProfileLease.acquire(one) as lease, ProfileLease.acquire(two) as other:
        scope = ("owner", "a" * 64)
        def item(owner, expires):
            return {"lease": owner, "lifecycle": owner.observe_lifecycle(), "expires": expires}
        now = time.monotonic()
        resources._ifind_discoveries = {
            (scope, "920001.BJ"): item(lease, now + 60),
            (scope, "920002.BJ"): item(other, now + 60),
            (scope, "920003.BJ"): item(lease, now - 1),
            (("other", "a" * 64), "920004.BJ"): item(lease, now + 60),
        }
        arguments = dict(profile_lease=lease, account_id="owner", configuration_digest="a" * 64)
        assert resources.pending_ifind_discovery_instruments(**arguments) == ("CN.BJ.920001",)
        assert resources.pending_ifind_discovery_instruments(**{**arguments, "account_id": "other"}) == ("CN.BJ.920004",)
        entered, release = Event(), Event()
        def hold_lock():
            with resources._ifind_discovery_lock:
                entered.set()
                release.wait(2)
        worker = Thread(target=hold_lock)
        worker.start()
        try:
            assert entered.wait(1)
            assert resources.pending_ifind_discovery_instruments(**arguments) == ()
        finally:
            release.set()
            worker.join(timeout=2)


from test_data_source_revision import revision_store  # noqa: E402,F401
from test_ifind_analysis_minute_acquisition import automatic_case  # noqa: E402,F401
