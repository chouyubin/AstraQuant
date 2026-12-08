"""Original source worker through IFIND guarded collection and cold receipt."""
from dataclasses import replace
from datetime import datetime, timedelta
from threading import Event, Lock, RLock, Thread, get_ident
from types import SimpleNamespace

from aq_next.data.source_settings import DataSourceSettings
from aq_next.paper_scheduler import BoundedClock
from aq_next.persistence.ledger import ClockReading
from aq_next.providers.budgeted import BudgetStore
from aq_next.providers.data import DataUsageCapability
from aq_next.providers.secret_store import ProtectedSecretStore
import aq_next.paper_runtime_resources as resources_module
import aq_next.persistence.profile_cut_authority as transfer
from test_data_source_revision import save_source
from test_ifind_selected_minute_observation import MINUTE_RAW
from test_paper_source_refresh_worker import source_app


POINT = datetime.fromisoformat("2026-10-31T11:00:00+08:00")


def test_original_worker_collects_entitled_ifind_and_records_cold_receipt(source_app, monkeypatch):
    import requests
    case, lease, app = source_app, source_app.lease, source_app.app
    protected, wire = {}, Event()
    def save(store, value):
        protected[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-envelope")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: protected[str(store.path)])
    settings = DataSourceSettings(lease.profile_root, profile_lease=lease)
    save_source(settings)

    class ControlledClock:
        provider_id, calibration_generation = "CONTROLLED_SOURCE_CLOCK", 7
        def __call__(self):
            return ClockReading(POINT, POINT + timedelta(milliseconds=500), self.provider_id)
        def commit_reading(self):
            return self()
        def status(self):
            return {"trusted": True, "provider": self.provider_id}

    class Reply:
        status_code = 200
        def __enter__(self): return self
        def __exit__(self, *_args): return False
        def iter_content(self, chunk_size):
            yield MINUTE_RAW.replace(b"920001.BJ", b"600000.SH")

    class Session:
        def __enter__(self): return self
        def __exit__(self, *_args): return False
        def post(self, url, **kwargs):
            assert url.endswith("/high_frequency")
            assert lease._active_operations.get(get_ident(), 0) == 0
            assert lease._commit_operations.get(get_ident(), 0) == 0
            wire.set()
            return Reply()
        def get(self, *_args, **_kwargs):
            raise AssertionError("no entity lookup is needed for this SH selection")

    monkeypatch.setattr(requests, "Session", Session)
    monkeypatch.setattr(resources_module, "WindowsNtpClock", ControlledClock)
    monkeypatch.setattr(transfer, "assert_profile_transfer_execution_allowed", lambda **_kwargs: None)
    clock = ControlledClock()
    runtime, store = app._runtime, case.store
    market = SimpleNamespace(_runtime=runtime, _clock=clock, _analysis_snapshot_lock=Lock())
    resources = object.__new__(resources_module.PaperRuntimeResources)
    resources.snapshot_store, resources.ledger_clock = store, clock
    resources.analysis_source_preflight = lambda _request: {
        "provider_id": "IFIND", "entitlement": "CONTROLLED_TEST_ONLY", "configuration_digest": "a" * 64,
    }
    budget = BudgetStore(lease.profile_root / "model-budget.sqlite3", profile_lease=lease)
    resources.data_usage_capability_factory = lambda *, source_config, max_input_bytes: (
        DataUsageCapability.after_entitlement_preflight(store=budget, grant_id="controlled-ifind-source-worker",
            grant_version=1, account_id="controlled-account", source_config=source_config,
            max_input_bytes=max_input_bytes))
    resources.trusted_clock_ready = True
    resources._assert_analysis_snapshot_host = lambda **_kwargs: (runtime, market)
    app._runtime_qualification_resources = resources
    app._spec = replace(app._spec, data_binding_id="IFIND", symbols=("600000.SH",))
    app._scheduler._runner = lambda _task: {"status": "SKIPPED", "skip_reason": "CONTROLLED_NO_MODEL"}
    app._auto_tick = True
    case.clock.value = POINT.isoformat()
    monkeypatch.setattr(runtime._ledger, "clock", lambda: ClockReading(POINT, POINT, "CONTROLLED_SOURCE_WORKER"))
    monkeypatch.setattr(app, "_research_observation_clock",
                        lambda: BoundedClock(POINT, POINT, "CONTROLLED_SOURCE_WORKER", trusted=True))
    app._research_wake.clear()
    # Exercise the original worker alone here; separate controlled coverage
    # checks the concurrent financial pump. Avoid unrelated scheduler startup
    # contention while testing this source/receipt connection.
    worker = Thread(target=app._source_refresh_worker_loop, name="aq-next-paper-source-refresh", daemon=True)
    app._source_thread = worker
    worker.start()
    app._source_wake.set()
    try:
        assert wire.wait(10), app._source_refresh_status
        assert app._source_dispatch_idle.wait(8)
        report = app._source_refresh_status
        assert report["status"] == "SAVED", report
        assert report["source_kind"] == "IFIND_MINUTE_OBSERVATION"
        assert report["observations"][0]["instrument_id"] == "CN.SH.600000"
        assert report["model_input_authorized"] is False and report["trade_eligible"] is False
        assert "snapshot_content_hash" not in report
    finally:
        app._source_stop.set()
        app._source_wake.set()
        worker.join(timeout=5)
        assert not worker.is_alive()
        app._runtime_qualification_resources = case.resources
