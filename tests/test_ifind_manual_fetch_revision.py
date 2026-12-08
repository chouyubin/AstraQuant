import pytest

from test_data_source_revision import revision_store, save_source
from test_ifind_minute_observation_storage import observation
from aq_next.data import configured_history as configured
from aq_next.data import source_settings
from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.minute_replay_imports import MinuteReplayImportStore


def payload(interval, expected=None):
    value = {"provider_id": "IFIND", "symbol": "600000.SH", "adjust": "raw",
             "start": "2026-10-30", "end": "2026-10-30"}
    if interval == "1m":
        value.update(interval="1m", start="2026-10-30T09:30:00+08:00", end="2026-10-30T15:00:00+08:00")
    if expected is not None: value["expected_source_revision"] = expected
    return value


def call(settings, lease, request, factory):
    return configured.configured_history_fetch(request, profile_root=settings.root, profile_lease=lease,
                                               adapter_factory=factory)


def adapter_result(interval):
    if interval == "1m":
        source, raw, rows = observation()
        return {"source": source, "rows": rows, "missing": [], "_source_response_bytes": raw}
    return {"source": {"provider_id": "IFIND", "status": "AVAILABLE"},
            "rows": [{"date": "2026-10-30", "provider_id": "IFIND", "symbol": "600000.SH",
                      "fetched_at": "2026-10-30T08:00:00Z", "open": 10, "high": 11, "low": 9,
                      "close": 10.5, "volume": None, "amount": None}], "missing": []}


@pytest.mark.parametrize("interval", ["1d", "1m"])
def test_manual_fetch_expected_revision_rejects_old_binding_before_adapter(revision_store, interval):
    settings, _, lease = revision_store
    old = save_source(settings)["source_revision"]
    save_source(settings, "controlled-replacement")
    def forbidden(*args): pytest.fail("adapter must not be created")
    with pytest.raises(configured.ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        call(settings, lease, payload(interval, old), forbidden)


@pytest.mark.parametrize("interval", ["1d", "1m"])
def test_manual_fetch_rotation_during_provider_read_rejects_before_any_store(revision_store, monkeypatch, interval):
    settings, _, lease = revision_store
    old = save_source(settings)["source_revision"]
    second = DataSourceSettings(settings.root, profile_lease=lease)
    class Adapter:
        def fetch(self, *args, **kwargs):
            assert not lease._active_operations
            save_source(second, "controlled-during-read")
            return adapter_result(interval)
        fetch_daily = fetch
        fetch_minutes = fetch
    def no_store(*args, **kwargs): pytest.fail("rotated request must not reach persistence")
    monkeypatch.setattr(MinuteReplayImportStore, "store_ifind_price_observation", no_store)
    monkeypatch.setattr(configured, "BacktestHistoryCache", no_store)
    with pytest.raises(configured.ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        call(settings, lease, payload(interval, old), lambda *args: Adapter())
    assert not list(settings.root.rglob("*.sqlite3"))
    assert not (settings.root / "minute-replay-datasets").exists()


@pytest.mark.parametrize("interval", ["1d", "1m"])
def test_manual_fetch_stable_binding_returns_exact_revision_with_guarded_local_store(revision_store, monkeypatch, interval):
    settings, _, lease = revision_store
    revision = save_source(settings)["source_revision"]
    class Adapter:
        def fetch(self, *args, **kwargs):
            assert not lease._active_operations and not source_settings._LOCK._is_owned()
            return adapter_result(interval)
        fetch_daily = fetch
        fetch_minutes = fetch
    original = MinuteReplayImportStore.store_ifind_price_observation
    writes = []
    def store_under_guard(self, *args):
        assert lease._active_operations and source_settings._LOCK._is_owned()
        writes.append(True)
        return original(self, *args)
    monkeypatch.setattr(MinuteReplayImportStore, "store_ifind_price_observation", store_under_guard)
    result = call(settings, lease, payload(interval, revision), lambda *args: Adapter())
    assert result["source"]["source_revision"] == revision and result["source"]["source_revision_status"] == "TRACKED"
    assert result["rows"] and not result["execution_authority"]
    assert writes == ([True] if interval == "1m" else [])
    assert result["cache_status"] == ("STORED_PRICE_ONLY" if interval == "1m" else "NOT_STORED")
    assert not lease._active_operations and not source_settings._LOCK._is_owned()


def test_revision_payload_extension_does_not_change_other_provider_contract(revision_store):
    settings, _, lease = revision_store
    value = payload("1d", "dsr_" + "0" * 32)
    value["provider_id"] = "TUSHARE"
    with pytest.raises(configured.ConfiguredHistoryError, match="CONFIGURED_HISTORY_REQUEST_INVALID"):
        call(settings, lease, value, lambda *args: pytest.fail("wrong provider request"))


def test_local_commit_enters_original_path_gate_before_source_lock(revision_store, monkeypatch):
    from contextlib import contextmanager
    from threading import local
    settings, _, lease = revision_store
    revision = save_source(settings)["source_revision"]
    original_scope = lease.store_path_scope
    original_lock = source_settings._LOCK
    state = local()
    observations = []

    @contextmanager
    def path_scope(path, **kwargs):
        with original_scope(path, **kwargs):
            is_source = path == settings._profile_store_target
            if is_source: state.source_depth = getattr(state, "source_depth", 0) + 1
            try:
                yield
            finally:
                if is_source: state.source_depth -= 1

    class OrderedLock:
        def __enter__(self):
            assert lease._active_operations or lease._commit_operations
            assert getattr(state, "source_depth", 0), "source lock must follow the original path gate"
            observations.append(True)
            return original_lock.__enter__()
        def __exit__(self, *args): return original_lock.__exit__(*args)

    monkeypatch.setattr(lease, "store_path_scope", path_scope)
    monkeypatch.setattr(source_settings, "_LOCK", OrderedLock())
    class Adapter:
        def fetch_minutes(self, *args, **kwargs):
            assert not lease._active_operations and not original_lock._is_owned()
            return adapter_result("1m")
    result = call(settings, lease, payload("1m", revision), lambda *args: Adapter())
    assert result["cache_status"] == "STORED_PRICE_ONLY" and observations
    assert not lease._active_operations and not original_lock._is_owned()
