import json
import re
from datetime import datetime

import pytest

from aq_next.data.source_settings import DataSourceSettings
from aq_next.data.configured_history import ConfiguredHistoryError, read_ifind_chart_history
from aq_next.data.ifind_history import _RequestsTransport, _HttpReply
from aq_next.market_terminal import MarketTerminal
from aq_next.providers.secret_store import ProtectedSecretStore


@pytest.fixture
def revision_store(tmp_path, monkeypatch, isolated_profile_lease_factory):
    records = {}
    def save(store, value):
        records[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-protected-envelope")
    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: records[str(store.path)])
    lease = isolated_profile_lease_factory(tmp_path)
    return DataSourceSettings(tmp_path, profile_lease=lease), records, lease


def save_source(store, token="controlled-revision-token"):
    return store.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "",
                       "credentials": {"access_token": token}})


def test_saved_revision_rotates_on_same_flags_cross_instance_and_survives_reopen(revision_store, request):
    store, records, lease = revision_store
    first = save_source(store)
    second_window = DataSourceSettings(store.root, profile_lease=lease)
    second = save_source(second_window, "controlled-other-token")
    assert first["credential_configured"] == second["credential_configured"] == {"access_token": True}
    assert first["source_revision"] != second["source_revision"]
    assert re.fullmatch(r"dsr_[a-f0-9]{32}", second["source_revision"])
    assert store.revision("IFIND") == {"source_revision": second["source_revision"], "source_revision_status": "TRACKED"}
    lease.close()
    from aq_next.persistence.profile_lease import ProfileLease
    reopened_lease = ProfileLease.acquire(store.root)
    request.addfinalizer(reopened_lease.close)
    reopened = DataSourceSettings(store.root, profile_lease=reopened_lease)
    assert reopened.revision("IFIND")["source_revision"] == second["source_revision"]
    binding = reopened.protected_history_binding("IFIND")
    assert binding["config"]["source_revision"] == second["source_revision"]
    assert "controlled-" not in json.dumps(reopened.list())
    third = save_source(reopened, "controlled-other-token")
    assert third["source_revision"] != second["source_revision"]


def test_legacy_and_unsaved_revision_remain_explicit_without_read_migration(revision_store):
    store, records, _ = revision_store
    assert store.revision("LOCAL_REPLAY") == {"source_revision": None, "source_revision_status": "UNSAVED"}
    assert store.revision("IFIND") == {"source_revision": None, "source_revision_status": "EXTERNAL_ENV_UNTRACKED"}
    save_source(store)
    key = str(store.secret_store.path)
    saved = json.loads(records[key])
    saved["connections"]["IFIND"]["config"].pop("source_revision")
    records[key] = json.dumps(saved)
    original = records[key]
    assert store.revision("IFIND") == {"source_revision": None, "source_revision_status": "LEGACY_UNTRACKED"}
    binding = store.protected_history_binding("IFIND")
    assert binding["config"]["source_revision_status"] == "LEGACY_UNTRACKED"
    assert records[key] == original
    assert save_source(store)["source_revision_status"] == "TRACKED"


def test_external_env_is_never_presented_as_tracked_even_after_save(revision_store, monkeypatch):
    store, _, _ = revision_store
    monkeypatch.setenv("AQN_REVISION_TEST_ENV", "controlled-env-first")
    public = store.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "AQN_REVISION_TEST_ENV"})
    assert public["source_revision"] is None and public["source_revision_status"] == "EXTERNAL_ENV_UNTRACKED"
    monkeypatch.setenv("AQN_REVISION_TEST_ENV", "controlled-env-second")
    assert store.revision("IFIND") == {"source_revision": None, "source_revision_status": "EXTERNAL_ENV_UNTRACKED"}
    assert store.protected_history_binding("IFIND")["config"]["source_revision"] is None
    public = store.save({"provider_id": "IFIND", "credentials": {"access_token": "controlled-stored"}})
    assert public["source_revision_status"] == "TRACKED"
    cleared = store.save({"provider_id": "IFIND", "clear_credentials": True})
    assert cleared["source_revision_status"] == "EXTERNAL_ENV_UNTRACKED" and cleared["source_revision"] is None


def test_failed_save_and_untrusted_revision_do_not_replace_old_identity(revision_store, monkeypatch):
    store, records, _ = revision_store
    first = save_source(store)
    before = dict(records)
    def fail(*args, **kwargs): raise OSError("controlled write failure")
    monkeypatch.setattr(ProtectedSecretStore, "save", fail)
    with pytest.raises(OSError): save_source(store, "controlled-new")
    assert records == before and store.revision("IFIND")["source_revision"] == first["source_revision"]
    with pytest.raises(ValueError, match="DATA_SOURCE_REQUEST_INVALID"):
        store.save({"provider_id": "IFIND", "source_revision": first["source_revision"]})
    key = str(store.secret_store.path)
    raw = json.loads(records[key]); raw["connections"]["IFIND"]["config"]["source_revision"] = "bad-controlled-value"
    records[key] = json.dumps(raw)
    assert store.revision("IFIND") == {"source_revision": None, "source_revision_status": "STORAGE_INVALID"}
    public = next(row for row in store.list() if row["provider_id"] == "IFIND")
    assert public["source_revision"] is None and public["source_revision_status"] == "STORAGE_INVALID"
    assert "bad-controlled-value" not in json.dumps(public)


@pytest.mark.parametrize("interval,start,end", [("1m", "2026-10-30T09:30:00+08:00", "2026-10-30T14:00:00+08:00"),
                                              ("1d", "2026-10-01", "2026-10-30")])
def test_expected_revision_is_checked_at_actual_binding_before_factory(revision_store, interval, start, end):
    store, _, lease = revision_store
    old = save_source(store)["source_revision"]
    save_source(store, "controlled-replacement")
    def forbidden(*args): pytest.fail("network factory must not be constructed")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        read_ifind_chart_history("600000.SH", interval=interval, start=start, end=end,
            profile_root=store.root, profile_lease=lease, adapter_factory=forbidden, expected_source_revision=old)


def test_response_keeps_actual_dispatched_revision_when_another_window_saves_midflight(revision_store, monkeypatch):
    store, _, lease = revision_store
    first = save_source(store)["source_revision"]
    second_window = DataSourceSettings(store.root, profile_lease=lease)
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert kwargs["headers"]["access_token"] == "controlled-revision-token"
        save_source(second_window, "controlled-during-fetch")
        raw = {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:00:00"],
               "table": {"open": [10], "high": [11], "low": [9], "close": [10.5]}}]}
        return _HttpReply(200, raw, json.dumps(raw).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    terminal = MarketTerminal(wall_clock=lambda: datetime.fromisoformat("2026-10-30T14:00:00+08:00"))
    def reader(symbol, **kwargs):
        return read_ifind_chart_history(symbol, **kwargs, profile_root=store.root, profile_lease=lease,
                                       expected_source_revision=first)
    result = terminal.read("600000.SH", interval="1m", provider_id="IFIND", ifind_history_reader=reader)
    assert result["data"]["source_revision"] == first and result["data"]["source_revision_status"] == "TRACKED"
    assert store.revision("IFIND")["source_revision"] != first
    assert "source_revision" not in result["source"] and not terminal.cached_marks()


@pytest.mark.parametrize("mode", ["legacy", "env"])
def test_untracked_configuration_keeps_explicit_manual_read_without_claiming_revision(revision_store, monkeypatch, mode):
    store, records, lease = revision_store
    if mode == "legacy":
        save_source(store)
        key = str(store.secret_store.path)
        raw = json.loads(records[key]); raw["connections"]["IFIND"]["config"].pop("source_revision")
        records[key] = json.dumps(raw)
        expected_status = "LEGACY_UNTRACKED"
    else:
        monkeypatch.setenv("AQN_REVISION_MANUAL_ENV", "controlled-env-manual")
        store.save({"provider_id": "IFIND", "auth_mode": "access_token", "auth_env": "AQN_REVISION_MANUAL_ENV"})
        expected_status = "EXTERNAL_ENV_UNTRACKED"
    calls = []
    def post(_self, url, **kwargs):
        calls.append(url)
        raw = {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 14:00:00"],
               "table": {"open": [10], "high": [11], "low": [9], "close": [10.5]}}]}
        return _HttpReply(200, raw, json.dumps(raw).encode())
    monkeypatch.setattr(_RequestsTransport, "post", post)
    request = dict(interval="1m", start="2026-10-30T09:30:00+08:00", end="2026-10-30T14:00:00+08:00",
                   profile_root=store.root, profile_lease=lease)
    result = read_ifind_chart_history("600000.SH", **request)
    assert result["rows"] and result["source"]["source_revision"] is None
    assert result["source"]["source_revision_status"] == expected_status
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        read_ifind_chart_history("600000.SH", **request, expected_source_revision="dsr_" + "0" * 32)
    assert len(calls) == 1
