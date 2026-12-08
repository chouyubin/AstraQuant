from datetime import datetime, timezone
import hashlib
import json

import pytest

from aq_next.data.ifind_history import IfindHistoryAdapter, _HttpReply
from aq_next.data.minute_replay_imports import MinuteReplayImportError, MinuteReplayImportStore, validate_minute_replay_dataset
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError
from aq_next.persistence.profile_lease import ProfileLease


def observation():
    body = {"errorcode": 0, "tables": [{"thscode": "600000.SH", "time": ["2026-10-30 09:31:00"],
            "table": {"open": ["10"], "high": ["11"], "low": ["9"], "close": ["10.5"]}}]}
    raw = json.dumps(body).encode()
    class Transport:
        def post(self, *args, **kwargs):
            return _HttpReply(200, body, raw)
    adapter = IfindHistoryAdapter({"provider_id": "IFIND", "auth_mode": "access_token"},
        {"access_token": "controlled-not-real-token"}, transport=Transport(),
        clock=lambda: datetime(2026, 10, 30, 8, tzinfo=timezone.utc))
    result = adapter.fetch_minutes("600000.SH", "2026-10-30T09:30:00+08:00", "2026-10-30T15:00:00+08:00")
    rows = [{**row, **{key: float(row[key]) for key in ("open", "high", "low", "close")}}
            for row in result["rows"]]
    return result["source"], result["_source_response_bytes"], rows


def test_price_observation_cold_read_stays_out_of_executable_dataset(tmp_path, monkeypatch):
    source, raw, rows = observation()
    lease = ProfileLease.acquire(tmp_path)
    try:
        store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
        saved = store.store_ifind_price_observation(source, raw, rows)
        assert saved == store.store_ifind_price_observation(source, raw, rows)
        assert len(list(store.root.glob("mrd_*"))) == 1
        assert store.list_datasets() == []
        with pytest.raises(MinuteReplayImportError, match="PRICE_ONLY_NOT_EXECUTABLE"):
            store.resolve(saved["observation_id"])
    finally:
        lease.close()
    lease = ProfileLease.acquire(tmp_path)
    try:
        from aq_next.data.source_settings import DataSourceSettings
        monkeypatch.setattr(DataSourceSettings, "__init__", lambda *a, **kw: pytest.fail("cold read must not load configuration"))
        def forbidden(*a, **kw): pytest.fail("cold read must not fetch source")
        payload = {"provider_id": "IFIND", "interval": "1m", "operation": "read", "observation_id": saved["observation_id"]}
        cold = configured_history_fetch(payload, profile_root=tmp_path, profile_lease=lease, adapter_factory=forbidden)
        assert cold["rows"] == rows
        assert cold["cache_status"] == "STORED_PRICE_ONLY" and cold["cache"]["written"] == 0
        assert not cold["paper_data_eligible"] and not cold["model_input_authorized"]
        assert cold["rights_status"] == "UNKNOWN" and cold["source_authenticity"] == "UNVERIFIED"
        listed = configured_history_fetch({"provider_id": "IFIND", "interval": "1m", "operation": "list"},
                                         profile_root=tmp_path, profile_lease=lease)
        assert listed["observations"] == [saved]
        directory = tmp_path / "minute-replay-datasets" / saved["observation_id"]
        manifest = (directory / "dataset.json").read_bytes()
        validated = validate_minute_replay_dataset(saved["dataset_id"], manifest, lambda name: (directory / name).read_bytes())
        assert set(validated["required_files"]) == {"dataset.json", "source-response.json"}
        assert validated["facts"]["evidence_class"] == "IFIND_MINUTE_PRICE_ONLY"
        assert validated["facts"]["model_input_authorized"] is False
    finally:
        lease.close()


@pytest.mark.parametrize("corruption", ["response", "manifest_scope", "manifest_rights"])
def test_cold_corruption_is_rejected(tmp_path, isolated_profile_lease_factory, corruption):
    lease = isolated_profile_lease_factory(tmp_path)
    store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
    source, raw, rows = observation()
    saved = store.store_ifind_price_observation(source, raw, rows)
    directory = store.root / saved["dataset_id"]
    if corruption == "response":
        (directory / "source-response.json").write_bytes(raw.replace(b'10.5', b'10.4'))
    else:
        manifest = json.loads((directory / "dataset.json").read_bytes())
        manifest["symbol" if corruption == "manifest_scope" else "rights_status"] = "000001.SZ" if corruption == "manifest_scope" else "GRANTED"
        (directory / "dataset.json").write_text(json.dumps(manifest), encoding="utf-8")
    with pytest.raises(MinuteReplayImportError, match="INTEGRITY_INVALID"):
        store.read_price_observation(saved["dataset_id"])
    with pytest.raises(MinuteReplayImportError, match="INTEGRITY_INVALID"):
        validate_minute_replay_dataset(saved["dataset_id"], (directory / "dataset.json").read_bytes(),
                                      lambda name: (directory / name).read_bytes())


@pytest.mark.parametrize("change", ["rows", "sensitive", "contract"])
def test_mismatched_or_sensitive_source_is_not_persisted(tmp_path, isolated_profile_lease_factory, change):
    store = MinuteReplayImportStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    source, raw, rows = observation()
    if change == "rows": rows[0]["close"] = 10.4
    if change == "contract": source["endpoint"] = "/real_time_quotation"
    if change == "sensitive":
        body = json.loads(raw)
        body["access_token"] = "must-not-persist"
        raw = json.dumps(body).encode()
        source["response_evidence"]["sha256"] = hashlib.sha256(raw).hexdigest()
    with pytest.raises(MinuteReplayImportError, match="PRICE_SOURCE_INVALID"):
        store.store_ifind_price_observation(source, raw, rows)
    assert not store.root.exists()


def test_failed_publication_preserves_prior_record_and_no_partial_object(tmp_path, isolated_profile_lease_factory, monkeypatch):
    store = MinuteReplayImportStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    source, raw, rows = observation()
    saved = store.store_ifind_price_observation(source, raw, rows)
    source["fetched_at"] = "2026-10-30T09:00:00+00:00"
    rows[0]["fetched_at"] = source["fetched_at"]
    original = store._write_new_file
    def fail_manifest(path, value):
        if path.name == "dataset.json": raise OSError("controlled-write-failure")
        original(path, value)
    monkeypatch.setattr(store, "_write_new_file", fail_manifest)
    with pytest.raises(MinuteReplayImportError, match="STORE_UNAVAILABLE"):
        store.store_ifind_price_observation(source, raw, rows)
    assert sorted(item.name for item in store.root.iterdir()) == [saved["dataset_id"]]
    assert store.read_price_observation(saved["dataset_id"])["rows"][0]["close"] == 10.5


def test_foreign_profile_cannot_read_observation(tmp_path, isolated_profile_lease_factory):
    own, other = tmp_path / "own", tmp_path / "other"
    own.mkdir(); other.mkdir()
    lease = isolated_profile_lease_factory(own)
    with pytest.raises(ConfiguredHistoryError, match="PROFILE_LEASE_MISMATCH"):
        configured_history_fetch({"provider_id": "IFIND", "interval": "1m", "operation": "list"},
                                 profile_root=other, profile_lease=lease)


def test_old_replay_and_price_only_objects_coexist(tmp_path, isolated_profile_lease_factory):
    store = MinuteReplayImportStore(tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path))
    source, raw, rows = observation()
    saved = store.store_ifind_price_observation(source, raw, rows)
    payload = {"label": "controlled replay", "entries": [{
        "csv_text": "time,open,high,low,close,volume\n2026-10-30 09:30:00,10,11,9,10.5,100\n",
        "source_id": "USER_CONTROLLED_REPLAY", "symbol": "600519", "exchange": "SSE",
        "trade_date": "2026-10-30", "timezone_name": "Asia/Shanghai", "timestamp_basis": "START",
        "volume_unit": "SHARE", "fields": {"timestamp": "time", **{f: f for f in ("open", "high", "low", "close", "volume")}}}]}
    legacy = store.import_dataset(payload)
    assert store.list_datasets() == [legacy]
    assert store.list_price_observations() == [saved]
    assert store.resolve(legacy["dataset_id"]).dataset.inputs[0].bars
    directory = store.root / legacy["dataset_id"]
    closure = validate_minute_replay_dataset(legacy["dataset_id"], (directory / "dataset.json").read_bytes(),
                                           lambda name: (directory / name).read_bytes())
    assert "source-response.json" not in closure["required_files"]


@pytest.mark.parametrize("failure", ["no_raw_bytes", "write_failed"])
def test_fetch_keeps_prices_but_does_not_claim_failed_storage(tmp_path, isolated_profile_lease_factory, monkeypatch, failure):
    import aq_next.data.configured_history as configured
    source, raw, rows = observation()
    response = {"source": source, "rows": rows, "missing": []}
    if failure != "no_raw_bytes": response["_source_response_bytes"] = raw
    class Adapter:
        def fetch_minutes(self, *args, **kwargs): return response
    monkeypatch.setattr(configured, "_load_binding", lambda *args: ({}, {}))
    def fail(*args, **kwargs): raise MinuteReplayImportError("MINUTE_REPLAY_STORE_UNAVAILABLE")
    monkeypatch.setattr(MinuteReplayImportStore, "store_ifind_price_observation", fail)
    result = configured._configured_ifind_minutes(
        {"symbol": "600000.SH", "start": source["requested_start"], "end": source["requested_end"], "adjust": "raw"},
        settings=None, profile_root=tmp_path, profile_lease=isolated_profile_lease_factory(tmp_path),
        adapter_factory=lambda *args: Adapter())
    assert result["rows"] == rows and result["cache_status"] == "NOT_STORED"
    assert "price_observation" not in result
    assert result["cache_reason_code"] == ("IFIND_MINUTE_RESPONSE_EVIDENCE_UNAVAILABLE" if failure == "no_raw_bytes"
                                            else "MINUTE_REPLAY_STORE_UNAVAILABLE")
    assert not result["paper_data_eligible"]


def test_direct_cold_action_holds_read_operation_and_rejects_closed_lease(tmp_path, monkeypatch):
    import threading
    lease = ProfileLease.acquire(tmp_path)
    try:
        store = MinuteReplayImportStore(tmp_path, profile_lease=lease)
        source, raw, rows = observation()
        saved = store.store_ifind_price_observation(source, raw, rows)
        original = MinuteReplayImportStore.read_price_observation
        held = []
        def read_with_scope(self, observation_id):
            assert lease._active_operations.get(threading.get_ident(), 0) > 0
            held.append(True)
            return original(self, observation_id)
        monkeypatch.setattr(MinuteReplayImportStore, "read_price_observation", read_with_scope)
        assert not lease._active_operations
        common = {"provider_id": "IFIND", "interval": "1m"}
        configured_history_fetch({**common, "operation": "read", "observation_id": saved["observation_id"]},
                                 profile_root=tmp_path, profile_lease=lease)
        configured_history_fetch({**common, "operation": "list"}, profile_root=tmp_path, profile_lease=lease)
        assert held == [True, True] and not lease._active_operations
        lease.close()
        with pytest.raises(ConfiguredHistoryError) as denied:
            configured_history_fetch({**common, "operation": "list"}, profile_root=tmp_path, profile_lease=lease)
        assert denied.value.code.startswith("PROFILE_LEASE_")
        assert held == [True, True]
    finally:
        lease.close()
