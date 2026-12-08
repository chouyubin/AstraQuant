import json
from datetime import datetime
from dataclasses import replace
from types import SimpleNamespace

import pytest

from test_data_source_revision import revision_store, save_source
from aq_next.data.ifind_history import _RequestsTransport, _HttpReply
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError
from aq_next.data.minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError, validate_minute_replay_dataset
from aq_next.data.snapshot_model_input import (SnapshotModelInputRegistry, SnapshotModelInputSourceRegistration,
    MinuteObservationModelInputRightsEvidence, SnapshotModelInputError)
from aq_next.data.snapshots import SnapshotStore
from aq_next.paper_runtime_resources import PaperRuntimeResources
from aq_next.paper_application import PaperApplication
from aq_next.data.source_settings import DataSourceSettings

START, END = "2026-10-31T09:30:00+08:00", "2026-10-31T10:30:00+08:00"
FIELDS = ("open", "high", "low", "close", "volume_raw", "amount_raw")


def collect(case, monkeypatch, *, rotate=False):
    settings, _, lease = case
    revision = save_source(settings)["source_revision"]
    calls = []
    raw = b'{"errorcode":0,"tables":[{"thscode":"600000.SH","time":["2026-10-31 10:30:00"],"table":{"open":[10.000],"high":[11],"low":[9],"close":[10.5],"volume":[9007199254740993.1000],"amount":[null]}}]}'
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert kwargs["json_body"]["indicators"] == "open,high,low,close,volume,amount"
        assert kwargs["json_body"]["codes"] == "600000.SH"
        calls.append(url)
        if rotate: save_source(DataSourceSettings(settings.root, profile_lease=lease), "changed-controlled")
        return _HttpReply(200, None, raw)
    monkeypatch.setattr(_RequestsTransport, "post", post)
    result = configured_history_fetch({"provider_id":"IFIND", "operation":"minute_observation",
        "symbol":"600000.SH", "start":START, "end":END, "expected_source_revision":revision},
        profile_root=settings.root, profile_lease=lease)
    return result, raw, calls


def registry(case, verifier=None):
    settings, _, lease = case
    store = SnapshotStore(settings.root / "imports", profile_lease=lease)
    registrations = () if verifier is None else (SnapshotModelInputSourceRegistration("controlled-ifind", "IFIND", verifier),)
    owner = SnapshotModelInputRegistry(snapshot_store=store, profile_lease=lease, registrations=registrations)
    resources = object.__new__(PaperRuntimeResources)
    resources.snapshot_store, resources.snapshot_model_input_registry = store, owner
    app = object.__new__(PaperApplication)
    app._profile_lease, app._runtime_qualification_resources = lease, resources
    app._runtime = SimpleNamespace(_snapshot_store=store, profile_lease=lease)
    app._spec = SimpleNamespace(account_id="controlled-account", account_configuration_digest="a"*64)
    app._account_configuration_digest, app._closed, app._closing = "a"*64, False, False
    return owner, app


def resolve(owner, app, observation, **kwargs):
    return owner.resolve_minute_observation(application=app, observation_id=observation["observation_id"],
        content_digest=observation["content_digest"], instrument_id="CN.SH.600000", fields=FIELDS,
        knowledge_cutoff=datetime.fromisoformat("2026-10-31T10:31:00+08:00"), **kwargs)


def authority(request):
    rows = json.loads(request.records_json)
    assert request.account_id == "controlled-account"
    assert json.loads(request.source_bindings_json)["volume_unit"] == "UNVERIFIED"
    return MinuteObservationModelInputRightsEvidence(request_digest=request.request_digest,
        allowed_uses=request.required_uses, source_evidence_digest="1"*64, rights_evidence_digest="2"*64,
        rights_generation="controlled-1", revocation_generation="controlled-1",
        unit="PROVIDER_TEST_UNIT", timestamp_basis="END", available_at=tuple(row["timestamp"] for row in rows))


def test_single_response_cold_bytes_and_backup_owner_without_replay_admission(revision_store, monkeypatch):
    result, raw, calls = collect(revision_store, monkeypatch)
    settings, _, lease = revision_store
    assert len(calls) == 1 and result["cache_status"] == "STORED_RAW_OBSERVATION"
    assert result["rows"][0]["open"] == "10.000" and result["rows"][0]["volume_raw"] == "9007199254740993.1000"
    assert result["rows"][0]["amount_raw"] is None and len(result["missing"]) == 1
    store = MinuteReplayImportStore(settings.root, profile_lease=lease)
    oid = result["observation"]["observation_id"]
    assert store.read_ifind_minute_observation(oid) == result
    assert store.list_datasets() == [] and store.list_price_observations() == []
    with pytest.raises(MinuteReplayImportError): store.resolve(oid)
    with pytest.raises(MinuteReplayImportError): store.read_price_observation(oid)
    folder = store.root / oid
    manifest = (folder / "dataset.json").read_bytes()
    proof = validate_minute_replay_dataset(oid, manifest, lambda name: (folder/name).read_bytes())
    assert proof["required_files"] == ("dataset.json", "source-response.json")
    assert proof["facts"]["paper_data_eligible"] is False
    assert (folder/"source-response.json").read_bytes() == raw
    (folder/"source-response.json").write_bytes(raw.replace(b'10.5',b'10.6'))
    with pytest.raises(MinuteReplayImportError): store.read_ifind_minute_observation(oid)


def test_rotation_during_combined_fetch_does_not_save(revision_store, monkeypatch):
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        collect(revision_store, monkeypatch, rotate=True)
    assert not (revision_store[0].root / "minute-replay-datasets").exists()


def test_original_registry_has_field_local_gaps_without_authority(revision_store, monkeypatch):
    result, _, _ = collect(revision_store, monkeypatch)
    owner, app = registry(revision_store)
    resolution = resolve(owner, app, result["observation"])
    payload = resolution.as_dict()
    assert payload["status"] == "NOT_READY" and resolution.capability is None
    assert all(row["records"] == [] for row in payload["fields"])
    assert payload["fields"][0]["reason_code"] == "SNAPSHOT_MODEL_INPUT_IFIND_MINUTE_AUTHORITY_REQUIRED"
    assert payload["fields"][-1]["reason_code"] == "SNAPSHOT_MODEL_INPUT_FIELD_MISSING_OR_AFTER_CUTOFF"


def test_exact_authority_capability_rereads_rights_and_original_bytes(revision_store, monkeypatch):
    result, _, _ = collect(revision_store, monkeypatch)
    active = [True]
    def verify(request):
        if not active[0]: raise SnapshotModelInputError("IFIND_RIGHTS_REVOKED")
        return authority(request)
    owner, app = registry(revision_store, verify)
    resolution = resolve(owner, app, result["observation"])
    payload = resolution.as_dict()
    assert payload["status"] == "PARTIAL" and resolution.capability is not None
    assert payload["fields"][4]["records"][0]["value"] == "9007199254740993.1000"
    resolution.capability.revalidate_for_dispatch(payload=payload, required_uses=("LOCAL_MODEL_INPUT",))
    active[0] = False
    with pytest.raises(SnapshotModelInputError, match="EVIDENCE_CHANGED"):
        resolution.capability.revalidate_for_dispatch(payload=payload, required_uses=("LOCAL_MODEL_INPUT",))


@pytest.mark.parametrize("change", ["unit", "time", "identity", "remote"])
def test_unproven_units_time_identity_or_use_do_not_release_fields(revision_store, monkeypatch, change):
    result, _, _ = collect(revision_store, monkeypatch)
    def verify(request):
        evidence = authority(request)
        if change == "unit": return replace(evidence, unit="UNVERIFIED")
        if change == "time": return replace(evidence, available_at=("2026-10-31T10:32:00+08:00",))
        if change == "identity": return replace(evidence, request_digest="3"*64)
        return replace(evidence, allowed_uses=("LOCAL_MODEL_INPUT",))
    owner, app = registry(revision_store, verify)
    resolution = resolve(owner, app, result["observation"], **({"required_uses":("REMOTE_MODEL_INPUT",)} if change=="remote" else {}))
    assert resolution.capability is None and all(row["records"] == [] for row in resolution.as_dict()["fields"])


def test_discovery_is_bounded_and_does_not_claim_complete_or_latest(revision_store, monkeypatch):
    result, _, _ = collect(revision_store, monkeypatch)
    settings, _, lease = revision_store
    store = MinuteReplayImportStore(settings.root, profile_lease=lease)
    found = store.discover_ifind_minute_observations(symbol="600000.SH", start=START, end=END)
    assert found["observations"] == [result["observation"]] and found["truncated"] is False
    (store.root/"mrd_".ljust(36,"a")).mkdir()
    found = store.discover_ifind_minute_observations(symbol="600000.SH", start=START, end=END)
    assert len(found["unavailable"]) == 1
    for i in range(5): (store.root / ("ignored-"+str(i))).mkdir()
    cut = store.discover_ifind_minute_observations(symbol="600000.SH", start=START, end=END, limit=1, scan_limit=2)
    assert cut["truncated"] is True and cut["scanned_count"] == 2
    assert cut["scope"] == "BOUNDED_DIRECTORY_CANDIDATES_NOT_COMPLETE_HISTORY"


@pytest.mark.parametrize("change", ["bytes", "account"])
def test_dispatch_rejects_changed_source_bytes_or_account_owner(revision_store, monkeypatch, change):
    result, raw, _ = collect(revision_store, monkeypatch)
    owner, app = registry(revision_store, authority)
    resolution = resolve(owner, app, result["observation"])
    if change == "bytes":
        folder = revision_store[0].root / "minute-replay-datasets" / result["observation"]["observation_id"]
        (folder/"source-response.json").write_bytes(raw.replace(b'10.5', b'10.6'))
    else:
        app._spec.account_id = "different-controlled-account"
    with pytest.raises(SnapshotModelInputError, match="EVIDENCE_CHANGED|OWNER_CHANGED"):
        resolution.capability.revalidate_for_dispatch(payload=resolution.as_dict(), required_uses=("LOCAL_MODEL_INPUT",))


def test_original_price_observation_contract_coexists_without_combined_promotion(revision_store, monkeypatch):
    combined, raw, _ = collect(revision_store, monkeypatch)
    settings, _, lease = revision_store
    calls = []
    def original_post(_self, url, **kwargs):
        assert kwargs["json_body"]["indicators"] == "open,high,low,close"
        calls.append(url)
        return _HttpReply(200, None, raw)
    monkeypatch.setattr(_RequestsTransport, "post", original_post)
    old = configured_history_fetch({"provider_id":"IFIND", "symbol":"600000.SH", "interval":"1m",
        "start":START,"end":END,"adjust":"raw"}, profile_root=settings.root,profile_lease=lease)
    assert old["cache_status"] == "STORED_PRICE_ONLY" and len(calls) == 1
    store = MinuteReplayImportStore(settings.root,profile_lease=lease)
    old_id = old["price_observation"]["observation_id"]
    assert store.read_price_observation(old_id)["rows"] == old["rows"]
    assert len(store.list_price_observations()) == 1 and store.list_datasets() == []
    found=store.discover_ifind_minute_observations(symbol="600000.SH",start=START,end=END)
    assert found["observations"] == [combined["observation"]]
    with pytest.raises(MinuteReplayImportError, match="COMBINED_OBSERVATION_REQUIRED"):
        store.read_ifind_minute_observation(old_id)


def test_product_cold_commands_do_not_read_credentials_or_network_and_keep_original_revision(revision_store, monkeypatch):
    result, _, _ = collect(revision_store, monkeypatch)
    settings, _, lease = revision_store
    old_revision = result["observation"]["source_revision"]
    save_source(settings, "new-controlled-credential")
    import aq_next.data.configured_history as module
    def forbidden(*args, **kwargs): raise AssertionError("cold path must not configure or fetch")
    monkeypatch.setattr(module, "DataSourceSettings", forbidden)
    monkeypatch.setattr(_RequestsTransport, "post", forbidden)
    payload = {"provider_id":"IFIND", "operation":"minute_observation_list", "symbol":"600000.SH", "start":START, "end":END}
    page = configured_history_fetch(payload, profile_root=settings.root, profile_lease=lease)
    assert page["observations"] == [result["observation"]] and page["read_only"] is True
    exact = {"provider_id":"IFIND", "operation":"minute_observation_read", "observation_id":result["observation"]["observation_id"]}
    loaded = configured_history_fetch(exact, profile_root=settings.root, profile_lease=lease)
    assert loaded == result and loaded["source"]["source_revision"] == old_revision
    with pytest.raises(ConfiguredHistoryError, match="REQUEST_INVALID"):
        configured_history_fetch({**exact, "expected_source_revision":old_revision}, profile_root=settings.root, profile_lease=lease)
    with pytest.raises(ConfiguredHistoryError, match="PROFILE_LEASE"):
        configured_history_fetch(exact, profile_root=settings.root / "other", profile_lease=lease)
