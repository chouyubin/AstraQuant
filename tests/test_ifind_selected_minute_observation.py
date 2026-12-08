import hashlib
import json
from datetime import datetime

import pytest

from test_data_source_revision import revision_store, save_source
from test_ifind_combined_minute_observation import START, END, FIELDS, registry, authority
from aq_next.data.configured_history import configured_history_fetch, ConfiguredHistoryError
from aq_next.data.ifind_history import _RequestsTransport, _HttpReply, parse_ifind_minute_observation_response, IfindHistoryError
from aq_next.data.ifind_minute_observations import COMBINED_SECURITY_SCHEMA, _digest
from aq_next.data.minute_replay_imports import MinuteReplayImportStore, MinuteReplayImportError, validate_minute_replay_dataset
from aq_next.data.snapshot_model_input import SnapshotModelInputError


SYMBOL, QUERY = "920001.BJ", "受控北京证券"
ENTITY_RAW = json.dumps({"thscodes": [SYMBOL], "datas": [{"thscode": SYMBOL, "name": QUERY}]}, ensure_ascii=False).encode()
MINUTE_RAW = b'{"errorcode":0,"tables":[{"thscode":"920001.BJ","time":["2026-10-31 10:30:00"],"table":{"open":[10.000],"high":[11],"low":[9],"close":[10.5],"volume":[9007199254740993.1000],"amount":[null]}}]}'


def acquire_selected(case, monkeypatch, *, entity_raw=ENTITY_RAW, rotate=None, no_raw=False):
    settings, _, lease = case
    revision = save_source(settings)["source_revision"]
    calls = []
    def get(_self, url, **kwargs):
        assert not lease._active_operations
        assert url == "https://quantapi.51ifind.com/ds_service_basic/api/v1/get_entities"
        assert kwargs["params"] == {"entities": json.dumps([QUERY], ensure_ascii=False), "market": "A股"}
        calls.append("entities")
        if rotate == "search": save_source(settings, "controlled-rotated")
        return _HttpReply(200, json.loads(entity_raw), None if no_raw else entity_raw)
    def post(_self, url, **kwargs):
        assert not lease._active_operations
        assert kwargs["headers"]["access_token"] == "controlled-revision-token"
        assert kwargs["json_body"]["codes"] == SYMBOL
        assert kwargs["json_body"]["indicators"] == "open,high,low,close,volume,amount"
        calls.append("minute")
        if rotate == "minute": save_source(settings, "controlled-rotated")
        return _HttpReply(200, None, MINUTE_RAW)
    monkeypatch.setattr(_RequestsTransport, "get", get)
    monkeypatch.setattr(_RequestsTransport, "post", post)
    payload = {"provider_id": "IFIND", "operation": "minute_observation", "symbol": SYMBOL,
        "security_query": QUERY, "start": START, "end": END, "expected_source_revision": revision}
    return payload, calls


def fetch(case, payload):
    return configured_history_fetch(payload, profile_root=case[0].root, profile_lease=case[2])


def test_selected_original_responses_survive_cold_read_and_bounded_discovery(revision_store, monkeypatch):
    payload, calls = acquire_selected(revision_store, monkeypatch)
    result = fetch(revision_store, payload)
    assert calls == ["entities", "minute"]
    summary = result["observation"]
    assert result["source"]["security"] == summary["security"]
    assert summary["security"]["name"] == QUERY
    assert summary["security"]["response_sha256"] == hashlib.sha256(ENTITY_RAW).hexdigest()
    assert result["rows"][0]["volume_raw"] == "9007199254740993.1000"
    assert result["model_input_authorized"] is False and result["paper_data_eligible"] is False
    store = MinuteReplayImportStore(revision_store[0].root, profile_lease=revision_store[2])
    folder = store.root / summary["observation_id"]
    assert (folder / "security-response.json").read_bytes() == ENTITY_RAW
    assert (folder / "source-response.json").read_bytes() == MINUTE_RAW
    assert json.loads((folder / "dataset.json").read_bytes())["schema_id"] == COMBINED_SECURITY_SCHEMA
    def no_network(*args, **kwargs): raise AssertionError("cold network")
    monkeypatch.setattr(_RequestsTransport, "get", no_network)
    monkeypatch.setattr(_RequestsTransport, "post", no_network)
    assert fetch(revision_store, {"provider_id":"IFIND", "operation":"minute_observation_read", "observation_id":summary["observation_id"]}) == result
    catalog = fetch(revision_store, {"provider_id":"IFIND", "operation":"minute_observation_list", "symbol":SYMBOL, "start":START, "end":END})
    assert catalog["observations"] == [summary]
    assert store.list_datasets() == [] and store.list_price_observations() == []


@pytest.mark.parametrize("rotate", ["search", "minute"])
def test_revision_rotation_rejects_before_following_request_or_commit(revision_store, monkeypatch, rotate):
    payload, calls = acquire_selected(revision_store, monkeypatch, rotate=rotate)
    with pytest.raises(ConfiguredHistoryError, match="IFIND_SOURCE_REVISION_CHANGED"):
        fetch(revision_store, payload)
    assert calls == (["entities"] if rotate == "search" else ["entities", "minute"])
    assert not (revision_store[0].root / "minute-replay-datasets").exists()


@pytest.mark.parametrize("failure", ["wrong_symbol", "secret", "no_original_bytes"])
def test_unproven_or_sensitive_entity_response_never_reaches_minute(revision_store, monkeypatch, failure):
    raw = ENTITY_RAW.replace(b"920001.BJ", b"920002.BJ") if failure == "wrong_symbol" else ENTITY_RAW
    if failure == "secret":
        body = json.loads(raw)
        body["access_token"] = "controlled-never-save"
        raw = json.dumps(body).encode()
    payload, calls = acquire_selected(revision_store, monkeypatch, entity_raw=raw, no_raw=failure == "no_original_bytes")
    with pytest.raises(ConfiguredHistoryError): fetch(revision_store, payload)
    assert calls == ["entities"]
    assert not (revision_store[0].root / "minute-replay-datasets").exists()


@pytest.mark.parametrize("change", ["name", "entity_symbol", "time"])
def test_cold_owner_rejects_rehashed_inconsistent_dual_evidence(revision_store, monkeypatch, change):
    payload, _ = acquire_selected(revision_store, monkeypatch)
    result = fetch(revision_store, payload)
    store = MinuteReplayImportStore(revision_store[0].root, profile_lease=revision_store[2])
    folder = store.root / result["observation"]["observation_id"]
    manifest = json.loads((folder / "dataset.json").read_bytes())
    entities = ENTITY_RAW
    if change == "name": manifest["security"]["name"] = "伪造名称"
    if change == "time": manifest["security"]["retrieved_at"] = "2099-01-01T00:00:00+08:00"
    if change == "entity_symbol":
        entities = ENTITY_RAW.replace(b"920001.BJ", b"920002.BJ")
        manifest["security"]["response_sha256"] = hashlib.sha256(entities).hexdigest()
    digest = _digest(manifest)
    manifest.update(content_digest=digest, dataset_id="mrd_" + digest[:32])
    blobs = {"source-response.json": MINUTE_RAW, "security-response.json": entities}
    with pytest.raises(MinuteReplayImportError):
        validate_minute_replay_dataset(manifest["dataset_id"], json.dumps(manifest).encode(), blobs.__getitem__)


def test_direct_beijing_and_forged_client_verification_still_rejected(revision_store, monkeypatch):
    payload, calls = acquire_selected(revision_store, monkeypatch)
    payload.pop("security_query")
    with pytest.raises(ConfiguredHistoryError, match="IFIND_BEIJING_CODE_MAPPING_UNDOCUMENTED"):
        fetch(revision_store, payload)
    with pytest.raises(IfindHistoryError):
        parse_ifind_minute_observation_response(MINUTE_RAW, symbol=SYMBOL, start=START, end=END)
    payload["verification"] = "IFIND_GET_ENTITIES_RECHECKED"
    with pytest.raises(ConfiguredHistoryError, match="CONFIGURED_HISTORY_REQUEST_INVALID"):
        fetch(revision_store, payload)
    assert calls == []


def test_beijing_registry_revalidates_original_entity_bytes(revision_store, monkeypatch):
    payload, _ = acquire_selected(revision_store, monkeypatch)
    result = fetch(revision_store, payload)
    owner, app = registry(revision_store, authority)
    summary = result["observation"]
    resolution = owner.resolve_minute_observation(application=app, observation_id=summary["observation_id"],
        content_digest=summary["content_digest"], instrument_id="CN.BJ.920001", fields=FIELDS,
        knowledge_cutoff=datetime.fromisoformat("2026-10-31T10:31:00+08:00"))
    assert resolution.capability is not None
    data = resolution.as_dict()
    resolution.capability.revalidate_for_dispatch(payload=data, required_uses=("LOCAL_MODEL_INPUT",))
    store = MinuteReplayImportStore(revision_store[0].root, profile_lease=revision_store[2])
    (store.root / summary["observation_id"] / "security-response.json").write_bytes(b"{}")
    with pytest.raises(SnapshotModelInputError):
        resolution.capability.revalidate_for_dispatch(payload=data, required_uses=("LOCAL_MODEL_INPUT",))
