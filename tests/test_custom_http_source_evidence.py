"""Controlled HTTP bytes through the original replay import and cold store.

Only the opener and test-owned secret protection are substituted. Mapping,
preview tokens, CSV import, real profile Leases and cold resolution are real.
"""
from __future__ import annotations

import base64
import csv
from datetime import datetime
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path

import pytest

from aq_next.data.custom_http import CustomHttpDataService, CustomHttpError
from aq_next.data.minute_replay_imports import (
    MinuteReplayImportError, MinuteReplayImportStore, validate_minute_replay_dataset,
)
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.providers.secret_store import ProtectedSecretStore


_MAPPING = {"symbol": "ticker", "timestamp": "time", "open": "o", "high": "h",
            "low": "l", "close": "c", "volume": "v"}
_EVIDENCE_SCHEMA = "AQN-CUSTOM-HTTP-RESPONSE-EVIDENCE/1"


def _json_bytes(value):
    return json.dumps(value, ensure_ascii=True, sort_keys=True,
                      separators=(",", ":"), allow_nan=False).encode("utf-8")


def _sha(value):
    return hashlib.sha256(_json_bytes(value)).hexdigest()


def _configuration(**overrides):
    value = {
        "base_url": "https://controlled.invalid", "path": "/v1/minutes", "method": "GET",
        "auth_mode": "none", "auth_header": "X-Api-Key", "timeout_seconds": 5,
        "records_path": "data.items", "field_mapping": dict(_MAPPING),
        "timestamp_unit": "ISO8601", "timezone": "Asia/Shanghai",
        "price_unit": "CNY_PER_SHARE", "volume_unit": "SHARES",
        "max_response_bytes": 262144, "max_records": 500,
    }
    return {**value, **overrides}


def _document(*, milliseconds=False):
    # The response order differs from the store's symbol-group order. Prices
    # and dates are deliberately distinguishable across the original rows.
    rows = [
        {"ticker": "600519.SH", "time": "2026-10-19T09:30:00+08:00",
         "o": "1680.00", "h": "1682.00", "l": "1679.00", "c": "1681.20",
         "alternate_close": "1680.50", "v": 12},
        {"ticker": "000001.SZ", "time": "2026-10-19T09:30:00+08:00",
         "o": "10.00", "h": "11.00", "l": "9.00", "c": "10.50",
         "alternate_close": "10.25", "v": 23},
        {"ticker": "600519.SH", "time": "2026-10-19T09:31:00+08:00",
         "o": "1681.20", "h": "1683.00", "l": "1680.00", "c": "1682.40",
         "alternate_close": "1681.50", "v": 34},
    ]
    if milliseconds:
        for row in rows:
            row["time"] = int(datetime.fromisoformat(row["time"]).timestamp()) * 1000
    return {"data": {"items": rows}}


@pytest.fixture
def controlled_service(tmp_path, monkeypatch):
    protected, state = {}, {"raw": b"", "calls": 0, "credential": None}

    def save(store, value):
        protected[str(store.path)] = value
        store.path.parent.mkdir(parents=True, exist_ok=True)
        store.path.write_bytes(b"controlled-empty-credentials")

    monkeypatch.setattr(ProtectedSecretStore, "save", save)
    monkeypatch.setattr(ProtectedSecretStore, "read", lambda store: protected[str(store.path)])

    class Response(io.BytesIO):
        status = 200

        def __init__(self, raw):
            super().__init__(raw)
            self.headers = {"Content-Length": str(len(raw))}

    def opener(request, *, timeout):
        assert request.full_url == "https://controlled.invalid/v1/minutes"
        assert request.get_method() == "GET" and timeout == 5
        assert not request.has_header("Authorization")
        if state["credential"] is not None:
            assert request.get_header("X-api-key") == state["credential"]
        state["calls"] += 1
        return Response(state["raw"])

    monkeypatch.setattr("aq_next.data.custom_http._default_opener", opener)
    profile = tmp_path / "source-evidence-account"

    def configure(lease, document=None, *, raw_response=None, credentials=None, **configuration):
        state["raw"] = (raw_response if raw_response is not None
                        else _json_bytes(_document() if document is None else document))
        state["credential"] = (credentials or {}).get("api_key")
        service = CustomHttpDataService(profile, lease)
        saved = service.execute("save", {
            "command_key": "controlled-source-evidence-save",
            "configuration": _configuration(**configuration), "credentials": credentials or {},
        })
        assert saved["state"] == "CONFIGURED"
        return service

    return profile, state, configure


def _import_chain(controlled_service, *, milliseconds=False, raw_response=None, **configuration):
    profile, state, configure = controlled_service
    document = _document(milliseconds=milliseconds)
    with ProfileLease.acquire(profile) as lease:
        config = ({"timestamp_unit": "EPOCH_MILLISECONDS", "volume_unit": "LOTS"}
                  if milliseconds else {})
        config.update(configuration)
        service = configure(lease, document, raw_response=raw_response, **config)
        preview = service.execute("read", {"request": {}})
        store = MinuteReplayImportStore(profile, profile_lease=lease)
        result = service.import_replay({
            "replay_save_token": preview["replay_save_token"],
            "label": "Controlled source response", "timestamp_basis": "START",
        }, store)
        assert result["paper_data_eligible"] is False and result["execution_authority"] is False
        directory = store.root / result["dataset"]["dataset_id"]
    # No producer, preview token or live Lease remains available to cold read.
    return {"profile": profile, "state": state, "directory": directory,
            "summary": result["dataset"], "preview": preview, "document": document}


def _manifest(chain):
    return json.loads((chain["directory"] / "dataset.json").read_text(encoding="utf-8"))


def _rewrite_manifest_with_valid_outer_digest(chain, manifest):
    """Update outer identities so rejection must come from the evidence chain."""
    digest = MinuteReplayImportStore._content_digest(
        manifest["entries"], manifest.get("source_provenance"),
    )
    manifest["content_digest"] = digest
    manifest["dataset_id"] = "mrd_" + digest[:32]
    directory = chain["directory"]
    destination = directory.parent / manifest["dataset_id"]
    # All movement is between generated directories of this test-owned store.
    assert directory.resolve().is_relative_to(chain["profile"].resolve())
    assert destination.resolve().parent == directory.resolve().parent
    (directory / "dataset.json").write_bytes(_json_bytes(manifest))
    if destination != directory:
        assert not destination.exists()
        directory.rename(destination)
    chain["directory"] = destination
    return manifest["dataset_id"]


def _assert_public_evidence(provenance, *, status="RESPONSE_RENORMALIZED"):
    evidence = provenance["response_evidence"]
    assert evidence["status"] == status
    assert evidence["rights_status"] == "UNKNOWN"
    assert evidence["source_authenticity"] == "UNVERIFIED"
    assert "body_base64" not in json.dumps(provenance)
    return evidence


@pytest.mark.parametrize("milliseconds", [False, True], ids=["iso-shares", "milliseconds-lots"])
def test_custom_response_original_map_import_and_cold_read(controlled_service, milliseconds):
    chain = _import_chain(controlled_service, milliseconds=milliseconds)
    manifest = _manifest(chain)
    source = manifest["source_provenance"]
    evidence = source["response_evidence"]
    assert evidence["schema_id"] == _EVIDENCE_SCHEMA and evidence["status"] == "ARCHIVED"
    assert base64.b64decode(evidence["body_base64"], validate=True) == chain["state"]["raw"]
    assert source["response_sha256"] == hashlib.sha256(chain["state"]["raw"]).hexdigest()
    assert evidence["records_path"] == "data.items"
    assert evidence["records_sha256"] == _sha(chain["preview"]["records"])
    assert source["normalized_mapping"] == _MAPPING
    assert "body_base64" not in json.dumps(chain["preview"])
    bindings = evidence["row_bindings"]
    assert [item["response_row_index"] for item in bindings] == [0, 1, 2]
    for index, binding in enumerate(bindings):
        row, record = chain["document"]["data"]["items"][index], chain["preview"]["records"][index]
        assert binding["source_row_sha256"] == _sha(row)
        assert binding["record_sha256"] == _sha(record)
        assert (binding["symbol"], binding["timestamp"]) == (record["symbol"], record["timestamp"])
    _assert_public_evidence(chain["summary"]["source_provenance"])

    with ProfileLease.acquire(chain["profile"]) as cold_lease:
        cold = MinuteReplayImportStore(chain["profile"], profile_lease=cold_lease)
        assert cold.list_datasets() == [chain["summary"]]
        resolved = cold.resolve(chain["summary"]["dataset_id"])
        receipt = resolved.dataset.receipt()
        _assert_public_evidence(receipt["source_provenance"])
        sources = {item.symbol: item for item in resolved.dataset.inputs}
        assert set(sources) == {"600519.SH", "000001.SZ"}
        assert [Decimal(bar.close) for bar in sources["600519.SH"].bars] == [Decimal("1681.20"), Decimal("1682.40")]
        assert Decimal(sources["000001.SZ"].bars[0].close) == Decimal("10.50")
        assert [bar.bar_start.isoformat() for bar in sources["600519.SH"].bars] == [
            "2026-10-19T09:30:00+08:00", "2026-10-19T09:31:00+08:00",
        ]
        multiplier = 100 if milliseconds else 1
        assert [bar.volume_shares for bar in sources["600519.SH"].bars] == [12 * multiplier, 34 * multiplier]
        assert sources["000001.SZ"].bars[0].volume_shares == 23 * multiplier
        for item in receipt["inputs"]:
            assert item["rights_status"] == item["publisher_available_at_status"] == "UNKNOWN"
            assert item["paper_data_eligible"] is False
    assert chain["state"]["calls"] == 1, "cold validation must not refetch"


@pytest.mark.parametrize("attack", ["raw", "raw-rehashed", "mapping", "row-position", "unit", "csv-rehashed"])
def test_custom_response_cold_rejects_tampering_after_outer_digest_recomputed(controlled_service, attack):
    chain = _import_chain(controlled_service)
    manifest = _manifest(chain)
    source, entries = manifest["source_provenance"], manifest["entries"]
    evidence = source["response_evidence"]
    if attack in {"raw", "raw-rehashed"}:
        altered = json.loads(base64.b64decode(evidence["body_base64"]))
        altered["data"]["items"][0]["c"] = "1680.50"
        raw = _json_bytes(altered)
        evidence["body_base64"] = base64.b64encode(raw).decode("ascii")
        if attack == "raw-rehashed":
            source["response_sha256"] = hashlib.sha256(raw).hexdigest()
    elif attack == "mapping":
        source["normalized_mapping"]["close"] = "alternate_close"
    elif attack == "row-position":
        evidence["row_bindings"][0]["response_row_index"] = 1
    elif attack == "unit":
        # The declaration is internally valid, but conflicts with the stored
        # CSV entry metadata. Do not let recomputed digest hide the mismatch.
        source["source_volume_unit"], source["replay_volume_unit"] = "LOTS", "LOT_100"
    else:
        entry = next(item for item in entries if item["symbol"] == "600519.SH")
        path = chain["directory"] / entry["file"]
        rows = list(csv.reader(io.StringIO(path.read_text(encoding="utf-8"))))
        rows[1][rows[0].index("close")] = "1680.50"
        output = io.StringIO(newline="")
        csv.writer(output, lineterminator="\n").writerows(rows)
        raw = output.getvalue().encode("utf-8")
        path.write_bytes(raw)
        entry["source_file_sha256"] = hashlib.sha256(raw).hexdigest()
    dataset_id = _rewrite_manifest_with_valid_outer_digest(chain, manifest)
    expected = ("MINUTE_REPLAY_DATASET_INTEGRITY_INVALID" if attack in {"unit", "csv-rehashed"}
                else "MINUTE_REPLAY_SOURCE_EVIDENCE_INVALID")
    with ProfileLease.acquire(chain["profile"]) as lease:
        cold = MinuteReplayImportStore(chain["profile"], profile_lease=lease)
        with pytest.raises(MinuteReplayImportError) as rejected:
            cold.resolve(dataset_id)
        assert rejected.value.code == expected
    assert chain["state"]["calls"] == 1


@pytest.mark.parametrize("sensitive_kind", ["unmapped-token", "credential-echo", "secret-url"])
def test_custom_response_sensitive_content_never_creates_result_preview_or_dataset(controlled_service, sensitive_kind):
    profile, state, configure = controlled_service
    document = _document()
    secret = "CONTROLLED_RESPONSE_SECRET_ONLY_FOR_THIS_TEST"
    configuration = {}
    if sensitive_kind == "unmapped-token":
        document["meta"] = {"token": secret}
    elif sensitive_kind == "credential-echo":
        # The innocuous response key must not bypass matching the actual
        # synthetic credential sent through this controlled request.
        document["data"]["items"][0]["note"] = secret
        configuration = {"auth_mode": "api_key_header", "credentials": {"api_key": secret}}
    else:
        document["meta"] = {"download_url": "https://controlled.invalid/archive?api_key=" + secret}
    with ProfileLease.acquire(profile) as lease:
        service = configure(lease, document, **configuration)
        result = None
        with pytest.raises(CustomHttpError) as rejected:
            result = service.execute("read", {"request": {}})
        assert rejected.value.code == "CUSTOM_HTTP_RESPONSE_SENSITIVE_DATA"
        assert result is None
        assert "CONTROLLED_RESPONSE_SECRET" not in str(rejected.value)
        assert not service._replay_previews._previews
        assert MinuteReplayImportStore(profile, profile_lease=lease).list_datasets() == []
    for path in profile.rglob("*"):
        if path.is_file():
            assert b"CONTROLLED_RESPONSE_SECRET" not in path.read_bytes()
    assert state["calls"] == 1


def test_custom_response_archive_size_limit_preserves_explicit_unavailable_cold_evidence(controlled_service):
    document_bytes = _json_bytes(_document())
    raw = b"\n" + document_bytes + b" " * (262145 - len(document_bytes) - 1)
    assert 262144 < len(raw) < 524288 and json.loads(raw) == _document()
    chain = _import_chain(controlled_service, raw_response=raw, max_response_bytes=524288)
    source = _manifest(chain)["source_provenance"]
    assert source["response_sha256"] == hashlib.sha256(raw).hexdigest()
    archived = source["response_evidence"]
    assert archived["status"] == "UNAVAILABLE"
    assert archived["reason_code"] == "RESPONSE_ARCHIVE_SIZE_LIMIT"
    assert "body_base64" not in json.dumps(source)
    assert "body_base64" not in json.dumps(chain["preview"])
    public = _assert_public_evidence(chain["summary"]["source_provenance"], status="UNAVAILABLE")
    assert public["reason_code"] == "RESPONSE_ARCHIVE_SIZE_LIMIT"
    with ProfileLease.acquire(chain["profile"]) as lease:
        cold = MinuteReplayImportStore(chain["profile"], profile_lease=lease)
        assert cold.list_datasets() == [chain["summary"]]
        resolved = cold.resolve(chain["summary"]["dataset_id"])
        evidence = _assert_public_evidence(resolved.dataset.receipt()["source_provenance"], status="UNAVAILABLE")
        assert evidence["reason_code"] == "RESPONSE_ARCHIVE_SIZE_LIMIT"
        assert sum(len(item.bars) for item in resolved.dataset.inputs) == 3
    assert chain["state"]["calls"] == 1


def test_custom_response_duplicate_json_keys_never_create_result_preview_or_dataset(controlled_service):
    profile, state, configure = controlled_service
    raw = _json_bytes(_document()).replace(b'"c":"1681.20"', b'"c":"1681.20","c":"1680.50"', 1)
    assert raw != _json_bytes(_document())
    with ProfileLease.acquire(profile) as lease:
        service = configure(lease, raw_response=raw)
        result = None
        with pytest.raises(CustomHttpError) as rejected:
            result = service.execute("read", {"request": {}})
        assert rejected.value.code == "CUSTOM_HTTP_RESPONSE_JSON_INVALID"
        assert result is None and not service._replay_previews._previews
        assert MinuteReplayImportStore(profile, profile_lease=lease).list_datasets() == []
    assert state["calls"] == 1


def test_custom_response_legacy_hash_only_remains_explicitly_unavailable(controlled_service):
    chain = _import_chain(controlled_service)
    manifest = _manifest(chain)
    del manifest["source_provenance"]["response_evidence"]
    dataset_id = _rewrite_manifest_with_valid_outer_digest(chain, manifest)
    with ProfileLease.acquire(chain["profile"]) as lease:
        cold = MinuteReplayImportStore(chain["profile"], profile_lease=lease)
        listed = cold.list_datasets()
        assert [item["dataset_id"] for item in listed] == [dataset_id]
        resolved = cold.resolve(dataset_id)
        for provenance in (listed[0]["source_provenance"], resolved.dataset.receipt()["source_provenance"]):
            evidence = _assert_public_evidence(provenance, status="UNAVAILABLE")
            assert evidence["reason_code"] == "LEGACY_RESPONSE_BODY_UNAVAILABLE"
        assert sum(len(item.bars) for item in resolved.dataset.inputs) == 3
    assert "response_evidence" not in _manifest(chain)["source_provenance"], "cold reading must not fabricate evidence"
    assert chain["state"]["calls"] == 1


def test_custom_response_original_subsecond_timestamp_cannot_be_truncated_into_minute(controlled_service):
    profile, state, configure = controlled_service
    document = _document()
    document["data"]["items"][0]["time"] = "2026-10-19T09:30:00.500+08:00"
    with ProfileLease.acquire(profile) as lease:
        service = configure(lease, document)
        store = MinuteReplayImportStore(profile, profile_lease=lease)
        with pytest.raises((CustomHttpError, MinuteReplayImportError)) as rejected:
            preview = service.execute("read", {"request": {}})
            service.import_replay({"replay_save_token": preview["replay_save_token"],
                                   "label": "Must reject truncated source time", "timestamp_basis": "START"}, store)
        assert rejected.value.code == "MINUTE_REPLAY_BAR_INTERVAL_INVALID"
        assert store.list_datasets() == []
    assert state["calls"] == 1


def test_copied_response_dataset_verifies_without_paths_and_rejects_wrong_id(controlled_service, monkeypatch):
    chain = _import_chain(controlled_service)
    payloads = {path.name: path.read_bytes() for path in chain["directory"].iterdir()}
    manifest = json.loads(payloads["dataset.json"])

    def forbidden_open(*_args, **_kwargs):
        pytest.fail("copied dataset validation must use only the supplied bytes")

    monkeypatch.setattr(Path, "open", forbidden_open)
    checked = validate_minute_replay_dataset(
        manifest["dataset_id"], payloads["dataset.json"], payloads.__getitem__,
    )
    assert checked["required_files"] == tuple(sorted(payloads))
    assert checked["facts"]["content_digest"] == manifest["content_digest"]
    assert checked["facts"]["bar_count"] == 3
    assert checked["facts"]["model_input_authorized"] is False
    _assert_public_evidence(checked["facts"]["source_provenance"])
    manifest["dataset_id"] = "mrd_" + "f" * 32
    with pytest.raises(MinuteReplayImportError) as rejected:
        validate_minute_replay_dataset(manifest["dataset_id"], _json_bytes(manifest), payloads.__getitem__)
    assert rejected.value.code == "MINUTE_REPLAY_DATASET_INTEGRITY_INVALID"
