from __future__ import annotations

from copy import deepcopy
from datetime import datetime
import hashlib
import json

import pytest

from aq_next.data.snapshots import (
    HISTORICAL_LINEAGE_SCHEMA_ID,
    SCHEMA_VERSION,
    SCHEMA_VERSION_V2,
    SnapshotImportError,
    SnapshotStore,
)


CUTOFF = datetime.fromisoformat("2026-01-02T15:05:00+08:00")


def _canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def _payload(*, schema=SCHEMA_VERSION_V2):
    instruments = [{
        "instrument_id": "CN.SH.600519", "symbol": "600519.SH", "name": "Moutai", "exchange": "SSE",
    }]
    raw = [{
        "instrument_id": "CN.SH.600519", "trade_date": "2026-01-02",
        "available_at": "2026-01-02T15:05:00+08:00", "open": "10", "high": "10",
        "low": "10", "close": "10", "volume": 100,
    }]
    adjusted = deepcopy(raw)
    adjusted[0]["adjustment_version"] = "QFQ-1"
    doc = {
        "schema": schema,
        "snapshot_id": "MS-20260102",
        "revision_id": "MS-20260102-r1",
        "supersedes": None,
        "snapshot_at": "2026-01-02T15:05:00+08:00",
        "timezone": "Asia/Shanghai",
        "source": {"provider_id": "provider.example", "origin": "OBSERVED_FREE"},
        "instruments": instruments,
        "calendar": [{
            "exchange": "SSE", "trade_date": "2026-01-02", "is_trading_day": True,
            "available_at": "2026-01-01T18:00:00+08:00",
        }],
        "prices": {"raw": raw, "research_adjusted": adjusted},
        "financials": [],
        "event_responses": [],
    }
    if schema == SCHEMA_VERSION_V2:
        manifest = [
            {"record_key": "calendar|SSE|2026-01-02", "revision_id": "calendar-r1",
             "available_at": "2026-01-01T18:00:00+08:00"},
            {"record_key": "price|RAW|CN.SH.600519|2026-01-02", "revision_id": "daily-r1",
             "available_at": "2026-01-02T15:05:00+08:00"},
            {"record_key": "price|RESEARCH_ADJUSTED|CN.SH.600519|2026-01-02", "revision_id": "adjusted-r1",
             "available_at": "2026-01-02T15:05:00+08:00"},
        ]
        scope = [{"instrument_id": "CN.SH.600519", "symbol": "600519.SH", "exchange": "SSE"}]
        doc["historical_lineage"] = {
            "schema_id": HISTORICAL_LINEAGE_SCHEMA_ID,
            "snapshot_id": "MS-20260102",
            "revision_id": "MS-20260102-r1",
            "market_as_of": "2026-01-02T15:00:00+08:00",
            "knowledge_cutoff": "2026-01-02T15:05:00+08:00",
            "scope_digest": hashlib.sha256(_canonical(scope).encode()).hexdigest(),
            "provider_contract_id": "provider-contract-v1",
            "provider_id": "provider.example",
            "source_revision_id": "provider-revision-20260102-1",
            "source_revision_digest": hashlib.sha256(b"source revision").hexdigest(),
            "availability_manifest": manifest,
            "availability_manifest_digest": hashlib.sha256(_canonical(manifest).encode()).hexdigest(),
            "source_acquisition_receipt_digest": hashlib.sha256(b"acquisition receipt").hexdigest(),
            "retrieved_at_lower": "2026-10-06T10:00:00+08:00",
            "retrieved_at_upper": "2026-10-06T10:00:02+08:00",
        }
    return doc


def _import(tmp_path, doc, isolated_profile_lease_factory):
    raw = json.dumps(doc, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode()
    snapshot = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path)).import_json(
        raw, knowledge_cutoff=CUTOFF,
    )
    return raw, snapshot


def test_v2_lineage_is_strictly_parsed_and_binds_snapshot_bytes(tmp_path, *, isolated_profile_lease_factory):
    raw, snapshot = _import(tmp_path, _payload(), isolated_profile_lease_factory)

    record = snapshot.lineage_record
    assert record is not None
    assert record.snapshot_content_hash == hashlib.sha256(raw).hexdigest() == snapshot.content_hash
    assert record.snapshot_id == snapshot.snapshot_id
    assert record.revision_id == snapshot.revision_id
    assert record.market_as_of == datetime.fromisoformat("2026-01-02T15:00:00+08:00")
    assert record.knowledge_cutoff == CUTOFF
    assert record.retrieved_at_lower > record.knowledge_cutoff
    assert len(record.availability_manifest) == 3
    assert len(record.record_digest) == 64
    # This is a parse-only record.  The caller-declared source/origin cannot
    # turn it into an owner-issued PIT capability.
    assert snapshot.source.origin.value == "IMPORTED_UNVERIFIED"


def test_v2_lineage_snapshot_survives_cold_store_reopen_and_archive_write(
    tmp_path, *, isolated_profile_lease_factory,
):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    store = SnapshotStore(profile / "imports", profile_lease=lease)
    raw = _canonical(_payload()).encode("utf-8")

    saved = store.import_json(raw, knowledge_cutoff=CUTOFF)
    assert saved.stored_path.read_bytes() == raw

    reopened = SnapshotStore(profile / "imports", profile_lease=lease)
    loaded = reopened.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    assert loaded.content_hash == saved.content_hash == hashlib.sha256(raw).hexdigest()
    assert loaded.stored_path.read_bytes() == raw
    assert loaded.lineage_record is not None
    assert loaded.lineage_record.record_digest == saved.lineage_record.record_digest

    artifact = b"separate disclosure archive object"
    reference = reopened.store_disclosure_artifact(artifact)
    assert reopened.load_disclosure_artifact(reference, hashlib.sha256(artifact).hexdigest()) == artifact

    after_archive_write = SnapshotStore(profile / "imports", profile_lease=lease)
    reloaded = after_archive_write.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    assert reloaded.content_hash == saved.content_hash
    assert reloaded.stored_path.read_bytes() == raw
    assert reloaded.lineage_record is not None
    assert reloaded.lineage_record.knowledge_cutoff == CUTOFF


def test_v2_lineage_cold_reopen_keeps_future_availability_excluded(
    tmp_path, *, isolated_profile_lease_factory,
):
    doc = _payload()
    future_available_at = "2026-01-02T15:06:00+08:00"
    for rows in (doc["prices"]["raw"], doc["prices"]["research_adjusted"]):
        for row in rows:
            row["available_at"] = future_available_at
    manifest = doc["historical_lineage"]["availability_manifest"]
    for row in manifest:
        if row["record_key"].startswith("price|"):
            row["available_at"] = future_available_at
    doc["historical_lineage"]["availability_manifest_digest"] = hashlib.sha256(
        _canonical(manifest).encode("utf-8")
    ).hexdigest()
    raw = _canonical(doc).encode("utf-8")

    profile = tmp_path / "future-availability-profile"
    lease = isolated_profile_lease_factory(profile)
    saved = SnapshotStore(profile / "imports", profile_lease=lease).import_json(
        raw, knowledge_cutoff=CUTOFF,
    )
    assert "FUTURE_DATA_EXCLUDED" in {issue.code for issue in saved.issues}
    assert saved.raw_prices == ()
    assert saved.research_prices == ()

    reopened = SnapshotStore(profile / "imports", profile_lease=lease)
    loaded = reopened.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    assert loaded.status == saved.status
    assert "FUTURE_DATA_EXCLUDED" in {issue.code for issue in loaded.issues}
    assert loaded.raw_prices == ()
    assert loaded.research_prices == ()
    assert loaded.lineage_record is not None
    assert loaded.lineage_record.knowledge_cutoff == CUTOFF


def test_legacy_and_v2_missing_lineage_remain_readable_without_lineage(tmp_path, *, isolated_profile_lease_factory):
    legacy_root = tmp_path / "legacy"
    lease = isolated_profile_lease_factory(tmp_path)
    legacy = SnapshotStore(legacy_root, profile_lease=lease).import_json(
        json.dumps(_payload(schema=SCHEMA_VERSION), ensure_ascii=False).encode(), knowledge_cutoff=CUTOFF,
    )
    assert legacy.lineage_record is None

    missing = _payload()
    missing.pop("historical_lineage")
    parsed = SnapshotStore(tmp_path / "missing", profile_lease=lease).import_json(
        json.dumps(missing, ensure_ascii=False).encode(), knowledge_cutoff=CUTOFF,
    )
    assert parsed.schema == SCHEMA_VERSION_V2
    assert parsed.lineage_record is None


@pytest.mark.parametrize("mutation", ["scope", "manifest_digest", "missing_row", "cutoff", "retrieval_order"])
def test_lineage_mismatches_fail_closed(tmp_path, isolated_profile_lease_factory, mutation):
    doc = _payload()
    lineage = doc["historical_lineage"]
    if mutation == "scope":
        lineage["scope_digest"] = "0" * 64
    elif mutation == "manifest_digest":
        lineage["availability_manifest_digest"] = "0" * 64
    elif mutation == "missing_row":
        lineage["availability_manifest"].pop()
        lineage["availability_manifest_digest"] = hashlib.sha256(
            _canonical(lineage["availability_manifest"]).encode()
        ).hexdigest()
    elif mutation == "cutoff":
        lineage["knowledge_cutoff"] = "2026-01-02T15:04:00+08:00"
    elif mutation == "retrieval_order":
        lineage["retrieved_at_lower"] = "2026-10-06T10:00:03+08:00"

    with pytest.raises(SnapshotImportError) as error:
        _import(tmp_path, doc, isolated_profile_lease_factory)
    assert error.value.code == "SNAPSHOT_LINEAGE_INVALID"
