"""CONTROLLED offline late daily-close assembly checks; no source/model grant."""
from dataclasses import replace
from datetime import datetime
import hashlib
import json

import pytest

import aq_next.data.paper_daily_valuation as daily_module
from aq_next.data.paper_daily_valuation import (
    PaperDailyValuationError,
    build_daily_close_marks,
)
from aq_next.data.free_market_data import EfinanceAshareProvider, canonical_row_sha256
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.persistence.ledger import ClockReading, canonical
from test_snapshot_source_evidence import CUTOFF, _case


DAY = "2026-09-21"
NEXT_DAY = "2026-09-22"
PREV_DAY = "2026-09-20"
INSTRUMENT_ID = "CN.SH.600000"
SECOND_ID = "CN.SZ.000001"
ACCOUNT_ID = "controlled-late-close"
PROVIDER_ID = "efinance-eastmoney@0.5.9"
CONTAINER_ID = "controlled-container"
OTHER_PRODUCER_ID = "controlled-other-producer@1.0.0"
LATE_CLOCK = "CONTROLLED_LATE_CLOCK"
LATE_LOWER = f"{NEXT_DAY}T09:31:00+08:00"
LATE_UPPER = f"{NEXT_DAY}T09:32:00+08:00"


@pytest.fixture
def cold_snapshot(tmp_path, isolated_profile_lease_factory):
    document, _, _ = _case()
    store = SnapshotStore(
        tmp_path / "imports",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=CUTOFF,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    return store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)


def _reading(lower, upper):
    return ClockReading(
        datetime.fromisoformat(lower),
        datetime.fromisoformat(upper),
        LATE_CLOCK,
    )


def _build(snapshot, reading, *, instrument_ids=(INSTRUMENT_ID,), trading_day=DAY):
    return build_daily_close_marks(
        snapshot,
        account_id=ACCOUNT_ID,
        ledger_version=7,
        instrument_ids=list(instrument_ids),
        trading_day=trading_day,
        reading=reading,
    )


def _manifest_row(snapshot, *, instrument_id=INSTRUMENT_ID):
    manifest = json.loads(snapshot.source_evidence_json)
    row = next(
        item
        for item in manifest["rows"]
        if item["domain"] == "MARKET"
        and item["instrument_id"] == instrument_id
        and item["record_date"] == DAY
        and item["price_basis"] == "RAW"
    )
    return manifest, row


def _rebind_capture(snapshot, *, instrument_id=INSTRUMENT_ID, stamp=None, producer=None):
    """Rebind one RAW capture key after changing a single declared fact.

    The response bytes and every body hash stay untouched; only the capture
    identity and the row that points at it are rewritten, which is exactly the
    controlled mutation these checks need.
    """
    manifest, row = _manifest_row(snapshot, instrument_id=instrument_id)
    old_id = row["response_id"]
    capture = dict(manifest["captures"][old_id])
    if stamp is not None:
        capture["acquired_at_start"] = stamp
        capture["acquired_at_end"] = stamp
    if producer is not None:
        capture["provider_id"] = producer
        row["provider_id"] = producer
    new_id = hashlib.sha256(
        json.dumps(
            capture, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ).encode("utf-8")
    ).hexdigest()
    manifest["captures"].pop(old_id)
    manifest["captures"][new_id] = capture
    for item in manifest["rows"]:
        for key in ("response_id", "first_observation_response_id"):
            if item.get(key) == old_id:
                item[key] = new_id
    return replace(
        snapshot,
        source_evidence_json=json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
    )


def _two_instrument_snapshot(tmp_path, isolated_profile_lease_factory):
    _, quote, adjusted = _case()
    row = json.loads(quote.source_row_json)
    row["股票代码"] = "000001"
    body = json.loads(quote.source_response.body)
    body["data"]["code"] = "000001"
    body["data"]["market"] = 0
    quote2 = replace(
        quote,
        instrument_id=SECOND_ID,
        symbol="000001",
        source_row_json=json.dumps(row, ensure_ascii=False),
        raw_row_sha256=canonical_row_sha256(row),
        source_response=replace(
            quote.source_response,
            instrument_id=SECOND_ID,
            body=json.dumps(body, ensure_ascii=False).encode(),
        ),
    )
    adjusted_row = json.loads(adjusted.source_row_json)
    adjusted_row["股票代码"] = "000001"
    adjusted_body = json.loads(adjusted.source_response.body)
    adjusted_body["data"]["code"] = "000001"
    adjusted_body["data"]["market"] = 0
    adjusted2 = replace(
        adjusted,
        instrument_id=SECOND_ID,
        symbol="000001",
        source_row_json=json.dumps(adjusted_row, ensure_ascii=False),
        raw_row_sha256=canonical_row_sha256(adjusted_row),
        source_response=replace(
            adjusted.source_response,
            instrument_id=SECOND_ID,
            body=json.dumps(adjusted_body, ensure_ascii=False).encode(),
        ),
    )
    rebuilt = json.loads(
        EfinanceAshareProvider.snapshot_document(
            (quote, quote2),
            (adjusted, adjusted2),
            snapshot_id="CONTROLLED-source-evidence",
            revision_id="CONTROLLED-r1",
            snapshot_at=CUTOFF,
            observed_at=CUTOFF,
        )
    )
    store = SnapshotStore(
        tmp_path / "imports-two",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    saved = store.import_json(
        json.dumps(rebuilt, ensure_ascii=False).encode(),
        knowledge_cutoff=CUTOFF,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    return store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)


def test_late_reading_keeps_original_receipt_and_binds_the_late_cutoff(
    cold_snapshot, monkeypatch
):
    reading = _reading(LATE_LOWER, LATE_UPPER)
    original = daily_module.project_snapshot_model_input_evidence
    calls = []

    def observe(snapshot, **kwargs):
        calls.append(kwargs)
        return original(snapshot, **kwargs)

    monkeypatch.setattr(daily_module, "project_snapshot_model_input_evidence", observe)
    valuation = _build(cold_snapshot, reading)

    assert len(calls) == 1
    assert calls[0]["knowledge_cutoff"] == reading.lower
    assert valuation["target_date"] == DAY
    assert valuation["clock_origin"] == LATE_CLOCK
    assert valuation["provider_id"] == PROVIDER_ID
    mark = valuation["marks"][0]
    assert mark["event_time"] == f"{DAY}T15:00:00+08:00"
    assert mark["received_at"] == f"{DAY}T16:00:00+08:00"
    assert mark["price"] == "10.5"
    assert mark["price_basis"] == "RAW"
    assert mark["bar_interval"] == "1d"
    assert mark["daily_bar_complete"] is True
    unsigned = dict(valuation)
    digest = unsigned.pop("digest")
    assert digest == hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()


def test_receipt_on_a_later_day_is_kept_as_the_actual_capture_time(cold_snapshot):
    stamp = f"{NEXT_DAY}T09:30:00+08:00"
    selected = _rebind_capture(cold_snapshot, stamp=stamp)
    valuation = _build(selected, _reading(LATE_LOWER, LATE_UPPER))
    mark = valuation["marks"][0]
    assert mark["received_at"] == stamp
    assert not mark["received_at"].startswith(DAY)
    assert valuation["target_date"] == DAY
    assert mark["event_time"] == f"{DAY}T15:00:00+08:00"


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        (f"{PREV_DAY}T16:01:00+08:00", f"{PREV_DAY}T16:02:00+08:00"),
        (f"{DAY}T15:04:00+08:00", f"{DAY}T15:05:00+08:00"),
    ],
)
def test_reading_before_target_day_completion_is_rejected(cold_snapshot, lower, upper):
    with pytest.raises(PaperDailyValuationError, match="DAILY_CLOSE_CLOCK_INVALID"):
        _build(cold_snapshot, _reading(lower, upper))


@pytest.mark.parametrize(
    ("stamp", "lower", "upper", "expected"),
    [
        (
            f"{DAY}T15:04:59+08:00",
            LATE_LOWER,
            LATE_UPPER,
            "DAILY_CLOSE_SOURCE_TIME_INVALID",
        ),
        (
            f"{NEXT_DAY}T09:30:00+08:00",
            f"{NEXT_DAY}T09:00:00+08:00",
            f"{NEXT_DAY}T09:05:00+08:00",
            "DAILY_CLOSE_SOURCE_EVIDENCE_INVALID",
        ),
    ],
)
def test_receipt_before_completion_or_after_the_reading_is_rejected(
    cold_snapshot, stamp, lower, upper, expected
):
    selected = _rebind_capture(cold_snapshot, stamp=stamp)
    with pytest.raises(PaperDailyValuationError, match=expected):
        _build(selected, _reading(lower, upper))


def test_snapshot_container_is_never_used_as_the_producer(cold_snapshot):
    container = replace(
        cold_snapshot, source=replace(cold_snapshot.source, provider_id=CONTAINER_ID)
    )
    assert CONTAINER_ID != PROVIDER_ID
    valuation = _build(container, _reading(LATE_LOWER, LATE_UPPER))
    assert valuation["provider_id"] == PROVIDER_ID
    assert [mark["provider_id"] for mark in valuation["marks"]] == [PROVIDER_ID]


def test_two_instrument_scope_rejects_a_mixed_producer(
    tmp_path, isolated_profile_lease_factory
):
    cold = _two_instrument_snapshot(tmp_path, isolated_profile_lease_factory)
    reading = _reading(LATE_LOWER, LATE_UPPER)
    ids = [INSTRUMENT_ID, SECOND_ID]
    valuation = _build(cold, reading, instrument_ids=ids)
    assert valuation["instrument_ids"] == ids
    assert [mark["instrument_id"] for mark in valuation["marks"]] == ids
    assert [mark["provider_id"] for mark in valuation["marks"]] == [
        PROVIDER_ID,
        PROVIDER_ID,
    ]

    forged = _rebind_capture(cold, instrument_id=SECOND_ID, producer=OTHER_PRODUCER_ID)
    with pytest.raises(
        PaperDailyValuationError, match="DAILY_CLOSE_SOURCE_PROVIDER_MISMATCH"
    ):
        _build(forged, reading, instrument_ids=ids)
