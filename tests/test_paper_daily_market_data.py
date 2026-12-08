"""CONTROLLED offline RAW daily-bar checks; no source/model/Paper grant claim."""
from dataclasses import replace
from datetime import datetime
import hashlib
import json

import pytest

import aq_next.data.paper_daily_market_data as market_module
from aq_next.data.akshare_free_market_data import (
    AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    AKSHARE_TENCENT_CONTRACT_ID,
)
from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.paper_daily_market_data import (
    PaperDailyMarketDataError,
    build_daily_open_bar,
    supported_daily_fact_provider_contract_ids,
)
from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.daily_open_simulation import DailyOpenBar
from aq_next.persistence.ledger import ClockReading
from test_snapshot_source_evidence import CUTOFF, _case


DAY = "2026-09-21"
INSTRUMENT_ID = "CN.SH.600000"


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


def _reading(lower="16:01:00", upper="16:02:00", *, day=DAY):
    return ClockReading(
        datetime.fromisoformat(f"{day}T{lower}+08:00"),
        datetime.fromisoformat(f"{day}T{upper}+08:00"),
        "CONTROLLED_TEST_CLOCK",
    )


def _manifest_row(snapshot, *, price_basis="RAW"):
    manifest = json.loads(snapshot.source_evidence_json)
    rows = [
        item
        for item in manifest["rows"]
        if item["domain"] == "MARKET"
        and item["instrument_id"] == INSTRUMENT_ID
        and item["record_date"] == DAY
        and item["price_basis"] == price_basis
    ]
    assert len(rows) == 1
    return manifest, rows[0]


def _rewrite_evidence(snapshot, mutate):
    manifest, _ = _manifest_row(snapshot)
    mutate(manifest)
    return replace(
        snapshot,
        source_evidence_json=json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
    )


def test_cold_store_projects_all_raw_fields_units_and_original_digests(
    cold_snapshot, monkeypatch
):
    original = market_module.project_snapshot_model_input_evidence
    calls = []

    def observe(snapshot, **kwargs):
        calls.append(kwargs)
        return original(snapshot, **kwargs)

    monkeypatch.setattr(
        market_module,
        "project_snapshot_model_input_evidence",
        observe,
    )
    bar = build_daily_open_bar(
        cold_snapshot,
        instrument_id=INSTRUMENT_ID,
        trading_day=DAY,
        observed_at=_reading(),
    )

    assert isinstance(bar, DailyOpenBar)
    assert len(calls) == 6
    assert [item["field"] for item in calls] == [
        "open",
        "high",
        "low",
        "close",
        "volume",
        "amount_cny",
    ]
    assert [json.loads(item["records_json"])[0]["unit"] for item in calls] == [
        "CNY_PER_SHARE",
        "CNY_PER_SHARE",
        "CNY_PER_SHARE",
        "CNY_PER_SHARE",
        "SHARE",
        "CNY",
    ]
    assert all(item["price_basis"] == "RAW" for item in calls)
    assert all(item["knowledge_cutoff"] == _reading().lower for item in calls)

    manifest, source_row = _manifest_row(cold_snapshot)
    capture = manifest["captures"][source_row["response_id"]]
    assert bar.as_dict() == {
        "instrument_id": INSTRUMENT_ID,
        "trading_day": DAY,
        "open": "10",
        "high": "11",
        "low": "9",
        "close": "10.5",
        "volume": 1200,
        "amount_cny": "12600",
        "provider_contract_id": EFINANCE_PROVIDER_ID,
        "source_row_digest": source_row["source_row_sha256"],
        "response_digest": capture["body_sha256"],
        "received_at": capture["acquired_at_end"],
        "daily_bar_complete": True,
    }
    assert type(bar.received_at) is datetime
    assert bar.received_at.tzinfo is not None
    assert bar.received_at.utcoffset() is not None
    assert DailyOpenBar.from_payload(bar.as_dict()) == bar

    assert supported_daily_fact_provider_contract_ids() == (
        EFINANCE_PROVIDER_ID,
        AKSHARE_TENCENT_CONTRACT_ID,
        AKSHARE_EASTMONEY_DAILY_CONTRACT_ID,
    )
    assert "FACTS_ONLY" in market_module.__doc__
    assert "registry" in market_module.__doc__
    assert "not a registry entry" in (
        market_module.supported_daily_fact_provider_contract_ids.__doc__
    )


def test_real_late_collection_keeps_actual_receipt_day_and_trading_day(
    tmp_path, isolated_profile_lease_factory
):
    document, quote, adjusted = _case()
    late_stamp = "2026-09-22T09:30:00+08:00"
    late_capture = replace(
        quote.source_response,
        acquired_at_start=late_stamp,
        acquired_at_end=late_stamp,
    )
    document.pop("source_evidence")
    document = attach_snapshot_source_evidence(
        document,
        (replace(quote, source_response=late_capture),),
        (
            replace(
                adjusted,
                source_response=replace(
                    adjusted.source_response,
                    acquired_at_start=late_stamp,
                    acquired_at_end=late_stamp,
                ),
            ),
        ),
    )

    observed = ClockReading(
        datetime.fromisoformat("2026-09-22T09:35:00+08:00"),
        datetime.fromisoformat("2026-09-22T09:36:00+08:00"),
        "CONTROLLED_LATE_CLOCK",
    )
    lease = isolated_profile_lease_factory(tmp_path)
    store = SnapshotStore(
        tmp_path / "late-imports",
        profile_lease=lease,
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=observed.lower,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    snapshot = store.load_imported_snapshot(
        saved.content_hash,
        knowledge_cutoff=observed.lower,
    )

    bar = build_daily_open_bar(
        snapshot,
        instrument_id=INSTRUMENT_ID,
        trading_day=DAY,
        observed_at=observed,
    )
    assert bar.trading_day == DAY
    assert bar.received_at == datetime.fromisoformat(late_stamp)
    assert bar.received_at.date().isoformat() == "2026-09-22"
    assert bar.daily_bar_complete is True


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("missing", "DAILY_OPEN_SOURCE_EVIDENCE_MISSING"),
        ("tampered", "DAILY_OPEN_SOURCE_EVIDENCE_INVALID"),
        ("wrong_unit", "DAILY_OPEN_SOURCE_EVIDENCE_INVALID"),
        ("unsupported_contract", "DAILY_OPEN_SOURCE_CONTRACT_UNSUPPORTED"),
        ("adjusted_only", "DAILY_OPEN_RAW_BAR_UNAVAILABLE"),
        ("wrong_day", "DAILY_OPEN_RAW_BAR_UNAVAILABLE"),
    ],
)
def test_missing_tampered_wrong_unit_unsupported_or_wrong_row_is_unknown(
    cold_snapshot, kind, expected
):
    if kind == "missing":
        selected = replace(cold_snapshot, source_evidence_json=None)
    elif kind == "tampered":
        def mutate(manifest):
            body_hash = next(iter(manifest["bodies"]))
            manifest["bodies"][body_hash] = base64_b64encode(b'{"rc":1}')
        selected = _rewrite_evidence(cold_snapshot, mutate)
    elif kind == "wrong_unit":
        def mutate(manifest):
            row = next(
                item
                for item in manifest["rows"]
                if item["price_basis"] == "RAW"
                and item["record_date"] == DAY
            )
            row["field_sources"]["volume"]["unit"] = "CNY"
        selected = _rewrite_evidence(cold_snapshot, mutate)
    elif kind == "unsupported_contract":
        def mutate(manifest):
            row = next(
                item
                for item in manifest["rows"]
                if item["price_basis"] == "RAW"
                and item["record_date"] == DAY
            )
            capture = dict(manifest["captures"][row["response_id"]])
            row["provider_contract_id"] = "efinance-eastmoney@0.5.8"
            capture["provider_contract_id"] = "efinance-eastmoney@0.5.8"
            new_id = hashlib.sha256(
                json.dumps(
                    capture,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()
            manifest["captures"].pop(row["response_id"])
            manifest["captures"][new_id] = capture
            row["response_id"] = new_id
        selected = _rewrite_evidence(cold_snapshot, mutate)
    elif kind == "adjusted_only":
        selected = replace(cold_snapshot, raw_prices=())
    else:
        only_wrong_day = replace(
            cold_snapshot.raw_prices[0],
            trade_date=cold_snapshot.raw_prices[0].trade_date.fromordinal(
                cold_snapshot.raw_prices[0].trade_date.toordinal() - 1
            ),
        )
        selected = replace(cold_snapshot, raw_prices=(only_wrong_day,))

    with pytest.raises(PaperDailyMarketDataError, match=expected):
        build_daily_open_bar(
            selected,
            instrument_id=INSTRUMENT_ID,
            trading_day=DAY,
            observed_at=_reading(),
        )


def base64_b64encode(value):
    import base64

    return base64.b64encode(value).decode("ascii")


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("future_capture", "DAILY_OPEN_FUTURE_REJECTED"),
        ("early_capture", "DAILY_OPEN_CAPTURE_TOO_EARLY"),
        ("disordered_clock", "DAILY_OPEN_OBSERVED_CLOCK_INVALID"),
        ("empty_origin", "DAILY_OPEN_OBSERVED_CLOCK_INVALID"),
    ],
)
def test_future_early_or_untrusted_observed_clock_is_rejected(
    cold_snapshot, kind, expected
):
    selected = cold_snapshot
    reading = _reading()

    if kind == "future_capture":
        reading = _reading(lower="15:30:00", upper="15:31:00")
    elif kind == "early_capture":
        def mutate(manifest):
            row = next(
                item
                for item in manifest["rows"]
                if item["price_basis"] == "RAW"
                and item["record_date"] == DAY
            )
            capture = dict(manifest["captures"][row["response_id"]])
            capture["acquired_at_start"] = f"{DAY}T15:04:59+08:00"
            capture["acquired_at_end"] = f"{DAY}T15:04:59+08:00"
            new_id = hashlib.sha256(
                json.dumps(
                    capture,
                    ensure_ascii=False,
                    sort_keys=True,
                    separators=(",", ":"),
                ).encode("utf-8")
            ).hexdigest()
            manifest["captures"].pop(row["response_id"])
            manifest["captures"][new_id] = capture
            row["response_id"] = new_id
        selected = _rewrite_evidence(cold_snapshot, mutate)
    elif kind == "disordered_clock":
        reading = object.__new__(ClockReading)
        object.__setattr__(
            reading,
            "lower",
            datetime.fromisoformat(f"{DAY}T16:02:00+08:00"),
        )
        object.__setattr__(
            reading,
            "upper",
            datetime.fromisoformat(f"{DAY}T16:01:00+08:00"),
        )
        object.__setattr__(reading, "origin", "CONTROLLED_TEST_CLOCK")
    else:
        reading = ClockReading(
            datetime.fromisoformat(f"{DAY}T16:01:00+08:00"),
            datetime.fromisoformat(f"{DAY}T16:02:00+08:00"),
            "   ",
        )

    with pytest.raises(PaperDailyMarketDataError, match=expected):
        build_daily_open_bar(
            selected,
            instrument_id=INSTRUMENT_ID,
            trading_day=DAY,
            observed_at=reading,
        )


def test_missing_amount_stays_none_without_invented_zero_or_proof(
    cold_snapshot, monkeypatch
):
    selected = replace(
        cold_snapshot,
        raw_prices=(replace(cold_snapshot.raw_prices[0], amount_cny=None),),
    )
    original = market_module.project_snapshot_model_input_evidence
    calls = []

    def observe(snapshot, **kwargs):
        calls.append(kwargs["field"])
        return original(snapshot, **kwargs)

    monkeypatch.setattr(
        market_module,
        "project_snapshot_model_input_evidence",
        observe,
    )
    bar = build_daily_open_bar(
        selected,
        instrument_id=INSTRUMENT_ID,
        trading_day=DAY,
        observed_at=_reading(),
    )

    assert bar.amount_cny is None
    assert "amount_cny" not in calls
    assert len(calls) == 5