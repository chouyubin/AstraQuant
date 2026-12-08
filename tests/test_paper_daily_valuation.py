"""CONTROLLED offline assembly checks; no source/model/execution grant claim."""
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
import hashlib
import json

import pytest

import aq_next.data.paper_daily_valuation as daily_module
from aq_next.data.paper_daily_valuation import (
    PaperDailyValuationError,
    build_daily_close_marks,
)
from aq_next.data.snapshot_source_evidence import SourceResponseCapture
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.persistence.ledger import ClockReading, canonical
from test_snapshot_source_evidence import CUTOFF, _case


DAY = "2026-09-21"
INSTRUMENT_ID = "CN.SH.600000"
ACCOUNT_ID = "controlled-cycle"
PROVIDER_ID = "efinance-eastmoney@0.5.9"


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


def _reading(lower="16:01:00", upper="16:02:00"):
    return ClockReading(
        datetime.fromisoformat(f"{DAY}T{lower}+08:00"),
        datetime.fromisoformat(f"{DAY}T{upper}+08:00"),
        "CONTROLLED_TEST_CLOCK",
    )


def _ledger_state():
    return {
        "account_id": ACCOUNT_ID,
        "version": 7,
        "hard_lock": False,
        "timing_pending": False,
        "pending_commit": False,
        "pending_changes": False,
        "execution_status": "ACTIVE",
        "orders": {},
        "lots": [],
        "cash": "100000.00",
        "available_cash": "100000.00",
    }


def _manifest_row(snapshot, *, price_basis="RAW"):
    manifest = json.loads(snapshot.source_evidence_json)
    row = next(
        item for item in manifest["rows"]
        if item["domain"] == "MARKET"
        and item["instrument_id"] == INSTRUMENT_ID
        and item["record_date"] == DAY
        and item["price_basis"] == price_basis
    )
    return manifest, row


def _without_raw_response(snapshot):
    manifest, row = _manifest_row(snapshot)
    row["response_id"] = None
    return replace(
        snapshot,
        source_evidence_json=json.dumps(
            manifest, ensure_ascii=False, sort_keys=True, separators=(",", ":")
        ),
    )


def _with_capture_before_publication(snapshot):
    manifest, row = _manifest_row(snapshot)
    old_id = row["response_id"]
    capture = dict(manifest["captures"][old_id])
    stamp = f"{DAY}T15:04:59+08:00"
    capture["acquired_at_start"] = stamp
    capture["acquired_at_end"] = stamp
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


def test_cold_store_assembles_exact_marks_and_capture_daily_close_accepts(
    cold_snapshot, monkeypatch
):
    reading = _reading()
    bar = cold_snapshot.raw_bar(INSTRUMENT_ID, CUTOFF.date())
    manifest, source_row = _manifest_row(cold_snapshot)
    capture = manifest["captures"][source_row["response_id"]]
    original_projection = daily_module.project_snapshot_model_input_evidence
    calls = []

    def observe(snapshot, **kwargs):
        calls.append(kwargs)
        return original_projection(snapshot, **kwargs)

    monkeypatch.setattr(
        daily_module, "project_snapshot_model_input_evidence", observe
    )
    valuation = build_daily_close_marks(
        cold_snapshot,
        account_id=ACCOUNT_ID,
        ledger_version=7,
        instrument_ids=[INSTRUMENT_ID],
        trading_day=DAY,
        reading=reading,
    )

    assert len(calls) == 1
    assert calls[0]["knowledge_cutoff"] == reading.lower
    assert json.loads(calls[0]["records_json"]) == [{
        "value": "10.5",
        "unit": "CNY_PER_SHARE",
        "trade_date": DAY,
        "available_at": bar.available_at.isoformat(),
        "price_basis": "RAW",
    }]
    assert valuation == {
        "schema": "AQN-PAPER-VALUATION-MARKS/1",
        "account_id": ACCOUNT_ID,
        "ledger_version": 7,
        "target_date": DAY,
        "clock_origin": "CONTROLLED_TEST_CLOCK",
        "provider_id": PROVIDER_ID,
        "instrument_ids": [INSTRUMENT_ID],
        "marks": [{
            "instrument_id": INSTRUMENT_ID,
            "price": "10.5",
            "price_basis": "RAW",
            "event_time": DAY + "T15:00:00+08:00",
            "provider_id": PROVIDER_ID,
            "raw_row_digest": source_row["source_row_sha256"],
            "bar_interval": "1d",
            "daily_bar_complete": True,
            "received_at": capture["acquired_at_end"],
            "provider_contract_id": source_row["provider_contract_id"],
            "response_body_sha256": capture["body_sha256"],
        }],
        "valuation_purpose": "DAILY_CLOSE_NAV",
        "daily_close_contract_id": "AQN-PAPER-DAILY-CLOSE-NAV/1",
        "snapshot_id": cold_snapshot.snapshot_id,
        "revision_id": cold_snapshot.revision_id,
        "content_hash": cold_snapshot.content_hash,
        "digest": valuation["digest"],
    }
    unsigned = dict(valuation)
    digest = unsigned.pop("digest")
    assert digest == hashlib.sha256(canonical(unsigned).encode("utf-8")).hexdigest()

    inputs = RiskOrderContext.capture_daily_close(
        _ledger_state(),
        reading,
        policy_version=1,
        valuation=valuation,
    )
    facts = inputs.facts()
    assert facts["valuation"] == valuation
    assert facts["daily_close"]["trading_day"] == DAY
    assert facts["daily_close"]["source_received_at"] == {
        INSTRUMENT_ID: capture["acquired_at_end"],
    }


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("missing", "DAILY_CLOSE_SOURCE_EVIDENCE_MISSING"),
        ("invalid", "DAILY_CLOSE_SOURCE_EVIDENCE_INVALID"),
        ("no_response", "DAILY_CLOSE_SOURCE_EVIDENCE_INVALID"),
    ],
)
def test_missing_or_wrong_original_evidence_is_stably_unknown(
    cold_snapshot, kind, expected
):
    if kind == "missing":
        selected = replace(cold_snapshot, source_evidence_json=None)
    elif kind == "invalid":
        selected = replace(cold_snapshot, source_evidence_json="{}")
    else:
        selected = _without_raw_response(cold_snapshot)

    with pytest.raises(PaperDailyValuationError, match=expected):
        build_daily_close_marks(
            selected,
            account_id=ACCOUNT_ID,
            ledger_version=7,
            instrument_ids=[INSTRUMENT_ID],
            trading_day=DAY,
            reading=_reading(),
        )


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("adjusted_only", "DAILY_CLOSE_RAW_BAR_UNAVAILABLE"),
        ("wrong_day", "DAILY_CLOSE_RAW_BAR_UNAVAILABLE"),
        ("incomplete_capture", "DAILY_CLOSE_SOURCE_TIME_INVALID"),
        ("future_capture", "DAILY_CLOSE_SOURCE_EVIDENCE_INVALID"),
    ],
)
def test_adjusted_wrong_day_incomplete_or_future_source_cannot_be_rescued(
    cold_snapshot, kind, expected
):
    if kind == "adjusted_only":
        selected = replace(cold_snapshot, raw_prices=())
    elif kind == "wrong_day":
        only_wrong_day = replace(
            cold_snapshot.raw_prices[0], trade_date=CUTOFF.date().fromordinal(
                CUTOFF.date().toordinal() - 1
            )
        )
        selected = replace(cold_snapshot, raw_prices=(only_wrong_day,))
    elif kind == "incomplete_capture":
        selected = _with_capture_before_publication(cold_snapshot)
        reading = _reading()
    else:
        selected = cold_snapshot
        reading = _reading(lower="15:36:00", upper="15:37:00")

    if kind != "future_capture":
        reading = _reading()

    with pytest.raises(PaperDailyValuationError, match=expected):
        build_daily_close_marks(
            selected,
            account_id=ACCOUNT_ID,
            ledger_version=7,
            instrument_ids=[INSTRUMENT_ID],
            trading_day=DAY,
            reading=reading,
        )


def test_missing_holding_scope_or_untrusted_window_is_not_invented(cold_snapshot):
    with pytest.raises(PaperDailyValuationError, match="DAILY_CLOSE_SCOPE_MISSING"):
        build_daily_close_marks(
            cold_snapshot,
            account_id=ACCOUNT_ID,
            ledger_version=7,
            instrument_ids=(),
            trading_day=DAY,
            reading=_reading(),
        )
    early = ClockReading(
        datetime.fromisoformat(f"{DAY}T15:34:00+08:00"),
        datetime.fromisoformat(f"{DAY}T15:35:00+08:00"),
        "CONTROLLED_TEST_CLOCK",
    )
    with pytest.raises(PaperDailyValuationError, match="DAILY_CLOSE_CLOCK_INVALID"):
        build_daily_close_marks(
            cold_snapshot,
            account_id=ACCOUNT_ID,
            ledger_version=7,
            instrument_ids=[INSTRUMENT_ID],
            trading_day=DAY,
            reading=early,
        )