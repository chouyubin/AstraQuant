"""CONTROLLED offline D013 valuation checks; no source/model/execution grant."""
from dataclasses import replace
from datetime import date, datetime
import json

import pytest

from aq_next.data.free_market_data import (
    EFINANCE_PROVIDER_ID,
    EfinanceAshareProvider,
    canonical_row_sha256,
)
from aq_next.data.paper_daily_decision_valuation import (
    PaperDailyDecisionValuationError,
    build_daily_decision_marks,
)
from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.daily_decision_valuation import validate_daily_decision_marks
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.persistence.ledger import ClockReading
from test_snapshot_source_evidence import CUTOFF, _case


DAY = "2026-09-21"
INSTRUMENT_ID = "CN.SH.600000"
ACCOUNT_ID = "controlled-decision"
PROVIDER_ID = "efinance-eastmoney@0.5.9"
TRADING_DAYS = (DAY, "2026-09-22", "2026-09-23")
CUTOFF_TEXT = "2026-09-21T16:00:00+08:00"


def _policy():
    return paper_default_daily_policy_from_config(
        policy_id="controlled-daily-decision",
        known_at="2026-09-21T15:05:00+08:00",
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )


def _cold_snapshot(tmp_path, isolated_profile_lease_factory, *, cutoff=CUTOFF):
    document, _, _ = _case()
    store = SnapshotStore(
        tmp_path / "imports",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=cutoff,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    return store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=cutoff)


def _reading(lower="16:01:00", upper="16:02:00", *, day=DAY):
    return ClockReading(
        datetime.fromisoformat(f"{day}T{lower}+08:00"),
        datetime.fromisoformat(f"{day}T{upper}+08:00"),
        "CONTROLLED_DECISION_CLOCK",
    )


def _args(*, cutoff=CUTOFF_TEXT, decision=None, target="2026-09-22",
          days=TRADING_DAYS, reading=None, ids=(INSTRUMENT_ID,)):
    return dict(
        account_id=ACCOUNT_ID,
        ledger_version=7,
        instrument_ids=ids,
        target_date=target,
        trading_days=days,
        knowledge_cutoff=cutoff,
        decision_at=decision or cutoff,
        policy=_policy(),
        reading=reading or _reading(),
    )


def _case_for_day(day):
    """Rebuild the controlled source fixture on another real trading date."""
    document, quote, adjusted = _case()
    row = json.loads(quote.source_row_json)
    row["日期"] = day
    body = json.loads(quote.source_response.body)
    fields = body["data"]["klines"][0].split(",")
    fields[0] = day
    body["data"]["klines"][0] = ",".join(fields)
    body_bytes = json.dumps(body, ensure_ascii=False).encode()
    stamp = f"{day}T16:00:00+08:00"
    response = replace(
        quote.source_response,
        body=body_bytes,
        acquired_at_start=stamp,
        acquired_at_end=stamp,
    )
    quote = replace(
        quote,
        trade_date=date.fromisoformat(day),
        source_row_json=json.dumps(row, ensure_ascii=False),
        raw_row_sha256=canonical_row_sha256(row),
        source_response=response,
    )
    adjusted_row = json.loads(adjusted.source_row_json)
    adjusted_row["日期"] = day
    adjusted_body = json.loads(adjusted.source_response.body)
    adjusted_fields = adjusted_body["data"]["klines"][0].split(",")
    adjusted_fields[0] = day
    adjusted_body["data"]["klines"][0] = ",".join(adjusted_fields)
    adjusted_response = replace(
        adjusted.source_response,
        body=json.dumps(adjusted_body, ensure_ascii=False).encode(),
        acquired_at_start=stamp,
        acquired_at_end=stamp,
    )
    adjusted = replace(
        adjusted,
        trade_date=date.fromisoformat(day),
        source_row_json=json.dumps(adjusted_row, ensure_ascii=False),
        raw_row_sha256=canonical_row_sha256(adjusted_row),
        source_response=adjusted_response,
    )
    snapshot_at = datetime.fromisoformat(stamp)
    document = json.loads(
        EfinanceAshareProvider.snapshot_document(
            (quote,),
            (adjusted,),
            snapshot_id="CONTROLLED-source-evidence",
            revision_id="CONTROLLED-r1",
            snapshot_at=snapshot_at,
            observed_at=snapshot_at,
        )
    )
    return (
        attach_snapshot_source_evidence(document, (quote,), (adjusted,)),
        datetime.fromisoformat(stamp),
    )


def test_cold_store_builds_exact_d013_marks_and_original_validator_accepts(
    tmp_path, isolated_profile_lease_factory, monkeypatch
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    container = replace(
        cold, source=replace(cold.source, provider_id="controlled-container")
    )
    reading = _reading()
    args = _args(reading=reading)
    valuation = build_daily_decision_marks(container, **args)

    assert valuation["schema"] == "AQN-PAPER-VALUATION-MARKS/1"
    assert valuation["daily_decision_contract_id"] == (
        "AQN-PAPER-DAILY-DECISION-VALUATION/1"
    )
    assert valuation["valuation_purpose"] == "DAILY_DECISION_REFERENCE"
    assert valuation["market_input_day"] == DAY
    assert valuation["knowledge_cutoff"] == CUTOFF_TEXT
    assert valuation["decision_at"] == CUTOFF_TEXT
    assert valuation["clock_lower"] == reading.lower.isoformat()
    assert valuation["clock_upper"] == reading.upper.isoformat()
    assert valuation["valid_until"] == "2026-09-22T09:30:00+08:00"
    assert valuation["source_container_id"] == "controlled-container"
    assert valuation["provider_id"] == PROVIDER_ID
    assert valuation["snapshot_id"] == container.snapshot_id
    assert valuation["revision_id"] == container.revision_id
    assert valuation["content_hash"] == container.content_hash

    row = valuation["marks"][0]
    assert row["instrument_id"] == INSTRUMENT_ID
    assert row["price"] == "10.5"
    assert row["event_time"] == DAY + "T15:00:00+08:00"
    assert row["provider_id"] == PROVIDER_ID
    assert row["bar_interval"] == "1d"
    assert row["daily_bar_complete"] is True
    assert row["daily_bar"]["amount_cny"] == "12600"
    assert row["daily_bar"]["received_at"] == row["received_at"]
    assert row["raw_row_digest"] and row["response_body_sha256"]

    validate_daily_decision_marks(
        valuation,
        account_id=ACCOUNT_ID,
        ledger_version=7,
        instrument_ids=(INSTRUMENT_ID,),
        target_date="2026-09-22",
        trading_days=TRADING_DAYS,
        knowledge_cutoff=CUTOFF_TEXT,
        decision_at=CUTOFF_TEXT,
        policy=args["policy"],
        reading=reading,
    )


def test_weekend_decision_uses_friday_input_and_next_trading_day_open(
    tmp_path, isolated_profile_lease_factory
):
    document, snapshot_cutoff = _case_for_day("2026-09-18")
    weekend_cutoff = "2026-09-19T16:00:00+08:00"
    store = SnapshotStore(
        tmp_path / "weekend-imports",
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=datetime.fromisoformat(weekend_cutoff),
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    cold = store.load_imported_snapshot(
        saved.content_hash,
        knowledge_cutoff=datetime.fromisoformat(weekend_cutoff),
    )
    reading = ClockReading(
        datetime.fromisoformat("2026-09-19T16:01:00+08:00"),
        datetime.fromisoformat("2026-09-19T16:02:00+08:00"),
        "CONTROLLED_WEEKEND_CLOCK",
    )
    valuation = build_daily_decision_marks(
        cold,
        **_args(
            cutoff=weekend_cutoff,
            decision=weekend_cutoff,
            target="2026-09-21",
            days=("2026-09-17", "2026-09-18", "2026-09-21"),
            reading=reading,
        ),
    )
    assert valuation["market_input_day"] == "2026-09-18"
    assert valuation["valid_until"] == "2026-09-21T09:30:00+08:00"
    assert valuation["marks"][0]["daily_bar"]["trading_day"] == "2026-09-18"


def test_source_received_after_knowledge_cutoff_is_rejected(
    tmp_path, isolated_profile_lease_factory
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    reading = _reading()
    with pytest.raises(
        PaperDailyDecisionValuationError,
        match="DAILY_DECISION_SOURCE_FUTURE",
    ):
        build_daily_decision_marks(
            cold,
            **_args(
                cutoff="2026-09-21T15:40:00+08:00",
                decision="2026-09-21T15:50:00+08:00",
                reading=reading,
            ),
        )


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("adjusted_only", "DAILY_DECISION_RAW_BAR_UNAVAILABLE"),
        ("wrong_unit", "DAILY_DECISION_SOURCE_EVIDENCE_INVALID"),
        ("tampered_body", "DAILY_DECISION_SOURCE_EVIDENCE_INVALID"),
    ],
)
def test_adjusted_unit_or_source_tamper_is_stably_unknown(
    tmp_path, isolated_profile_lease_factory, kind, expected
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    if kind == "adjusted_only":
        cold = replace(cold, raw_prices=())
    elif kind == "wrong_unit":
        manifest = json.loads(cold.source_evidence_json)
        row = next(
            item
            for item in manifest["rows"]
            if item["domain"] == "MARKET"
            and item["instrument_id"] == INSTRUMENT_ID
            and item["price_basis"] == "RAW"
            and item["record_date"] == DAY
        )
        row["field_sources"]["close"]["unit"] = "CNY"
        cold = replace(
            cold,
            source_evidence_json=json.dumps(
                manifest,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ),
        )
    else:
        manifest = json.loads(cold.source_evidence_json)
        body_hash = next(iter(manifest["bodies"]))
        manifest["bodies"][body_hash] = "e30="
        cold = replace(
            cold,
            source_evidence_json=json.dumps(
                manifest,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
            ),
        )

    with pytest.raises(PaperDailyDecisionValuationError, match=expected):
        build_daily_decision_marks(cold, **_args())


def test_missing_selected_instrument_is_not_invented(
    tmp_path, isolated_profile_lease_factory
):
    cold = _cold_snapshot(tmp_path, isolated_profile_lease_factory)
    with pytest.raises(
        PaperDailyDecisionValuationError,
        match="DAILY_DECISION_RAW_BAR_UNAVAILABLE",
    ):
        build_daily_decision_marks(
            cold,
            **_args(ids=("CN.SH.600001",)),
        )
