"""Controlled SDK -> daily quote -> immutable snapshot -> cold evidence checks."""

from contextlib import nullcontext
from datetime import date, datetime
import hashlib
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from aq_next.data.akshare_free_market_data import AkshareAshareProvider
from aq_next.data.baostock_free_market_data import BaoStockAshareProvider, _BAOSTOCK_FIELDS
from aq_next.data.free_market_data import EfinanceAshareProvider, daily_bar_available_at
from aq_next.data.snapshot_source_evidence import (
    SnapshotSourceEvidenceError,
    validate_snapshot_source_evidence,
)
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from test_market_fallback_source_rows import _yahoo_quote


CUTOFF = datetime.fromisoformat("2026-10-09T18:00:00+08:00")


def _hash(value):
    return hashlib.sha256(json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False,
    ).encode()).hexdigest()


def _baostock_pair():
    def query(code, fields, **kwargs):
        flag = kwargs["adjustflag"]
        values = (
            "2026-10-08", code,
            *(('8', '9.6', '7.2', '8.8') if flag == '2' else ('10', '12', '9', '11')),
            "9.5", "2300", "25300", flag, "0.5", "1", "1.2", "0",
        )
        iterator = iter([list(values)])
        result = SimpleNamespace(fields=list(_BAOSTOCK_FIELDS), error_code="0")

        def next_row():
            result.current = next(iterator, None)
            return result.current is not None

        result.next = next_row
        result.get_row_data = lambda: result.current
        return result

    provider = BaoStockAshareProvider(
        client=SimpleNamespace(
            login=lambda: SimpleNamespace(error_code="0"),
            logout=lambda: SimpleNamespace(error_code="0"),
            query_history_k_data_plus=query,
        ),
        _request_budget=SimpleNamespace(session=lambda **kwargs: nullcontext(SimpleNamespace(
            before_network_call=lambda **kwargs: None, finish=lambda: None,
        ))),
    )
    raw, = provider.fetch_daily(("600519.SH",), begin="2026-10-08", end="2026-10-08")
    adjusted, = provider.fetch_daily(("600519.SH",), begin="2026-10-08", end="2026-10-08", adjusted=True)
    return raw, adjusted


def _akshare_pair(*, eastmoney):
    def frame(**kwargs):
        op, high, low, close = (8, 9.6, 7.2, 8.8) if kwargs["adjust"] == "qfq" else (10, 12, 9, 11)
        row = (
            {"股票代码": "920001", "股票名称": "controlled", "日期": "2026-10-08",
             "开盘": op, "最高": high, "最低": low, "收盘": close,
             "成交量": 23, "成交额": 25300, "换手率": 0.5}
            if eastmoney else
            {"date": "2026-10-08", "open": op, "high": high, "low": low, "close": close,
             "volume": 2300, "amount": 25300, "turnover": 0.005}
        )
        return pd.DataFrame([row])

    provider = object.__new__(AkshareAshareProvider)
    provider._client = SimpleNamespace(stock_zh_a_hist=frame, stock_zh_a_hist_tx=frame)
    symbol = "920001.BJ" if eastmoney else "600519.SH"
    raw, = provider.fetch_daily((symbol,), begin="20261008", end="20261008")
    adjusted, = provider.fetch_daily((symbol,), begin="20261008", end="20261008", adjusted=True)
    return raw, adjusted


def _pair(source):
    if source == "efinance":
        provider = object.__new__(EfinanceAshareProvider)

        def history(quote_id, **kwargs):
            op, high, low, close = ("8", "9.6", "7.2", "8.8") if kwargs["fqt"] == 1 else ("10", "12", "9", "11")
            return ({"股票代码": quote_id.split(".")[-1], "股票名称": "controlled",
                     "日期": "2026-10-08", "开盘": op, "最高": high, "最低": low, "收盘": close,
                     "成交量": "23", "成交额": "25300", "换手率": "0.5"},)

        provider._client = SimpleNamespace(stock=SimpleNamespace(get_quote_history=history))
        raw, = provider.fetch_daily(("600519.SH",), begin="20261008", end="20261008")
        adjusted, = provider.fetch_daily(("600519.SH",), begin="20261008", end="20261008", adjusted=True)
        return raw, adjusted
    if source == "baostock":
        return _baostock_pair()
    if source in {"akshare-em", "akshare-tx"}:
        return _akshare_pair(eastmoney=source == "akshare-em")
    return _yahoo_quote()[1], _yahoo_quote(adjusted=True)[1]


def _document(source):
    raw, adjusted = _pair(source)
    document = json.loads(EfinanceAshareProvider.snapshot_document(
        (raw,), (adjusted,), snapshot_id="CONTROLLED-SDK-" + source,
        revision_id="CONTROLLED-SDK-R1-" + source, snapshot_at=CUTOFF, observed_at=CUTOFF,
        provider_id=raw.provider_id, locator="controlled://sdk",
        adjusted_version=adjusted.adjustment + "@" + adjusted.provider_contract_id,
    ))
    return document


@pytest.mark.parametrize("source", ["baostock", "akshare-em", "akshare-tx", "yahoo"])
def test_sdk_quote_to_original_store_cold_read_preserves_values_units_and_limits(
    source, tmp_path, isolated_profile_lease_factory,
):
    document = _document(source)
    store = SnapshotStore(tmp_path / "imports", profile_lease=isolated_profile_lease_factory(tmp_path))
    saved = store.import_json(json.dumps(document, ensure_ascii=False).encode(), knowledge_cutoff=CUTOFF,
                              source_origin=SourceOrigin.OBSERVED_FREE)
    cold = store.load_imported_snapshot(saved.content_hash, knowledge_cutoff=CUTOFF)
    evidence = json.loads(cold.source_evidence_json)
    assert cold.source.origin is SourceOrigin.IMPORTED_UNVERIFIED
    assert evidence["rights_status"] == "RIGHTS_UNKNOWN"
    assert evidence["source_authenticity"] == "UNVERIFIED"
    assert evidence["bodies"] == {} and evidence["captures"] == {}
    entry = next(row for row in evidence["rows"] if row["price_basis"] == "RAW")
    assert entry["capture_status"] == "ROW_ONLY"
    assert entry["verification_status"] == "ROW_RENORMALIZED"
    assert {"RAW_RESPONSE_UNAVAILABLE", "SOURCE_PUBLICATION_UNVERIFIED"}.issubset(entry["limitations"])
    if source in {"akshare-em", "akshare-tx", "yahoo"}:
        assert "SOURCE_ADJUSTMENT_ECHO_UNAVAILABLE" in entry["limitations"]
    if source in {"akshare-em", "akshare-tx", "yahoo"}:
        assert "SOURCE_SECURITY_ID_UNAVAILABLE" in entry["limitations"]
    if source == "baostock":
        assert "SOURCE_SECURITY_ID_UNAVAILABLE" not in entry["limitations"]
        assert "SOURCE_ADJUSTMENT_ECHO_UNAVAILABLE" not in entry["limitations"]
    assert entry["source_adjustment"] == {
        "baostock": "RAW_BAOSTOCK_UNADJUSTED_3", "akshare-em": "RAW_AKSHARE_EM",
        "akshare-tx": "RAW_AKSHARE_TX", "yahoo": "RAW_YAHOO_FINANCE",
    }[source]
    assert entry["field_sources"]["close"]["unit"] == "CNY_PER_SHARE"
    assert entry["field_sources"]["volume"] == {
        "upstream_field": "成交量" if source == "akshare-em" else "Volume" if source == "yahoo" else "volume",
        "unit": "SHARE", "conversion": "LOT_100_TO_SHARE" if source == "akshare-em" else "IDENTITY",
    }
    assert entry["availability"]["source_available_at"] is None
    assert datetime.fromisoformat(entry["availability"]["snapshot_available_at"]) == daily_bar_available_at(date(2026, 10, 8))
    if source.startswith("akshare"):
        assert entry["field_sources"]["amount_cny"]["unit"] == "CNY"
        assert entry["field_sources"]["turnover_rate_pct"]["unit"] == "PERCENT"
    if source == "yahoo":
        assert cold.instruments[0].name == "600519"
        adjusted = next(row for row in evidence["rows"] if row["price_basis"] == "RESEARCH_ADJUSTED")
        assert adjusted["verification_status"] == "ROW_UNAVAILABLE"
    assert cold.raw_prices[0].volume == 2300
    assert str(cold.raw_prices[0].close) in {"11", "11.0"}


@pytest.mark.parametrize("source,field,value", [
    ("baostock", "close", "10.9"), ("baostock", "volume", 2301),
    ("akshare-em", "volume", 23), ("akshare-tx", "turnover_rate_pct", "0.005"),
    ("yahoo", "close", "10.9"),
])
def test_sdk_cold_validator_rejects_normalized_value_change_even_after_rehash(source, field, value):
    document = _document(source)
    row = document["prices"]["raw"][0]
    row[field] = value
    entry = next(item for item in document["source_evidence"]["rows"] if item["price_basis"] == "RAW")
    entry["normalized_row_sha256"] = _hash(row)
    with pytest.raises(SnapshotSourceEvidenceError, match="MISMATCH|RENORMALIZATION"):
        validate_snapshot_source_evidence(document)


@pytest.mark.parametrize("source,field,value", [
    ("baostock", "code", "sz.000001"), ("baostock", "date", "2026-10-07"),
    ("baostock", "adjustflag", "2"), ("yahoo", "Date", "2026-10-07"),
])
def test_sdk_cold_validator_rejects_changed_source_identity_date_or_adjustflag(source, field, value):
    document = _document(source)
    entry = next(item for item in document["source_evidence"]["rows"] if item["price_basis"] == "RAW")
    source_row = json.loads(entry["source_row_json"])
    source_row[field] = value
    entry["source_row_json"] = json.dumps(source_row, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    entry["source_row_sha256"] = _hash(source_row)
    with pytest.raises(SnapshotSourceEvidenceError, match="MISMATCH|RENORMALIZATION"):
        validate_snapshot_source_evidence(document)


@pytest.mark.parametrize("source", ["efinance", "baostock", "akshare-em", "akshare-tx", "yahoo"])
def test_known_raw_and_adjusted_quotes_cannot_be_swapped_between_snapshot_slots(source):
    raw, adjusted = _pair(source)
    with pytest.raises(SnapshotSourceEvidenceError, match="ADJUSTMENT_BASIS_MISMATCH"):
        EfinanceAshareProvider.snapshot_document(
            (adjusted,), (raw,), snapshot_id="CONTROLLED-swapped-" + source,
            revision_id="CONTROLLED-swapped-r1-" + source, snapshot_at=CUTOFF, observed_at=CUTOFF,
            provider_id=raw.provider_id, adjusted_version=adjusted.adjustment + "@" + adjusted.provider_contract_id,
        )


def test_cold_validator_rechecks_saved_quote_adjustment_and_local_availability():
    document = _document("baostock")
    entry = next(row for row in document["source_evidence"]["rows"] if row["price_basis"] == "RAW")
    entry["source_adjustment"] = "RESEARCH_BAOSTOCK_FORWARD_ADJUSTED_2"
    with pytest.raises(SnapshotSourceEvidenceError, match="ADJUSTMENT_BASIS_MISMATCH"):
        validate_snapshot_source_evidence(document)
    document = _document("akshare-tx")
    row = document["prices"]["raw"][0]
    row["available_at"] = "2026-10-08T14:00:00+08:00"
    entry = next(item for item in document["source_evidence"]["rows"] if item["price_basis"] == "RAW")
    entry["normalized_row_sha256"] = _hash(row)
    entry["availability"]["snapshot_available_at"] = row["available_at"]
    with pytest.raises(SnapshotSourceEvidenceError, match="AVAILABILITY_MISMATCH"):
        validate_snapshot_source_evidence(document)


@pytest.mark.parametrize(("raw_day", "qfq_day", "expected"), [
    ("2026-10-09", "2026-10-08", True),
    ("2026-10-08", "2026-10-08", False),
    ("2026-10-09", "2026-10-09", False),
])
def test_tencent_daily_lag_diagnosis_requires_distinct_raw_and_qfq_evidence(raw_day, qfq_day, expected):
    from base64 import b64encode
    from aq_next.data import snapshot_source_evidence as evidence

    manifest = {"bodies": {}, "captures": {}}
    for basis, day, branch in (("RAW", raw_day, "day"), ("RESEARCH_ADJUSTED", qfq_day, "qfqday")):
        body = b"kline=" + json.dumps({"code": 0, "data": {"sh600519": {
            branch: [[day, "10", "11", "12", "9", "23", "0", "0.5", "2.53"]],
        }}}).encode()
        body_hash = hashlib.sha256(body).hexdigest()
        meta = {"provider_id": evidence._AK_PROVIDER, "provider_contract_id": evidence._AK_TX_CONTRACT,
                "upstream": "TENCENT", "instrument_id": "CN.SH.600519", "price_basis": basis,
                "clock_basis": "TRUSTED_CLOCK", "acquired_at_start": CUTOFF.isoformat(),
                "acquired_at_end": CUTOFF.isoformat(), "body_sha256": body_hash}
        manifest["captures"][_hash(meta)] = meta
        manifest["bodies"][body_hash] = b64encode(body).decode()
    snapshot = SimpleNamespace(source_evidence_json=json.dumps(manifest), knowledge_cutoff=CUTOFF)
    assert evidence.tencent_daily_adjusted_day_missing(
        snapshot, instrument_id="CN.SH.600519", trade_day="2026-10-09",
    ) is expected

    # Unverified or later captures cannot change the refusal.
    snapshot.knowledge_cutoff = datetime.fromisoformat("2026-10-09T17:59:59+08:00")
    assert evidence.tencent_daily_adjusted_day_missing(
        snapshot, instrument_id="CN.SH.600519", trade_day="2026-10-09",
    ) is False
