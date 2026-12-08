from __future__ import annotations

from dataclasses import replace
from datetime import datetime
import hashlib

import pytest

from aq_next.data.historical_source_receipts import (
    HistoricalSourceFetchReceipt,
    HistoricalSourceReceiptError,
    canonical_source_rows_bytes,
)


def _receipt(**overrides):
    row = {
        "date": "2026-09-16", "open": 10.0, "high": 11.0, "low": 9.0,
        "close": 10.5, "volume": 1000.0, "amount": 10500.0,
    }
    values = {
        "provider_id": "EFINANCE",
        "provider_contract_id": "efinance-eastmoney@0.5.9",
        "adapter_version": "aqn-backtest-history-source-adapter/1",
        "upstream": "https://push2his.eastmoney.com/api/qt/stock/kline/get",
        "symbol": "600519.SH",
        "instrument_id": "CN.SH.600519",
        "begin_date": "2026-09-16",
        "end_date": "2026-09-16",
        "adjustment": "raw",
        "query": {"params": {
            "beg": "20260916", "end": "20260916", "fqt": "0", "secid": "1.600519",
        }},
        "outcome": "SUCCESS",
        "acquired_at_start": "2026-10-11T09:00:00+08:00",
        "acquired_at_end": "2026-10-11T09:00:01+08:00",
        "evidence_kind": "HTTP_RESPONSE_BYTES",
        "evidence_bytes": b'{"rc":0,"data":{"klines":[]}}',
        "http_status": 200,
        "source_available_at": None,
        "source_revision_id": None,
        "row_dates": (row["date"],),
        "source_row_sha256": (hashlib.sha256(canonical_source_rows_bytes([row])).hexdigest(),),
        "normalized_row_set_sha256": None,
    }
    from aq_next.data.historical_source_receipts import cache_row_set_sha256
    values.update(overrides)
    if "query" not in overrides:
        if values["provider_id"] == "EFINANCE":
            values["query"] = {"params": {
                "beg": values["begin_date"].replace("-", ""),
                "end": values["end_date"].replace("-", ""),
                "fqt": "1" if values["adjustment"] == "qfq" else "0",
                "secid": "1.600519",
            }}
        else:
            values["query"] = {"provider_call": {
                "symbol": "sh600519",
                "start_date": values["begin_date"].replace("-", ""),
                "end_date": values["end_date"].replace("-", ""),
                "adjust": "qfq" if values["adjustment"] == "qfq" else "",
            }}
    values["normalized_row_set_sha256"] = cache_row_set_sha256(
        [row], symbol=values["symbol"], adjustment=values["adjustment"],
    )
    return HistoricalSourceFetchReceipt.create(**values)


def test_receipt_is_content_addressed_and_source_time_remains_unknown():
    receipt = _receipt()
    receipt.verify(provider_id="EFINANCE", symbol="600519.SH", adjustment="raw")
    record = receipt.as_dict()
    assert record["evidence_sha256"] == hashlib.sha256(receipt.evidence_bytes).hexdigest()
    assert record["source_available_at"] is None
    assert record["source_available_at_status"] == "UNKNOWN"
    assert record["source_revision_status"] == "UNKNOWN"
    assert record["rights_status"] == "RIGHTS_UNKNOWN"
    assert "15:05" not in str(record)
    assert receipt.content_digest == HistoricalSourceFetchReceipt.from_record(
        record, evidence_bytes=receipt.evidence_bytes,
    ).content_digest


def test_receipt_rejects_scope_range_and_adjustment_mismatch():
    receipt = _receipt()
    with pytest.raises(HistoricalSourceReceiptError, match="SOURCE_MISMATCH"):
        receipt.verify(provider_id="AKSHARE")
    with pytest.raises(HistoricalSourceReceiptError, match="RANGE_MISMATCH"):
        receipt.verify(begin_date="2026-09-15")
    with pytest.raises(HistoricalSourceReceiptError, match="ADJUSTMENT_MISMATCH"):
        receipt.verify(adjustment="qfq")
    with pytest.raises(HistoricalSourceReceiptError, match="ROW_OUT_OF_RANGE"):
        _receipt(begin_date="2026-09-15", end_date="2026-09-15")


def test_receipt_detects_evidence_and_request_tampering():
    receipt = _receipt()
    with pytest.raises(HistoricalSourceReceiptError, match="EVIDENCE_HASH_INVALID"):
        replace(receipt, evidence_bytes=b"tampered").verify()
    with pytest.raises(HistoricalSourceReceiptError, match="REQUEST_HASH_INVALID"):
        replace(receipt, request_digest="0" * 64).verify()


def test_transport_failure_keeps_no_response_and_unknown_source_times():
    failure = HistoricalSourceFetchReceipt.create(
        provider_id="AKSHARE",
        provider_contract_id="akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95",
        adapter_version="aqn-backtest-history-source-adapter/1",
        upstream="TENCENT",
        symbol="600519.SH",
        instrument_id="CN.SH.600519",
        begin_date="2026-09-16",
        end_date="2026-09-16",
        adjustment="raw",
        query={"provider_call": {
            "symbol": "sh600519", "start_date": "20260916",
            "end_date": "20260916", "adjust": "",
        }},
        outcome="TRANSPORT_ERROR",
        acquired_at_start="2026-10-11T09:00:00+08:00",
        acquired_at_end="2026-10-11T09:00:01+08:00",
        evidence_kind="NO_RESPONSE_BYTES",
        error_code="FREE_DATA_UPSTREAM_UNAVAILABLE",
        error_type="FreeMarketDataError",
    )
    failure.verify()
    assert failure.evidence_bytes is None
    assert failure.as_dict()["coverage_observation"] == "TRANSPORT_OUTCOME_UNOBSERVED"
    assert failure.source_available_at is None
    assert failure.source_revision_id is None


def test_different_source_range_adjustment_and_acquisition_make_distinct_receipts():
    baseline = _receipt()
    other_source = _receipt(
        provider_id="AKSHARE",
        provider_contract_id="akshare-stock-zh-a-hist-tx-tencent-daily@1.18.95",
        upstream="TENCENT",
        evidence_kind="SDK_CANONICAL_ROW_BYTES",
    )
    other_range = _receipt(end_date="2026-09-17")
    other_adjust = _receipt(adjustment="qfq")
    later_fetch = _receipt(
        acquired_at_start="2026-10-11T10:00:00+08:00",
        acquired_at_end="2026-10-11T10:00:01+08:00",
    )
    assert len({
        baseline.content_digest, other_source.content_digest, other_range.content_digest,
        other_adjust.content_digest, later_fetch.content_digest,
    }) == 5
