"""Per-symbol financial deadline: one slow symbol must not kill the round."""
import json
import time
from copy import deepcopy
from datetime import date
from decimal import Decimal

import pytest

from aq_next.data import baostock_observed_financials as bs
from aq_next.data.free_market_data import DailyQuote, EfinanceAshareProvider, canonical_row_sha256
from aq_next.data.observed_financials import FinancialDataError
from aq_next.data.snapshot_source_evidence import SourceResponseCapture, attach_snapshot_source_evidence
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from test_snapshot_source_evidence import CUTOFF, STAMP


def _body(code="sh.600000"):
    row = dict(zip(bs.SDK_FIELDS, (code, "2026-08-30", "2026-06-30", "0.048994",
        "0.297749", "", "41129000000.000000", "1.554382", "", "33305838300.00", "33305838300.00")))
    return {"schema": bs.SOURCE_RESPONSE_CONTRACT, "capture_kind": bs.CAPTURE_KIND,
            "request": {"code": code, "year": 2026, "quarter": 2},
            "fields": list(bs.SDK_FIELDS), "rows": [row]}


# Spawn start method pickles the target by name, so every worker must stay a
# module-level function; the child re-imports this module and therefore cannot
# read mutable module state set by the parent.
def _slow_worker(connection, request):
    """Complete the handshake, then never answer inside the symbol budget."""
    connection.send_bytes(b"READY")
    assert connection.recv_bytes(8) == b"SEND"
    time.sleep(30)


def _healthy_worker(connection, request):
    connection.send_bytes(b"READY")
    assert connection.recv_bytes(8) == b"SEND"
    connection.send_bytes(bs._encode(_body(request["code"])))


def _first_symbol_slow_worker(connection, request):
    if request["code"] == "sh.600000":
        _slow_worker(connection, request)
    else:
        _healthy_worker(connection, request)


def _failing_worker(connection, request):
    connection.send_bytes(b"READY")
    assert connection.recv_bytes(8) == b"SEND"
    connection.send_bytes(bs._encode({"error": "BAOSTOCK_QUERY_FAILED"}))


def test_one_slow_symbol_degrades_and_the_round_keeps_observing(monkeypatch):
    # Shrinking the shipped budget keeps this assertion about the budget split
    # instead of about how fast the current machine happens to be.
    monkeypatch.setattr(bs, "SYMBOL_DEADLINE_SECONDS", 0.6)
    monkeypatch.setattr(bs, "_worker_entry", _first_symbol_slow_worker)
    started = time.monotonic()
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(
        ("600000.SH", "000001.SZ", "600519.SH"),
    )
    assert time.monotonic() - started < bs.ROUND_DEADLINE_SECONDS - 10
    # The last two symbols were still observed after the first one had already
    # burned its own budget: the round did not stop there.
    assert [record.instrument_id for record in batch.records] == ["CN.SZ.000001", "CN.SH.600519"]
    assert [status.cache_status for status in batch.fetch_statuses] == [
        "REFRESH_FAILED", "REFRESHED", "REFRESHED"]
    assert [status.failure_code for status in batch.fetch_statuses] == [
        "FINANCIALS_MISSING", None, None]
    assert batch.fetch_statuses[0].last_success_at is None
    issue, = batch.issues
    assert (issue.code, issue.symbol, issue.detail) == (
        "FINANCIALS_MISSING", "600000.SH", bs.SYMBOL_DEADLINE_EXCEEDED)


def test_repeated_symbol_timeouts_stay_inside_one_research_issue(monkeypatch):
    monkeypatch.setattr(bs, "SYMBOL_DEADLINE_SECONDS", 0.5)
    monkeypatch.setattr(bs, "_worker_entry", _slow_worker)
    started = time.monotonic()
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(
        ("600000.SH", "000001.SZ"),
    )
    assert time.monotonic() - started < bs.ROUND_DEADLINE_SECONDS - 10
    # An immutable snapshot may list a research-input code exactly once, so the
    # provider must not forward one code per timed-out symbol.
    assert [issue.code for issue in batch.issues] == ["FINANCIALS_MISSING"]
    assert all(status.cache_status == "REFRESH_FAILED" for status in batch.fetch_statuses)
    assert all(status.available_record_count == 0 for status in batch.fetch_statuses)


def test_whole_round_over_budget_still_fails_closed(monkeypatch):
    monkeypatch.setattr(bs, "SYMBOL_DEADLINE_SECONDS", 30.0)
    monkeypatch.setattr(bs, "ROUND_DEADLINE_SECONDS", 0.4)
    monkeypatch.setattr(bs, "_worker_entry", _slow_worker)
    started = time.monotonic()
    with pytest.raises(FinancialDataError, match="FINANCIAL_ROUND_DEADLINE_EXCEEDED"):
        bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(
            ("600000.SH", "000001.SZ"),
        )
    assert time.monotonic() - started < 10


def test_symbol_budget_is_reported_as_a_bounded_symbol_failure(monkeypatch):
    assert bs.SYMBOL_DEADLINE_EXCEEDED == "FINANCIAL_SYMBOL_DEADLINE_EXCEEDED"
    deadlines = []

    def guarded(request, *, deadline, before_send, _worker_target=None):
        deadlines.append(deadline)
        if len(deadlines) == 1:
            raise FinancialDataError(bs.SYMBOL_DEADLINE_EXCEEDED)
        return bs._encode(_body(request["code"]))

    monkeypatch.setattr(bs, "_fetch_guarded", guarded)
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(
        ("600000.SH", "000001.SZ"),
    )
    # Every symbol keeps the one shared, wider round deadline.
    assert len(deadlines) == 2 and deadlines[0] == deadlines[1]
    status, = batch.fetch_statuses[:1]
    assert (status.cache_status, status.failure_code) == ("REFRESH_FAILED", "FINANCIALS_MISSING")
    issue, = batch.issues
    assert (issue.symbol, issue.detail) == ("600000.SH", bs.SYMBOL_DEADLINE_EXCEEDED)
    assert [record.instrument_id for record in batch.records] == ["CN.SZ.000001"]


def test_other_symbol_failures_keep_their_own_code(monkeypatch):
    monkeypatch.setattr(bs, "_worker_entry", _failing_worker)
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(("600000.SH",))
    assert [issue.code for issue in batch.issues] == ["FINANCIAL_BAOSTOCK_QUERY_FAILED"]
    assert batch.fetch_statuses[0].failure_code == "FINANCIAL_BAOSTOCK_QUERY_FAILED"


def _quote(symbol, name, number):
    market = 1 if symbol.startswith("CN.SH.") else 0
    row = {"日期": "2026-09-21", "开盘": "10", "收盘": "10.5", "最高": "11", "最低": "9",
           "成交量": "12", "成交额": "12600", "振幅": "2", "涨跌幅": "3", "涨跌额": "4", "换手率": "5",
           "股票名称": name, "股票代码": number}
    body = json.dumps({"rc": 0, "data": {"code": number, "market": market, "name": name,
        "klines": [",".join(row[key] for key in ("日期", "开盘", "收盘", "最高", "最低", "成交量",
                                                 "成交额", "振幅", "涨跌幅", "涨跌额", "换手率"))]}},
        ensure_ascii=False).encode()
    raw = SourceResponseCapture("efinance-eastmoney@0.5.9", "efinance-eastmoney@0.5.9", "EASTMONEY",
        symbol, "RAW", body, STAMP, STAMP, "LOCAL_SYSTEM_CLOCK")
    quote = DailyQuote(symbol, number, name, date(2026, 9, 21), Decimal("10"), Decimal("11"),
        Decimal("9"), Decimal("10.5"), 1200, "RAW_EFINANCE_FQT0",
        provider_id="efinance-eastmoney@0.5.9", provider_contract_id="efinance-eastmoney@0.5.9",
        upstream="EASTMONEY", raw_row_sha256=canonical_row_sha256(row), amount_cny=Decimal("12600"),
        turnover_rate_pct=Decimal("5"), source_row_json=json.dumps(row, ensure_ascii=False),
        source_response=raw)
    adjusted = DailyQuote(**{**quote.__dict__, "adjustment": "EFINANCE_FQT1",
        "source_response": SourceResponseCapture("efinance-eastmoney@0.5.9",
            "efinance-eastmoney@0.5.9", "EASTMONEY", symbol, "RESEARCH_ADJUSTED",
            body, STAMP, STAMP, "LOCAL_SYSTEM_CLOCK")})
    return quote, adjusted


def test_degraded_round_snapshot_stays_research_eligible(monkeypatch, tmp_path,
                                                         isolated_profile_lease_factory):
    monkeypatch.setattr(bs, "SYMBOL_DEADLINE_SECONDS", 0.5)
    monkeypatch.setattr(bs, "_worker_entry", _first_symbol_slow_worker)
    batch = bs.BaoStockObservedFinancialsProvider(clock=lambda: CUTOFF).fetch(
        ("600000.SH", "000001.SZ"),
    )
    assert [issue.detail for issue in batch.issues] == [bs.SYMBOL_DEADLINE_EXCEEDED]
    raw, adjusted = _quote("CN.SH.600000", "controlled", "600000")
    raw_two, adjusted_two = _quote("CN.SZ.000001", "controlled-two", "000001")
    document = json.loads(EfinanceAshareProvider.snapshot_document(
        (raw, raw_two), (adjusted, adjusted_two), snapshot_id="CONTROLLED-symbol-deadline",
        revision_id="CONTROLLED-r1", snapshot_at=CUTOFF, observed_at=CUTOFF))
    document["financials"] = [dict(record, provenance=provenance)
                              for record, provenance in zip(batch.financials, batch.provenance_records)]
    document["source"]["research_input_issues"] = [issue.code for issue in batch.issues]
    document["source"]["financial_fetch_status"] = list(batch.fetch_status_records)
    document = attach_snapshot_source_evidence(document, financial_batch=batch)
    assert json.loads(json.dumps(document))  # payload stays a plain JSON document
    store = SnapshotStore(tmp_path / "imports",
                          profile_lease=isolated_profile_lease_factory(tmp_path))
    snapshot = store.import_json(json.dumps(document).encode(), knowledge_cutoff=CUTOFF,
                                 source_origin=SourceOrigin.OBSERVED_FREE)
    failed, succeeded = snapshot.source.financial_fetch_status
    assert (failed.cache_status, failed.failure_code) == ("REFRESH_FAILED", "FINANCIALS_MISSING")
    assert succeeded.cache_status == "REFRESHED"
    assert [record.instrument_id for record in snapshot.financials] == ["CN.SZ.000001"]
    # The bounded symbol gap degrades the round instead of blocking it: the
    # snapshot stays usable for scoped research even though it is not READY.
    assert not snapshot.real_data_eligible
    assert snapshot.research_eligible
    cold = store.load_imported_snapshot(snapshot.content_hash, knowledge_cutoff=CUTOFF)
    assert [status.cache_status for status in cold.source.financial_fetch_status] == [
        "REFRESH_FAILED", "REFRESHED"]
    assert {issue.code for issue in cold.issues} == {"FINANCIALS_MISSING", "EQUITY_EVIDENCE_MISSING"}
