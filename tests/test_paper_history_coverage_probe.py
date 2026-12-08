from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts import probe_paper_history_coverage as probe


SH = timezone(timedelta(hours=8))
DAY = "2026-09-30"
SYMBOL_A = "600000.SH"
SYMBOL_B = "300750.SZ"
INSTRUMENT_A = "CN.SH.600000"
INSTRUMENT_B = "CN.SZ.300750"


def _result(job, *, status="OBSERVED", rows=None, request_scope=None, error_code=None):
    result = {
        "job": job,
        "status": status,
        "rows": rows,
        "request_scope": request_scope or probe._request_scope(job),
        "error_code": error_code,
        "qualification": "NOT_GRANTED",
    }
    if job == "financials":
        result["observation_clock_basis"] = probe.OBSERVATION_CLOCK_BASIS
        result["observation_clock_limitation"] = probe.OBSERVATION_CLOCK_LIMITATION
    return result


def _daily_row(instrument_id, day=DAY):
    return {"instrument_id": instrument_id, "trade_date": day, "close": "10.00"}


def _minute_rows(instrument_id, day=DAY, count=238):
    start = datetime.fromisoformat(f"{day}T09:31:00")
    return [
        {"instrument_id": instrument_id,
         "event_time": (start + timedelta(minutes=index)).isoformat(sep=" "),
         "close": "10.00"}
        for index in range(count)
    ]


def _financial_status(*, failure_code=None, last_success="2026-10-04T02:00:00+08:00",
                      cache_status="REFRESHED", available_record_count=0):
    return {
        "symbol": SYMBOL_A,
        "instrument_id": INSTRUMENT_A,
        "cache_status": cache_status,
        "last_success_at": last_success,
        "failure_code": failure_code,
        "available_record_count": available_record_count,
    }


def _financial_batch(*, day=DAY, records=None, provenance=None, fetch_status=None,
                     latest_observed_at="2026-10-04T02:00:00+08:00", issues=None):
    cutoff = probe._end_of_day(date.fromisoformat(day)).isoformat()
    return {
        "knowledge_cutoff": cutoff,
        "latest_observed_at": latest_observed_at,
        "records": records or [],
        "provenance": provenance or [],
        "fetch_statuses": [fetch_status or _financial_status()],
        "issues": issues or [],
    }


def _coverage_cell(cells, domain, symbol=SYMBOL_A, day=DAY):
    return next(
        cell for cell in cells
        if cell["domain"] == domain and cell["symbol"] == symbol and cell["date"] == day
    )


def test_minute_row_count_is_observation_only_and_akshare_scope_is_unbounded():
    results = [
        _result("efinance_daily", rows=[_daily_row(INSTRUMENT_A)]),
        _result("akshare_daily", status="UNAVAILABLE", error_code="UPSTREAM_TIMEOUT"),
        _result("efinance_minute", status="UNAVAILABLE", error_code="INTRADAY_TIMEOUT"),
        _result("akshare_minute", rows=_minute_rows(INSTRUMENT_A),
                request_scope="SOURCE_RECENT_ROWS_UNBOUNDED_LOCALLY_FILTERED_BY_DATE"),
    ]

    cells = probe._coverage(results, (SYMBOL_A,), (DAY,))
    daily = _coverage_cell(cells, "DAILY_RAW")
    minute = _coverage_cell(cells, "MINUTE_RAW")

    assert daily["status"] == "OBSERVED_UNQUALIFIED"
    assert daily["replay_qualified"] is False
    assert {item["job"]: item["status"] for item in daily["observations"]} == {
        "efinance_daily": "OBSERVED", "akshare_daily": "UNAVAILABLE",
    }
    assert minute["status"] == "OBSERVED_UNQUALIFIED"
    assert minute["reason"] == "UNBOUNDED_SOURCE_ROWS_OVERLAP_REQUEST_RANGE_PHASE_AND_COMPLETENESS_UNVERIFIED"
    akshare = next(item for item in minute["observations"] if item["job"] == "akshare_minute")
    assert akshare["row_count"] == 238
    assert akshare["request_scope"] == "SOURCE_RECENT_ROWS_UNBOUNDED_LOCALLY_FILTERED_BY_DATE"
    assert "complete" not in minute and minute["replay_qualified"] is False


def test_per_security_and_per_date_rows_do_not_hide_source_gaps_or_unknown_calendar():
    results = [
        _result("efinance_daily", status="UNAVAILABLE", error_code="UPSTREAM_TIMEOUT"),
        _result("akshare_daily", rows=[_daily_row(INSTRUMENT_A, DAY)]),
    ]
    cells = probe._coverage(results, (SYMBOL_A, SYMBOL_B), (DAY, "2026-10-01"))

    a_present = _coverage_cell(cells, "DAILY_RAW", SYMBOL_A, DAY)
    a_missing = _coverage_cell(cells, "DAILY_RAW", SYMBOL_A, "2026-10-01")
    b_missing = _coverage_cell(cells, "DAILY_RAW", SYMBOL_B, DAY)
    assert a_present["status"] == "OBSERVED_UNQUALIFIED"
    assert a_missing["status"] == "NO_ROWS_OBSERVED"
    assert b_missing["status"] == "NO_ROWS_OBSERVED"
    assert "CALENDAR_AND_SECURITY_STATUS_UNKNOWN" in a_missing["reason"]
    assert [item["row_count"] for item in a_missing["observations"]] == [0, 0]
    assert [item["status"] for item in a_missing["observations"]] == ["UNAVAILABLE", "OBSERVED"]


def test_financial_records_with_cutoff_timestamps_and_untrusted_clock_are_unqualified():
    record = {
        "instrument_id": INSTRUMENT_A,
        "period_end": "2026-06-30",
        "available_at": "2026-08-28T18:00:00+08:00",
        "published_at": "2026-08-28T18:00:00+08:00",
    }
    provenance = {
        "instrument_id": INSTRUMENT_A,
        "first_observed_at": "2026-09-01T10:00:00+08:00",
    }
    result = _result("financials", rows={
        "historical_by_date": {
            DAY: _financial_batch(records=[record], provenance=[provenance],
                                  fetch_status=_financial_status(last_success="2026-09-01T10:00:00+08:00",
                                                                 available_record_count=1),
                                  latest_observed_at="2026-09-01T10:00:00+08:00")
        },
        "current": {},
    })

    result["probe_started_at"] = "2026-10-04T02:00:00+00:00"
    cell = _coverage_cell(probe._coverage([result], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    assert cell["status"] == "OBSERVED_UNQUALIFIED"
    assert cell["reason"] == "FINANCIAL_ROWS_RETURNED_BUT_OBSERVATION_CLOCK_UNTRUSTED"
    assert cell["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert cell["observations"][0]["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert cell["observations"][0]["historical_record_count"] == 1
    assert cell["replay_qualified"] is False
    assert "cannot qualify historical acquisition time or financial PIT" in cell["qualification_note"]
    assert "trusted" not in cell["observation_clock_basis"].lower()
    assert cell["replay_qualified"] is False


def test_untrusted_later_first_seen_does_not_prove_no_pit_record():
    current_provenance = [{
        "instrument_id": INSTRUMENT_A,
        "first_observed_at": "2026-10-04T02:00:00+08:00",
    }]
    historical = _financial_batch(
        issues=[{"symbol": SYMBOL_A, "code": "FINANCIAL_PIT_UNOBSERVED"}],
    )
    result = _result("financials", rows={
        "historical_by_date": {DAY: historical},
        "current": {"provenance": current_provenance},
    })

    cell = _coverage_cell(probe._coverage([result], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    assert cell["status"] == "UNKNOWN"
    assert cell["reason"] == "FINANCIAL_OBSERVATION_CLOCK_UNTRUSTED_NO_PIT_CONCLUSION"
    assert cell["observations"][0]["current_record_count"] == 1
    assert "current_first_observed_after_cutoff" not in cell["observations"][0]
    assert cell["replay_qualified"] is False


def test_financial_transport_failure_never_becomes_first_seen_evidence():
    result = _result("financials", status="UNAVAILABLE", error_code="FINANCIAL_UPSTREAM_TIMEOUT")
    cell = _coverage_cell(probe._coverage([result], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")

    assert cell["status"] == "SOURCE_UNAVAILABLE"
    assert cell["reason"] == "FINANCIAL_SOURCE_FAILED"
    assert "FIRST_OBSERVED" not in cell["reason"]
    assert cell["observations"][0]["error_code"] == "FINANCIAL_UPSTREAM_TIMEOUT"


def test_unknown_financial_shape_and_missing_cutoff_are_unknown_not_first_seen():
    unknown_shape = _result("financials", rows={})
    missing_cutoff = _result("financials", rows={
        "historical": {"knowledge_cutoff": "2026-09-30T00:00:00+08:00"},
        "historical_cutoff": "2026-09-30T00:00:00+08:00",
        "current": {"provenance": [{"instrument_id": INSTRUMENT_A,
                                      "first_observed_at": "2026-10-04T02:00:00+08:00"}]},
    })

    shape_cell = _coverage_cell(probe._coverage([unknown_shape], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    cutoff_cell = _coverage_cell(probe._coverage([missing_cutoff], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    assert shape_cell["status"] == "UNKNOWN"
    assert shape_cell["reason"] == "FINANCIAL_RESULT_SHAPE_UNKNOWN"
    assert cutoff_cell["status"] == "UNKNOWN"
    assert cutoff_cell["reason"] == "DATE_SPECIFIC_END_OF_DAY_CUTOFF_MISSING"
    assert "FIRST_OBSERVED" not in cutoff_cell["reason"]


def test_financial_symbol_failure_status_overrides_later_current_provenance():
    historical = _financial_batch(
        fetch_status=_financial_status(failure_code="FINANCIAL_UPSTREAM_TIMEOUT",
                                       cache_status="REFRESH_FAILED"),
        issues=[{"symbol": SYMBOL_A, "code": "FINANCIALS_MISSING"}],
    )
    result = _result("financials", rows={
        "historical_by_date": {DAY: historical},
        "current": {"provenance": [{"instrument_id": INSTRUMENT_A,
                                      "first_observed_at": "2026-10-04T02:00:00+08:00"}]},
    })

    cell = _coverage_cell(probe._coverage([result], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    assert cell["status"] == "SOURCE_UNAVAILABLE"
    assert cell["reason"] == "FINANCIAL_SYMBOL_REFRESH_FAILED"
    assert cell["observations"][0]["failure_code"] == "FINANCIAL_UPSTREAM_TIMEOUT"


def test_current_directory_does_not_fill_historical_membership_or_status():
    directory = {
        "schema": "AQN-SH-SZ-A-DIRECTORY/1",
        "observed_at": "2026-10-03T18:10:47Z",
        "source_as_of": None,
        "market": "SH_SZ_A",
        "reported_total": 5224,
        "retrieved_count": 5224,
        "eligible_count": 5223,
        "complete": True,
        "listing_effective_at": None,
        "cross_source_reconciliation": "UNKNOWN",
        "rows": [{"symbol": SYMBOL_A, "instrument_id": INSTRUMENT_A,
                  "listing_date": "1999-11-10"}],
    }
    cells = probe._coverage([_result("official_directory", rows=directory)], (SYMBOL_A,), (DAY,))
    membership = _coverage_cell(cells, "HISTORICAL_MEMBERSHIP")
    security_status = _coverage_cell(cells, "SECURITY_STATUS")
    evidence = membership["current_directory_evidence"]

    assert membership["status"] == "HISTORICAL_UNKNOWN"
    assert security_status["status"] == "HISTORICAL_UNKNOWN"
    assert evidence["current_row_status"] == "CURRENT_ROW_OBSERVED"
    assert evidence["listing_date"] == "1999-11-10"
    assert evidence["product_status_field_present"] is False
    assert evidence["product_status"] is None
    assert evidence["directory_complete"] is True
    assert evidence["cross_source_reconciliation"] == "UNKNOWN"


def test_news_and_actions_are_unsupported_not_successful_empty():
    cells = probe._coverage([], (SYMBOL_A,), (DAY,))
    news = _coverage_cell(cells, "NEWS_PIT")
    actions = _coverage_cell(cells, "CORPORATE_ACTIONS_PIT")

    assert news["status"] == "UNSUPPORTED"
    assert actions["status"] == "UNSUPPORTED"
    assert news["reason"] == actions["reason"] == "NO_HISTORICAL_ADAPTER"
    assert news["observations"] == actions["observations"] == []


def test_requested_dates_market_symbols_and_worker_outputs_are_bounded():
    assert len(probe._validate_date_range(date(2026, 9, 1), date(2026, 10, 2),
                                         today=date(2026, 10, 4))) == 32
    with pytest.raises(ValueError, match="at most 32"):
        probe._validate_date_range(date(2026, 9, 1), date(2026, 10, 3),
                                  today=date(2026, 10, 4))
    with pytest.raises(ValueError, match="before today"):
        probe._validate_date_range(date(2026, 10, 3), date(2026, 10, 4),
                                  today=date(2026, 10, 4))
    with pytest.raises(ValueError, match="unique"):
        probe._normalise_symbols([SYMBOL_A, "600000"])
    with pytest.raises(Exception):
        probe._normalise_symbols(["830001.BJ"])
    assert probe._normalise_symbols(["600000", "300750.sz"]) == (SYMBOL_A, SYMBOL_B)
    assert probe._is_within_build(Path(probe.ROOT / "build" / "probe-check"))
    assert not probe._is_within_build(Path(probe.ROOT / "scripts" / "probe-check"))


def test_worker_rejects_output_outside_build_without_writing():
    forbidden = probe.ROOT.parent / "probe-forbidden.json"
    args = type("WorkerArgs", (), {
        "output": forbidden, "worker": "official_directory",
        "symbols": (SYMBOL_A,), "begin": DAY, "end": DAY,
    })()
    with pytest.raises(ValueError, match="inside an existing build"):
        probe._worker(args)
    assert not args.output.exists()


def test_financial_worker_and_coverage_label_system_clock_unverified(monkeypatch, tmp_path):
    build = tmp_path / "build" / "capture"
    build.mkdir(parents=True)
    monkeypatch.setattr(probe, "ROOT", tmp_path)
    monkeypatch.setattr(probe, "_probe", lambda *_args: {"historical_by_date": {}, "current": {}})
    target = build / "financials.json"
    args = type("WorkerArgs", (), {
        "output": target, "worker": "financials", "symbols": (SYMBOL_A,),
        "begin": DAY, "end": DAY,
    })()

    probe._worker(args)
    written = json.loads(target.read_text(encoding="utf-8"))
    assert written["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert written["qualification"] == "NOT_GRANTED"
    assert "cannot qualify historical acquisition time or financial PIT" in written["observation_clock_limitation"]

    cell = _coverage_cell(probe._coverage([written], (SYMBOL_A,), (DAY,)), "FINANCIALS_PIT")
    assert cell["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert cell["status"] == "UNKNOWN"
    assert cell["replay_qualified"] is False


def test_manifest_and_financial_coverage_preserve_untrusted_clock_basis(monkeypatch, tmp_path):
    build = tmp_path / "build"
    build.mkdir()
    monkeypatch.setattr(probe, "ROOT", tmp_path)

    def offline_worker(command, **_kwargs):
        job = command[command.index("--worker") + 1]
        target = Path(command[command.index("--output") + 1])
        result = {
            "job": job,
            "request_scope": probe._request_scope(job),
            "status": "UNAVAILABLE",
            "error_code": "OFFLINE_TEST_SOURCE_SKIPPED",
            "qualification": "NOT_GRANTED",
        }
        if job == "financials":
            result["observation_clock_basis"] = probe.OBSERVATION_CLOCK_BASIS
            result["observation_clock_limitation"] = probe.OBSERVATION_CLOCK_LIMITATION
        target.write_text(json.dumps(result), encoding="utf-8")
        return SimpleNamespace(returncode=0)

    monkeypatch.setattr(probe.subprocess, "run", offline_worker)
    output = build / "probe-final-offline"
    probe.main([
        "--begin", DAY, "--end", DAY, "--symbols", SYMBOL_A,
        "--output", str(output),
    ])

    manifest = json.loads((output / "manifest.json").read_text(encoding="utf-8"))
    financial_job = next(job for job in manifest["jobs"] if job["job"] == "financials")
    financial_cell = _coverage_cell(manifest["coverage"], "FINANCIALS_PIT")
    assert manifest["schema"] == "aqn-free-history-coverage/3"
    assert manifest["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert financial_job["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert financial_job["observation_clock_limitation"] == probe.OBSERVATION_CLOCK_LIMITATION
    assert financial_cell["observation_clock_basis"] == "SYSTEM_CLOCK_UNVERIFIED"
    assert financial_cell["status"] == "SOURCE_UNAVAILABLE"
    assert financial_cell["replay_qualified"] is False
    assert "cannot qualify historical acquisition time or financial PIT" in manifest["observation_clock_limitation"]
    assert manifest["formal_replay_qualified"] is False


def test_financial_transport_failure_is_not_retried_for_every_cutoff():
    from aq_next.data.observed_financials import FinancialDataError

    calls = []

    def fail_once(url, params, *, deadline_monotonic):
        calls.append((url, tuple(sorted(params.items()))))
        raise FinancialDataError("FINANCIAL_UPSTREAM_TIMEOUT")

    transport = probe._MemoizedFinancialTransport(fail_once)
    params = {"filter": f'(SECUCODE="{SYMBOL_A}")'}
    for _ in range(3):
        with pytest.raises(FinancialDataError, match="FINANCIAL_UPSTREAM_TIMEOUT"):
            transport("https://example.test/finance", params, deadline_monotonic=100.0)

    assert len(calls) == 1

