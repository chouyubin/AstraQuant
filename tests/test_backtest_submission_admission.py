from __future__ import annotations

from dataclasses import FrozenInstanceError, replace
from datetime import date, datetime, timedelta
import json
from pathlib import Path
import threading

import pytest

from aq_next.backtest_runner import (
    BACKTEST_SUBMISSION_TICKET_CONSUMED,
    BACKTEST_SUBMISSION_TICKET_INVALID,
    BacktestRequestError,
    BacktestRunner,
    generate_backtest_id,
)
from aq_next.data.trading_calendar import GRADE_SYNTHETIC_TEST, SHANGHAI, build_calendar


TODAY = date(2026, 10, 1)
START = "2026-09-21"
END = "2026-09-25"
SYMBOL = "600519.SH"
RUN_ID = generate_backtest_id(datetime(2026, 10, 1, 8, 0, tzinfo=SHANGHAI))


def _calendar():
    days = []
    cursor = date(2026, 8, 1)
    while cursor <= TODAY:
        if cursor.weekday() < 5:
            days.append(cursor.isoformat())
        cursor += timedelta(days=1)
    return build_calendar(
        days=tuple(days), market="CN-SH-SZ", calendar_id="admission-test@1",
        source="synthetic-admission-test", source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def _runner(
    root: Path, *, isolated_profile_lease_factory, run_id: str = RUN_ID
) -> BacktestRunner:
    return BacktestRunner(
        data_root=root,
        profile_lease=isolated_profile_lease_factory(root),
        today_provider=lambda: TODAY,
        calendar_factory=_calendar,
        backtest_id_factory=lambda: run_id,
    )


def _args():
    return {
        "symbols": [SYMBOL],
        "start_date": START,
        "end_date": END,
        "initial_cash": "10000.00",
        "clock_speed": 600,
        "data_binding_id": "EFINANCE",
        "notes": "controlled admission test",
    }


def test_prepare_is_in_memory_and_ticket_is_bound_to_exact_runner(
    tmp_path, *, isolated_profile_lease_factory
):
    runner = _runner(
        tmp_path / "candidate",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    ticket = runner.prepare_submission(**_args())

    assert ticket.backtest_id == RUN_ID
    assert ticket.symbols == (SYMBOL,)
    assert not runner.backtest_root.exists()

    other = _runner(
        tmp_path / "other",
        run_id=generate_backtest_id(datetime(2026, 10, 1, 8, 1, tzinfo=SHANGHAI)),
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    with pytest.raises(BacktestRequestError) as wrong_runner:
        other.commit_submission(ticket)
    assert wrong_runner.value.code == BACKTEST_SUBMISSION_TICKET_INVALID
    assert not other.backtest_root.exists()

    forged = replace(ticket, notes="changed after prepare")
    with pytest.raises(BacktestRequestError) as modified:
        runner.commit_submission(forged)
    assert modified.value.code == BACKTEST_SUBMISSION_TICKET_INVALID
    with pytest.raises(FrozenInstanceError):
        ticket.notes = "mutated"


def test_commit_reuses_original_submit_format_and_is_receipt_idempotent(
    tmp_path, *, isolated_profile_lease_factory
):
    prepared = _runner(
        tmp_path / "prepared",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    ticket = prepared.prepare_submission(**_args())
    committed = prepared.commit_submission(ticket)
    repeated = prepared.commit_submission(ticket)

    direct = _runner(
        tmp_path / "direct",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    ).submit(**_args())
    assert set(committed) == set(direct) == {
        "backtest_id", "status", "request_key", "deduplicated", "profile_path",
        "report_path", "clock_speed", "evidence_label", "data_gap",
    }
    normalized = dict(committed, profile_path="<profile>")
    direct_normalized = dict(direct, profile_path="<profile>")
    assert normalized == direct_normalized
    assert repeated == committed
    assert len(list(prepared.backtest_root.iterdir())) == 1

    entry = json.loads(
        (Path(committed["profile_path"]) / "backtest-run.json").read_text(
            encoding="utf-8"
        )
    )
    assert set(entry) == {
        "backtest_id", "status", "request_key", "created_at", "symbols",
        "start_date", "end_date", "initial_cash", "clock_speed",
        "data_binding_id", "notes", "days_total", "days_done",
        "research_calls", "orders_filled", "discarded_after_stop", "data_gap",
        "failure_code", "report_path", "profile_path",
    }
    assert not any("ticket" in key for key in entry)


def test_submission_status_is_read_only_and_returns_actual_commit_receipt(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    runner = _runner(
        tmp_path / "candidate",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    ticket = runner.prepare_submission(**_args())
    assert runner.submission_status(ticket) == {
        "submission_status": "PREPARED",
        "receipt": None,
    }
    assert not runner.backtest_root.exists()

    entered_submit = threading.Event()
    release_submit = threading.Event()
    original_submit = runner.submit
    result = {}
    errors = []

    def delayed_submit(**kwargs):
        entered_submit.set()
        assert release_submit.wait(2.0)
        return original_submit(**kwargs)

    def commit():
        try:
            result["receipt"] = runner.commit_submission(ticket)
        except BaseException as exc:
            errors.append(exc)

    monkeypatch.setattr(runner, "submit", delayed_submit)
    thread = threading.Thread(target=commit)
    thread.start()
    assert entered_submit.wait(1.0)
    assert runner.submission_status(ticket) == {
        "submission_status": "COMMITTING",
        "receipt": None,
    }
    assert not runner.backtest_root.exists()
    release_submit.set()
    thread.join(timeout=3.0)
    assert not thread.is_alive()
    assert not errors
    receipt = result["receipt"]
    registry = Path(receipt["profile_path"]) / "backtest-run.json"
    before = registry.read_bytes()
    detached = runner.submission_status(ticket)
    assert detached == {
        "submission_status": "COMMITTED",
        "receipt": receipt,
    }
    detached["receipt"]["backtest_id"] = "caller-mutated"
    assert runner.submission_status(ticket)["receipt"] == receipt
    assert registry.read_bytes() == before


def test_submission_status_reports_unknown_after_commit_exception_without_retry(
    tmp_path, monkeypatch, *, isolated_profile_lease_factory
):
    runner = _runner(
        tmp_path / "candidate",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    ticket = runner.prepare_submission(**_args())

    def uncertain_submit(**_kwargs):
        raise OSError("controlled ambiguous submit failure")

    monkeypatch.setattr(runner, "submit", uncertain_submit)
    with pytest.raises(OSError, match="controlled ambiguous"):
        runner.commit_submission(ticket)
    assert runner.submission_status(ticket) == {
        "submission_status": "UNKNOWN",
        "receipt": None,
    }
    with pytest.raises(BacktestRequestError) as no_retry:
        runner.commit_submission(ticket)
    assert no_retry.value.code == BACKTEST_SUBMISSION_TICKET_CONSUMED


def test_abandon_leaves_no_run_and_prevents_later_commit(
    tmp_path, *, isolated_profile_lease_factory
):
    runner = _runner(
        tmp_path / "candidate",
        isolated_profile_lease_factory=isolated_profile_lease_factory,
    )
    ticket = runner.prepare_submission(**_args())
    runner.abandon_submission(ticket)
    runner.abandon_submission(ticket)

    assert not runner.backtest_root.exists()
    with pytest.raises(BacktestRequestError) as consumed:
        runner.commit_submission(ticket)
    assert consumed.value.code == BACKTEST_SUBMISSION_TICKET_CONSUMED
    assert not runner.backtest_root.exists()
