from __future__ import annotations

from datetime import date, datetime
import threading

from aq_next.backtest_runner import (
    COMPLETED,
    BacktestRunner,
    REGISTRY_FILE,
    RunRegistry,
    generate_backtest_id,
    render_markdown_report,
)
from aq_next.data.minute_replay_imports import MinuteReplayImportStore
from aq_next.data.trading_calendar import GRADE_SYNTHETIC_TEST, SHANGHAI, build_calendar
from aq_next.workbench import Workbench


_FIELDS = {
    "timestamp": "time",
    "open": "open",
    "high": "high",
    "low": "low",
    "close": "close",
    "volume": "volume",
}
_DATES = ("2026-10-19", "2026-10-20")


def _dataset_payload(source_tag: str, *, price_offset: str):
    entries = []
    for trade_date in _DATES:
        entries.append({
            "csv_text": (
                "time,open,high,low,close,volume\n"
                f"{trade_date} 09:30:00,10,10.2,9.9,{price_offset},100\n"
                f"{trade_date} 09:31:00,{price_offset},10.3,10,{price_offset},101\n"
            ),
            "source_id": f"USER_{source_tag}_{trade_date.replace('-', '')}",
            "symbol": "600519",
            "exchange": "SSE",
            "trade_date": trade_date,
            "timezone_name": "Asia/Shanghai",
            "timestamp_basis": "START",
            "volume_unit": "SHARE",
            "fields": dict(_FIELDS),
        })
    return {"label": f"dataset {source_tag}", "entries": entries}


def _calendar():
    return build_calendar(
        days=_DATES,
        market="CN-SH-SZ",
        calendar_id="minute-import-submission-test@1",
        source="synthetic-minute-import-submission-test",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-20T00:00:00+08:00",
    )


def test_concurrently_prepared_dataset_tickets_keep_queue_and_report_bindings(
    tmp_path, isolated_profile_lease_factory, monkeypatch,
):
    profile = tmp_path / "profile"
    lease = isolated_profile_lease_factory(profile)
    import_store = MinuteReplayImportStore(profile, profile_lease=lease)
    summaries = {
        tag: import_store.import_dataset(
            _dataset_payload("SAME_SOURCE", price_offset=price)
        )
        for tag, price in (("DATASET_A", "10.1"), ("DATASET_B", "10.2"))
    }
    resolved = {
        dataset_id: import_store.resolve(dataset_id)
        for dataset_id in (item["dataset_id"] for item in summaries.values())
    }
    runner_ids = iter((
        generate_backtest_id(datetime(2026, 10, 21, 8, 0, tzinfo=SHANGHAI)),
        generate_backtest_id(datetime(2026, 10, 21, 8, 1, tzinfo=SHANGHAI)),
    ))
    runner = BacktestRunner(
        data_root=profile,
        profile_lease=lease,
        today_provider=lambda: date(2026, 10, 21),
        calendar_factory=_calendar,
        backtest_id_factory=lambda: next(runner_ids),
        budget_client_factory=object(),
    )
    workbench = Workbench(profile, profile_lease=lease)
    workbench._backtest_runner_instance = runner

    seen = {}
    capture_lock = threading.Lock()
    prepared = {}
    submit_errors = {}

    def prepare(dataset_id):
        try:
            with lease.operation():
                prepared[dataset_id] = workbench._prepare_backtest_submission({
                    "symbols": ["600519.SH"],
                    "start_date": _DATES[0],
                    "end_date": _DATES[1],
                    "initial_cash": "10000.00",
                    "minute_dataset_id": dataset_id,
                })
        except BaseException as exc:
            submit_errors[dataset_id] = exc

    threads = [
        threading.Thread(target=prepare, args=(dataset_id,))
        for dataset_id in resolved
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=15)
    assert all(not thread.is_alive() for thread in threads)
    assert not submit_errors
    assert len(prepared) == 2
    tickets = {
        dataset_id: ticket_pair[1]
        for dataset_id, ticket_pair in prepared.items()
    }
    # Keep both independently prepared tickets pending, then drive them in
    # sequence under the account's existing single-child-Lease boundary.
    assert len({ticket.request_key for ticket in tickets.values()}) == 2

    def capture_run(backtest_id, *, stop_requested=None, minute_replay_input=None):
        assert minute_replay_input is not None
        profile_path = runner.profile_path(backtest_id)
        entry = runner._read_entry(profile_path)
        assert entry is not None
        observed = {
            "dataset_id": entry.get("minute_dataset_id"),
            "digest": entry.get("minute_dataset_digest"),
            "entry_receipt": entry.get("minute_replay_input"),
            "run_receipt": minute_replay_input.receipt(),
        }
        with capture_lock:
            seen[backtest_id] = observed
        entry = RunRegistry(
            profile_path / REGISTRY_FILE, profile_lease=runner.profile_lease,
        ).update(
            backtest_id,
            final_equity=None,
            return_pct=None,
            daily_equity=[],
            orders=[],
            fills=[],
            decisions=[],
            fees={},
            coverage={},
        )
        with lease.child_profile_operation(profile_path) as child_lease:
            current = runner._publish_terminal(
                profile_path, backtest_id, entry, COMPLETED, None,
                profile_lease=child_lease,
            )
        return runner._status_view(current)

    monkeypatch.setattr(runner, "run", capture_run)

    by_backtest_id = {}
    for dataset_id, (prepared_runner, ticket) in prepared.items():
        assert prepared_runner is runner
        receipt = workbench._launch_admitted_backtest(runner, ticket)
        backtest_id = receipt["backtest_id"]
        worker = workbench._close_workers[backtest_id]["thread"]
        worker.join(timeout=15)
        assert not worker.is_alive()
        submission = runner.submission_status(ticket)
        assert submission["submission_status"] == "COMMITTED"
        by_backtest_id[backtest_id] = submission["receipt"]
        assert receipt["request_key"] == ticket.request_key
        assert receipt["minute_dataset_id"] == dataset_id

    assert len({item["request_key"] for item in by_backtest_id.values()}) == 2
    assert len({item["backtest_id"] for item in by_backtest_id.values()}) == 2
    assert all(item["deduplicated"] is False for item in by_backtest_id.values())
    assert len({item["minute_dataset_digest"] for item in by_backtest_id.values()}) == 2
    assert set(by_backtest_id) == set(seen)

    for backtest_id, submitted in by_backtest_id.items():
        observation = seen[backtest_id]
        assert observation["dataset_id"] == submitted["minute_dataset_id"]
        assert observation["digest"] == submitted["minute_dataset_digest"]
        assert observation["entry_receipt"] == observation["run_receipt"]
        expected = resolved[observation["dataset_id"]]
        expected_receipt = expected.dataset.receipt()
        assert observation["run_receipt"] == expected_receipt
        assert runner.status(backtest_id)["status"] == COMPLETED

        # Read through a fresh Runner instance to verify the durable report's
        # original source binding survives a cold recovery-style read.
        cold_runner = BacktestRunner(
            data_root=profile,
            profile_lease=lease,
            today_provider=lambda: date(2026, 10, 21),
            calendar_factory=_calendar,
            budget_client_factory=object(),
        )
        report = cold_runner.report(backtest_id)
        assert report["minute_dataset_id"] == observation["dataset_id"]
        assert report["minute_dataset_digest"] == observation["digest"]
        assert report["minute_replay_input"] == expected_receipt
        markdown = render_markdown_report(report)
        assert expected_receipt["inputs"][0]["source_id"] in markdown
        assert expected_receipt["inputs"][0]["source_file_sha256"] in markdown
        assert "权限与可用时间: UNKNOWN；paper_data_eligible=false" in markdown

    cold_store = MinuteReplayImportStore(profile, profile_lease=lease)
    cold_summaries = cold_store.list_datasets()
    assert {row["dataset_id"] for row in cold_summaries} == set(resolved)
    assert {
        cold_store.resolve(dataset_id).content_digest
        for dataset_id in resolved
    } == {item.content_digest for item in resolved.values()}
