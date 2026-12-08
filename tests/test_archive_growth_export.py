from __future__ import annotations

from contextlib import closing
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import sqlite3

import pytest

from aq_next.backtest_runner import (
    ARCHIVE_DIR_NAME,
    BACKTEST_ARCHIVE_CURSOR_INVALID,
    BACKTEST_ARCHIVE_CURSOR_STALE,
    MAX_RETAINED_RUNS,
    BacktestRequestError,
    derive_request_key,
    generate_backtest_id,
    render_markdown_report,
)
from aq_next.execution.risk_event_stream import (
    RiskEventStream,
    RiskEventStreamError,
    _cache_hash,
    _canonical,
    _sanitize_payload,
    _sanitize_value,
    _utc_iso,
)
from aq_next.persistence.finance_archive_refs import finance_archive_page
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.persistence.profile_cut_authority import ProfileCutAuthority
from aq_next.persistence.profile_lease import ProfileLease
from aq_next.persistence.profile_restore_stage import (
    complete_profile_restore_adoption,
    verify_profile_restore_completion,
)

from test_backtest_runner import RANGE_END, RANGE_START, SYMBOL, make_runner
from test_profile_restore_completion import _ledger_snapshot, _prepare_controlled_restore


def _collect_stream(stream: RiskEventStream, account_id: str) -> dict:
    first = stream.query(limit=200)
    generation = first["generation"]
    through = first["through_event_id"]
    assert isinstance(generation, str) and generation
    assert first["latest_event_id"] >= through
    events = []
    page = first
    since = 0
    while True:
        assert page["generation"] == generation
        assert page["through_event_id"] == through
        assert page["latest_event_id"] >= through
        for event in page["events"]:
            assert event["event_id"] > since
            assert event["event_id"] <= through
            assert event["account_id"] == account_id
            since = event["event_id"]
            events.append(event)
        if not page["has_more"]:
            assert page["next_since"] is None
            break
        assert page["events"]
        assert page["next_since"] == since
        page = stream.query(
            since_event_id=since,
            limit=200,
            through_event_id=through,
            generation=generation,
        )
    return {
        "generation": generation,
        "through_event_id": through,
        "events": events,
    }


def _collect_finance(ledger: PaperLedgerStore) -> dict:
    page = finance_archive_page(ledger, limit=200)
    result = {
        "account_id": page["account_id"],
        "through_seq": page["through_seq"],
        "through_digest": page["through_digest"],
        "rows": [],
    }
    while True:
        assert page["account_id"] == result["account_id"]
        assert page["through_seq"] == result["through_seq"]
        assert page["through_digest"] == result["through_digest"]
        result["rows"].extend(page["rows"])
        if not page["has_more"]:
            break
        page = finance_archive_page(
            ledger,
            cursor=page["cursor"],
            through_seq=result["through_seq"],
            through_digest=result["through_digest"],
            account_id=result["account_id"],
            limit=200,
        )
    return result


def _seed_growth_projection(stream: RiskEventStream, account_id: str, count: int) -> list[int]:
    """Build a controlled read fixture in one owner-guarded transaction.

    The ordinary append API commits each event separately. This test is about
    multi-page reads and cold backup fidelity, so it uses the same canonical
    payload, identity, and projection-hash rules to seed the disposable cache
    efficiently; production writes continue through append_event.
    """
    stream._init_schema()
    first_id = stream.query(limit=1)["latest_event_id"] + 1
    day = "2026-09-28"
    payload = {"risk_policy_version": 1, "outcome": "PASS", "codes": []}
    cleaned, _dropped, stats = _sanitize_payload("RISK_EVALUATED", payload)
    payload_json = _canonical(cleaned)
    references_json = _canonical(_sanitize_value({}, stats))
    base = datetime(2026, 9, 28, 1, 0, tzinfo=timezone.utc)
    rows = []
    for source_seq in range(1, count + 1):
        instant = base + timedelta(seconds=source_seq)
        timestamp = _utc_iso(instant)
        digest = f"{source_seq:064x}"
        identity = (
            day, "RISK_EVALUATED", "INFO", "c71-growth", None, None,
            payload_json, digest, account_id, "PROCESS_RECORD", None,
            references_json,
        )
        rows.append((
            timestamp, day, "RISK_EVALUATED", "INFO", "c71-growth", None,
            None, payload_json, "c71-growth-fixture", source_seq, digest,
            timestamp, account_id, "PROCESS_RECORD", None, references_json,
            _cache_hash(identity, timestamp, timestamp),
        ))

    with stream._profile_lease.commit_operation():
        with stream._profile_lease.store_path_scope(stream.path):
            with stream._profile_lease.sqlite_connection_scope(target=stream.path):
                with closing(sqlite3.connect(
                    stream.path, timeout=5, isolation_level=None,
                )) as db:
                    db.execute("BEGIN IMMEDIATE")
                    db.executemany(
                        "INSERT INTO risk_events (ts_utc,trading_day,type,severity,round_key,"
                        "task_key,symbol,payload_json,source,source_seq,digest,created_at,"
                        "account_id,time_basis,occurred_at,references_json,projection_hash) "
                        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        rows,
                    )
                    maximum = db.execute(
                        "SELECT COALESCE(MAX(event_id),0) FROM risk_events"
                    ).fetchone()[0]
                    db.execute(
                        "UPDATE event_projection_meta SET last_id=? WHERE id=1",
                        (maximum,),
                    )
                    db.commit()
    return list(range(first_id, first_id + count))


@pytest.mark.skipif(os.name != "nt", reason="profile cut authority uses Windows DPAPI")
def test_growth_history_and_old_backtests_survive_same_account_cold_restore(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    case = _prepare_controlled_restore(tmp_path, monkeypatch)
    baseline_target_lease_open = True
    try:
        # Close the helper's baseline restore so this focused growth capture
        # uses a completed same-account recovery state.
        baseline_completed = complete_profile_restore_adoption(
            profile_cut_authority=case["authority"],
            target_profile_lease=case["target_lease"],
            bundle_dir=case["bundle"],
            migration_record=case["migration"],
        )
        assert baseline_completed.status == "COMPLETED_STOPPED"
        case["target_lease"].close()
        baseline_target_lease_open = False

        account_id = case["account_id"]
        history_root = tmp_path / "history-growth-profile"
        with ProfileLease.acquire(history_root) as history_lease:
            stream = RiskEventStream(
                history_root / "paper-risk.sqlite3",
                profile_lease=history_lease,
            )

            growth_count = 5007
            growth_ids = _seed_growth_projection(stream, account_id, growth_count)

            filters = {"round_key": "c71-growth"}
            first = stream.query(filters=filters, limit=200)
            generation = first["generation"]
            through = first["through_event_id"]
            assert isinstance(generation, str) and generation
            assert first["latest_event_id"] == through

            # A later append is outside the captured cut and must not leak
            # into the in-progress traversal.
            late = stream.append_event(
                "c71-growth-fixture",
                growth_count + 1,
                "RISK_EVALUATED",
                trading_day="2026-09-28",
                account_id=account_id,
                payload={
                    "risk_policy_version": 1,
                    "outcome": "PASS",
                    "codes": [],
                },
                round_key="c71-growth",
                digest=f"{growth_count + 1:064x}",
            )

            observed_ids = []
            page = first
            since = 0
            while True:
                assert page["generation"] == generation
                assert page["through_event_id"] == through
                assert page["latest_event_id"] >= through
                for event in page["events"]:
                    assert event["event_id"] > since
                    assert event["event_id"] <= through
                    assert event["account_id"] == account_id
                    assert event["round_key"] == "c71-growth"
                    since = event["event_id"]
                    observed_ids.append(since)
                if not page["has_more"]:
                    assert page["next_since"] is None
                    break
                assert page["events"]
                assert page["next_since"] == since
                page = stream.query(
                    since_event_id=since,
                    filters=filters,
                    limit=200,
                    through_event_id=through,
                    generation=generation,
                )

            assert len(observed_ids) == growth_count > 5000
            assert observed_ids == growth_ids
            assert len(set(observed_ids)) == growth_count
            assert late["event_id"] not in observed_ids
            with pytest.raises(RiskEventStreamError) as stale_generation:
                stream.query(
                    since_event_id=observed_ids[0],
                    filters=filters,
                    limit=1,
                    through_event_id=through,
                    generation="stale-generation",
                )
            assert stale_generation.value.code == "EVENT_CURSOR_INVALID"

            growth_snapshot = _collect_stream(stream, account_id)
            assert len(growth_snapshot["events"]) == growth_count + 1
            assert [event["event_id"] for event in growth_snapshot["events"]] == (
                growth_ids + [late["event_id"]]
            )

        backtest_root = tmp_path / "backtest-growth-profile"
        with ProfileLease.acquire(backtest_root) as backtest_lease:
            runner = make_runner(
                tmp_path,
                data_root=backtest_root,
                profile_lease=backtest_lease,
            )
            with runner.profile_lease.commit_operation():
                runner.profile_lease.assert_store_path(runner.backtest_root)
                runner.backtest_root.mkdir(parents=True, exist_ok=True)
                runner.profile_lease.assert_store_path(runner.backtest_root)

            submitted_ids = []
            for index in range(MAX_RETAINED_RUNS + 5):
                created_at = datetime(
                    2026, 9, 1, 0, index, tzinfo=timezone.utc
                ).isoformat()
                backtest_id = generate_backtest_id(
                    datetime(2026, 9, 1, 0, index, tzinfo=timezone.utc)
                )
                submitted_ids.append(backtest_id)
                profile = runner.profile_path(backtest_id)
                initial_cash = f"10000.{index:02d}"
                data_binding_id = "C71-CONTROLLED-GROWTH-FIXTURE"
                request_key = derive_request_key(
                    symbols=[SYMBOL],
                    start_date=RANGE_START,
                    end_date=RANGE_END,
                    initial_cash=initial_cash,
                    data_binding_id=data_binding_id,
                )
                entry = {
                    "backtest_id": backtest_id,
                    "status": "COMPLETED",
                    "request_key": request_key,
                    "created_at": created_at,
                    "finished_at": "2026-09-28T16:01:00+08:00",
                    "symbols": [SYMBOL],
                    "start_date": RANGE_START,
                    "end_date": RANGE_END,
                    "initial_cash": initial_cash,
                    "final_equity": initial_cash,
                    "return_pct": "0.00",
                    "clock_speed": 600,
                    "data_binding_id": data_binding_id,
                    "days_total": 5,
                    "days_done": 5,
                    "research_calls": 0,
                    "orders_filled": 0,
                    "discarded_after_stop": 0,
                    "data_gap": [],
                    "failure_code": None,
                    "report_path": str(profile / "reports" / f"report-{backtest_id}.json"),
                    "profile_path": str(profile),
                    "daily_equity": [],
                    "orders": [],
                    "fills": [],
                    "fees": {},
                    "decisions": [],
                    "coverage": {},
                }
                report = runner.build_report_body(entry)
                registry = {
                    "schema_version": 1,
                    "request_key_formula": "v1",
                    "runs": {backtest_id: entry},
                }
                with runner.profile_lease.operation():
                    with runner.profile_lease.child_profile_operation(profile) as child_lease:
                        with child_lease.commit_operation():
                            reports = profile / "reports"
                            child_lease.assert_store_path(reports)
                            reports.mkdir(parents=True, exist_ok=True)
                            files = (
                                (profile / "backtest-runs.json", registry),
                                (profile / "backtest-run.json", entry),
                                (reports / f"report-{backtest_id}.json", report),
                                (reports / f"report-{backtest_id}.md", render_markdown_report(report)),
                            )
                            for path, body in files:
                                child_lease.assert_store_path(path)
                                encoded = (
                                    json.dumps(body, ensure_ascii=False, indent=2, sort_keys=True)
                                    if isinstance(body, dict)
                                    else body
                                )
                                path.write_text(encoded, encoding="utf-8")

            archived = runner.enforce_retention()
            assert len(archived) == 5
            assert set(archived) == set(submitted_ids[:5])
            expected_archived_ids = {
                item["backtest_id"] for item in runner.archived_reports()
            }
            assert expected_archived_ids == set(archived)
            assert len(runner.visible_reports()) == MAX_RETAINED_RUNS
            archived_report_bytes = {
                backtest_id: (
                    runner.backtest_root
                    / ARCHIVE_DIR_NAME
                    / backtest_id
                    / "reports"
                    / f"report-{backtest_id}.json"
                ).read_bytes()
                for backtest_id in archived
            }
            for backtest_id in archived:
                report = runner.archived_report(backtest_id)
                assert report["backtest_id"] == backtest_id
                report_path = (
                    runner.backtest_root
                    / ARCHIVE_DIR_NAME
                    / backtest_id
                    / "reports"
                    / f"report-{backtest_id}.json"
                )
                assert report_path.read_bytes() == archived_report_bytes[backtest_id]

        cold_authority = ProfileCutAuthority.open(case["authority_root"])
        with ProfileLease.acquire(case["target"]) as cold_lease:
            assert verify_profile_restore_completion(
                profile_cut_authority=cold_authority,
                target_profile_lease=cold_lease,
            ) == baseline_completed

            cold_state, cold_history = _ledger_snapshot(case["target"], cold_lease)
            assert cold_state == case["source_state"]
            assert cold_history == case["source_history"]
            assert cold_state["account_id"] == account_id

            cold_ledger = PaperLedgerStore(
                case["target"] / "paper.sqlite3",
                policies={},
                calendars={},
                profile_lease=cold_lease,
            )
            cold_finance = _collect_finance(cold_ledger)

        with ProfileLease.acquire(case["source"]) as source_lease:
            source_ledger = PaperLedgerStore(
                case["source"] / "paper.sqlite3",
                policies={},
                calendars={},
                profile_lease=source_lease,
            )
            assert cold_finance == _collect_finance(source_ledger)
    finally:
        if baseline_target_lease_open:
            case["target_lease"].close()


def _seed_terminal_backtest_profile(runner, index: int) -> str:
    created = datetime(2026, 9, 1, tzinfo=timezone.utc) + timedelta(minutes=index)
    backtest_id = generate_backtest_id(created)
    initial_cash = f"10000.{index % 100:02d}"
    data_binding_id = "C71-ARCHIVE-PAGE-FIXTURE"
    request_key = derive_request_key(
        symbols=[SYMBOL],
        start_date=RANGE_START,
        end_date=RANGE_END,
        initial_cash=initial_cash,
        data_binding_id=data_binding_id,
    )
    profile = runner.profile_path(backtest_id)
    entry = {
        "backtest_id": backtest_id,
        "status": "COMPLETED",
        "request_key": request_key,
        "created_at": created.isoformat(),
        "finished_at": (created + timedelta(minutes=5)).isoformat(),
        "symbols": [SYMBOL],
        "start_date": RANGE_START,
        "end_date": RANGE_END,
        "initial_cash": initial_cash,
        "final_equity": initial_cash,
        "return_pct": "0.00",
        "clock_speed": 600,
        "data_binding_id": data_binding_id,
        "days_total": 5,
        "days_done": 5,
        "research_calls": 0,
        "orders_filled": 0,
        "discarded_after_stop": 0,
        "data_gap": [],
        "failure_code": None,
        "report_path": str(profile / "reports" / f"report-{backtest_id}.json"),
        "profile_path": str(profile),
        "daily_equity": [],
        "orders": [],
        "fills": [],
        "fees": {},
        "decisions": [],
        "coverage": {},
    }
    with runner.profile_lease.operation():
        with runner.profile_lease.child_profile_operation(profile) as child_lease:
            runner._write_entry(
                profile, backtest_id, entry, profile_lease=child_lease
            )
            runner._write_reports(
                profile, backtest_id, entry, profile_lease=child_lease
            )
    return backtest_id


@pytest.mark.skipif(os.name != "nt", reason="ProfileLease owner uses Windows locking")
def test_archived_report_pages_are_bounded_profile_scoped_and_cold_readable(
    tmp_path: Path,
) -> None:
    runner = make_runner(tmp_path)
    data_root = runner.data_root
    archive_ids = []
    try:
        for index in range(MAX_RETAINED_RUNS + 17):
            _seed_terminal_backtest_profile(runner, index)
        archive_ids = runner.enforce_retention()
        assert len(archive_ids) == 17
        original_report_bytes = {
            backtest_id: (
                runner.backtest_root
                / ARCHIVE_DIR_NAME
                / backtest_id
                / "reports"
                / f"report-{backtest_id}.json"
            ).read_bytes()
            for backtest_id in archive_ids
        }

        account_id = "c71-archive-page-account"
        first = runner.archived_reports_page(limit=5, account_id=account_id)
        assert len(first["reports"]) == 5
        assert first["has_more"] is True
        assert first["next_cursor"]
        assert first["through_backtest_id"] == max(archive_ids)
        assert first["limit"] == 5

        from aq_next.workbench import Workbench
        from test_workbench_http import serving

        workbench = Workbench(data_root, profile_lease=runner.profile_lease)
        workbench._runtime_status = lambda: None
        workbench._backtest_archive_reader = lambda: runner
        with serving(workbench) as (request, _root, _token):
            http_first = request("backtest_archived_list", {"limit": 5})
            assert http_first["reports"] == first["reports"]
            assert http_first["has_more"] is True
            assert http_first["through_backtest_id"] == first["through_backtest_id"]
            http_second = request(
                "backtest_archived_list",
                {"limit": 5, "cursor": http_first["next_cursor"]},
            )
            assert len(http_second["reports"]) == 5
            assert http_second["next_cursor"]
            assert http_second["through_backtest_id"] == first["through_backtest_id"]

        with pytest.raises(BacktestRequestError) as malformed:
            runner.archived_reports_page(
                limit=5, cursor="!", account_id=account_id
            )
        assert malformed.value.code == BACKTEST_ARCHIVE_CURSOR_INVALID
        with pytest.raises(BacktestRequestError) as invalid_limit:
            runner.archived_reports_page(limit=True)
        assert invalid_limit.value.code == "BACKTEST_REQUEST_INVALID"
        page_owner = runner.archived_reports_page
        runner.archived_reports_page = lambda **_kwargs: {
            "reports": [], "has_more": True,
        }
        try:
            with pytest.raises(BacktestRequestError) as legacy_requires_cursor:
                runner.archived_reports()
            assert legacy_requires_cursor.value.code == "BACKTEST_ARCHIVE_PAGINATION_REQUIRED"
        finally:
            runner.archived_reports_page = page_owner
        with pytest.raises(BacktestRequestError) as cross_account:
            runner.archived_reports_page(
                limit=5,
                cursor=first["next_cursor"],
                account_id="different-c71-account",
            )
        assert cross_account.value.code == BACKTEST_ARCHIVE_CURSOR_INVALID

        other_runner = make_runner(tmp_path / "other-profile")
        try:
            with pytest.raises(BacktestRequestError) as cross_profile:
                other_runner.archived_reports_page(
                    limit=5, cursor=first["next_cursor"], account_id=account_id
                )
            assert cross_profile.value.code == BACKTEST_ARCHIVE_CURSOR_INVALID
        finally:
            other_runner.profile_lease.close()

        empty_runner = make_runner(tmp_path / "empty-profile")
        try:
            empty_page = empty_runner.archived_reports_page(limit=20)
            assert empty_page["reports"] == []
            assert empty_page["through_backtest_id"] is None
            assert empty_page["has_more"] is False
            assert empty_page["next_cursor"] is None
        finally:
            empty_runner.profile_lease.close()

        # Reopen the same profile under a fresh Lease; cursor state is carried
        # by the token, not an in-process cache.
        runner.profile_lease.close()
        reopened = make_runner(tmp_path, data_root=data_root)
        try:
            all_ids = [item["backtest_id"] for item in first["reports"]]
            cursor = first["next_cursor"]
            while cursor is not None:
                page = reopened.archived_reports_page(
                    limit=5, cursor=cursor, account_id=account_id
                )
                assert page["through_backtest_id"] == first["through_backtest_id"]
                assert len(page["reports"]) <= 5
                all_ids.extend(item["backtest_id"] for item in page["reports"])
                cursor = page["next_cursor"]
                assert page["has_more"] is (cursor is not None)

            assert all_ids == sorted(archive_ids, reverse=True)
            assert len(all_ids) == len(set(all_ids)) == 17
            for backtest_id, expected_bytes in original_report_bytes.items():
                path = (
                    reopened.backtest_root
                    / ARCHIVE_DIR_NAME
                    / backtest_id
                    / "reports"
                    / f"report-{backtest_id}.json"
                )
                assert path.read_bytes() == expected_bytes

            stale_cursor = reopened.archived_reports_page(
                limit=5, account_id=account_id
            )["next_cursor"]
            _seed_terminal_backtest_profile(reopened, MAX_RETAINED_RUNS + 17)
            assert len(reopened.enforce_retention()) == 1
            with pytest.raises(BacktestRequestError) as stale:
                reopened.archived_reports_page(
                    limit=5, cursor=stale_cursor, account_id=account_id
                )
            assert stale.value.code == BACKTEST_ARCHIVE_CURSOR_STALE
        finally:
            reopened.profile_lease.close()
    finally:
        if getattr(runner.profile_lease, "_fd", None) is not None:
            runner.profile_lease.close()
