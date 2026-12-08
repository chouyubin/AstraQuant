from contextlib import closing
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from pathlib import Path
import sqlite3

from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore
from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.persistence.ledger import PaperLedgerStore
from aq_next.research.account_review import AccountReviewService, service_for_bound_host

from test_close_available import CALENDAR, SYMBOL, _Clock, _policy
from test_paper_risk_chain_b import bind
from test_paper_risk_recovery_b import calendar, fill, marks


NOW = datetime(2026, 9, 22, 16, 0, tzinfo=timezone(timedelta(hours=8)))


class FakeLedger:
    def __init__(self, account_id, lots):
        self._snapshot = {
            "account_id": account_id,
            "version": 99,
            "orders": {},
            "lots": deepcopy(lots),
            "realized_pnl": "0.00",
            "cash": "90000.00",
        }

    def snapshot(self):
        return deepcopy(self._snapshot)


class TamperedNavStore:
    def __init__(self, owner):
        self._owner = owner
        self._profile_lease = owner._profile_lease
        self.path = owner.path
        self.read_count = 0

    def read(self, trading_day):
        self.read_count += 1
        row = self._owner.read(trading_day)
        return None if row is None else dict(row, nav="999999.00")

    def qualified_facts(self, row, account_id=None):
        return DailyNavSnapshotStore.qualified_facts(row, account_id)


class FailingNavStore:
    def __init__(self, owner):
        self._owner = owner
        self._profile_lease = owner._profile_lease
        self.path = owner.path

    def read(self, trading_day):
        raise OSError("controlled read failure")

    def qualified_facts(self, row, account_id=None):
        return DailyNavSnapshotStore.qualified_facts(row, account_id)


def _fill_at(coordinator, ledger, clock, policy, key, day, at_minute):
    clock.value = f"{day}T10:{at_minute:02d}:00+08:00"
    receipt = coordinator.submit_manual_order(
        command_key=key, instrument_id=SYMBOL, side="BUY", quantity=100,
        limit_price="9.05", target_date=day, policy_id=policy.policy_id,
        calendar_id="calendar@close/1",
    )
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    clock.value = f"{day}T10:{at_minute + 1:02d}:00+08:00"
    event = dict(
        origin="OBSERVED_FREE", instrument_id=SYMBOL, target_date=day,
        price_basis="RAW", policy_id=policy.policy_id,
        available_at=f"{day}T10:{at_minute:02d}:30+08:00",
        occurred_at=f"{day}T10:{at_minute:02d}:15+08:00",
        kind="EVENT", price="9.05",
        definition="QUALIFIED_INTRADAY_EXECUTABLE_EVENT",
        fee_resolution="DETERMINED", liquidity_basis="TRADE",
        executable_quantity=100, event_reference="controlled:" + key,
        timing_policy_id=order["terms"]["timing_policy_id"],
        execution_policy_digest=order["execution_policy_digest"],
    )
    assert coordinator.confirm("fill:" + key, receipt["order_id"], event)["state"] == "FILLED"

def _produce_closing_rows(root, lease, isolated_profile_lease_factory):
    clock, policy = _Clock(), _policy()
    clock.value = "2026-09-21T10:00:00+08:00"
    ledger = PaperLedgerStore(
        root / "paper.sqlite3",
        policies={policy.policy_id: policy},
        calendars={"calendar@close/1": CALENDAR},
        clock=clock,
        profile_lease=lease,
    )
    ledger.initialize("controlled-cycle", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume", 0, "resume")
    coordinator, _policies, _locks, snapshots = bind(
        isolated_profile_lease_factory, ledger, root, calendar=calendar()
    )
    coordinator.risk_gate._round_resolver = (
        lambda reading: "controlled-task:" + reading.lower.date().isoformat()
    )

    clock.value = "2026-09-21T15:01:00+08:00"
    empty_inputs = RiskOrderContext.capture(
        ledger.snapshot(), clock(), policy_version=1
    )
    empty_row = snapshots.store_risk_snapshot(empty_inputs)
    assert empty_row is not None
    assert snapshots.qualified_facts(empty_row, "controlled-cycle") is not None

    fill(coordinator, ledger, clock, policy, "buy-one", "BUY", "2026-09-22")
    _fill_at(coordinator, ledger, clock, policy, "buy-two", "2026-09-22", 2)
    clock.value = "2026-09-22T15:01:00+08:00"
    holding_inputs = RiskOrderContext.capture(
        ledger.snapshot(), clock(), policy_version=1,
        valuation=marks(ledger, clock, closing=True),
    )
    holding_row = snapshots.store_risk_snapshot(holding_inputs)
    assert holding_row is not None
    assert snapshots.qualified_facts(holding_row, "controlled-cycle") is not None

    display_row = snapshots.store_snapshot(
        "2026-09-23",
        nav="100000.00",
        cash="100000.00",
        market_value="0.00",
        status="INDICATIVE",
    )
    assert display_row is not None
    return snapshots, empty_row, holding_row, display_row


def _service(root, lease, *, account_id="controlled-cycle", lots=None,
             daily_nav_store=None, now=NOW, max_records=300):
    return AccountReviewService(
        root,
        lease,
        account_id=account_id,
        ledger=FakeLedger(account_id, lots if lots is not None else []),
        daily_nav_store=daily_nav_store,
        clock=lambda: now,
        max_records=max_records,
    )


def test_qualified_end_of_day_observation_is_consumed_read_only_and_stays_distinct_from_current(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    snapshots, empty_row, holding_row, _display_row = _produce_closing_rows(
        root, lease, isolated_profile_lease_factory
    )
    cold_store = DailyNavSnapshotStore(snapshots.path, profile_lease=lease)
    rows_before = {
        day: cold_store.read(day) for day in ("2026-09-21", "2026-09-22", "2026-09-23")
    }

    current_lots = [{
        "lot_id": "current-only",
        "instrument_id": "CN.SH.600001",
        "quantity": 55,
        "cost": "550.00",
    }]
    report = _service(
        root, lease, lots=current_lots, daily_nav_store=cold_store,
    ).generate("2026-09-22")
    historical = report["sections"]["positions"]["historical_end_of_day"]

    assert historical["status"] == "KNOWN"
    assert historical["reason"] is None
    assert historical["trading_day"] == "2026-09-22"
    assert historical["source"] == "QUALIFIED_LEDGER_VALUATION"
    assert historical["as_of"] == "2026-09-22T15:01:00+08:00"
    assert historical["observation_digest"] == holding_row["observation"]["digest"]
    assert historical["ledger_version"] is not None
    assert historical["lot_count"] == len(historical["lots"]) == 2
    assert [lot["quantity"] for lot in historical["lots"]] == [100, 100]
    assert historical["truncated"] is False

    current = report["sections"]["positions"]["current"]
    assert [lot["quantity"] for lot in current] == [55]
    assert current != historical["lots"]
    assert {
        "source": "DailyNavSnapshotStore", "reason": "HISTORICAL_POSITION_PROJECTION_TRUNCATED"
    } not in report["missing"]

    empty_report = _service(
        root, lease, daily_nav_store=cold_store,
        now=datetime(2026, 9, 22, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-21")
    empty_historical = empty_report["sections"]["positions"]["historical_end_of_day"]
    assert empty_historical["status"] == "KNOWN"
    assert empty_historical["lots"] == []
    assert empty_historical["lot_count"] == 0
    assert empty_historical["observation_digest"] == empty_row["observation"]["digest"]

    partial_report = _service(
        root, lease, lots=current_lots, daily_nav_store=cold_store,
        max_records=1,
    ).generate("2026-09-22")
    partial = partial_report["sections"]["positions"]["historical_end_of_day"]
    assert partial["status"] == "PARTIAL"
    assert partial["reason"] == "HISTORICAL_POSITION_PROJECTION_TRUNCATED"
    assert partial["lot_count"] == 2
    assert partial["returned_lot_count"] == len(partial["lots"]) == 1
    assert partial["truncated"] is True
    assert {
        "source": "DailyNavSnapshotStore",
        "reason": "HISTORICAL_POSITION_PROJECTION_TRUNCATED",
    } in partial_report["missing"]

    assert {day: cold_store.read(day) for day in rows_before} == rows_before
    assert snapshots.read("2026-09-22") == holding_row
    assert snapshots.read("2026-09-21") == empty_row


def test_wrong_account_tampering_legacy_row_missing_row_and_read_error_stay_unknown(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    snapshots, _empty_row, _holding_row, _display_row = _produce_closing_rows(
        root, lease, isolated_profile_lease_factory
    )
    cold_store = DailyNavSnapshotStore(snapshots.path, profile_lease=lease)
    original_row = cold_store.read("2026-09-22")

    wrong_account = _service(
        root, lease, account_id="other-account", daily_nav_store=cold_store,
        now=datetime(2026, 9, 23, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-22")
    wrong_historical = wrong_account["sections"]["positions"]["historical_end_of_day"]
    assert wrong_historical["status"] == "UNKNOWN"
    assert wrong_historical["reason"] == "HISTORICAL_SNAPSHOT_ACCOUNT_MISMATCH"
    assert wrong_historical["lots"] is None
    assert wrong_historical["source"] == "QUALIFIED_LEDGER_VALUATION"

    tampered_owner = TamperedNavStore(cold_store)
    tampered = _service(
        root, lease, daily_nav_store=tampered_owner,
        now=datetime(2026, 9, 24, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-22")
    tampered_historical = tampered["sections"]["positions"]["historical_end_of_day"]
    assert tampered_historical["status"] == "UNKNOWN"
    assert tampered_historical["reason"] == "HISTORICAL_OBSERVATION_NOT_VERIFIED"
    assert tampered_owner.read_count == 1

    legacy = _service(
        root, lease, daily_nav_store=cold_store,
        now=datetime(2026, 9, 24, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-23")
    legacy_historical = legacy["sections"]["positions"]["historical_end_of_day"]
    assert legacy_historical["status"] == "UNKNOWN"
    assert legacy_historical["reason"] == "HISTORICAL_SNAPSHOT_DISPLAY_ONLY_OR_UNQUALIFIED"
    assert legacy_historical["lots"] is None
    assert legacy_historical["source"] == "PORTFOLIO_VIEW"
    assert legacy_historical["trading_day"] == "2026-09-23"

    missing = _service(
        root, lease, daily_nav_store=cold_store,
        now=datetime(2026, 9, 25, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-24")
    missing_historical = missing["sections"]["positions"]["historical_end_of_day"]
    assert missing_historical["status"] == "UNKNOWN"
    assert missing_historical["reason"] == "HISTORICAL_SNAPSHOT_ROW_MISSING"
    assert missing_historical["lots"] is None

    failing_owner = FailingNavStore(cold_store)
    failed = _service(
        root, lease, daily_nav_store=failing_owner,
        now=datetime(2026, 9, 23, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-22")
    failed_historical = failed["sections"]["positions"]["historical_end_of_day"]
    assert failed_historical["status"] == "UNAVAILABLE"
    assert failed_historical["reason"] == "HISTORICAL_SNAPSHOT_READ_FAILED"

    assert cold_store.read("2026-09-22") == original_row


def test_missing_nav_file_or_table_is_precise_and_bound_host_does_not_create_it(
    tmp_path, isolated_profile_lease_factory,
):
    root = tmp_path / "profile"
    root.mkdir()
    lease = isolated_profile_lease_factory(root)
    risk_path = root / "paper-risk.sqlite3"

    bound_service = service_for_bound_host(root, lease, "controlled-cycle")
    assert Path(bound_service.daily_nav_store.path) == risk_path
    assert not risk_path.exists()

    missing_store = DailyNavSnapshotStore(risk_path, profile_lease=lease)
    missing_report = _service(
        root, lease, daily_nav_store=missing_store,
        now=datetime(2026, 9, 23, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-22")
    missing_historical = missing_report["sections"]["positions"]["historical_end_of_day"]
    assert missing_historical["status"] == "UNAVAILABLE"
    assert missing_historical["reason"] == "DAILY_NAV_STORE_FILE_MISSING"
    assert not risk_path.exists()

    with lease.commit_operation(), closing(sqlite3.connect(risk_path)) as db:
        db.execute("CREATE TABLE unrelated(value TEXT)")
        db.commit()

    table_store = DailyNavSnapshotStore(risk_path, profile_lease=lease)
    table_report = _service(
        root, lease, daily_nav_store=table_store,
        now=datetime(2026, 9, 23, 9, 0, tzinfo=timezone(timedelta(hours=8))),
    ).generate("2026-09-22")
    table_historical = table_report["sections"]["positions"]["historical_end_of_day"]
    assert table_historical["status"] == "UNAVAILABLE"
    assert table_historical["reason"] == "DAILY_NAV_TABLE_MISSING"
    with lease.operation():
        with closing(sqlite3.connect(risk_path)) as db:
            assert db.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='daily_nav_snapshot'"
            ).fetchone() is None