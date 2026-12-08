"""CONTROLLED B recovery: actual SQLite/Ledger producers, no natural-UAT claim."""
from contextlib import closing, contextmanager
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import sqlite3
from threading import RLock
from types import SimpleNamespace

import pytest

from aq_next.data.trading_calendar import TradingCalendar, GRADE_SYNTHETIC_TEST
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.daily_nav_snapshot import DailyNavSnapshotStore, SOURCE_QUALIFIED_LEDGER_VALUATION
from aq_next.execution.paper_risk_gate import RiskOrderContext
from aq_next.persistence.ledger import PaperLedgerStore, LedgerError, canonical
from aq_next.runtime import _LeaseFencedCoordinator
from test_close_available import _Clock, _policy, CALENDAR, SYMBOL
from test_paper_risk_chain_b import bind, save
from test_risk_gate_hook_coordinator import manual_env, manual_order


def marks(ledger, clock, price="8.95", *, closing=False):
    state, reading = ledger.snapshot(), clock()
    day = reading.lower.date().isoformat()
    body = dict(schema="AQN-PAPER-VALUATION-MARKS/1", account_id=state["account_id"], ledger_version=state["version"],
                target_date=day, clock_origin=reading.origin, provider_id="CONTROLLED_TEST_RAW", instrument_ids=[SYMBOL],
                marks=[dict(instrument_id=SYMBOL, price=price, price_basis="RAW", provider_id="CONTROLLED_TEST_RAW",
                            raw_row_digest=hashlib.sha256(b"controlled RAW row").hexdigest(),
                            event_time=day + ("T15:00:00+08:00" if closing else "T10:00:00+08:00"))])
    if closing:
        body["valuation_purpose"] = "CLOSING_NAV"
    body["digest"] = hashlib.sha256(canonical(body).encode()).hexdigest()
    return body


def calendar():
    return TradingCalendar("CN", "calendar@close/1", "CONTROLLED", GRADE_SYNTHETIC_TEST,
                           CALENDAR[0], CALENDAR[-1], "", "1", CALENDAR)


def fill(c, ledger, clock, policy, key, side, day):
    clock.value = day + "T10:00:00+08:00"
    receipt = c.submit_manual_order(command_key=key, instrument_id=SYMBOL, side=side, quantity=100,
                                    limit_price="9.05", target_date=day, policy_id=policy.policy_id,
                                    calendar_id="calendar@close/1")
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    clock.value = day + "T10:01:00+08:00"
    # Constructed event matching the existing Paper policy contract. These
    # provider-labelled fixture fields do not constitute observed market data.
    event = dict(origin="OBSERVED_FREE", instrument_id=SYMBOL, target_date=day, price_basis="RAW", policy_id=policy.policy_id,
                 available_at=day+"T10:00:30+08:00", occurred_at=day+"T10:00:15+08:00", kind="EVENT", price="9.05",
                 definition="QUALIFIED_INTRADAY_EXECUTABLE_EVENT", fee_resolution="DETERMINED", liquidity_basis="TRADE",
                 executable_quantity=100, event_reference="controlled:"+key,
                 timing_policy_id=order["terms"]["timing_policy_id"], execution_policy_digest=order["execution_policy_digest"])
    assert c.confirm("fill:"+key, receipt["order_id"], event)["state"] == "FILLED"


def test_daily_realized_and_loss_share_actual_fee_inclusive_ledger_baseline(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    clock, policy = _Clock(), _policy()
    clock.value = "2026-09-22T10:00:00+08:00"
    ledger = PaperLedgerStore(tmp_path/"paper.sqlite3", policies={policy.policy_id: policy},
                            calendars={"calendar@close/1": CALENDAR}, clock=clock,
                            profile_lease=profile_lease)
    ledger.initialize("controlled-cycle", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("resume", 0, "resume")
    c, policies, locks, snapshots = bind(isolated_profile_lease_factory, ledger, tmp_path, calendar=calendar())
    c.risk_gate._round_resolver = lambda reading: "controlled-task:"+reading.lower.date().isoformat()
    fill(c, ledger, clock, policy, "buy", "BUY", "2026-09-22")
    clock.value = "2026-09-22T15:01:00+08:00"
    inputs = RiskOrderContext.capture(ledger.snapshot(), clock(), policy_version=1, valuation=marks(ledger, clock, closing=True))
    row = snapshots.store_risk_snapshot(inputs)
    assert row["source"] == SOURCE_QUALIFIED_LEDGER_VALUATION
    assert snapshots.qualified_facts(row, "controlled-cycle")["snapshot"]["realized_pnl"] == "0.00"
    fill(c, ledger, clock, policy, "sell", "SELL", "2026-09-23")
    actual = Decimal(ledger.snapshot()["realized_pnl"])
    assert actual < -1  # same-price roundtrip loses actual buy/sell fees
    save(policies, ledger, rules={"profit_target": {"enabled": True, "basis": "DAILY_REALIZED", "target": "1000"},
                                  "max_daily_loss": {"enabled": True, "max_daily_loss": "1"}})
    inputs = RiskOrderContext.capture(ledger.snapshot(), clock(), policy_version=2)
    checks, reasons = c.risk_gate._threshold_checks(inputs, policies.read("controlled-cycle")["policy"]["rules"])
    assert reasons == []
    assert {rule: metric for rule, _, metric, _ in checks} == {"R2": actual, "R11": actual}
    c.risk_gate._threshold_rules(inputs, policies.read("controlled-cycle")["policy"]["rules"], 2)
    active = locks.active()
    assert len(active) == 1 and active[0]["rule"] == "R11" and Decimal(active[0]["metric_value"]) == actual
    assert DailyNavSnapshotStore(
        snapshots.path, profile_lease=ledger.profile_lease
    ).read("2026-09-22") == row


def test_unqualified_display_baseline_does_not_supply_daily_risk(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = manual_env(tmp_path, profile_lease=profile_lease)
    c, policies, _, snapshots = bind(isolated_profile_lease_factory, ledger, tmp_path, calendar=calendar())
    snapshots.store_snapshot("2026-09-21", nav="100000", cash="100000", market_value="0", status="INDICATIVE")
    save(policies, ledger, rules={"profit_target": {"enabled": True, "basis": "DAILY_REALIZED", "target": "1"}})
    with pytest.raises(LedgerError, match="DATA_STALE"):
        manual_order(c, ledger.policies[next(iter(ledger.policies))], "missing-qualified-baseline")
    assert ledger.snapshot()["orders"] == {}


def test_cash_only_floor_uses_ledger_cash_when_held_prices_are_missing(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=profile_lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    fill(c, ledger, ledger.clock, policy, "buy", "BUY", "2026-09-22")
    save(policies, ledger, rules={"min_cash": "98000"})
    receipt = manual_order(c, policy, "second")
    assert receipt["state"] == "ACCEPTED"
    assert Decimal(ledger.snapshot()["available_cash"]) >= 98000
    save(policies, ledger, rules={"max_total_position_pct": "0.50"})
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="DATA_STALE"):
        manual_order(c, policy, "needs-prices")
    assert ledger.snapshot() == before


def test_closing_snapshot_is_not_written_before_close_and_rejects_amount_tampering(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    ledger, _ = manual_env(tmp_path, profile_lease=profile_lease)
    clock = ledger.clock
    snapshots = DailyNavSnapshotStore(
        tmp_path/"risk.sqlite3", profile_lease=ledger.profile_lease
    )
    assert snapshots.store_risk_snapshot(RiskOrderContext.capture(ledger.snapshot(), clock(), policy_version=1)) is None
    clock.value = "2026-09-22T15:01:00+08:00"
    row = snapshots.store_risk_snapshot(RiskOrderContext.capture(ledger.snapshot(), clock(), policy_version=1))
    assert snapshots.qualified_facts(row, ledger.snapshot()["account_id"]) is not None
    assert snapshots.qualified_facts(dict(row, nav="100001.00")) is None
    assert snapshots.qualified_facts(row, "other-account") is None


def test_additive_observation_upgrade_preserves_old_rows(tmp_path, isolated_profile_lease_factory):
    path = tmp_path/"legacy-risk.sqlite3"
    profile_lease = isolated_profile_lease_factory(tmp_path)
    with profile_lease.commit_operation(), closing(sqlite3.connect(path)) as db:
        with db:
            db.execute("CREATE TABLE daily_nav_snapshot(trading_day TEXT PRIMARY KEY, nav TEXT NOT NULL, cash TEXT NOT NULL, market_value TEXT NOT NULL, status TEXT NOT NULL, marks_digest TEXT, source TEXT NOT NULL, created_at TEXT NOT NULL)")
            old = ("2026-09-21", "123.45", "23.45", "100.00", "INDICATIVE", "historical-digest", "PORTFOLIO_VIEW", "original-time")
            db.execute("INSERT INTO daily_nav_snapshot VALUES(?,?,?,?,?,?,?,?)", old)
    store = DailyNavSnapshotStore(path, profile_lease=profile_lease)
    DailyNavSnapshotStore(path, profile_lease=profile_lease)
    # The store is lazy on construction/read. Re-enter its authorized write
    # path to apply the additive column upgrade; same-day insertion remains
    # first-row-wins and preserves the historical bytes.
    store.store_snapshot(
        "2026-09-21", nav="123.45", cash="23.45", market_value="100.00",
        status="INDICATIVE", now=datetime.fromisoformat("2026-09-21T18:00:00+08:00"),
    )
    with profile_lease.operation(), closing(sqlite3.connect(path)) as db:
        assert db.execute("SELECT * FROM daily_nav_snapshot").fetchone() == (*old, None)
    assert store.read("2026-09-21")["nav"] == "123.45"
    assert store.qualified_facts(store.read("2026-09-21")) is None


def test_provider_io_precedes_commit_guard_and_reentrant_policy_change_rolls_back(tmp_path, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=profile_lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path)
    ledger.require_current_risk_policy = True
    ledger.risk_admission_validator = c.risk_gate.validate_admission
    ledger.local_commit_clock_only = True
    save(policies, ledger, rules={"max_quote_age_s": 60})
    lock = RLock()
    @contextmanager
    def guard():
        with lock:
            yield
    original_clock = ledger.clock
    clock_reads = []
    class ClockWithExternalRefresh:
        def __call__(self):
            assert not lock._is_owned(), "external clock refresh must precede the commit guard"
            clock_reads.append("external")
            return original_clock()

        def commit_reading(self):
            clock_reads.append("local")
            return original_clock()

    ledger.clock = ClockWithExternalRefresh()
    session = SimpleNamespace(coordinator_commit_guard=guard, assert_lease_owner=lambda: None,
                              note_provisional_ledger_state=lambda state: None)
    calls = []
    def resolver(symbols, day):
        assert not lock._is_owned()
        calls.append((symbols, day))
        return marks(ledger, ledger.clock, "9.05")
    c._valuation_resolver = resolver
    wrapped = _LeaseFencedCoordinator(c, session)
    first = manual_order(wrapped, policy, "accepted")
    assert calls == [((SYMBOL,), "2026-09-22")]
    assert manual_order(wrapped, policy, "accepted") == first
    assert len(calls) == 1  # exact committed replay needs no provider call
    before = ledger.snapshot()
    changed = False
    def fault(stage):
        nonlocal changed
        if stage == "before_commit" and not changed:
            assert lock._is_owned()
            changed = True
            save(policies, ledger, mode="RESEARCH_ONLY")
    ledger.fault = fault
    with pytest.raises(LedgerError, match="RISK_POLICY_VERSION_CONFLICT"):
        manual_order(wrapped, policy, "raced")
    assert ledger.snapshot() == before
    assert ledger.command_receipt("manual-"+hashlib.sha256(b"raced").hexdigest())["status"] == "ABSENT"
    assert "local" in clock_reads and "external" in clock_reads
    assert getattr(c.risk_gate._prepared_inputs, "value", None) is None


@pytest.mark.parametrize("rules,after,code", [
    ({"trading_window": {"start": "09:30", "end": "10:01"}}, "10:01:00", "TRADING_WINDOW_CLOSED"),
    ({"max_quote_age_s": 5}, "10:00:06", "STALE_QUOTE"),
    ({"max_snapshot_age_s": 5}, "10:00:06", "STALE_SNAPSHOT"),
    ({"max_conclusion_age_s": 5}, "10:00:06", "STALE_CONCLUSION"),
])
def test_final_commit_time_rechecks_original_risk_data(tmp_path, rules, after, code, isolated_profile_lease_factory):
    profile_lease = isolated_profile_lease_factory(tmp_path)
    ledger, policy = manual_env(tmp_path, profile_lease=profile_lease)
    c, policies, _, _ = bind(isolated_profile_lease_factory, ledger, tmp_path, calendar=calendar())
    ledger.require_current_risk_policy = True
    ledger.risk_admission_validator = c.risk_gate.validate_admission
    ledger.local_commit_clock_only = True
    save(policies, ledger, rules=rules)
    c._valuation_resolver = lambda symbols, day: marks(ledger, ledger.clock)
    before = ledger.snapshot()

    def fault(stage):
        if stage == "before_commit":
            ledger.clock.value = "2026-09-22T" + after + "+08:00"

    ledger.fault = fault
    with pytest.raises(LedgerError, match=code):
        manual_order(c, policy, "time-race")
    assert ledger.snapshot() == before
    assert ledger.command_receipt("manual-"+hashlib.sha256(b"time-race").hexdigest())["status"] == "ABSENT"
    assert getattr(c.risk_gate._prepared_inputs, "value", None) is None


def test_real_raw_producer_has_separate_bounded_closing_capability():
    from aq_next.data.akshare_free_market_data import MinuteQuote
    from aq_next.data.paper_market_data import PaperMarketDataError
    from aq_next.persistence.ledger import ClockReading
    from test_c2_valuation import _valuation_market, _at
    reading = ClockReading(_at("15:01:00"), _at("15:01:01"), "TEST_CLOCK")
    market, _ = _valuation_market(("600000.SH",), before=reading, after=reading)
    calls = []
    def fetch(symbols, *, minutes, deadline):
        calls.append((symbols, minutes, deadline))
        return (MinuteQuote(SYMBOL, "600000.SH", "2026-09-25 15:00:00", "9", "9", "9", "9", 100, "900", "RAW_AKSHARE_SINA"),)
    market.provider.fetch_intraday = fetch
    with pytest.raises(PaperMarketDataError, match="PAPER_VALUATION_SESSION_INVALID"):
        market.valuation_marks((SYMBOL,), "2026-09-25")
    assert calls == []
    value = market.closing_valuation_marks((SYMBOL,), "2026-09-25")
    assert value["valuation_purpose"] == "CLOSING_NAV"
    assert value["ledger_version"] == 7 and len(calls) == 1
    assert value["marks"][0]["event_time"].endswith("15:00:00+08:00")
    assert len(value["marks"][0]["raw_row_digest"]) == 64
    market._clock.before = market._clock.after = ClockReading(_at("15:05:00"), _at("15:05:01"), "TEST_CLOCK")
    with pytest.raises(PaperMarketDataError, match="PAPER_VALUATION_SESSION_INVALID"):
        market.closing_valuation_marks((SYMBOL,), "2026-09-25")
    assert len(calls) == 1
