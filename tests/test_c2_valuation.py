from __future__ import annotations

from datetime import datetime, timedelta, timezone
from decimal import Context, Decimal, getcontext, localcontext
import hashlib
import json
import sqlite3
import threading
from types import SimpleNamespace

import pytest

from aq_next.paper_runtime_resources import PaperRuntimeResourceError, WindowsNtpClock
from aq_next.data.akshare_free_market_data import MinuteQuote
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.execution.coordinator import PaperCoordinator
from aq_next.execution.paper_default_policy import paper_default_policy_from_config
from aq_next.persistence.ledger import ClockReading, LedgerError, OrderTerms, PaperLedgerStore, canonical
from aq_next.research.decision_pipeline import ResearchIntent

import os
from aq_next.persistence.profile_lease import ProfileLease, ProfileLeaseError


import _lease_support


@pytest.fixture(autouse=True)
def _isolated_test_lease(tmp_path):
    """Publish one real Lease for this test's own tmp_path root.

    The live Lease is held process-wide by ``_lease_support`` rather than in a
    module global: a helper defined in *another* test module must still resolve
    the running test's lease when it is called across module boundaries.
    """
    lease = _lease_support.open_for(tmp_path)
    try:
        yield lease
    finally:
        _lease_support.clear()


def _clock_sample(*, now=10.0, anchor=5.0, last_error=None, alignment_floor=None):
    clock = object.__new__(WindowsNtpClock)
    clock._source = SimpleNamespace(provider_id=WindowsNtpClock.PROVIDER_ID)
    clock._lock = threading.Lock()
    clock._monotonic = lambda: now
    clock._sampled_at_monotonic = anchor
    clock._sampled_at_utc = datetime(2026, 9, 25, 1, 0, tzinfo=timezone.utc)
    clock._last_error = last_error
    clock._alignment_floor = alignment_floor
    return clock


def test_commit_reading_extrapolates_only_a_fresh_existing_anchor():
    clock = _clock_sample(now=10.5, anchor=10.0)
    reading = clock.commit_reading()
    assert reading.lower == datetime(2026, 9, 25, 1, 0, 0, 500000, tzinfo=timezone.utc)
    assert reading.upper - reading.lower == timedelta(seconds=1)
    assert reading.origin == WindowsNtpClock.PROVIDER_ID


@pytest.mark.parametrize(
    "clock,expected",
    [
        (_clock_sample(now=4.0, anchor=5.0), "PAPER_TRUSTED_CLOCK_ROLLBACK"),
        (_clock_sample(now=65.0, anchor=5.0), "PAPER_TRUSTED_CLOCK_STALE"),
        (_clock_sample(now=float("nan"), anchor=5.0), "PAPER_TRUSTED_CLOCK_SAMPLE_INVALID"),
        (_clock_sample(now=10.0, anchor=5.0, last_error="PAPER_TRUSTED_CLOCK_REFRESH_FAILED"),
         "PAPER_TRUSTED_CLOCK_STALE"),
        (_clock_sample(
            now=10.0, anchor=5.0,
            alignment_floor=datetime(2026, 9, 25, 1, 0, 6, tzinfo=timezone.utc),
        ), "PAPER_TRUSTED_CLOCK_REALIGNING"),
    ],
)
def test_commit_reading_fails_closed_for_stale_or_invalid_sample(clock, expected):
    with pytest.raises(PaperRuntimeResourceError) as caught:
        clock.commit_reading()
    assert caught.value.code == expected


def test_commit_reading_does_not_wait_behind_a_refresh_lock():
    clock = _clock_sample()
    assert clock._lock.acquire(blocking=False)
    try:
        with pytest.raises(PaperRuntimeResourceError) as caught:
            clock.commit_reading()
        assert caught.value.code == "PAPER_TRUSTED_CLOCK_REFRESHING"
    finally:
        clock._lock.release()


SH = timezone(timedelta(hours=8))


def _at(value):
    return datetime.fromisoformat(f"2026-09-25T{value}+08:00")


class _ValuationClock:
    def __init__(self, before, after=None, *, provider_id=None):
        self.before = before
        self.after = before if after is None else after
        if provider_id is not None:
            self.provider_id = provider_id

    def __call__(self):
        return self.before

    def commit_reading(self):
        return self.after


def _valuation_market(symbols, *, before=None, after=None, on_fetch=None, clock=None, runtime=None):
    before = before or ClockReading(_at("10:00:09"), _at("10:00:10"), "TEST_CLOCK")
    after = after or before
    clock = clock or _ValuationClock(before, after)
    market = ObservedPaperMarketData(symbols, clock)
    provider = SimpleNamespace(provider_id="CONTROLLED_SINA", supports_bounded_valuation=True)
    calls = []

    def fetch(requested, *, minutes, deadline):
        assert minutes == 1
        calls.append((requested, deadline))
        if on_fetch is not None:
            on_fetch(len(calls))
        return tuple(
            MinuteQuote(
                f"CN.{symbol[-2:]}.{symbol[:6]}", symbol,
                "2026-09-25 10:00:00", "10.00", "10.00", "10.00", "10.00",
                100, "1000.00", "RAW_AKSHARE_SINA",
            )
            for symbol in requested
        )

    provider.fetch_intraday = fetch
    market.provider = provider
    market.bind_runtime(runtime if runtime is not None else SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: {
        "account_id": "controlled-account", "version": 7,
    })))
    return market, calls


def test_valuation_accepts_cloudflare_clock_only_with_matching_instance_identity():
    provider_id = "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    reading = ClockReading(_at("10:00:09"), _at("10:00:10"), provider_id)
    clock = _ValuationClock(reading, provider_id=provider_id)
    market, calls = _valuation_market(("600000.SH",), before=reading, clock=clock)

    result = market.valuation_marks(("CN.SH.600000",), "2026-09-25")

    assert result["instrument_ids"] == ["CN.SH.600000"]
    assert len(calls) == 1


def test_valuation_rejects_mismatched_clock_instance_origin_before_fetch():
    reading = ClockReading(
        _at("10:00:09"), _at("10:00:10"), "WINDOWS_NTP_TIME_CLOUDFLARE_COM@1"
    )
    clock = _ValuationClock(reading, provider_id="WINDOWS_NTP_TIME_WINDOWS_COM@1")
    market, calls = _valuation_market(("600000.SH",), before=reading, clock=clock)

    with pytest.raises(PaperMarketDataError, match="PAPER_VALUATION_SESSION_INVALID"):
        market.valuation_marks(("CN.SH.600000",), "2026-09-25")

    assert calls == []


def test_valuation_keeps_legacy_class_level_microsoft_clock_compatible():
    class LegacyMicrosoftClock(_ValuationClock):
        PROVIDER_ID = "WINDOWS_NTP_TIME_WINDOWS_COM@1"

    reading = ClockReading(
        _at("10:00:09"), _at("10:00:10"), "WINDOWS_NTP_TIME_WINDOWS_COM@1"
    )
    clock = LegacyMicrosoftClock(reading)
    market, calls = _valuation_market(("600000.SH",), before=reading, clock=clock)

    result = market.valuation_marks(("CN.SH.600000",), "2026-09-25")

    assert result["instrument_ids"] == ["CN.SH.600000"]
    assert len(calls) == 1


def test_valuation_marks_batches_all_holdings_under_one_absolute_deadline():
    symbols = tuple(f"{600000 + index:06d}.SH" for index in range(17))
    ids = tuple(f"CN.SH.{symbol[:6]}" for symbol in symbols)
    market, calls = _valuation_market(symbols)

    result = market.valuation_marks(ids, "2026-09-25")

    assert [len(symbols) for symbols, _deadline in calls] == [8, 8, 1]
    assert len({deadline for _symbols, deadline in calls}) == 1
    assert result["instrument_ids"] == list(ids)
    assert len(result["marks"]) == 17
    assert result["ledger_version"] == 7


@pytest.mark.parametrize(
    "before,after,fetch_count",
    [
        (ClockReading(_at("11:29:59"), _at("11:30:00"), "TEST_CLOCK"), None, 0),
        (
            ClockReading(_at("11:29:50"), _at("11:29:51"), "TEST_CLOCK"),
            ClockReading(_at("11:30:00"), _at("11:30:01"), "TEST_CLOCK"),
            1,
        ),
        (
            ClockReading(_at("14:59:59"), _at("15:00:00"), "TEST_CLOCK"), None,
            0,
        ),
    ],
)
def test_valuation_marks_rejects_clock_interval_crossing_session_boundary(before, after, fetch_count):
    market, calls = _valuation_market(
        ("600000.SH",), before=before, after=after,
    )
    with pytest.raises(PaperMarketDataError, match="PAPER_VALUATION_SESSION_INVALID|PAPER_VALUATION_CLOCK_WINDOW_INVALID"):
        market.valuation_marks(("CN.SH.600000",), "2026-09-25")
    assert len(calls) == fetch_count


class _PaperReadingClock:
    def __init__(self):
        self.lower = _at("10:00:00")
        self.upper = _at("10:00:01")

    def __call__(self):
        return ClockReading(self.lower, self.upper, "CONTROLLED_WEIGHT_CLOCK")

    def commit_reading(self):
        return self()


def _weighted_fixture(
    tmp_path, *, instruments=("CN.SH.600519",), marks_price="10.00",
    strict_sell_lots=False, max_cash_fraction="0.50", lower="0.01", upper="100000.00",
):
    clock = _PaperReadingClock()
    policy = paper_default_policy_from_config(
        policy_id="weighted-policy@1",
        known_at="2026-09-25T00:00:00+08:00",
        instruments=instruments,
        lower=lower,
        upper=upper,
        max_position_lots=20,
        max_cash_fraction=max_cash_fraction,
    )
    calendar = ("2026-09-25", "2026-09-28", "2026-09-29")
    ledger = PaperLedgerStore(
        tmp_path / "weighted-paper.sqlite3", profile_lease=_lease_support.for_path(tmp_path / 'weighted-paper.sqlite3'),
        policies={policy.policy_id: policy},
        calendars={"weighted-calendar@1": calendar},
        clock=clock,
    )
    ledger.initialize("weighted-account", "100000.00", origin="PAPER_DEFAULT")
    ledger.control("weighted-resume", 0, "resume")
    ledger.bind_execution_policy(
        "weighted-bind", 1, policy=policy, calendar_id="weighted-calendar@1",
        calendar_days=calendar,
    )

    def resolver(requested, target_date):
        state = ledger.snapshot()
        point = clock().lower.isoformat()
        marks = [{
            "instrument_id": instrument_id,
            "price": (
                marks_price.get(instrument_id, "10.00")
                if isinstance(marks_price, dict) else marks_price
            ),
            "provider_id": "CONTROLLED_WEIGHT_MARKS",
            "price_basis": "RAW",
            "event_time": point,
            "raw_row_digest": hashlib.sha256(instrument_id.encode()).hexdigest(),
        } for instrument_id in requested]
        body = {
            "schema": "AQN-PAPER-VALUATION-MARKS/1",
            "account_id": state["account_id"],
            "ledger_version": state["version"],
            "target_date": target_date,
            "provider_id": "CONTROLLED_WEIGHT_MARKS",
            "clock_origin": "CONTROLLED_WEIGHT_CLOCK",
            "observed_at": clock().upper.isoformat(),
            "instrument_ids": list(requested),
            "marks": marks,
        }
        body["digest"] = hashlib.sha256(canonical(body).encode("utf-8")).hexdigest()
        return body

    coordinator = PaperCoordinator(
        ledger, tmp_path / "weighted-jobs.sqlite3", profile_lease=ledger.profile_lease, valuation_resolver=resolver,
        strict_sell_lots=strict_sell_lots,
    )
    return policy, ledger, coordinator, clock


def _weight_intent(*, action="BUY", bps=1000, task="weight-task", instrument="CN.SH.600519"):
    return ResearchIntent(
        task_id=task,
        snapshot_id="controlled-snapshot",
        strategy_version="paper-default@1",
        instrument_id=instrument,
        action=action,
        rationale="controlled target-weight test",
        evidence_refs=("evidence:controlled",),
        counter_evidence=("controlled fixture",),
        invalidation_conditions=("fixture ends",),
        expires_at="2026-09-25T10:05:00+08:00",
        response_hash="b" * 64,
        model_origin="CONTROLLED_TEST",
        data_origin="OBSERVED_FREE",
        decision_schema_version=2,
        target_weight_bps=bps,
    )


def _submit_weight(coordinator, ledger, intent, *, expected_version=None):
    return coordinator.submit_intent(
        intent,
        target_date="2026-09-25",
        policy_id="weighted-policy@1",
        calendar_id="weighted-calendar@1",
        expected_version=(
            ledger.snapshot()["version"] if expected_version is None else expected_version
        ),
        decision_at="2026-09-25T10:00:00+08:00",
        knowledge_cutoff="2026-09-25T09:59:00+08:00",
    )


def _seed_controlled_lot(ledger, instrument_id, quantity):
    state = ledger.snapshot()
    def mutate(snapshot):
        cost = Decimal(quantity) * Decimal("10.00")
        snapshot["cash"] = str(Decimal(snapshot["cash"]) - cost)
        snapshot["lots"].append({
            "instrument_id": instrument_id,
            "quantity": quantity,
            "sellable_date": "2026-09-25",
            "cost": format(cost, "f"),
            "order_id": "controlled-seed-" + instrument_id.rsplit(".", 1)[-1],
        })
        return {"seeded": quantity}
    ledger._command(
        "controlled-seed-" + instrument_id.rsplit(".", 1)[-1],
        {"action": "CONTROLLED_TEST_SEED", "instrument_id": instrument_id, "quantity": quantity},
        state["version"], mutate,
    )


def _manual_sell(coordinator, command_key, instrument_id, quantity):
    return coordinator.submit_manual_order(
        command_key=command_key,
        instrument_id=instrument_id,
        side="SELL",
        quantity=quantity,
        limit_price="10.00",
        policy_id="weighted-policy@1",
        calendar_id="weighted-calendar@1",
        target_date="2026-09-25",
    )


def test_weight_sizing_uses_ledger_cash_net_equity_and_reports_policy_clipping(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(tmp_path)

    receipt = _submit_weight(coordinator, ledger, _weight_intent(bps=1000))

    assert receipt["state"] == "ACCEPTED"
    order = ledger.snapshot()["orders"][receipt["order_id"]]
    assert order["terms"]["quantity"] == 100  # existing one-lot per-order cap
    plan_key = "intent-" + hashlib.sha256(b"weight-task:CN.SH.600519").hexdigest()
    with sqlite3.connect(tmp_path / "weighted-jobs.sqlite3") as db:
        plan = json.loads(db.execute("SELECT plan FROM jobs WHERE key=?", (plan_key,)).fetchone()[0])
    assert plan["sizing"]["net_equity"] == "100000.00"
    assert plan["sizing"]["desired_delta"] == 1000
    assert plan["sizing"]["planned_quantity"] == 100
    assert plan["sizing"]["clipping_reason"] == "SINGLE_ORDER_QUANTITY_CAP"
    assert plan["valuation"]["marks"][0]["price_basis"] == "RAW"
    assert plan["valuation"]["instrument_ids"] == ["CN.SH.600519"]
    assert plan["pending_basis"] == []
    assert receipt["sizing"] == plan["sizing"]


def test_pending_buy_is_subtracted_once_from_target_delta(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(tmp_path)
    pending = coordinator.submit_manual_order(
        command_key="seed-pending-buy", instrument_id="CN.SH.600519", side="BUY",
        quantity=100, limit_price="10.00", policy_id="weighted-policy@1",
        calendar_id="weighted-calendar@1", target_date="2026-09-25",
    )
    assert ledger.snapshot()["orders"][pending["order_id"]]["state"] == "ACCEPTED"

    receipt = _submit_weight(
        coordinator, ledger, _weight_intent(bps=200, task="weight-after-pending"),
    )

    assert receipt["state"] == "ACCEPTED"
    state = ledger.snapshot()
    v2 = state["orders"][receipt["order_id"]]
    assert v2["terms"]["quantity"] == 100
    plan_key = "intent-" + hashlib.sha256(b"weight-after-pending:CN.SH.600519").hexdigest()
    with sqlite3.connect(tmp_path / "weighted-jobs.sqlite3") as db:
        plan = json.loads(db.execute("SELECT plan FROM jobs WHERE key=?", (plan_key,)).fetchone()[0])
    assert plan["sizing"]["held_quantity"] == 0
    assert plan["sizing"]["pending_same_side_quantity"] == 100
    assert plan["sizing"]["desired_delta"] == 100
    assert plan["pending_basis"] == [{
        "order_id": pending["order_id"], "state": "ACCEPTED", "side": "BUY",
        "remaining_quantity": 100,
    }]


def test_net_equity_marks_every_held_instrument_at_fresh_raw_values(tmp_path):
    target = "CN.SH.600519"
    other = "CN.SZ.000001"
    _policy, ledger, coordinator, clock = _weighted_fixture(
        tmp_path,
        instruments=(target, other),
        marks_price={target: "10.00", other: "50.00"},
    )
    _seed_controlled_lot(ledger, target, 100)
    _seed_controlled_lot(ledger, other, 100)
    requested: list[tuple[str, ...]] = []
    resolver = coordinator._valuation_resolver

    def capture_all_marks(instrument_ids, target_date):
        requested.append(instrument_ids)
        return resolver(instrument_ids, target_date)

    coordinator._valuation_resolver = capture_all_marks
    intent = _weight_intent(bps=1000, task="weight-all-held", instrument=target)
    _submit_weight(coordinator, ledger, intent)

    assert requested == [(target, other)]
    key = "intent-" + hashlib.sha256(b"weight-all-held:CN.SH.600519").hexdigest()
    with sqlite3.connect(tmp_path / "weighted-jobs.sqlite3") as db:
        plan = json.loads(db.execute("SELECT plan FROM jobs WHERE key=?", (key,)).fetchone()[0])
    assert plan["sizing"]["net_equity"] == "104000.00"
    assert plan["sizing"]["desired_delta"] == 940


def test_weight_net_equity_requires_fresh_marks_for_all_nine_held_positions(tmp_path):
    held = tuple(f"CN.SH.{600001 + index:06d}" for index in range(9))
    _policy, ledger, coordinator, clock = _weighted_fixture(
        tmp_path, instruments=held, marks_price="10.00",
    )
    for instrument_id in held:
        _seed_controlled_lot(ledger, instrument_id, 100)
    quote_symbols = tuple(f"{instrument_id.rsplit('.', 1)[1]}.SH" for instrument_id in held)
    market, calls = _valuation_market(
        quote_symbols, clock=clock, runtime=SimpleNamespace(_ledger=ledger),
    )
    coordinator._valuation_resolver = market.valuation_marks
    receipt = _submit_weight(
        coordinator, ledger,
        _weight_intent(bps=1000, task="weight-nine-held", instrument=held[0]),
    )
    assert receipt["state"] == "ACCEPTED"
    assert [len(requested) for requested, _deadline in calls] == [8, 1]
    assert len({deadline for _requested, deadline in calls}) == 1
    key = "intent-" + hashlib.sha256(b"weight-nine-held:" + held[0].encode()).hexdigest()
    with sqlite3.connect(tmp_path / "weighted-jobs.sqlite3") as db:
        plan = json.loads(db.execute("SELECT plan FROM jobs WHERE key=?", (key,)).fetchone()[0])
    assert plan["sizing"]["net_equity"] == "100000.00"


def test_weight_missing_ninth_holding_mark_blocks_without_ledger_write(tmp_path):
    held = tuple(f"CN.SH.{600001 + index:06d}" for index in range(9))
    _policy, ledger, coordinator, clock = _weighted_fixture(
        tmp_path, instruments=held, marks_price="10.00",
    )
    for instrument_id in held:
        _seed_controlled_lot(ledger, instrument_id, 100)
    quote_symbols = tuple(f"{instrument_id.rsplit('.', 1)[1]}.SH" for instrument_id in held)
    market, calls = _valuation_market(
        quote_symbols, clock=clock, runtime=SimpleNamespace(_ledger=ledger),
    )
    original_fetch = market.provider.fetch_intraday

    def omit_last(requested, *, minutes, deadline):
        rows = original_fetch(requested, minutes=minutes, deadline=deadline)
        return tuple(row for row in rows if row.symbol != quote_symbols[-1])

    market.provider.fetch_intraday = omit_last
    coordinator._valuation_resolver = market.valuation_marks
    before = ledger.snapshot()
    with pytest.raises(LedgerError, match="PAPER_VALUATION_MARK_MISSING"):
        _submit_weight(
            coordinator, ledger,
            _weight_intent(bps=1000, task="weight-nine-missing", instrument=held[0]),
        )
    assert ledger.snapshot() == before
    assert [len(requested) for requested, _deadline in calls] == [8, 1]
    assert len({deadline for _requested, deadline in calls}) == 1


def test_weight_no_lot_result_persists_without_ledger_advance(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(tmp_path)
    before = ledger.snapshot()
    intent = _weight_intent(bps=1, task="weight-no-lot")

    result = _submit_weight(coordinator, ledger, intent)

    assert result["state"] == "NO_ORDER"
    assert result["orders_created"] == 0
    assert result["reason"] == "LOT_BELOW_MIN"
    assert "order_id" not in result and "version" not in result
    assert ledger.snapshot() == before
    key = "intent-" + hashlib.sha256(b"weight-no-lot:CN.SH.600519").hexdigest()
    with sqlite3.connect(tmp_path / "weighted-jobs.sqlite3") as db:
        plan = json.loads(db.execute("SELECT plan FROM jobs WHERE key=?", (key,)).fetchone()[0])
    assert plan["decision_schema_version"] == 2
    assert plan["valuation"]["ledger_version"] == before["version"]
    assert plan["valuation"]["account_id"] == before["account_id"]
    assert plan["sizing"] == result["sizing"]
    assert _submit_weight(coordinator, ledger, intent) == result


def test_weight_cash_and_fee_caps_never_force_a_minimum_lot(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(
        tmp_path,
        marks_price="1000.00",
        lower="0.01",
        upper="100000.00",
        max_cash_fraction="0.50",
    )
    before = ledger.snapshot()

    result = _submit_weight(coordinator, ledger, _weight_intent(bps=10_000))

    assert result["state"] == "NO_ORDER"
    assert result["reason"] == "CASH_ALLOWANCE_LIMIT"
    assert ledger.snapshot() == before


def test_weight_direction_constraints_fail_closed_and_hold_never_orders(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(tmp_path)
    held = "CN.SH.600519"
    _seed_controlled_lot(ledger, held, 100)
    before = ledger.snapshot()

    with pytest.raises(LedgerError, match="TARGET_WEIGHT_ACTION_MISMATCH"):
        _submit_weight(
            coordinator, ledger,
            _weight_intent(action="EXIT", bps=1000, task="bad-exit"),
        )
    with pytest.raises(LedgerError, match="TARGET_DIRECTION_MISMATCH"):
        _submit_weight(
            coordinator, ledger,
            _weight_intent(action="REDUCE", bps=2000, task="bad-reduce"),
        )
    hold = _submit_weight(
        coordinator, ledger,
        _weight_intent(action="HOLD", bps=1000, task="hold-with-weight"),
    )
    assert hold["state"] == "HOLD"
    assert hold["orders_created"] == 0
    assert ledger.snapshot() == before


def test_weight_arithmetic_ignores_provider_decimal_context_changes(tmp_path):
    _policy, ledger, coordinator, _clock = _weighted_fixture(
        tmp_path, marks_price="10.01",
    )
    resolve = coordinator._valuation_resolver

    def provider_changes_context(symbols, target_date):
        result = resolve(symbols, target_date)
        getcontext().prec = 2
        return result

    coordinator._valuation_resolver = provider_changes_context
    with localcontext(Context(prec=28)):
        receipt = _submit_weight(coordinator, ledger, _weight_intent(bps=1000))
        assert receipt["state"] == "ACCEPTED"
        order = ledger.snapshot()["orders"][receipt["order_id"]]
        assert order["terms"]["limit_price"] == "10.07"


def test_uncommitted_weight_plan_expires_without_repricing(tmp_path):
    _policy, ledger, coordinator, clock = _weighted_fixture(tmp_path)
    calls = []
    resolver = coordinator._valuation_resolver

    def count_marks(instrument_ids, target_date):
        calls.append((instrument_ids, target_date))
        return resolver(instrument_ids, target_date)

    coordinator._valuation_resolver = count_marks
    intent = _weight_intent(bps=1000, task="weight-expiry")
    expected_version = ledger.snapshot()["version"]
    ledger.accept = lambda *_args, **_kwargs: (_ for _ in ()).throw(
        RuntimeError("CONTROLLED_BEFORE_COMMIT")
    )
    with pytest.raises(RuntimeError, match="CONTROLLED_BEFORE_COMMIT"):
        _submit_weight(coordinator, ledger, intent, expected_version=expected_version)
    assert len(calls) == 1

    clock.lower = _at("10:06:00")
    clock.upper = _at("10:06:01")
    with pytest.raises(LedgerError, match="PAPER_WEIGHT_PLAN_EXPIRED"):
        _submit_weight(coordinator, ledger, intent, expected_version=expected_version)
    assert len(calls) == 1


def test_exact_durable_weight_receipt_replays_after_marks_expire(tmp_path):
    _policy, ledger, coordinator, clock = _weighted_fixture(tmp_path)
    intent = _weight_intent(bps=1000, task="weight-durable-replay")
    expected_version = ledger.snapshot()["version"]
    first = _submit_weight(coordinator, ledger, intent, expected_version=expected_version)
    accepted = ledger.snapshot()

    clock.lower = _at("15:01:00")
    clock.upper = _at("15:01:01")
    replay = _submit_weight(coordinator, ledger, intent, expected_version=expected_version)

    assert replay == first
    assert ledger.snapshot() == accepted


@pytest.mark.parametrize(
    "instrument,held,quantity,should_accept",
    [
        ("CN.SH.600519", 100, 25, False),
        ("CN.SH.600519", 100, 100, True),
        ("CN.SH.600519", 75, 50, False),
        ("CN.SH.600519", 75, 75, True),
        ("CN.SH.688001", 150, 100, False),
        ("CN.SH.688001", 150, 150, True),
        ("CN.SH.688001", 250, 150, False),
        ("CN.SH.688001", 250, 200, True),
    ],
)
def test_strict_manual_sell_obeys_main_and_star_odd_lot_rules(
    tmp_path, instrument, held, quantity, should_accept,
):
    _policy, ledger, coordinator, _clock = _weighted_fixture(
        tmp_path,
        instruments=(instrument,),
        strict_sell_lots=True,
    )
    _seed_controlled_lot(ledger, instrument, held)
    before = ledger.snapshot()

    if should_accept:
        receipt = _manual_sell(coordinator, f"manual-sell-{held}-{quantity}", instrument, quantity)
        assert receipt["state"] == "ACCEPTED"
        assert ledger.snapshot()["version"] == before["version"] + 1
        assert ledger.snapshot()["orders"][receipt["order_id"]]["terms"]["quantity"] == quantity
    else:
        with pytest.raises(LedgerError, match="SELL_LOT_CONSTRAINT"):
            _manual_sell(coordinator, f"manual-sell-{held}-{quantity}", instrument, quantity)
        assert ledger.snapshot() == before


def test_strict_manual_sell_replay_and_uncommitted_saved_plan_are_revalidated(tmp_path):
    instrument = "CN.SH.600519"
    _policy, ledger, coordinator, clock = _weighted_fixture(
        tmp_path, strict_sell_lots=True,
    )
    _seed_controlled_lot(ledger, instrument, 100)
    with pytest.raises(LedgerError, match="SELL_LOT_CONSTRAINT"):
        _manual_sell(coordinator, "saved-invalid-odd-lot", instrument, 25)
    after_invalid = ledger.snapshot()
    with pytest.raises(LedgerError, match="SELL_LOT_CONSTRAINT"):
        _manual_sell(coordinator, "saved-invalid-odd-lot", instrument, 25)
    assert ledger.snapshot() == after_invalid

    receipt = _manual_sell(coordinator, "durable-whole-lot", instrument, 100)
    accepted_state = ledger.snapshot()
    clock.lower = _at("15:01:00")
    clock.upper = _at("15:01:01")
    reopened = PaperCoordinator(
        ledger, tmp_path / "weighted-jobs.sqlite3", profile_lease=ledger.profile_lease, strict_sell_lots=True,
    )
    assert _manual_sell(reopened, "durable-whole-lot", instrument, 100) == receipt
    assert ledger.snapshot() == accepted_state


def test_legacy_coordinator_keeps_prior_manual_sell_quantity_behavior(tmp_path):
    instrument = "CN.SH.600519"
    _policy, ledger, coordinator, _clock = _weighted_fixture(tmp_path)
    _seed_controlled_lot(ledger, instrument, 100)

    receipt = _manual_sell(coordinator, "legacy-odd-lot", instrument, 25)

    assert receipt["state"] == "ACCEPTED"
    assert ledger.snapshot()["orders"][receipt["order_id"]]["terms"]["quantity"] == 25


def test_strict_sell_replace_cannot_create_an_odd_lot_order(tmp_path):
    instrument = "CN.SH.600519"
    _policy, ledger, coordinator, _clock = _weighted_fixture(
        tmp_path, strict_sell_lots=True,
    )
    _seed_controlled_lot(ledger, instrument, 100)
    accepted = _manual_sell(coordinator, "replace-source-whole-lot", instrument, 100)
    order = ledger.snapshot()["orders"][accepted["order_id"]]
    terms = OrderTerms(**order["terms"])
    invalid = OrderTerms(**{**terms.persisted(), "quantity": 25})
    before = ledger.snapshot()

    with pytest.raises(LedgerError, match="SELL_LOT_CONSTRAINT"):
        coordinator.replace_order("replace-to-odd-lot", accepted["order_id"], invalid)
    assert ledger.snapshot() == before
