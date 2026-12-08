"""CONTROLLED offline checks for the read-only daily-order facts consumer."""
from copy import deepcopy
from dataclasses import replace
from datetime import datetime
import base64
import json
from types import SimpleNamespace

import pytest

from aq_next.data.free_market_data import EFINANCE_PROVIDER_ID
from aq_next.data.paper_daily_order_facts import (
    DailyOrderFactsError,
    resolve_daily_order_facts,
)
from aq_next.data.paper_daily_source_consumer import daily_order_event
from aq_next.data.paper_market_data import PaperMarketDataError
from aq_next.data.snapshot_source_evidence import attach_snapshot_source_evidence
from aq_next.data.snapshots import SnapshotStore, SourceOrigin
from aq_next.execution.daily_open_policy import daily_order_terms
from aq_next.execution.daily_replay_time import DAILY_REPLAY_DUAL_TIME_CONTRACT
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.persistence.ledger import ClockReading, PaperLedgerStore
from test_snapshot_source_evidence import CUTOFF, _case


DAY = "2026-09-21"
INSTRUMENT_ID = "CN.SH.600000"
DAYS = ("2026-09-18", DAY, "2026-09-22", "2026-09-23", "2026-09-24")
DECISION = "2026-09-18T16:00:00+08:00"


class ControlledClock:
    value = DECISION

    def __call__(self):
        now = datetime.fromisoformat(self.value)
        return ClockReading(now, now, "CONTROLLED_DAILY_FACTS_CLOCK")

    def commit_reading(self):
        return self()


def _reading(lower: str, upper: str) -> ClockReading:
    return ClockReading(
        datetime.fromisoformat(lower),
        datetime.fromisoformat(upper),
        "CONTROLLED_DAILY_FACTS_CLOCK",
    )


@pytest.fixture
def daily_facts(tmp_path, monkeypatch, isolated_profile_lease_factory):
    monkeypatch.setattr(
        "aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids",
        lambda: {EFINANCE_PROVIDER_ID},
    )
    policy = paper_default_daily_policy_from_config(
        policy_id="controlled-daily-facts",
        known_at="2026-09-18T15:05:00+08:00",
        instruments=("600000.SH",),
        max_order_quantity=1000,
        max_position_lots=10,
        max_cash_fraction="0.20",
        participation_rate="0.10",
        daily_bar_source_provider_contract_ids=(EFINANCE_PROVIDER_ID,),
    )
    clock = ControlledClock()
    store = PaperLedgerStore(
        tmp_path / "daily.sqlite",
        policies={policy.policy_id: policy},
        calendars={"controlled-calendar": DAYS},
        clock=clock,
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    store.initialize("controlled-daily-facts-account", "100000.00", origin="PAPER_DEFAULT")
    store.control("start", 0, "resume")
    terms = daily_order_terms(
        policy,
        instrument_id=INSTRUMENT_ID,
        side="BUY",
        quantity=100,
        target_date=DAY,
        decision_at=DECISION,
        knowledge_cutoff=DECISION,
        trading_days=DAYS,
        calendar_id="controlled-calendar",
        strategy_id="controlled-strategy",
        limit_price="10.00",
    )
    order_id = store.accept(
        "controlled-accept",
        store.snapshot()["version"],
        terms,
    )["order_id"]

    document, _, _ = _case()
    snapshot_lease = isolated_profile_lease_factory(tmp_path)
    snapshot_store = SnapshotStore(
        tmp_path / "imports",
        profile_lease=snapshot_lease,
    )
    saved = snapshot_store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=CUTOFF,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    cold_snapshot = snapshot_store.load_imported_snapshot(
        saved.content_hash,
        knowledge_cutoff=CUTOFF,
    )
    return {
        "ledger": store.snapshot(),
        "order_id": order_id,
        "snapshot": cold_snapshot,
        "policy": policy,
        "snapshot_lease": snapshot_lease,
    }


class SourceMustNotBeRead:
    def __getattr__(self, name):
        raise AssertionError(f"source_snapshot accessed before target open: {name}")


def _dual_time_ledger(daily_facts):
    ledger = deepcopy(daily_facts["ledger"])
    terms = ledger["orders"][daily_facts["order_id"]]["terms"]
    terms["replay_clock_contract_id"] = DAILY_REPLAY_DUAL_TIME_CONTRACT
    terms["wall_valid_until"] = "2026-11-08T18:00:00+08:00"
    return ledger


def test_dual_time_requires_market_cursor_before_source_resolution(
    daily_facts, monkeypatch,
):
    ledger = _dual_time_ledger(daily_facts)
    reading = _reading("2026-11-08T16:01:00+08:00", "2026-11-08T16:02:00+08:00")

    def unexpected_bar(*_args, **_kwargs):
        pytest.fail("daily bar builder ran without a replay market cursor")

    monkeypatch.setattr(
        "aq_next.data.paper_daily_order_facts.build_daily_open_bar", unexpected_bar,
    )
    with pytest.raises(DailyOrderFactsError) as raised:
        resolve_daily_order_facts(
            ledger_snapshot=ledger,
            order_id=daily_facts["order_id"],
            source_snapshot=daily_facts["snapshot"],
            reading=reading,
        )
    assert raised.value.code == "DAILY_REPLAY_MARKET_CURSOR_REQUIRED"

    owner = SimpleNamespace(
        _runtime=SimpleNamespace(_daily_replay_market_time={"contract_id": DAILY_REPLAY_DUAL_TIME_CONTRACT}),
        _reading=lambda: reading,
    )
    with pytest.raises(PaperMarketDataError) as raised:
        daily_order_event(owner, ledger, daily_facts["order_id"])
    assert raised.value.code == "DAILY_REPLAY_MARKET_CURSOR_REQUIRED"


def test_dual_time_cursor_before_freeze_returns_none_without_building_bar(
    daily_facts, monkeypatch,
):
    def unexpected_bar(*_args, **_kwargs):
        pytest.fail("daily bar builder ran before the replay market cursor reached freeze")

    monkeypatch.setattr(
        "aq_next.data.paper_daily_order_facts.build_daily_open_bar", unexpected_bar,
    )
    assert resolve_daily_order_facts(
        ledger_snapshot=_dual_time_ledger(daily_facts),
        order_id=daily_facts["order_id"],
        source_snapshot=SourceMustNotBeRead(),
        reading=_reading("2026-11-08T16:01:00+08:00", "2026-11-08T16:02:00+08:00"),
        market_cursor=f"{DAY}T09:29:59+08:00",
    ) is None


def test_dual_time_reached_cursor_without_snapshot_is_missing(daily_facts):
    ledger = _dual_time_ledger(daily_facts)
    cursor = f"{DAY}T09:30:01+08:00"
    reading = _reading("2026-11-08T16:01:00+08:00", "2026-11-08T16:02:00+08:00")
    facts = resolve_daily_order_facts(
        ledger_snapshot=ledger,
        order_id=daily_facts["order_id"],
        source_snapshot=None,
        reading=reading,
        market_cursor=cursor,
    )
    assert facts["kind"] == "MISSING"
    assert facts["code"] == "DAILY_OPEN_SOURCE_EVIDENCE_MISSING"
    assert facts["available_at"] == "2026-11-08T16:01:00+08:00"
    assert not {
        "daily_bar",
        "price",
        "simulation_quantity",
        "source_provider_contract_id",
    } & facts.keys()

    owner = SimpleNamespace(
        _runtime=SimpleNamespace(
            _daily_replay_market_time={
                "contract_id": DAILY_REPLAY_DUAL_TIME_CONTRACT,
                "decision_at": DECISION,
                "confirmation_at": cursor,
            },
        ),
        _reading=lambda: reading,
    )
    still_missing = daily_order_event(owner, ledger, daily_facts["order_id"])
    assert still_missing["kind"] == "MISSING"
    assert still_missing["code"] == "DAILY_OPEN_SOURCE_EVIDENCE_MISSING"


def test_original_cold_snapshot_resolves_to_event(daily_facts):
    facts = resolve_daily_order_facts(
        ledger_snapshot=daily_facts["ledger"],
        order_id=daily_facts["order_id"],
        source_snapshot=daily_facts["snapshot"],
        reading=_reading(
            f"{DAY}T16:01:00+08:00",
            f"{DAY}T16:02:00+08:00",
        ),
    )
    assert facts["kind"] == "EVENT"
    assert facts["definition"] == "PAPER_SIMULATED_DAILY_OPEN"
    assert facts["instrument_id"] == INSTRUMENT_ID
    assert facts["target_date"] == DAY
    assert facts["occurred_at"] == f"{DAY}T09:30:00+08:00"
    assert facts["available_at"] == f"{DAY}T16:00:00+08:00"
    assert facts["simulation_quantity"] == 120
    assert facts["daily_bar"]["open"] == "10"
    assert facts["daily_bar"]["volume"] == 1200
    assert facts["daily_bar"]["daily_bar_complete"] is True
    assert facts["execution_policy_digest"] == daily_facts["ledger"][
        "orders"
    ][daily_facts["order_id"]]["execution_policy_digest"]


@pytest.mark.parametrize("cursor,kind", [
    (f"{DAY}T15:35:00+08:00", "CONFLICT"),
    (f"{DAY}T16:00:00+08:00", "EVENT"),
])
def test_replay_confirmation_respects_actual_source_availability(daily_facts, cursor, kind):
    ledger = _dual_time_ledger(daily_facts)
    order = ledger["orders"][daily_facts["order_id"]]
    order["accepted_at"] = "2026-11-08T16:00:00+08:00"
    before = deepcopy(ledger)
    facts = resolve_daily_order_facts(
        ledger_snapshot=ledger, order_id=daily_facts["order_id"],
        source_snapshot=daily_facts["snapshot"],
        reading=_reading("2026-11-08T16:01:00+08:00", "2026-11-08T16:02:00+08:00"),
        market_cursor=cursor,
    )
    assert facts["kind"] == kind
    if kind == "EVENT":
        assert facts["replay_confirmation_at"] == cursor
        assert facts["available_at"] == f"{DAY}T16:00:00+08:00"
        assert facts["occurred_at"] == f"{DAY}T09:30:00+08:00"
    else:
        assert facts["code"] == "DAILY_REPLAY_CONFIRMATION_CURSOR_TOO_EARLY"
        assert "daily_bar" not in facts
    assert ledger == before


def test_replay_source_consumer_does_not_reuse_decision_as_confirmation(daily_facts):
    ledger = _dual_time_ledger(daily_facts)
    owner = SimpleNamespace(
        _runtime=SimpleNamespace(_daily_replay_market_time={
            "contract_id": DAILY_REPLAY_DUAL_TIME_CONTRACT, "decision_at": DECISION,
        }),
        _reading=lambda: _reading("2026-11-08T16:01:00+08:00", "2026-11-08T16:02:00+08:00"),
    )
    with pytest.raises(PaperMarketDataError, match="DAILY_REPLAY_MARKET_CURSOR_REQUIRED"):
        daily_order_event(owner, ledger, daily_facts["order_id"])


@pytest.mark.parametrize(
    ("lower", "upper"),
    [
        (f"{DAY}T09:29:00+08:00", f"{DAY}T09:29:59+08:00"),
        (f"{DAY}T09:29:59+08:00", f"{DAY}T09:30:01+08:00"),
    ],
)
def test_before_or_crossing_target_open_returns_none_without_source_access(
    daily_facts, lower, upper
):
    assert (
        resolve_daily_order_facts(
            ledger_snapshot=daily_facts["ledger"],
            order_id=daily_facts["order_id"],
            source_snapshot=SourceMustNotBeRead(),
            reading=_reading(lower, upper),
        )
        is None
    )


def test_after_open_without_snapshot_is_missing_with_no_financial_fact(
    daily_facts,
):
    facts = resolve_daily_order_facts(
        ledger_snapshot=daily_facts["ledger"],
        order_id=daily_facts["order_id"],
        source_snapshot=None,
        reading=_reading(
            f"{DAY}T16:01:00+08:00",
            f"{DAY}T16:02:00+08:00",
        ),
    )
    assert facts["kind"] == "MISSING"
    assert facts["code"] == "DAILY_OPEN_SOURCE_EVIDENCE_MISSING"
    assert facts["target_date"] == DAY
    assert facts["available_at"] == f"{DAY}T16:01:00+08:00"
    assert not {
        "daily_bar",
        "price",
        "simulation_quantity",
        "source_provider_contract_id",
    } & facts.keys()


def test_late_real_capture_keeps_actual_receipt_time(tmp_path, daily_facts):
    document, quote, adjusted = _case()
    late_stamp = "2026-09-22T09:35:00+08:00"
    late_capture = replace(
        quote.source_response,
        acquired_at_start=late_stamp,
        acquired_at_end=late_stamp,
    )
    document.pop("source_evidence")
    document = attach_snapshot_source_evidence(
        document,
        (replace(quote, source_response=late_capture),),
        (
            replace(
                adjusted,
                source_response=replace(
                    adjusted.source_response,
                    acquired_at_start=late_stamp,
                    acquired_at_end=late_stamp,
                ),
            ),
        ),
    )
    observed = _reading(
        "2026-09-22T09:36:00+08:00",
        "2026-09-22T09:37:00+08:00",
    )
    store = SnapshotStore(
        tmp_path / "late-imports",
        profile_lease=daily_facts["snapshot_lease"],
    )
    saved = store.import_json(
        json.dumps(document, ensure_ascii=False).encode(),
        knowledge_cutoff=observed.lower,
        source_origin=SourceOrigin.OBSERVED_FREE,
    )
    snapshot = store.load_imported_snapshot(
        saved.content_hash,
        knowledge_cutoff=observed.lower,
    )

    facts = resolve_daily_order_facts(
        ledger_snapshot=daily_facts["ledger"],
        order_id=daily_facts["order_id"],
        source_snapshot=snapshot,
        reading=observed,
    )
    assert facts["kind"] == "EVENT"
    assert facts["target_date"] == DAY
    assert facts["available_at"] == late_stamp
    assert facts["daily_bar"]["trading_day"] == DAY
    assert facts["daily_bar"]["received_at"] == late_stamp
    assert facts["daily_bar"]["received_at"].startswith("2026-09-22")


def _tamper_policy(snapshot):
    terms = snapshot["orders"][next(iter(snapshot["orders"]))]["terms"]
    raw = snapshot["policy_bindings"][terms["policy_id"]]
    snapshot["policy_bindings"][terms["policy_id"]] = raw + " "


def _tamper_calendar(snapshot):
    terms = snapshot["orders"][next(iter(snapshot["orders"]))]["terms"]
    snapshot["calendar_bindings"][terms["calendar_id"]].remove(DAY)


def _tamper_accepted(snapshot):
    order = snapshot["orders"][next(iter(snapshot["orders"]))]
    order["accepted_at"] = order["freeze_at"]


def _tamper_digest(snapshot):
    order = snapshot["orders"][next(iter(snapshot["orders"]))]
    digest = order["execution_policy_digest"]
    order["execution_policy_digest"] = (
        ("0" if digest[0] != "0" else "1") + digest[1:]
    )


@pytest.mark.parametrize(
    ("mutate", "expected"),
    [
        (_tamper_policy, "HISTORICAL_BINDING_MISMATCH"),
        (_tamper_calendar, "POLICY_OR_CALENDAR_UNAVAILABLE"),
        (_tamper_accepted, "ACCEPTANCE_TIME_UNVERIFIED"),
        (_tamper_digest, "EXECUTION_POLICY_DIGEST_MISMATCH"),
    ],
)
def test_policy_calendar_accepted_and_digest_tampering_raise(
    daily_facts, mutate, expected
):
    selected = deepcopy(daily_facts["ledger"])
    mutate(selected)
    with pytest.raises(DailyOrderFactsError) as raised:
        resolve_daily_order_facts(
            ledger_snapshot=selected,
            order_id=daily_facts["order_id"],
            source_snapshot=None,
            reading=_reading(
                f"{DAY}T16:01:00+08:00",
                f"{DAY}T16:02:00+08:00",
            ),
        )
    assert raised.value.code == expected


def test_source_manifest_tamper_is_conflict_without_market_fact(daily_facts):
    selected = deepcopy(daily_facts["snapshot"])
    manifest = json.loads(selected.source_evidence_json)
    body_hash = next(iter(manifest["bodies"]))
    manifest["bodies"][body_hash] = base64.b64encode(b'{"rc":1}').decode("ascii")
    selected = replace(
        selected,
        source_evidence_json=json.dumps(
            manifest,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ),
    )

    facts = resolve_daily_order_facts(
        ledger_snapshot=daily_facts["ledger"],
        order_id=daily_facts["order_id"],
        source_snapshot=selected,
        reading=_reading(
            f"{DAY}T16:01:00+08:00",
            f"{DAY}T16:02:00+08:00",
        ),
    )
    assert facts["kind"] == "CONFLICT"
    assert facts["code"] == "DAILY_OPEN_SOURCE_EVIDENCE_INVALID"
    assert not {
        "daily_bar",
        "price",
        "simulation_quantity",
        "source_provider_contract_id",
    } & facts.keys()



