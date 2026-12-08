"""CONTROLLED D011/D012 candidate-day selection against one real Ledger fixture."""

from copy import deepcopy
import hashlib
from datetime import datetime
from types import SimpleNamespace

import pytest

from aq_next.execution.daily_nav_candidates import (
    DailyNavCandidatesError,
    daily_nav_candidate_days,
)
from aq_next.execution.paper_default_policy import paper_default_daily_policy_from_config
from aq_next.persistence.ledger import ClockReading, canonical
from test_daily_open_ledger import (
    DAYS,
    accept,
    confirm,
    daily,
    event,
    terms,
)


CALENDAR_ID = "controlled-calendar"
POLICY_CONFIG = {
    "known_at": "2026-11-03T15:05:00+08:00",
    "instruments": ("600000.SH",),
    "max_order_quantity": 1000,
    "max_position_lots": 10,
    "max_cash_fraction": "0.20",
    "participation_rate": "0.10",
    "daily_bar_source_provider_contract_ids": (
        "controlled-source-a/1", "controlled-source-b/1",
    ),
}


def _candidates(store, policy, clock, *, trading_days=DAYS, snapshot=None, reading=None):
    return daily_nav_candidate_days(
        snapshot if snapshot is not None else store.snapshot(),
        policy=policy,
        calendar_id=CALENDAR_ID,
        trading_days=trading_days,
        reading=clock() if reading is None else reading,
    )


def _at(value: str) -> ClockReading:
    point = datetime.fromisoformat(value)
    return ClockReading(point, point, "CONTROLLED_DAILY_CANDIDATE_CLOCK")


def test_next_day_late_confirmation_discovers_previous_target_from_real_ledger(daily):
    store, policy, clock = daily
    order_terms = terms(policy, target=DAYS[1])
    order_id = accept(store, policy, "late-buy", order_terms)

    # The evidence day is completed on its own day, but the Ledger commit is
    # observed on the following trading day, as D011 permits.
    clock.value = "2026-11-05T15:06:00+08:00"
    receipt = confirm(
        store, "late-confirm", order_id,
        event(policy, order_terms, received="2026-11-04T15:36:00+08:00"),
    )
    assert receipt["state"] == "FILLED"
    clock.value = "2026-11-05T16:00:00+08:00"
    snapshot = store.snapshot()
    assert snapshot["orders"][order_id]["terms"]["target_date"] == "2026-11-04"

    assert _candidates(store, policy, clock, snapshot=snapshot) == (
        "2026-11-05", "2026-11-04",
    )


def test_weekend_discovers_completed_friday_target_without_calendar_history(daily):
    store, policy, clock = daily
    order_terms = terms(policy, target=DAYS[3])
    order_id = accept(store, policy, "friday-buy", order_terms)
    clock.value = "2026-11-07T10:00:00+08:00"
    receipt = confirm(
        store, "weekend-confirm", order_id,
        event(policy, order_terms, received="2026-11-06T15:36:00+08:00"),
    )
    assert receipt["state"] == "FILLED"
    clock.value = "2026-11-07T16:00:00+08:00"

    # Saturday is not fabricated from the calendar; only evidenced Friday is
    # returned, and earlier calendar days without orders stay absent.
    assert _candidates(store, policy, clock) == ("2026-11-06",)


def test_current_day_requires_1535_even_when_order_is_unsettled(daily):
    store, policy, clock = daily
    order_terms = terms(policy, target=DAYS[1])
    order_id = accept(store, policy, "awaiting-buy", order_terms)
    assert store.snapshot()["orders"][order_id]["state"] == "ACCEPTED"

    clock.value = "2026-11-04T15:34:59+08:00"
    assert _candidates(store, policy, clock) == ()

    clock.value = "2026-11-04T15:35:00+08:00"
    # The selector admits the actual day at the boundary only; it does not
    # grant NAV eligibility.  RiskOrderContext still rejects the open order.
    assert _candidates(store, policy, clock) == ("2026-11-04",)
    assert store.snapshot()["orders"][order_id]["state"] == "ACCEPTED"


def test_candidates_deduplicate_descending_and_ignore_other_bound_policy(daily):
    store, policy, clock = daily
    first = terms(policy, target=DAYS[1])
    second = terms(policy, target=DAYS[1])
    future = terms(policy, target=DAYS[3])
    accept(store, policy, "same-day-a", first)
    accept(store, policy, "same-day-b", second)
    accept(store, policy, "future-open", future)

    snapshot = deepcopy(store.snapshot())
    other_policy = paper_default_daily_policy_from_config(
        policy_id="controlled-daily-other", **POLICY_CONFIG,
    )
    other_terms = deepcopy(next(iter(snapshot["orders"].values()))["terms"])
    other_terms["policy_id"] = other_policy.policy_id
    other_terms["target_date"] = DAYS[0]
    other_order = deepcopy(next(iter(snapshot["orders"].values())))
    other_order["order_id"] = "O-controlled-other-policy"
    other_order["terms"] = other_terms
    other_order["execution_policy_digest"] = hashlib.sha256(canonical(other_policy.manifest()).encode("utf-8")).hexdigest()
    snapshot["orders"][other_order["order_id"]] = other_order
    snapshot["policy_bindings"][other_policy.policy_id] = canonical(other_policy.manifest())

    clock.value = "2026-11-05T16:00:00+08:00"
    assert _candidates(
        store, policy, clock, snapshot=snapshot,
    ) == ("2026-11-05", "2026-11-04")


def test_calendar_without_order_evidence_does_not_create_history(daily):
    store, policy, clock = daily
    assert store.snapshot()["orders"] == {}
    clock.value = "2026-11-05T16:00:00+08:00"

    # 11-03 and 11-04 are real calendar rows but have no order evidence and
    # must not become historical NAV candidates.
    assert _candidates(store, policy, clock) == ("2026-11-05",)


def test_rejects_wrong_binding_corrupt_order_and_untrusted_clock(daily, monkeypatch):
    store, policy, clock = daily
    order_terms = terms(policy, target=DAYS[1])
    accept(store, policy, "binding-buy", order_terms)
    snapshot = store.snapshot()
    clock.value = "2026-11-04T15:10:00+08:00"

    wrong_policy = paper_default_daily_policy_from_config(
        policy_id="controlled-daily-unbound", **POLICY_CONFIG,
    )
    with pytest.raises(DailyNavCandidatesError) as policy_error:
        _candidates(store, wrong_policy, clock, snapshot=snapshot)
    assert policy_error.value.code == "DAILY_NAV_POLICY_BINDING_MISMATCH"

    with pytest.raises(DailyNavCandidatesError) as calendar_error:
        _candidates(store, policy, clock, snapshot=snapshot, trading_days=DAYS[:-1])
    assert calendar_error.value.code == "DAILY_NAV_CALENDAR_BINDING_MISMATCH"

    corrupt = deepcopy(snapshot)
    del corrupt["orders"][next(iter(corrupt["orders"]))]["terms"]["calendar_id"]
    with pytest.raises(DailyNavCandidatesError) as order_error:
        _candidates(store, policy, clock, snapshot=corrupt)
    assert order_error.value.code == "DAILY_NAV_ORDER_INVALID"

    cross_day = ClockReading(
        datetime.fromisoformat("2026-11-04T23:59:00+08:00"),
        datetime.fromisoformat("2026-11-05T00:01:00+08:00"),
        "CONTROLLED_CROSS_DAY_CLOCK",
    )
    with pytest.raises(DailyNavCandidatesError) as clock_error:
        _candidates(store, policy, clock, snapshot=snapshot, reading=cross_day)
    assert clock_error.value.code == "DAILY_NAV_CLOCK_UNTRUSTED"

    dto = SimpleNamespace(
        lower=datetime.fromisoformat("2026-11-04T15:10:00+08:00"),
        upper=datetime.fromisoformat("2026-11-04T15:10:00+08:00"),
        origin="DTO_DECLARING_CLOCK",
    )
    with pytest.raises(DailyNavCandidatesError) as dto_error:
        _candidates(store, policy, clock, snapshot=snapshot, reading=dto)
    assert dto_error.value.code == "DAILY_NAV_CLOCK_UNTRUSTED"

    monkeypatch.setattr(
        "aq_next.persistence.ledger._current_daily_fact_adapter_contract_ids",
        lambda: set(),
    )
    with pytest.raises(DailyNavCandidatesError) as source_error:
        _candidates(store, policy, clock, snapshot=snapshot)
    assert source_error.value.code == "DAILY_NAV_POLICY_SOURCE_UNAVAILABLE"


