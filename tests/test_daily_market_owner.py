"""CONTROLLED original-owner dispatch; no source permission is manufactured."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from test_paper_daily_order_facts import DAY, ControlledClock, daily_facts


@pytest.mark.parametrize("value,expected", [
    (DAY + "T09:29:00+08:00", None),
    (DAY + "T10:00:00+08:00", "MISSING"),
])
def test_original_owner_daily_dispatch_does_not_request_minutes_or_source_before_completion(daily_facts, value, expected):
    clock = ControlledClock()
    clock.value = value
    owner = ObservedPaperMarketData(("600000.SH",), clock, provider_factories=())
    state = daily_facts["ledger"]
    before = deepcopy(state)
    owner._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: state))

    def forbidden(*_args, **_kwargs):
        raise AssertionError("pending daily order must not use minute acquisition or a source factory")

    owner._intraday = forbidden
    owner._require_provider = forbidden
    event = owner.resolve_order(state["orders"][daily_facts["order_id"]])
    assert (event["kind"] if event is not None else None) == expected
    assert state == before and owner.provider is None


def test_completed_daily_order_without_original_bound_runtime_never_becomes_an_event(daily_facts):
    clock = ControlledClock()
    clock.value = DAY + "T16:30:00+08:00"
    owner = ObservedPaperMarketData(("600000.SH",), clock, provider_factories=())
    state = daily_facts["ledger"]
    before = deepcopy(state)
    owner._runtime = SimpleNamespace(_ledger=SimpleNamespace(snapshot=lambda: state))
    with pytest.raises(PaperMarketDataError, match="PAPER_DAILY_SOURCE_RUNTIME_NOT_BOUND"):
        owner.resolve_order(state["orders"][daily_facts["order_id"]])
    assert state == before and owner.provider is None
