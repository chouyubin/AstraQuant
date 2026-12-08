"""Paper order evidence stays inside its accepted event window.

An elapsed clock does not prove that a market-data source covered the whole
window.  These tests therefore require the real resolver to query its source
after expiry, accept a qualifying row that occurred before the freeze, and
leave the order pending when the source supplies no coverage proof.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

import pytest

from aq_next.data.free_market_data import EfinanceAshareProvider, FreeMarketDataError
from aq_next.data.paper_market_data import ObservedPaperMarketData, PaperMarketDataError
from aq_next.execution.paper_default_policy import (
    instrument_key,
    paper_default_policy_from_config,
)
from aq_next.persistence.ledger import (
    INTRADAY_MARKET_EVENT_TIMING,
    ClockReading,
    OrderTerms,
    instant,
)

SHANGHAI = timezone(timedelta(hours=8))
INSTRUMENT_CONFIG = "600519.SH"
POLICY_ID = "paper-default@1"
KNOWN_AT = "2026-09-21T00:00:00+08:00"
PROVIDER_ID = "efinance_free@1"


def _policy():
    return paper_default_policy_from_config(
        policy_id=POLICY_ID,
        known_at=KNOWN_AT,
        instruments=(instrument_key(INSTRUMENT_CONFIG),),
    )


class _Provider:
    """A bound provider publishing exactly the rows it is given.

    ``resolve_order`` reaches the provider only through ``_intraday``, so the
    stub implements that one method rather than the resolver being patched.
    The default of no rows is the honest state for a window with no qualifying
    minute yet.
    """

    provider_id = PROVIDER_ID

    def __init__(self, rows=()) -> None:
        self._rows = tuple(rows)
        self.calls: list[tuple] = []

    def fetch_intraday(self, symbols, **kwargs):
        self.calls.append((tuple(symbols), kwargs))
        return self._rows


class _HistoricalEfinanceProvider(EfinanceAshareProvider):
    def __init__(self, rows=()) -> None:
        self._rows = tuple(rows)
        self.calls: list[tuple] = []

    def fetch_intraday(self, symbols, **kwargs):
        self.calls.append((tuple(symbols), kwargs))
        return self._rows


def _resolver(now: datetime, *, rows=()) -> ObservedPaperMarketData:
    """A real resolver whose clock is frozen and whose provider is bound."""
    resolver = ObservedPaperMarketData(
        (INSTRUMENT_CONFIG,),
        lambda: ClockReading(lower=now, upper=now, origin="TEST_FIXED_CLOCK"),
    )
    resolver.provider = _Provider(rows)
    return resolver


def _bar(event_time: datetime, close: str, volume: int) -> dict:
    """One minute bar as a Mapping, the shape ``_row_fields`` accepts."""
    return {
        "instrument_id": instrument_key(INSTRUMENT_CONFIG),
        "symbol": "600519.SH",
        "event_time": event_time.isoformat(),
        "open": close,
        "high": close,
        "low": close,
        "close": close,
        "volume": volume,
        "amount": float(close) * volume,
        "source": PROVIDER_ID,
    }


def _order(*, order_id: str, accepted_at: datetime, freeze_at: datetime) -> dict:
    return {
        "order_id": order_id,
        "accepted_at": accepted_at.isoformat(),
        "freeze_at": freeze_at.isoformat(),
        "execution_policy_digest": "d" * 64,
        "terms": {
            "instrument_id": instrument_key(INSTRUMENT_CONFIG),
            "target_date": accepted_at.astimezone(SHANGHAI).date().isoformat(),
            "quantity": 100,
            "policy_id": POLICY_ID,
        },
    }


def _terms(accepted_at: datetime) -> OrderTerms:
    stamp = accepted_at.isoformat()
    return OrderTerms(
        instrument_id=instrument_key(INSTRUMENT_CONFIG),
        side="BUY",
        quantity=100,
        target_date=accepted_at.astimezone(SHANGHAI).date().isoformat(),
        decision_at=stamp,
        knowledge_cutoff=stamp,
        policy_id=POLICY_ID,
        calendar_id="CN_A_SHARE",
        strategy_id=POLICY_ID,
        limit_price="2000.00",
        timing_policy_id=INTRADAY_MARKET_EVENT_TIMING,
    )


ACCEPTED = datetime(2026, 9, 21, 14, 40, 12, tzinfo=SHANGHAI)
FREEZE = ACCEPTED + timedelta(minutes=5)


# --- expiry and coverage ----------------------------------------------------


def test_expired_order_still_queries_and_uses_a_window_event() -> None:
    quote_at = ACCEPTED + timedelta(minutes=1)
    resolver = _event_resolver(quote_at=quote_at, now=FREEZE + timedelta(minutes=1))

    envelope = resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE))

    assert len(resolver.provider.calls) == 1
    assert envelope is not None
    assert envelope["kind"] == "EVENT"
    assert instant(envelope["occurred_at"]) == quote_at
    _policy().validate_event(_terms(ACCEPTED), dict(envelope))


def test_expired_order_queries_its_window_date_after_a_next_day_restart() -> None:
    quote_at = ACCEPTED + timedelta(minutes=1)
    resolver = _resolver(FREEZE + timedelta(days=1))
    resolver.provider = _HistoricalEfinanceProvider((_bar(quote_at, "1800.00", 1000),))

    envelope = resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE))

    assert envelope is not None
    assert resolver.provider.calls == [
        ((INSTRUMENT_CONFIG,), {"begin": "2026-09-21", "end": "2026-09-21", "minutes": 1})
    ]


def test_expired_order_without_coverage_proof_stays_pending() -> None:
    resolver = _resolver(FREEZE + timedelta(minutes=1))

    assert resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE)) is None
    assert len(resolver.provider.calls) == 1


@pytest.mark.parametrize("quote_at", [ACCEPTED, FREEZE, FREEZE + timedelta(seconds=1)])
def test_expired_order_rejects_rows_outside_the_strict_window(quote_at: datetime) -> None:
    resolver = _event_resolver(quote_at=quote_at, now=FREEZE + timedelta(minutes=1))

    assert resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE)) is None
    assert len(resolver.provider.calls) == 1


def test_a_window_still_open_without_an_event_stays_pending() -> None:
    resolver = _resolver(FREEZE - timedelta(seconds=1))

    assert resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE)) is None
    assert len(resolver.provider.calls) == 1


def test_provider_failure_is_visible_and_does_not_become_no_event() -> None:
    resolver = _resolver(FREEZE + timedelta(minutes=1))

    def fail(*args, **kwargs):
        raise FreeMarketDataError("FREE_DATA_INTRADAY_UNAVAILABLE", "injected provider failure")

    resolver.provider.fetch_intraday = fail
    with pytest.raises(PaperMarketDataError) as caught:
        resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE))

    assert caught.value.code == "FREE_DATA_INTRADAY_UNAVAILABLE"


def test_an_unbound_provider_cannot_resolve_an_expired_order() -> None:
    resolver = _resolver(FREEZE + timedelta(minutes=1))
    resolver.provider = None

    with pytest.raises(PaperMarketDataError) as caught:
        resolver.resolve_order(_order(order_id="O-1", accepted_at=ACCEPTED, freeze_at=FREEZE))

    assert caught.value.code == "PAPER_DATA_NOT_READY"


# --- the sibling branch: EVENT has the same contract and the same risk ------


def _event_resolver(*, quote_at: datetime, volume: int = 100_000, now: datetime | None = None):
    """A resolver that publishes one qualifying minute bar."""
    policy = _policy()
    rule = policy.rules[0]
    price = f"{(float(rule.lower) + float(rule.upper)) / 2:.2f}"
    return _resolver(now or quote_at + timedelta(seconds=30), rows=(_bar(quote_at, price, volume),))


def test_the_event_envelope_is_accepted_by_the_real_policy() -> None:
    """The sibling branch, pinned the same way.

    ``EVENT`` never had the ``NO_EVENT`` defect -- it always set
    ``price_basis`` -- but it carried the identical structural risk against the
    identical zero coverage.  This is the test that would have caught a
    regression here.
    """
    quote_at = datetime(2026, 9, 21, 13, 6, 30, tzinfo=SHANGHAI)
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    resolver = _event_resolver(quote_at=quote_at)

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert envelope is not None
    assert envelope["kind"] == "EVENT"
    _policy().validate_event(_terms(accepted), dict(envelope))


def test_the_event_envelope_carries_the_simulated_quote_vocabulary() -> None:
    """The consumer requires this exact vocabulary for the simulation path.

    ``paper_default_policy`` distinguishes a simulated quote from a genuine
    executable event, so the labels are load-bearing, not decorative.
    """
    quote_at = datetime(2026, 9, 21, 13, 6, 30, tzinfo=SHANGHAI)
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    resolver = _event_resolver(quote_at=quote_at)

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert envelope["origin"] == "OBSERVED_FREE"
    assert envelope["price_basis"] == "RAW"
    assert envelope["execution_mode"] == "PAPER_SIMULATION"
    assert envelope["definition"] == "PAPER_SIMULATED_INTRADAY_QUOTE"
    assert envelope["liquidity_basis"] == "PAPER_SIMULATED_QUOTE"
    assert envelope["fee_resolution"] == "DETERMINED"
    assert envelope["timing_policy_id"] == INTRADAY_MARKET_EVENT_TIMING


def test_the_event_envelope_attests_its_source() -> None:
    """A fill must name where its quote came from and hash the raw payload."""
    quote_at = datetime(2026, 9, 21, 13, 6, 30, tzinfo=SHANGHAI)
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    resolver = _event_resolver(quote_at=quote_at)

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert envelope["source_provider"] == PROVIDER_ID
    assert len(envelope["source_quote_hash"]) == 64
    assert envelope["source_quote_time"] == envelope["occurred_at"]


def test_event_reference_stays_stable_when_the_same_minute_bar_is_revised() -> None:
    quote_at = datetime(2026, 9, 21, 13, 6, 0, tzinfo=SHANGHAI)
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    freeze = accepted + timedelta(minutes=5)

    original = _resolver(
        quote_at + timedelta(minutes=1), rows=(_bar(quote_at, "10.00", 100_000),)
    ).resolve_order(_order(order_id="O-original", accepted_at=accepted, freeze_at=freeze))
    revised = _resolver(
        quote_at + timedelta(minutes=2), rows=(_bar(quote_at, "10.01", 120_000),)
    ).resolve_order(_order(order_id="O-revised", accepted_at=accepted, freeze_at=freeze))

    assert original is not None and revised is not None
    assert original["event_reference"] == revised["event_reference"]
    assert original["source_quote_hash"] != revised["source_quote_hash"]


def test_a_bar_smaller_than_the_order_is_not_a_fill() -> None:
    """Require observed minute volume as a conservative simulation filter.

    Minute-bar volume does not prove executable order-book capacity; the
    accepted fill vocabulary remains explicitly PAPER_SIMULATED_QUOTE.
    """
    quote_at = datetime(2026, 9, 21, 13, 6, 30, tzinfo=SHANGHAI)
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    resolver = _event_resolver(quote_at=quote_at, volume=99)

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert envelope is None


def test_a_bar_at_or_before_acceptance_is_not_a_fill() -> None:
    """Only post-acceptance observations count; the order cannot fill on stale data."""
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    resolver = _event_resolver(quote_at=accepted, volume=100_000)

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert envelope is None


def test_a_bar_outside_the_session_is_not_a_fill() -> None:
    """Session bounds are enforced at the source, not only at acceptance."""
    accepted = datetime(2026, 9, 21, 11, 29, 0, tzinfo=SHANGHAI)
    # 12:00 is the lunch break: inside the target date, outside both sessions.
    resolver = _event_resolver(
        quote_at=datetime(2026, 9, 21, 12, 0, 0, tzinfo=SHANGHAI), volume=100_000
    )

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=35))
    )

    assert envelope is None


def test_the_later_qualifying_bar_wins() -> None:
    """Among qualifying bars the newest is the fill reference."""
    accepted = datetime(2026, 9, 21, 13, 5, 0, tzinfo=SHANGHAI)
    policy = _policy()
    rule = policy.rules[0]
    price = f"{(float(rule.lower) + float(rule.upper)) / 2:.2f}"
    early = datetime(2026, 9, 21, 13, 6, 0, tzinfo=SHANGHAI)
    late = datetime(2026, 9, 21, 13, 7, 0, tzinfo=SHANGHAI)
    resolver = _resolver(
        datetime(2026, 9, 21, 13, 8, 0, tzinfo=SHANGHAI),
        rows=(_bar(early, price, 100_000), _bar(late, price, 100_000)),
    )

    envelope = resolver.resolve_order(
        _order(order_id="O-ev", accepted_at=accepted, freeze_at=accepted + timedelta(minutes=5))
    )

    assert instant(envelope["occurred_at"]) == late
