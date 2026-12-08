"""Assembly-seam tests for the backtest override injection (task B4, PLAN C3/C4).

Covers build_product_runtime_resources:
- default path (all overrides None) stays byte-for-byte on the legacy branch;
- clock_override + trusted_clock_ready_override must be given as a pair and
  are rejected one-sided (fail closed, REPLAY_CLOCK_PAIR_REQUIRED);
- a paired override installs the caller clock verbatim with
  trusted_clock_ready=True and REPLAY_BACKTEST_CLOCK evidence;
- provider_factories_override replaces the data provider factory binding.

Every test is synthetic/offline: fake monotonic time, synthetic trading
calendar, temporary profiles.  data/profile is never touched.
"""

from __future__ import annotations

from datetime import datetime

import pytest

from aq_next import paper_runtime_resources as runtime
from aq_next.backtest_replay import REPLAY_BACKTEST_CLOCK, ReplayBacktestClock
from aq_next.data.free_market_data import EfinanceAshareProvider
from aq_next.data.trading_calendar import (
    GRADE_SYNTHETIC_TEST,
    SHANGHAI,
    build_calendar,
)
from aq_next.persistence.ledger import ClockReading
from aq_next.paper_runtime_resources import (
    LocalBoundedClock,
    build_product_runtime_resources,
)


class FakeMonotonic:
    """Deterministic stand-in for time.monotonic (seconds, float)."""

    def __init__(self) -> None:
        self._now = 1000.0

    def __call__(self) -> float:
        return self._now

    def elapse(self, seconds: float) -> None:
        self._now += seconds


CALENDAR_DAYS = [
    "2026-09-07", "2026-09-08", "2026-09-09", "2026-09-10", "2026-09-11",
]

SH_OPEN = datetime(2026, 9, 7, 9, 30, 0, tzinfo=SHANGHAI)


def synthetic_calendar():
    return build_calendar(
        days=CALENDAR_DAYS,
        market="CN-SH-SZ",
        calendar_id="backtest-assembly-test@1",
        source="synthetic-fixture",
        source_grade=GRADE_SYNTHETIC_TEST,
        acquired_at="2026-10-01T00:00:00+08:00",
    )


def make_replay_clock() -> ReplayBacktestClock:
    return ReplayBacktestClock(
        start=SH_OPEN,
        calendar=synthetic_calendar(),
        time_source=FakeMonotonic(),
    )


def _configuration() -> dict:
    # Deferred model binding: no network, no model probe at build time.
    return {
        "model_provider_id": "deferred-test-binding",
        "model_name": "test-model",
        "model_account_id": "paper-test-account",
        "model_grant_id": "paper-test-grant",
        "model_grant_version": 1,
        "symbols": (),
        "enable_research_team": False,
    }


def _bomb_ntp(monkeypatch) -> None:
    """Any NTP probe during assembly fails the test loudly."""

    def unavailable(*_args, **_kwargs):
        raise AssertionError("WindowsNtpClock must not be probed in this path")

    monkeypatch.setattr(runtime, "WindowsNtpClock", unavailable)


def _without_ntp(monkeypatch) -> None:
    """Legacy default-path stub: trusted clock construction unavailable."""

    def unavailable(*_args, **_kwargs):
        raise runtime.PaperRuntimeResourceError("PAPER_TRUSTED_CLOCK_NOT_READY")

    monkeypatch.setattr(runtime, "WindowsNtpClock", unavailable)


# ---------------------------------------------------------------------------
# default path: overrides all None => legacy behaviour unchanged
# ---------------------------------------------------------------------------


def test_default_path_keeps_local_clock_and_legacy_shape(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    built = build_product_runtime_resources(
        tmp_path, _configuration(),
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        assert isinstance(built.ledger_clock, LocalBoundedClock)
        assert built.trusted_clock_ready is False
        reading = built.ledger_clock()
        assert isinstance(reading, ClockReading)
        assert reading.origin == "LOCAL_MONOTONIC_ENVELOPE"
        assert built.readiness_capability.clock_evidence == "LOCAL_MONOTONIC_ENVELOPE"
        # The research anchor is still the clock's own bound method.
        assert built.research_clock == built.ledger_clock.research
        assert built.data_ready is False
        assert built.event_resolver is None
    finally:
        built.close()


def test_default_path_still_resolves_provider_binding_without_overrides(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    seen = []

    class Market:
        provider_id = "efinance-tencent-sina@1"
        provider = None
        last_error = None

        def __init__(self, symbols, clock, *, provider_factories=None, **_options):
            seen.append((symbols, clock, provider_factories))

        def probe(self):
            return True

        def snapshot(self, _task):
            raise AssertionError("snapshot is not requested by resource assembly")

        def price_for(self, *_args):
            raise AssertionError("price is not requested by resource assembly")

    monkeypatch.setattr(runtime, "ObservedPaperMarketData", Market)
    configuration = {
        **_configuration(),
        "data_binding_id": "EFINANCE",
        "symbols": ("600000.SH",),
    }
    built = build_product_runtime_resources(
        tmp_path, configuration,
        profile_lease=isolated_profile_lease_factory(tmp_path),
    )
    try:
        # No override given: the explicit binding still pins exactly one
        # bundled vendor factory and the clock is the default local clock.
        assert seen == [
            (("600000.SH",), built.ledger_clock, (EfinanceAshareProvider,))
        ]
        assert built.data_ready is True
    finally:
        built.close()


# ---------------------------------------------------------------------------
# pair rule: clock_override and trusted_clock_ready_override are co-required
# ---------------------------------------------------------------------------


def test_clock_override_without_ready_flag_is_rejected(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _bomb_ntp(monkeypatch)
    with pytest.raises(ValueError) as caught:
        build_product_runtime_resources(
            tmp_path,
            _configuration(),
            profile_lease=isolated_profile_lease_factory(tmp_path),
            clock_override=make_replay_clock(),
        )
    assert caught.value.args[0] == "REPLAY_CLOCK_PAIR_REQUIRED"


def test_ready_flag_override_without_clock_is_rejected(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _bomb_ntp(monkeypatch)
    with pytest.raises(ValueError) as caught:
        build_product_runtime_resources(
            tmp_path,
            _configuration(),
            profile_lease=isolated_profile_lease_factory(tmp_path),
            trusted_clock_ready_override=True,
        )
    assert caught.value.args[0] == "REPLAY_CLOCK_PAIR_REQUIRED"


# ---------------------------------------------------------------------------
# paired override: replay clock installed verbatim, trusted by declaration
# ---------------------------------------------------------------------------


def test_paired_override_installs_replay_clock_and_trusted_flag(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _bomb_ntp(monkeypatch)  # override path must never touch the NTP factory
    replay = make_replay_clock()
    # A bogus clock binding would fail the default path outright; with the
    # paired override the binding resolution is skipped entirely.
    built = build_product_runtime_resources(
        tmp_path,
        {**_configuration(), "clock_binding_id": "unknown-clock"},
        profile_lease=isolated_profile_lease_factory(tmp_path),
        clock_override=replay,
        trusted_clock_ready_override=True,
    )
    try:
        assert built.ledger_clock is replay
        assert built.trusted_clock_ready is True
        reading = built.ledger_clock()
        assert isinstance(reading, ClockReading)
        assert reading.origin == REPLAY_BACKTEST_CLOCK
        assert reading.lower <= reading.upper
        # The override evidence stays out of the NTP identity projection.
        assert built.readiness_capability.clock_evidence == REPLAY_BACKTEST_CLOCK
        # Override clocks carry no .research method: the assembler falls back
        # to the same conservative upper-bound rule the trusted clock uses.
        assert built.research_clock() == reading.upper
    finally:
        built.close()


# ---------------------------------------------------------------------------
# provider_factories_override: historical source injection seam (C2/C3)
# ---------------------------------------------------------------------------


def test_provider_factories_override_replaces_binding(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _bomb_ntp(monkeypatch)
    seen = []

    class Market:
        provider_id = "backtest-history@1"
        provider = None
        last_error = None

        def __init__(self, symbols, clock, *, provider_factories=None, **_options):
            seen.append((symbols, clock, provider_factories))

        def probe(self):
            return True

        def snapshot(self, _task):
            raise AssertionError("snapshot is not requested by resource assembly")

        def price_for(self, *_args):
            raise AssertionError("price is not requested by resource assembly")

    monkeypatch.setattr(runtime, "ObservedPaperMarketData", Market)

    def history_factory():
        raise AssertionError("factory is only bound here, not invoked by assembly")

    replay = make_replay_clock()
    configuration = {
        **_configuration(),
        "data_binding_id": "EFINANCE",
        "symbols": ("600000.SH",),
    }
    built = build_product_runtime_resources(
        tmp_path,
        configuration,
        profile_lease=isolated_profile_lease_factory(tmp_path),
        clock_override=replay,
        trusted_clock_ready_override=True,
        provider_factories_override=(history_factory,),
    )
    try:
        # The override wins over the explicit EFINANCE binding and the clock
        # handed to the market data capability is the replay clock itself.
        assert seen == [(("600000.SH",), replay, (history_factory,))]
        assert built.data_ready is True
    finally:
        built.close()


def test_provider_factories_override_beats_paper_provider_factories_param(
    monkeypatch, tmp_path, isolated_profile_lease_factory
):
    _without_ntp(monkeypatch)
    seen = []

    class Market:
        provider_id = "backtest-history@1"
        provider = None
        last_error = None

        def __init__(self, symbols, clock, *, provider_factories=None, **_options):
            seen.append(provider_factories)

        def probe(self):
            return True

        def snapshot(self, _task):
            raise AssertionError("snapshot is not requested by resource assembly")

        def price_for(self, *_args):
            raise AssertionError("price is not requested by resource assembly")

    monkeypatch.setattr(runtime, "ObservedPaperMarketData", Market)

    def legacy_factory():
        raise AssertionError("legacy factory must not be bound when overridden")

    def history_factory():
        raise AssertionError("factory is only bound here, not invoked by assembly")

    configuration = {
        **_configuration(),
        "data_binding_id": "EFINANCE",
        "symbols": ("600000.SH",),
    }
    built = build_product_runtime_resources(
        tmp_path,
        configuration,
        profile_lease=isolated_profile_lease_factory(tmp_path),
        paper_provider_factories=(legacy_factory,),
        provider_factories_override=(history_factory,),
    )
    try:
        assert seen == [(history_factory,)]
    finally:
        built.close()
