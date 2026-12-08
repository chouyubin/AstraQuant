"""AUD-18: research text must only state facts the engine actually measured.

The shipped bull thesis read::

    多头：近期价格从 {first} 上升至 {last}，趋势和成交量同步改善，支持 {bias} 方向。

None of those three clauses was computed.  ``volume`` was never read from the
envelope, the word 上升 was emitted even when the closes fell, and a bull
argument announced the decision bias (which can be SELL).  These tests pin the
replacement wording to the bars: every number quoted in the text is derived
from the same envelope the technical view quotes, and the direction words are
derived from the measured endpoints.

Expected percentages below are written as literals computed by hand from the
fixed fixtures, so a test cannot pass merely by mirroring the implementation.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from aq_next.contracts import (
    DailyBar,
    DataQualityResult,
    DatasetRevision,
    Instrument,
    ProviderEnvelope,
)
from aq_next.research.engine import ReplayResearchEngine
from aq_next.research.replay_provider import LocalReplayProvider

INSTRUMENT = Instrument("CN.SH.600000", "600000.SH", "测试标的", "SSE")


class _FixedProvider:
    """Minimal provider whose last three bars are chosen by the test."""

    provider_id = "FIXED_TEST"

    def __init__(self, closes: tuple[str, str, str], volumes: tuple[int, int, int]) -> None:
        self._bars = tuple(
            DailyBar(
                INSTRUMENT.instrument_id,
                f"2026-09-1{index}",
                close,
                close + Decimal("1.00"),
                close - Decimal("1.00"),
                close,
                volume,
            )
            for index, (close, volume) in enumerate(
                zip((Decimal(c) for c in closes), volumes), start=1
            )
        )

    def instrument(self, symbol: str) -> Instrument:
        return INSTRUMENT

    def envelope(self, symbol: str) -> ProviderEnvelope:
        return ProviderEnvelope(
            self.provider_id, "DSR-FIXED", INSTRUMENT.instrument_id,
            "2026-09-13T15:00:00+08:00", self._bars,
        )

    def dataset_revision(self, symbol: str) -> DatasetRevision:
        return DatasetRevision(
            "DSR-FIXED", self.provider_id, self._bars[0].trade_date,
            self._bars[-1].trade_date, "RAW_DAILY_OHLCV", "digest-fixed",
        )

    def quality(self, envelope: ProviderEnvelope) -> DataQualityResult:
        errors = tuple(
            f"VOLUME_INVALID:{bar.trade_date}" for bar in envelope.bars if bar.volume <= 0
        )
        return DataQualityResult(
            "PASS" if not errors else "FAIL", ("ohlcv_consistency", "positive_volume"), errors
        )


def _decision(closes: tuple[str, str, str], volumes: tuple[int, int, int]):
    return ReplayResearchEngine(_FixedProvider(closes, volumes)).run("600000.SH")


def test_a_falling_price_is_not_described_as_rising() -> None:
    decision = _decision(("10.00", "9.80", "9.60"), (1000, 900, 800))
    for text in (decision.bull_thesis, decision.technical_view):
        assert "上升至" not in text
        assert "同步改善" not in text
    # (9.60 - 10.00) / 10.00 == -4.00%
    assert "-4.00%" in decision.bull_thesis
    assert "-4.00%" in decision.technical_view


def test_a_falling_volume_is_not_described_as_an_improvement() -> None:
    decision = _decision(("10.00", "9.80", "9.60"), (1000, 900, 800))
    # (800 - 1000) / 1000 == -20.00%
    assert "-20.00%" in decision.bull_thesis
    assert "-20.00%" in decision.technical_view
    assert "改善" not in decision.bull_thesis


def test_a_rising_volume_is_reported_as_the_measured_percentage() -> None:
    decision = _decision(("10.00", "10.50", "11.00"), (1000, 1500, 2000))
    # (2000 - 1000) / 1000 == +100.00%
    assert "+100.00%" in decision.bull_thesis
    assert "+100.00%" in decision.technical_view
    assert decision.action_bias.value == "BUY"


def test_flat_volume_is_reported_as_flat_rather_than_improving() -> None:
    decision = _decision(("10.00", "10.50", "11.00"), (1000, 1000, 1000))
    assert "+0.00%" in decision.bull_thesis
    assert "改善" not in decision.bull_thesis


def test_price_and_volume_moving_apart_are_reported_separately() -> None:
    """A rising volume must not be smuggled into a falling-price argument."""
    decision = _decision(("10.00", "9.80", "9.60"), (1000, 1500, 2000))
    assert "-4.00%" in decision.bull_thesis
    assert "+100.00%" in decision.bull_thesis
    # The two facts are stated as two measurements, never as agreement.
    assert "同步" not in decision.bull_thesis


def test_a_bull_argument_does_not_announce_the_decision_bias() -> None:
    decision = _decision(("10.00", "9.80", "9.60"), (1000, 900, 800))
    assert decision.action_bias.value == "SELL"
    assert "SELL" not in decision.bull_thesis
    assert "支持 SELL" not in decision.bull_thesis


def test_the_shipped_replay_symbols_quote_their_own_bars() -> None:
    """The real provider's text must match the real provider's envelope."""
    provider = LocalReplayProvider()
    engine = ReplayResearchEngine(provider)
    for symbol in ("600519.SH", "000001.SZ"):
        bars = provider.envelope(symbol).bars[-3:]
        decision = engine.run(symbol)
        # The technical view lists all three sessions...
        for bar in bars:
            assert str(bar.close) in decision.technical_view
            assert str(bar.volume) in decision.technical_view
        # ...while the bull argument quotes only the two endpoints it compares.
        for bar in (bars[0], bars[-1]):
            assert str(bar.close) in decision.bull_thesis
            assert str(bar.volume) in decision.bull_thesis


def test_a_non_positive_volume_still_fails_the_quality_gate() -> None:
    """The new volume arithmetic must not bypass the existing quality gate."""
    with pytest.raises(ValueError, match="quality failed"):
        _decision(("10.00", "9.80", "9.60"), (1000, 0, 800))
