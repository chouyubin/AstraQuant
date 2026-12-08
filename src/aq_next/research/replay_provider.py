from __future__ import annotations

from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
import json
from typing import Iterable

from aq_next.contracts import (
    DailyBar, DataQualityResult, DatasetRevision, Instrument, ProviderCapabilityProfile,
    ProviderEnvelope, digest,
)


class LocalReplayProvider:
    """Offline, deterministic A-share market source for demos and tests."""

    provider_id = "LOCAL_REPLAY"

    def __init__(self, data_dir: str | Path | None = None):
        self.data_dir = Path(data_dir or "data")
        self.capability = ProviderCapabilityProfile(self.provider_id)
        self._instruments = {
            "600519.SH": Instrument("CN.SH.600519", "600519.SH", "贵州茅台", "SSE"),
            "000001.SZ": Instrument("CN.SZ.000001", "000001.SZ", "平安银行", "SZSE"),
        }
        self._bars = {
            "CN.SH.600519": (
                DailyBar("CN.SH.600519", "2026-09-10", Decimal("1460.00"), Decimal("1488.00"), Decimal("1448.00"), Decimal("1476.00"), 1200000),
                DailyBar("CN.SH.600519", "2026-09-11", Decimal("1478.00"), Decimal("1512.00"), Decimal("1470.00"), Decimal("1504.00"), 1500000),
                DailyBar("CN.SH.600519", "2026-09-12", Decimal("1502.00"), Decimal("1528.00"), Decimal("1498.00"), Decimal("1520.00"), 1800000),
            ),
            "CN.SZ.000001": (
                DailyBar("CN.SZ.000001", "2026-09-10", Decimal("11.20"), Decimal("11.35"), Decimal("11.10"), Decimal("11.30"), 9000000),
                DailyBar("CN.SZ.000001", "2026-09-11", Decimal("11.28"), Decimal("11.35"), Decimal("11.10"), Decimal("11.18"), 8000000),
                DailyBar("CN.SZ.000001", "2026-09-12", Decimal("11.18"), Decimal("11.22"), Decimal("11.00"), Decimal("11.08"), 7600000),
            ),
        }
        self._bars = {key: self._add_chart_history(value) for key, value in self._bars.items()}

    @staticmethod
    def _add_chart_history(bars: tuple[DailyBar, ...]) -> tuple[DailyBar, ...]:
        """Add deterministic preceding sessions so the customer chart has context."""
        first = bars[0]
        cursor = date.fromisoformat(first.trade_date) - timedelta(days=1)
        close = first.open - Decimal("54.00")
        older: list[DailyBar] = []
        while len(older) < 17:
            if cursor.weekday() < 5:
                n = len(older)
                drift = Decimal(str((n % 5 - 2) * 2))
                open_price = close
                close_price = (close + drift + Decimal("1.50")).quantize(Decimal("0.01"))
                high = max(open_price, close_price) + Decimal("8.00")
                low = min(open_price, close_price) - Decimal("7.00")
                older.append(DailyBar(first.instrument_id, cursor.isoformat(), open_price, high, low, close_price, 700000 + n * 27000))
                close = close_price
            cursor -= timedelta(days=1)
        return tuple(reversed(older)) + bars

    def list_instruments(self) -> tuple[Instrument, ...]:
        return tuple(self._instruments.values())

    def instrument(self, symbol: str) -> Instrument:
        try: return self._instruments[symbol.upper()]
        except KeyError as exc: raise ValueError(f"unsupported local replay symbol: {symbol}") from exc

    def envelope(self, symbol: str) -> ProviderEnvelope:
        instrument = self.instrument(symbol)
        bars = self._bars[instrument.instrument_id]
        revision_payload = {"provider": self.provider_id, "instrument": instrument.instrument_id, "bars": bars}
        revision_id = "DSR-" + digest(revision_payload)[:16]
        return ProviderEnvelope(self.provider_id, revision_id, instrument.instrument_id, bars[-1].trade_date + "T15:00:00+08:00", bars)

    def dataset_revision(self, symbol: str) -> DatasetRevision:
        envelope = self.envelope(symbol)
        return DatasetRevision(envelope.dataset_revision_id, self.provider_id, envelope.bars[0].trade_date, envelope.bars[-1].trade_date, "RAW_DAILY_OHLCV", digest(envelope))

    def quality(self, envelope: ProviderEnvelope) -> DataQualityResult:
        errors: list[str] = []
        for bar in envelope.bars:
            if not (bar.low <= bar.open <= bar.high and bar.low <= bar.close <= bar.high): errors.append(f"OHLC_INVALID:{bar.trade_date}")
            if bar.volume <= 0: errors.append(f"VOLUME_INVALID:{bar.trade_date}")
        return DataQualityResult("PASS" if not errors else "FAIL", ("ohlc_consistency", "positive_volume", "closed_daily_bars"), tuple(errors))
